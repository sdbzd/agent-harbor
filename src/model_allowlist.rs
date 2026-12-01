//! Operator-controlled model allowlist.
//!
//! The operator decides which models this gateway may serve. When
//! `model-allowlist.yaml` exists and carries a `models` key, that list is the
//! only authorisation source: a model that is not listed is **neither served nor
//! advertised**, even though the provider offers it and discovery has seen it.
//!
//! Deleting the file (or just its `models` key) restores the previous behaviour
//! of permitting everything, so adding this gate can never strand an existing
//! deployment on first restart. An empty `models` list permits nothing — that is
//! a deliberate operator choice, not a fallback.

use std::sync::RwLock;

const DEFAULT_ALLOWLIST_PATH: &str = "model-allowlist.yaml";

/// Where the operator's list lives.
///
/// Overridable so the test suite can stay hermetic: cargo runs test binaries
/// from the crate root, where the operator's real allowlist also lives, and an
/// active allowlist would change routing and inventory expectations in tests
/// that never asked for one. An empty value disables the gate.
fn allowlist_path() -> Option<String> {
    match std::env::var("GATEWAY_MODEL_ALLOWLIST_PATH") {
        Ok(path) if path.trim().is_empty() => None,
        Ok(path) => Some(path),
        Err(_) => Some(DEFAULT_ALLOWLIST_PATH.to_string()),
    }
}

/// One released model, optionally bound to a provider.
///
/// Binding matters when several providers carry the same model id: without it the
/// gateway is free to serve it from any of them, which is not what "I allow this
/// model" means when the operator has a specific provider in mind (different
/// quota, different account, different behaviour).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllowlistEntry {
    /// Model id, matched **exactly** as written — no suffix stripping.
    pub model: String,
    /// Provider this release is bound to. `None` = any provider.
    pub provider: Option<String>,
}

impl AllowlistEntry {
    pub fn new(model: impl Into<String>, provider: Option<impl Into<String>>) -> Self {
        let provider = provider.map(Into::into).and_then(|value: String| {
            let trimmed = value.trim().to_string();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed)
            }
        });
        Self {
            model: model.into(),
            provider,
        }
    }

    /// Would this entry authorise `model` on `provider`?
    ///
    /// A bound entry matches only its own provider. When the provider is not yet
    /// known (the coarse gate before provider selection) a bound entry still
    /// authorises the model — the provider binding is enforced later, where a
    /// provider is actually chosen.
    pub fn matches(&self, model: &str, provider: Option<&str>) -> bool {
        if self.model != model.trim() {
            return false;
        }
        match (&self.provider, provider) {
            (None, _) => true,
            (Some(_), None) => true,
            (Some(bound), Some(actual)) => bound.eq_ignore_ascii_case(actual.trim()),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ModelAllowlist {
    /// Whether the file actually supplied an authorisation list.
    enabled: bool,
    entries: Vec<AllowlistEntry>,
}

impl ModelAllowlist {
    /// Parse the list.
    ///
    /// The rule is "the `models` key decides". A file that has the key is
    /// authoritative, even when the list is empty: an empty list means the
    /// operator released nothing, and silently serving every model instead
    /// would be the opposite of what they asked for. A file without the key
    /// (or a file that is not valid YAML) is not a list at all, so the feature
    /// stays off and every model is permitted — that is the pre-existing
    /// behaviour and what a half-written file degrades to.
    ///
    /// Both cases are warned about, so an accidental empty list is visible in
    /// the log rather than looking like "the provider is broken".
    pub fn from_yaml(text: &str) -> Self {
        let Ok(document) = serde_yaml::from_str::<serde_yaml::Value>(text) else {
            tracing::warn!(
                path = DEFAULT_ALLOWLIST_PATH,
                "model allowlist is not valid YAML; permitting every model"
            );
            return Self::default();
        };
        let Some(models) = document.get("models").and_then(|value| value.as_sequence()) else {
            tracing::warn!(
                path = DEFAULT_ALLOWLIST_PATH,
                "model allowlist has no `models` key; permitting every model"
            );
            return Self::default();
        };
        let mut entries = Vec::new();
        for value in models {
            if let Some(model) = value.as_str() {
                let model = model.trim();
                if !model.is_empty() {
                    entries.push(AllowlistEntry::new(model, None::<String>));
                }
                continue;
            }
            // Mapping form: `- model: x` plus an optional `provider: y`.
            if let Some(model) = value.get("model").and_then(|inner| inner.as_str()) {
                let model = model.trim();
                if model.is_empty() {
                    continue;
                }
                let provider = value.get("provider").and_then(|inner| inner.as_str());
                entries.push(AllowlistEntry::new(model, provider));
            }
        }
        if entries.is_empty() {
            tracing::warn!(
                path = DEFAULT_ALLOWLIST_PATH,
                "model allowlist has an empty `models` list; no model will be served. \
                 Remove the `models` key to turn the release list off"
            );
        }
        Self {
            enabled: true,
            entries,
        }
    }

    /// 一次性迁移：把退役的放行清单文件并入启用集合，并归档原文件。
    /// 返回并入的模型 id（按文件顺序）。文件不存在时返回空。
    pub fn migrate_to_enabled(archive_dir: &str) -> Vec<String> {
        let path = "model-allowlist.yaml";
        if !std::path::Path::new(path).exists() {
            return Vec::new();
        }
        // 一次性迁移防线：归档已存在说明迁移早已完成——此时裸 allowlist 的重现
        // 是数据残留（备份脚本/git 误恢复），重灌会把退役名单塞回启用闸。
        // （2026-11-02 事故：清空启用集后重启，40 条退役名单被重灌。）
        let has_archive = std::fs::read_dir(archive_dir).map(|rd| {
            rd.filter_map(|e| e.ok())
                .any(|e| e.file_name().to_string_lossy().starts_with("model-allowlist.yaml.migrated-"))
        }).unwrap_or(false);
        if has_archive {
            tracing::warn!(
                "model-allowlist.yaml reappeared but an archive already exists; skipping re-migration (stale data, delete the file if intentional)"
            );
            return Vec::new();
        }
        let parsed = Self::load(path);
        let entries: Vec<String> = parsed.entries().map(|e| e.model.clone()).collect();
        let stamped = chrono::Utc::now().date_naive().to_string();
        let archived = format!("{archive_dir}/{path}.migrated-{stamped}");
        match std::fs::rename(path, &archived) {
            Ok(()) => tracing::info!(
                count = entries.len(),
                archived = %archived,
                "Release list migrated into the unified enabled gate and archived"
            ),
            Err(e) => tracing::warn!(
                %e,
                "Release list parsed for migration but the file could not be archived; it will be re-migrated next boot"
            ),
        }
        entries
    }

    pub fn load(path: &str) -> Self {
        match std::fs::read_to_string(path) {
            Ok(text) => Self::from_yaml(&text),
            Err(_) => Self::default(),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Whether `model` may be served at all, ignoring which provider would run
    /// it. This is the coarse gate applied before a provider has been chosen.
    pub fn permits(&self, model: &str) -> bool {
        if !self.enabled {
            return true;
        }
        self.entries
            .iter()
            .any(|entry| entry.matches(model, None))
    }

    /// Whether `model` may be served by specifically `provider`.
    pub fn permits_on(&self, model: &str, provider: &str) -> bool {
        if !self.enabled {
            return true;
        }
        self.entries
            .iter()
            .any(|entry| entry.matches(model, Some(provider)))
    }

    /// The provider this model is explicitly bound to, if the operator released it that way.
    ///
    /// A binding is the operator naming the provider, so it outranks discovery: resolution
    /// must land on that provider even when no key currently advertises the model, and even
    /// when the model is missing from that provider's catalogue.
    pub fn bound_provider_for(&self, model: &str) -> Option<String> {
        if !self.enabled {
            return None;
        }
        self.entries.iter().find_map(|entry| {
            if entry.model == model.trim() {
                entry.provider.clone()
            } else {
                None
            }
        })
    }

    /// Whether this model is released with an **explicit binding** to `provider`.
    ///
    /// Used to force a provider into the candidate chain even when discovery has
    /// not listed the model. The operator naming a provider is a stronger signal
    /// than our inventory: providers register models upstream that they do not
    /// advertise in their public catalog (OpenRouter, for one, keeps `:free`
    /// variants whose catalog entry has no live endpoints), and those can never
    /// appear through list-based discovery. An explicitly bound release is the
    /// operator saying "try this one here", so it is attempted as written.
    ///
    /// Only *bound* entries qualify. An unbound release still needs discovery,
    /// because otherwise every provider would be tried for it.
    pub fn is_bound_to(&self, model: &str, provider: &str) -> bool {
        if !self.enabled {
            return false;
        }
        self.entries.iter().any(|entry| {
            entry.model == model.trim()
                && entry
                    .provider
                    .as_deref()
                    .is_some_and(|bound| bound.eq_ignore_ascii_case(provider.trim()))
        })
    }

    pub fn entries(&self) -> impl Iterator<Item = &AllowlistEntry> {
        self.entries.iter()
    }

    /// Providers the operator bound this model to (empty = unbound).
    pub fn providers_for(&self, model: &str) -> Vec<String> {
        let mut providers: Vec<String> = self
            .entries
            .iter()
            .filter(|entry| entry.model == model.trim())
            .filter_map(|entry| entry.provider.clone())
            .collect();
        providers.sort();
        providers.dedup();
        providers
    }

    /// All entries, sorted by model then provider, for stable UI output.
    pub fn entries_sorted(&self) -> Vec<AllowlistEntry> {
        let mut all = self.entries.clone();
        all.sort_by(|left, right| {
            left.model
                .cmp(&right.model)
                .then_with(|| left.provider.cmp(&right.provider))
        });
        all
    }

    /// Released models that `is_available` reports as gone.
    ///
    /// A released model can disappear because the provider retired it, because
    /// it was delisted for the account, or because it stopped being offered as
    /// free. The operator should be told rather than silently holding an entry
    /// that can never be served.
    ///
    /// Only meaningful once availability is known from discovery: an empty or
    /// still-loading model set would report every entry as stale, so callers
    /// must not pass an empty set.
    /// The predicate receives the whole entry, so a provider-bound release is
    /// judged against **its own** provider. That is the difference between a
    /// useful warning and a false alarm: asked only about the model id, a model
    /// that some other provider still serves looks fine while the operator's
    /// chosen provider has quietly dropped it.
    pub fn stale<F>(&self, is_available: F) -> Vec<AllowlistEntry>
    where
        F: Fn(&AllowlistEntry) -> bool,
    {
        if !self.enabled {
            return Vec::new();
        }
        self.entries_sorted()
            .into_iter()
            .filter(|entry| !is_available(entry))
            .collect()
    }
}

/// Remove one entry from the file text. Pure, so it is testable.
///
/// Handles both the plain form (`- vendor/name`) and the bound form
/// (`- model: vendor/name` followed by `provider: ...`), dropping the bound
/// entry's own continuation lines with it. Comments, ordering and every other
/// entry are preserved verbatim.
pub fn without_entry(text: &str, model: &str) -> (String, bool) {
    let target = model.trim();
    let mut removed = false;
    let mut kept: Vec<&str> = Vec::new();
    let mut swallow_deeper_than: Option<usize> = None;

    for line in text.lines() {
        let indent = line.len() - line.trim_start().len();

        if let Some(parent) = swallow_deeper_than {
            // Blank lines, and lines indented past the list item, belong to the
            // entry being removed.
            if line.trim().is_empty() || indent > parent {
                continue;
            }
            swallow_deeper_than = None;
        }

        if !removed
            && let Some(rest) = line.trim_start().strip_prefix('-')
        {
            let rest = rest.trim();
            let plain = rest == target;
            let bound = ["", "'", "\""]
                .iter()
                .any(|quote| rest == format!("model: {quote}{target}{quote}"));
            if plain || bound {
                removed = true;
                if bound {
                    swallow_deeper_than = Some(indent);
                }
                continue;
            }
        }

        kept.push(line);
    }

    if !removed {
        return (text.to_string(), false);
    }

    let mut out = kept.join("\n");
    if text.ends_with('\n') {
        out.push('\n');
    }
    (out, true)
}

/// Append a release for `model`, bound to `provider`.
///
/// Returns the new text and whether anything was added. Idempotent: an entry that
/// is already permitted — bound to this provider, bound elsewhere, or unbounded —
/// is left alone, and so is a file that gates nothing.
pub fn with_entry(text: &str, model: &str, provider: &str) -> (String, bool) {
    let model = model.trim();
    let provider = provider.trim();
    if model.is_empty() || provider.is_empty() {
        return (text.to_string(), false);
    }
    // `permits_on` is true when the list gates nothing at all, which is exactly
    // when there is nothing to add.
    if ModelAllowlist::from_yaml(text).permits_on(model, provider) {
        return (text.to_string(), false);
    }

    let mut out = text.to_string();
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    out.push_str(&format!("  - model: \"{model}\"\n    provider: {provider}\n"));
    (out, true)
}

/// Drop one release, optionally restricted to a single provider.
///
/// `provider = None` removes the model's entries whatever provider they name.
/// `Some(p)` removes only the entries that apply to `p` — those bound to it, plus
/// unbound ones, since an unbound release authorises every provider. A model can be
/// released for several providers at once, and switching one provider off must not
/// silently drop the others.
pub fn without_entry_on(text: &str, model: &str, provider: Option<&str>) -> (String, bool) {
    let target = model.trim();
    let want = provider.map(str::trim).filter(|value| !value.is_empty());
    let lines: Vec<&str> = text.lines().collect();
    let mut kept: Vec<&str> = Vec::new();
    let mut removed = false;
    let mut index = 0;

    while index < lines.len() {
        let line = lines[index];
        let indent = line.len() - line.trim_start().len();

        if !removed
            && let Some(rest) = line.trim_start().strip_prefix('-')
        {
            let rest = rest.trim();
            let plain = rest == target;
            let bound = ["", "'", "\""]
                .iter()
                .any(|quote| rest == format!("model: {quote}{target}{quote}"));
            if plain || bound {
                // The entry's continuation lines carry its provider, and they have
                // to be read before deciding whether it is the one being removed.
                let mut entry_provider: Option<String> = None;
                let mut end = index + 1;
                while end < lines.len() {
                    let next = lines[end];
                    let next_indent = next.len() - next.trim_start().len();
                    if next.trim().is_empty() || next_indent <= indent {
                        break;
                    }
                    if let Some(value) = next.trim().strip_prefix("provider:") {
                        entry_provider =
                            Some(value.trim().trim_matches(['"', '\'']).to_string());
                    }
                    end += 1;
                }
                // An entry with no provider binds to everything, so a scoped removal
                // takes it as well.
                let applies = match want {
                    None => true,
                    Some(name) => entry_provider
                        .as_deref()
                        .is_none_or(|held| held.eq_ignore_ascii_case(name)),
                };
                if applies {
                    removed = true;
                    index = end;
                    continue;
                }
                kept.extend_from_slice(&lines[index..end]);
                index = end;
                continue;
            }
        }

        kept.push(line);
        index += 1;
    }

    if !removed {
        return (text.to_string(), false);
    }

    let mut out = kept.join("\n");
    if text.ends_with('\n') {
        out.push('\n');
    }
    (out, true)
}

static ALLOWLIST: RwLock<Option<ModelAllowlist>> = RwLock::new(None);

/// Re-read the file and replace the cached list.
pub fn reload() -> ModelAllowlist {
    let Some(path) = allowlist_path() else {
        let disabled = ModelAllowlist::default();
        tracing::warn!(
            "Model allowlist disabled (GATEWAY_MODEL_ALLOWLIST_PATH is empty); every model is servable"
        );
        let mut guard = ALLOWLIST.write().unwrap_or_else(|error| error.into_inner());
        *guard = Some(disabled.clone());
        return disabled;
    };

    let list = ModelAllowlist::load(&path);
    if list.is_enabled() {
        tracing::info!(
            path,
            models = list.len(),
            "Model allowlist active: only listed models are served and advertised"
        );
    } else {
        tracing::warn!(
            path,
            "No model allowlist file; every discovered model is servable"
        );
    }
    let mut guard = ALLOWLIST.write().unwrap_or_else(|error| error.into_inner());
    *guard = Some(list.clone());
    list
}

/// The process-wide allowlist, loaded on first use.
pub fn allowlist() -> ModelAllowlist {
    {
        let guard = ALLOWLIST.read().unwrap_or_else(|error| error.into_inner());
        if let Some(list) = guard.as_ref() {
            return list.clone();
        }
    }
    reload()
}

/// May this model be served? Checks under a read lock so the hot path does not
/// clone the list per lookup.
pub fn permits(model: &str) -> bool {
    {
        let guard = ALLOWLIST.read().unwrap_or_else(|error| error.into_inner());
        if let Some(list) = guard.as_ref() {
            return list.permits(model);
        }
    }
    reload().permits(model)
}

/// May this model be served by specifically `provider`?
pub fn permits_on(model: &str, provider: &str) -> bool {
    {
        let guard = ALLOWLIST.read().unwrap_or_else(|error| error.into_inner());
        if let Some(list) = guard.as_ref() {
            return list.permits_on(model, provider);
        }
    }
    reload().permits_on(model, provider)
}

/// Is this model explicitly released *for this provider*?
pub fn is_bound_to(model: &str, provider: &str) -> bool {
    {
        let guard = ALLOWLIST.read().unwrap_or_else(|error| error.into_inner());
        if let Some(list) = guard.as_ref() {
            return list.is_bound_to(model, provider);
        }
    }
    reload().is_bound_to(model, provider)
}

/// The provider a model is explicitly bound to, if the operator released it that way.
pub fn bound_provider_for(model: &str) -> Option<String> {
    {
        let guard = ALLOWLIST.read().unwrap_or_else(|error| error.into_inner());
        if let Some(list) = guard.as_ref() {
            return list.bound_provider_for(model);
        }
    }
    reload().bound_provider_for(model)
}

/// Drop one released model from the file and reload. `Ok(false)` means it was
/// not listed.
/// Release one model and reload, so it becomes servable without a restart.
///
/// Called when the operator *enables* a model. Enabling is where the operator
/// decides a model should be usable, and requiring a second approval in a
/// different panel left models enabled-yet-unservable with no visible reason.
pub fn add_entry(model: &str, provider: &str) -> std::io::Result<bool> {
    let Some(path) = allowlist_path() else {
        return Ok(false);
    };
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        // No release list file: nothing is gated, so there is nothing to add.
        Err(_) => return Ok(false),
    };
    let (updated, added) = with_entry(&text, model, provider);
    if added {
        std::fs::write(&path, updated)?;
        reload();
    }
    Ok(added)
}

/// Drop one release and reload. `provider = Some(p)` touches only that provider's
/// entry, so one provider can be switched off without affecting the others.
pub fn remove_entry_on(model: &str, provider: Option<&str>) -> std::io::Result<bool> {
    let Some(path) = allowlist_path() else {
        return Err(std::io::Error::other("model allowlist is disabled"));
    };
    let text = std::fs::read_to_string(&path)?;
    let (updated, removed) = without_entry_on(&text, model, provider);
    if removed {
        std::fs::write(&path, updated)?;
        reload();
    }
    Ok(removed)
}

pub fn remove_entry(model: &str) -> std::io::Result<bool> {
    remove_entry_on(model, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listed_models_are_permitted_and_others_are_not() {
        let list = ModelAllowlist::from_yaml("models:\n  - vendor/model-a\n  - vendor/model-b:free\n");
        assert!(list.is_enabled());
        assert!(list.permits("vendor/model-a"));
        assert!(list.permits("vendor/model-b:free"));
        assert!(
            !list.permits("vendor/model-c"),
            "an unlisted model must not be served"
        );
    }

    #[test]
    fn an_empty_list_permits_nothing() {
        let list = ModelAllowlist::from_yaml("version: 1\nmodels: []\n");
        assert!(list.is_enabled());
        assert!(list.is_empty());
        assert!(
            !list.permits("vendor/model-a"),
            "an explicitly empty list authorises nothing"
        );
    }

    #[test]
    fn a_missing_models_key_permits_everything() {
        let list = ModelAllowlist::from_yaml("version: 1\nlast_updated: \"2026-10-21\"\n");
        assert!(
            !list.is_enabled(),
            "without a models key the gate stays open, matching prior behaviour"
        );
        assert!(list.permits("anything/at-all"));
    }

    #[test]
    fn unreadable_input_degrades_to_open_rather_than_locking_everything_out() {
        let list = ModelAllowlist::from_yaml("models: [unclosed\n");
        assert!(!list.is_enabled());
        assert!(list.permits("anything/at-all"));

        let missing = ModelAllowlist::load("no-such-allowlist-4b71.yaml");
        assert!(!missing.is_enabled());
        assert!(missing.permits("anything/at-all"));
    }

    #[test]
    fn entries_are_trimmed_and_blank_lines_ignored() {
        let list = ModelAllowlist::from_yaml("models:\n  - '  vendor/model-a  '\n  - ''\n");
        assert_eq!(list.len(), 1);
        assert!(list.permits("vendor/model-a"));
    }

    #[test]
    fn matching_is_case_sensitive_so_a_near_miss_is_not_released() {
        let list = ModelAllowlist::from_yaml("models:\n  - vendor/Model-A\n");
        assert!(list.permits("vendor/Model-A"));
        assert!(
            !list.permits("vendor/model-a"),
            "model ids are case-sensitive; a different casing is a different model"
        );
    }

    #[test]
    fn stale_reports_released_models_the_provider_no_longer_offers() {
        let list = ModelAllowlist::from_yaml(
            "models:\n  - vendor/live\n  - vendor/retired\n  - vendor/also-gone\n",
        );
        let stale: Vec<String> = list
            .stale(|entry| entry.model == "vendor/live")
            .into_iter()
            .map(|entry| entry.model)
            .collect();
        assert_eq!(
            stale,
            vec!["vendor/also-gone".to_string(), "vendor/retired".to_string()],
            "stale entries are reported sorted; released-and-live ones are not reported"
        );
    }

    #[test]
    fn stale_judges_a_bound_entry_against_its_own_provider() {
        // One provider still carries the model, the other has dropped it. Only
        // the dropped binding should be reported.
        let list = ModelAllowlist::from_yaml(
            "models:\n  - model: vendor/shared\n    provider: nvidia\n  - model: vendor/shared\n    provider: groq\n",
        );
        let stale = list.stale(|entry| entry.provider.as_deref() != Some("groq"));
        assert_eq!(stale.len(), 1);
        assert_eq!(stale[0].provider.as_deref(), Some("groq"));
    }

    #[test]
    fn releasing_a_suffixed_model_does_not_release_the_stripped_name() {
        // Resolution strips `:free` and retries; the allowlist deliberately does
        // not follow that, so the two names are separate releases.
        let list = ModelAllowlist::from_yaml("models:\n  - vendor/model-b:free\n");
        assert!(list.permits("vendor/model-b:free"));
        assert!(
            !list.permits("vendor/model-b"),
            "no suffix stripping: the bare name is a different release"
        );
    }

    #[test]
    fn a_provider_bound_entry_only_authorises_that_provider() {
        let list =
            ModelAllowlist::from_yaml("models:\n  - model: vendor/shared\n    provider: nvidia\n");
        assert_eq!(list.len(), 1);
        assert!(list.permits("vendor/shared"));
        assert!(list.permits_on("vendor/shared", "nvidia"));
        assert!(
            !list.permits_on("vendor/shared", "openrouter"),
            "a bound release must not be served by a provider the operator did not name"
        );
        assert!(
            list.permits_on("vendor/shared", "NVIDIA"),
            "provider names match case-insensitively"
        );
    }

    #[test]
    fn an_unbound_entry_authorises_every_provider() {
        let list = ModelAllowlist::from_yaml("models:\n  - vendor/anywhere\n");
        assert!(list.permits_on("vendor/anywhere", "nvidia"));
        assert!(list.permits_on("vendor/anywhere", "openrouter"));
        assert!(
            !list.is_bound_to("vendor/anywhere", "nvidia"),
            "an unbound release must not force a provider into the candidate chain"
        );
    }

    #[test]
    fn a_bound_release_forces_only_its_own_provider() {
        let list =
            ModelAllowlist::from_yaml("models:\n  - model: vendor/hidden\n    provider: openrouter\n");
        assert!(
            list.is_bound_to("vendor/hidden", "openrouter"),
            "naming a provider is how the operator forces a model discovery cannot see"
        );
        assert!(list.is_bound_to("vendor/hidden", "OpenRouter"), "case-insensitive");
        assert!(!list.is_bound_to("vendor/hidden", "nvidia"));
    }

    #[test]
    fn is_bound_to_is_false_when_no_allowlist_is_active() {
        let list = ModelAllowlist::from_yaml("version: 1\n");
        assert!(!list.is_bound_to("vendor/anything", "nvidia"));
    }

    #[test]
    fn a_bound_entry_reports_the_provider_it_names() {
        let list = ModelAllowlist::from_yaml(
            "version: 1\nmodels:\n  - model: \"vendor/hidden\"\n    provider: openrouter\n  - model: \"vendor/anywhere\"\n",
        );

        assert_eq!(
            list.bound_provider_for("vendor/hidden"),
            Some("openrouter".to_string()),
            "resolution must land on the provider the operator named"
        );
        assert_eq!(
            list.bound_provider_for("vendor/anywhere"),
            None,
            "an unbound release names no provider, so it must not pin resolution"
        );
        assert_eq!(
            list.bound_provider_for("vendor/never-released"),
            None,
            "an unreleased model pins nothing"
        );
    }

    #[test]
    fn with_entry_adds_a_bound_release_exactly_once() {
        let text = "# comment survives\nversion: 1\nmodels:\n  - model: \"a/b\"\n    provider: nvidia\n";

        let (updated, added) = with_entry(text, "c/d", "openrouter");
        assert!(added, "a model that is not released yet must be added");
        assert!(updated.contains("  - model: \"c/d\"\n    provider: openrouter\n"));
        assert!(updated.contains("# comment survives"), "comments must survive");

        let (again, added_again) = with_entry(&updated, "c/d", "openrouter");
        assert!(!added_again, "adding twice must not duplicate");
        assert_eq!(again, updated);

        let (_, already) = with_entry(text, "a/b", "nvidia");
        assert!(!already, "an already released model must be left alone");
    }

    #[test]
    fn without_entry_on_removes_only_the_named_provider() {
        let text = "models:\n  - model: vendor/shared\n    provider: nvidia\n  - model: vendor/shared\n    provider: openrouter\n";

        let (updated, removed) = without_entry_on(text, "vendor/shared", Some("openrouter"));
        assert!(removed);
        assert!(
            updated.contains("provider: nvidia"),
            "the other provider's release must survive"
        );
        assert!(!updated.contains("openrouter"));

        let list = ModelAllowlist::from_yaml(&updated);
        assert!(list.permits_on("vendor/shared", "nvidia"));
        assert!(!list.permits_on("vendor/shared", "openrouter"));
    }

    #[test]
    fn without_entry_on_takes_unbound_entries_and_reports_a_miss() {
        // An unbound release authorises every provider, so a provider-scoped removal
        // has to take it too.
        let text = "models:\n  - model: vendor/any\n";
        let (updated, removed) = without_entry_on(text, "vendor/any", Some("nvidia"));
        assert!(removed);
        assert!(!updated.contains("vendor/any"));

        // A provider that does not hold the release leaves the file untouched.
        let bound = "models:\n  - model: vendor/only\n    provider: nvidia\n";
        let (same, miss) = without_entry_on(bound, "vendor/only", Some("openrouter"));
        assert!(!miss);
        assert_eq!(same, bound);
    }

    #[test]
    fn with_entry_adds_nothing_when_nothing_is_gated() {
        // No release list at all: everything is permitted, so there is nothing to
        // add and the file must not be created behind the operator's back.
        let (updated, added) = with_entry("", "c/d", "openrouter");
        assert!(!added);
        assert_eq!(updated, "");
    }

    #[test]
    fn the_same_model_may_be_bound_to_several_providers() {
        let list = ModelAllowlist::from_yaml(
            "models:\n  - model: vendor/shared\n    provider: nvidia\n  - model: vendor/shared\n    provider: opencode\n",
        );
        assert_eq!(
            list.providers_for("vendor/shared"),
            vec!["nvidia".to_string(), "opencode".to_string()]
        );
        assert!(list.permits_on("vendor/shared", "nvidia"));
        assert!(list.permits_on("vendor/shared", "opencode"));
        assert!(!list.permits_on("vendor/shared", "groq"));
    }

    #[test]
    fn removing_a_bound_entry_also_drops_its_provider_line() {
        let text = "models:\n  - vendor/plain\n  - model: vendor/drop\n    provider: nvidia\n  - vendor/tail\n";
        let (updated, removed) = without_entry(text, "vendor/drop");
        assert!(removed);
        assert!(!updated.contains("vendor/drop"));
        assert!(
            !updated.contains("provider: nvidia"),
            "the bound entry's continuation line must go with it"
        );
        assert!(updated.contains("vendor/plain"));
        assert!(updated.contains("vendor/tail"));

        let list = ModelAllowlist::from_yaml(&updated);
        let models: Vec<String> = list.entries_sorted().into_iter().map(|e| e.model).collect();
        assert_eq!(models, vec!["vendor/plain", "vendor/tail"]);
    }

    #[test]
    fn stale_is_empty_when_the_list_is_not_active() {
        let list = ModelAllowlist::from_yaml("version: 1\n");
        assert!(list.stale(|_| false).is_empty());
    }

    #[test]
    fn removing_an_entry_drops_only_that_line_and_keeps_the_rest() {
        let text = "# comment\nmodels:\n  - vendor/keep\n  - vendor/drop\n  - vendor/keep2\n";
        let (updated, removed) = without_entry(text, "vendor/drop");
        assert!(removed);
        assert!(updated.contains("# comment"), "comments must survive");
        assert!(updated.contains("vendor/keep"));
        assert!(updated.contains("vendor/keep2"));
        assert!(!updated.contains("vendor/drop"));

        let list = ModelAllowlist::from_yaml(&updated);
        let models: Vec<String> = list.entries_sorted().into_iter().map(|e| e.model).collect();
        assert_eq!(models, vec!["vendor/keep", "vendor/keep2"]);
    }

    #[test]
    fn removing_an_absent_entry_changes_nothing() {
        let text = "models:\n  - vendor/keep\n";
        let (updated, removed) = without_entry(text, "vendor/never-listed");
        assert!(!removed);
        assert_eq!(updated, text);
    }

    #[test]
    fn removing_a_prefix_of_another_entry_is_not_a_match() {
        let text = "models:\n  - vendor/model\n  - vendor/model-pro\n";
        let (updated, removed) = without_entry(text, "vendor/model");
        assert!(removed);
        assert!(
            updated.contains("vendor/model-pro"),
            "a longer entry must not be clipped by a shorter one"
        );
    }
}
