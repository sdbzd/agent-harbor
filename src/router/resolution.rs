use crate::error::{GatewayError, GatewayResult};

/// A fully resolved route with provider and model.
#[derive(Debug, Clone)]
pub struct ResolvedRoute {
    pub provider_name: String,
    pub model: String,
}

impl crate::Router {
    /// Resolve a model name to a concrete provider and model.
    ///
    /// Resolution order:
    /// 1. Check model aliases
    /// 2. If agent_name is set, check agent default model
    /// 3. Try to find a provider that serves this model directly
    /// 4. Try each fallback provider
    /// 5. Strip OpenRouter suffixes (`:free`, `:paid`, `:extended`) and retry
    pub fn resolve(&self, model: &str, agent_name: Option<&str>) -> GatewayResult<ResolvedRoute> {
        self.resolve_impl(model, agent_name, None)
    }

    pub(super) fn resolve_chat(&self, model: &str, agent_name: Option<&str>) -> GatewayResult<(ResolvedRoute, Option<String>)> {
        let mut normalized_raw = None;
        let route = self.resolve_impl(model, agent_name, Some(&mut normalized_raw))?;
        Ok((route, normalized_raw))
    }

    fn resolve_impl(&self, model: &str, agent_name: Option<&str>, normalized_raw: Option<&mut Option<String>>) -> GatewayResult<ResolvedRoute> {
        // Operator authorisation comes before any routing work: a model the
        // operator has not enabled is not served at all, so it must never reach
        // a provider, consume a key, or be reported as a capacity problem.
        //
        // Aliases are unwrapped, so the enable gate only needs real model ids.
        //
        // Deliberately **no suffix stripping here**, even though resolution
        // strips OpenRouter suffixes later: enabling `vendor/m:free` must not
        // enable `vendor/m`. Matching is exact, so what the operator wrote is
        // what is authorised.
        //
        // 空集 = 操作者尚未裁决任何模型（fail-open，与旧放行清单缺失语义一致）。
        // ⑰ fail-closed：模型被任一渠道放行才算准入候选（渠道级精确判定在
        // 选渠道/链构建处用 model_permitted_on）。
        let permitted = |candidate: &str| self.model_permitted_anywhere(candidate);

        // ④ 命名链展开：auto:<name> 不是可解析的模型 id——展开为链内首个已放行
        // 成员作为本次主模型；链序由 chat.rs model_fallback_chain 的 auto: 分支
        // 按同一张表取用。铁律：成员逐一过统一启用闸，未放行成员不可经链绕过；
        // 链不存在或无已放行成员时明确报错，不静默降级。
        let effective_model = if let Some(chain_name) = model.strip_prefix("auto:") {
            let chains = self.fallback_chains.read();
            let Some(members) = chains.get(chain_name) else {
                tracing::warn!(
                    chain = %chain_name,
                    available = ?chains.keys().collect::<Vec<_>>(),
                    "auto: chain not found"
                );
                return Err(GatewayError::ModelNotFound(model.to_string()));
            };
            let live: Vec<String> =
                members.iter().filter(|m| permitted(m)).cloned().collect();
            drop(chains);
            if live.is_empty() {
                tracing::warn!(chain = %chain_name, "auto: chain has no enabled member");
                return Err(GatewayError::ModelNotAllowed(model.to_string()));
            }
            live[0].clone()
        } else {
            model.to_string()
        };

        let alias_target = self
            .config
            .load()
            .models
            .get(&effective_model)
            .map(|alias| alias.model.clone());
        let released = [Some(effective_model.clone()), alias_target]
            .into_iter()
            .flatten()
            .any(|candidate| permitted(&candidate));
        if !released {
             tracing::warn!(
                model = %model,
                "Model refused: not on the operator allowlist"
            );
            return Err(GatewayError::ModelNotAllowed(model.to_string()));
        }

        // Try the raw model name first
        // ⑰修订：诊断类错误（ProviderUnreachable 等）不被后缀重试/兜底吞掉，
        // 原样上抛；只有 ModelNotFound 才继续走 strip 重试。
        match self.resolve_raw(&effective_model, agent_name, normalized_raw) {
            Ok(route) => return Ok(route),
            Err(e) if !matches!(e, GatewayError::ModelNotFound(_)) => return Err(e),
            Err(_) => {}
        }

        // If resolution fails and model has an OpenRouter suffix, strip and retry
        let stripped = crate::router::core::strip_or_suffixes(&effective_model);
        if stripped != effective_model {
            tracing::debug!(
                original = %model,
                stripped = %stripped,
                "Retrying resolution after stripping OpenRouter suffix"
            );
            match self.resolve_raw(&stripped, agent_name, None) {
                Ok(route) => return Ok(route),
                Err(e) if !matches!(e, GatewayError::ModelNotFound(_)) => return Err(e),
                Err(_) => {}
            }
        }

        Err(GatewayError::ModelNotFound(model.to_string()))
    }

    /// Internal resolution without suffix retry logic.
    /// ㉖ 诊断专用只读谓词:渠道目录是否发布该拼写(不改变任何状态)。
    pub fn provider_lists_model_safe(&self, provider: &str, model: &str) -> bool {
        self.keyhub.provider_lists_model(provider, model)
    }

    fn resolve_raw(&self, model: &str, agent_name: Option<&str>, normalized_raw: Option<&mut Option<String>>) -> GatewayResult<ResolvedRoute> {
        // 1. Check agent default model first (if agent name provided)
        if let Some(agent) = agent_name {
            if let Some(agent_cfg) = self.config.load().agents.get(agent) {
                if model == agent_cfg.default_model {
                    if let Some(alias) = self.config.load().models.get(&agent_cfg.default_model) {
                        return Ok(ResolvedRoute {
                            provider_name: alias.provider.clone(),
                            model: alias.model.clone(),
                        });
                    }
                }
            }
        }

        // 2. Check model aliases directly
        if let Some(alias) = self.config.load().models.get(model) {
            return Ok(ResolvedRoute {
                provider_name: alias.provider.clone(),
                model: alias.model.clone(),
            });
        }

        // 3. If model contains '/', treat as direct "provider/model" format.
        // This must run BEFORE the aggregate check below: a request like
        // `openrouter/qwen/qwen3-coder:free` is provider-prefixed, and the
        // aggregate branch would otherwise keep the prefix in the model id.
        if let Some(slash_pos) = model.find('/') {
            let provider = &model[..slash_pos];
            let model_name = &model[slash_pos + 1..];
            let lists_full = self.keyhub.provider_lists_model(provider, model);
            let lists_bare = self.keyhub.provider_lists_model(provider, model_name);
            // 守卫(v3 精确版,谓词级通用):`厂商/单段模型` 形态且前缀渠道 0 注册密钥
            // = 死胡同,不拆分(裸名会让真实发布全名的渠道匹配不上);其余形态
            // (provider 前缀+聚合多段名、有密钥池的显式点名渠道)保持原拆分语义。
            let dead_end_vendor_prefix = !model_name.contains('/')
                && !self.keyhub.provider_has_registered_keys(provider);
            // A vendor prefix can also be a configured provider. The full pricing
            // variant belongs to the catalogue that actually publishes it, not
            // to a same-named provider with a populated but unrelated inventory.
            let full_published_elsewhere = !lists_full && !lists_bare
                && self.keyhub.providers_listing_model(model).iter().any(|p| p != provider);
            // An explicit NVIDIA spelling with an OpenRouter-origin ":free"
            // suffix can be mapped only when a competing literal publication
            // would otherwise steal it and NVIDIA independently proves the
            // exact, released, confirmed-free spelling. Leave every other
            // pricing variant and provider on the existing path.
            if let Some(normalized_raw) = normalized_raw
                && full_published_elsewhere && provider == "nvidia"
                && self.providers.contains_key(provider)
                && let Some(bare) = model_name.strip_suffix(":free")
                && !bare.is_empty() && !bare.contains(['/', ':'])
            {
                let cfg = self.config.load();
                let normalized = &model[..model.len() - ":free".len()];
                let enabled = cfg.providers.get(provider).is_some_and(|p| p.enabled);
                let groups = &cfg.adaptive_routing.routing_groups;
                let explicit_gates = self.provider_gates.read().get(provider).cloned();
                if enabled && crate::model_allowlist::permits_on(model, provider)
                    && explicit_gates.as_ref()
                        .is_some_and(|models| models.iter().any(|m| m == model))
                {
                    for published in [normalized, bare] {
                        let group_off = groups.values().any(|g| !g.enabled
                            && (g.contains_provider(provider) || g.matches_model(model) || g.matches_model(published)));
                        let released = explicit_gates.as_ref()
                            .is_some_and(|models| models.iter().any(|m| m == published));
                        let confirmed = cfg.routing.confirmed_free_models.get(provider)
                            .is_some_and(|models| models.iter().any(|m| m == published));
                        if !group_off && released && confirmed
                            && crate::model_allowlist::permits_on(published, provider)
                            && self.keyhub.free_providers_listing_model(published)
                                .iter().any(|p| p == provider)
                        {
                            *normalized_raw = Some(model.to_owned());
                            return Ok(ResolvedRoute {
                                provider_name: provider.to_string(),
                                model: published.to_string(),
                            });
                        }
                    }
                }
            }
            if self.providers.contains_key(provider) && !dead_end_vendor_prefix
                && !full_published_elsewhere {
                // Some providers (e.g. nvidia) list a model under the FULL
                // `provider/model` id in their discovered inventory, while
                // others (openrouter) list the bare id. Keep the full name
                // when that is the only form this provider knows, otherwise
                // candidate matching fails and the request dies with
                // NoAvailableKeys despite the model being available.
                let keep_full = lists_full && !lists_bare;
                return Ok(ResolvedRoute {
                    provider_name: provider.to_string(),
                    model: if keep_full {
                        model.to_string()
                    } else {
                        model_name.to_string()
                    },
                });
            }
            // 厂商前缀修复(免费原则,谓词级通用):前缀段是已配置渠道、但该渠道
            // **没有注册任何密钥**(典型:z-ai 渠道 0 key)——不能把请求拆给它这个
            // 死胡同:拆分后 route.model 变裸名,真正发布厂商全名的渠道
            // (如 nvidia 的 "z-ai/glm-5.3-flash")反而匹配不上,请求被迫跨模型兜底。
            // fall through 到 4a serving——按原始全名找真实发布渠道(目录证据判定,
            // 不针对任何具体模型),免费额度直接服务真模型。
            // 显式点名语义保留:渠道有注册密钥(哪怕 inventory 未拉取)仍接受拆分
            // 尝试——与「named provider attempted even without an inventory」一致。
            // 准入闸(gates/组闸/名单)一个都不绕过。
        }

        if crate::router::core::is_openrouter_aggregate_model(model)
            && self.providers.contains_key("openrouter")
        {
            return Ok(ResolvedRoute {
                provider_name: "openrouter".to_string(),
                model: model.to_string(),
            });
        }

        // OpenRouter's pricing suffixes are part of the upstream model ID. If
        // such a model is requested directly, prefer OpenRouter before generic
        // fallback providers that need bare model names.
        if crate::router::core::has_openrouter_suffix(model)
            && self.providers.contains_key("openrouter")
        {
            return Ok(ResolvedRoute {
                provider_name: "openrouter".to_string(),
                model: model.to_string(),
            });
        }

        // 4. A release that names a provider resolves to that provider.
        //
        // The binding is the operator's explicit instruction, so it outranks both "who
        // happens to advertise the model" and the blind fallback below. Without it a
        // model released *for one provider* resolved to the first configured fallback
        // provider instead, and the request failed as a key shortage of a pool that never
        // had the model — the operator was pointed at the wrong provider entirely (and a
        // provider whose keys are disabled drops out of `serving`, which made this the
        // common case rather than a corner one).
        if let Some(bound) = crate::model_allowlist::bound_provider_for(model)
            && self.providers.contains_key(&bound)
        {
            return Ok(ResolvedRoute {
                provider_name: bound,
                model: model.to_string(),
            });
        }

        // 4a. Discovery-aware fallback: prefer providers whose keys have
        // actually discovered this model in their inventory. This prevents
        // routing a model to a provider that cannot serve it (e.g. routing
        // `agnes-3.0-flash` to nvidia just because it is first in the
        // fallback list).
        // ⑰修订：serving 必须过渠道名单（默认允许；配置名单的渠道按名单过滤）——
        // 审查 P0-1：目录里有模型 ≠ 该渠道名单放行了它
        let serving: Vec<String> = self
            .keyhub
            .providers_serving_model(model)
            .into_iter()
            .filter(|name| {
                let cfg = self.config.load();
                let enabled = cfg.providers.get(name).map(|p| p.enabled).unwrap_or(false);
                // ⑱ 组闸：渠道命中停用渠道组 → 不参与 serving
                let group_off = cfg
                    .adaptive_routing
                    .routing_groups
                    .values()
                    .any(|g| !g.enabled && g.contains_provider(name));
                enabled && !group_off && {
                    let gates = self.provider_gates.read();
                    gates
                        .get(name)
                        .map(|list| list.iter().any(|m| m == model || m == "*"))
                        .unwrap_or(false)
                }
            })
            .collect();
        if !serving.is_empty() {
            // Preserve the configured fallback order among serving providers.
            let ordered: Vec<String> = self
                .config.load()
                .fallback
                .iter()
                .filter(|name| serving.contains(name) && self.providers.contains_key(*name))
                .cloned()
                .collect();
            if !ordered.is_empty() {
                // Pick the starting provider according to the configured strategy.
                // Always taking the top of the configured order meant no strategy had
                // any effect here: RoundRobin never rotated (one provider absorbed every
                // request while an equally capable sibling sat idle) and LeastRate never
                // looked at usage at all.
                // 生效策略：UI 覆盖优先（PUT /admin/routing/strategy），否则 config 缺省
                let base_strategy = self.config.load().routing.strategy.clone();
                let provider_name = match self.scoring.effective_strategy(&base_strategy) {
                    // 评分路由（⑬）：ScoringEngine 快照决定起点；规则见 src/scoring.rs。
                    // 快照无数据/未启用评分时自然退回配置顺序（rank_providers 语义）。
                    crate::config::RoutingStrategy::Scored => self
                        .scoring
                        .rank_providers(model, &ordered)
                        .into_iter()
                        .next()
                        .unwrap_or_else(|| ordered[0].clone()),
                    crate::config::RoutingStrategy::RoundRobin => {
                        let start = self
                            .round_robin_cursor
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        ordered[start % ordered.len()].clone()
                    }
                    crate::config::RoutingStrategy::LeastRate => ordered
                        .iter()
                        .min_by_key(|provider_name| {
                            // Compare each provider's best (least-used) free candidate so
                            // the provider with the most headroom is used first.
                            self.keyhub
                                .free_candidate_infos(provider_name.as_str(), model)
                                .into_iter()
                                .map(|candidate| candidate.usage_sort_key)
                                .min()
                                .unwrap_or((
                                    u32::MAX,
                                    u32::MAX,
                                    u32::MAX,
                                    u32::MAX,
                                    u32::MAX,
                                    u32::MAX,
                                ))
                        })
                        .cloned()
                        .unwrap_or_else(|| ordered[0].clone()),
                    _ => ordered[0].clone(),
                };
                return Ok(ResolvedRoute {
                    provider_name,
                    model: model.to_string(),
                });
            }
            // No configured fallback serves it, but some provider does: pick
            // the first serving provider that is registered.
            for provider_name in &serving {
                if self.providers.contains_key(provider_name) {
                    return Ok(ResolvedRoute {
                        provider_name: provider_name.clone(),
                        model: model.to_string(),
                    });
                }
            }
        }

        // 4b（审查 P0-1 后删除）：旧 blind fallback 不看目录也不看名单，
        // fail-closed 语义下等于绕闸直通——未放行模型的正确归宿是明确 404。
        // 但先查可达性：目录全空可能是因为渠道从未成功拉取过目录
        // （网络/鉴权故障）——此时 ProviderUnreachable 比 404 诚实。
        if let Some(desc) = self.keyhub.any_provider_lookup_failure() {
            tracing::warn!(
                request_model = %model,
                unreachable_provider = %desc,
                "No directory holds this model and a provider never completed lookup; reporting unreachable"
            );
            return Err(GatewayError::ProviderUnreachable(desc));
        }
        Err(GatewayError::ModelNotFound(model.to_string()))
    }

    /// Build the provider fallback chain for a resolved route.
    ///
    /// Only providers that are actually registered at runtime are included;
    /// disabled or removed providers (config `enabled: false`) are filtered
    /// out so requests never hop to dead providers and circuit breakers are
    /// not created for ghost entries.
    pub fn build_provider_chain(&self, primary: &str) -> Vec<String> {
        let mut chain = Vec::new();
        if self.providers.contains_key(primary) {
            chain.push(primary.to_string());
        }
        for fb in &self.config.load().fallback {
            if fb != primary && !chain.contains(fb) && self.providers.contains_key(fb) {
                chain.push(fb.clone());
            }
        }
        chain
    }

    /// Maximum number of additional providers appended purely because their
    /// refreshed inventory publishes the model. Bounds worst-case latency.
    const DYNAMIC_FALLBACK_LIMIT: usize = 4;

    /// Build the provider fallback chain for a resolved route, letting the
    /// **refreshed inventories** decide which providers can actually serve the
    /// model.
    ///
    /// This is what makes cross-provider failover real: a provider is only
    /// placed in the chain when it publishes an equivalent model, and providers
    /// beyond `config.fallback` are considered too — so a model that the primary
    /// cannot serve can still be answered by any provider that does publish it.
    /// No model name is hardcoded; the match is derived from the request and the
    /// provider's discovered inventory.
    ///
    /// Order: primary, then configured fallbacks in order, then remaining
    /// registered providers that publish an equivalent model (sorted).
    pub fn build_provider_chain_for_model(&self, primary: &str, model: &str) -> Vec<String> {
        let mut chain = Vec::new();

        // Authorisation is checked per provider, not just per model. A release
        // that names a provider must not be served by any other, and an
        // unreleased model must not be served at all. `permits_on` returns true
        // for an unbound entry and for every provider when no allowlist is
        // active, so this only ever narrows what the operator explicitly bound.
        let allowed_on = |provider: &str| crate::model_allowlist::permits_on(model, provider);
        // An explicitly bound release is attempted even when discovery has not
        // listed the model. Some providers keep models registered upstream that
        // never appear in their public catalog, so list-based discovery cannot
        // reach them; the operator naming the provider is the way to say "try it
        // here anyway".
        let bound_to = |provider: &str| crate::model_allowlist::is_bound_to(model, provider);
        let reachable_on = |provider: &str, keyhub: &crate::keyhub::KeyHub| {
            // ⑰修订：目录可达还必须过渠道名单；⑱组闸
            let gates_ok = {
                let cfg = self.config.load();
                let enabled = cfg.providers.get(provider).map(|p| p.enabled).unwrap_or(false);
                let group_off = cfg
                    .adaptive_routing
                    .routing_groups
                    .values()
                    .any(|g| !g.enabled && g.contains_provider(provider));
                enabled && !group_off && {
                    let gates = self.provider_gates.read();
                    gates
                        .get(provider)
                        .map(|list| list.iter().any(|m| m == model || m == "*"))
                        .unwrap_or(false)
                }
            };
            gates_ok
                && (keyhub.resolve_model_for_provider(provider, model).is_some()
                    || bound_to(provider))
        };

        if self.providers.contains_key(primary) && allowed_on(primary) {
            chain.push(primary.to_string());
        }

        for fallback in &self.config.load().fallback {
            if !chain.contains(fallback)
                && self.providers.contains_key(fallback)
                && allowed_on(fallback)
                && reachable_on(fallback, &self.keyhub)
            {
                chain.push(fallback.clone());
            }
        }

        let mut discovered: Vec<String> = self
            .providers
            .iter()
            .map(|provider| provider.key().clone())
            .filter(|name| {
                !chain.contains(name) && allowed_on(name) && reachable_on(name, &self.keyhub)
            })
            .collect();
        discovered.sort();
        chain.extend(discovered.into_iter().take(Self::DYNAMIC_FALLBACK_LIMIT));

        chain
    }

    /// Determine the model name to send to a fallback provider.
    pub fn model_for_provider(&self, _provider_name: &str, route: &ResolvedRoute) -> String {
        route.model.clone()
    }

    pub fn provider_order(&self, preferred: &str) -> Vec<String> {
        let mut providers = Vec::new();
        if !preferred.is_empty() && self.providers.contains_key(preferred) {
            providers.push(preferred.to_string());
        }
        for provider in &self.config.load().fallback {
            if self.providers.contains_key(provider) && !providers.contains(provider) {
                providers.push(provider.clone());
            }
        }
        let mut remaining: Vec<String> = self
            .providers
            .iter()
            .map(|provider| provider.key().clone())
            .filter(|provider| !providers.contains(provider))
            .collect();
        remaining.sort();
        providers.extend(remaining);
        providers
    }
}