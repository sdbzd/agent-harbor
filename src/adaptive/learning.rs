//! Bounded, process-local Auto learning. The persisted seven-day aggregate is
//! a separate long-term reference; recent samples are blended, never added to it.
use super::profile::{TaskKind, TaskProfile};
use crate::error::GatewayError;
use crate::error_classifier::{classify_error, ErrorKind};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::time::{Duration, Instant};

const HALF_LIFE_SECS: f64 = 1800.0;
const MAX_MODELS: usize = 2048;
const MAX_EFFECTIVE: f64 = 32.0;
const MIN_PERF_SAMPLES: f64 = 3.0;
// The Preview guard needs short, per-cohort evidence rather than the
// legacy blend's 30-minute history. No persistent writes or test calls.
const PREVIEW_MAX_AGE: Duration = Duration::from_secs(60);
const PREVIEW_HALF_LIFE_SECS: f64 = 20.0;
const PREVIEW_MAX_SAMPLES: f64 = 8.0;
const PREVIEW_MIN_SAMPLES: f64 = 3.0;

fn decay(from: Instant, now: Instant) -> f64 {
    (-now.saturating_duration_since(from).as_secs_f64() / HALF_LIFE_SECS).exp2()
}

#[derive(Debug, Clone, Copy, Default)]
struct Evidence {
    ok: f64,
    failed: f64,
}
impl Evidence {
    fn count(self) -> f64 { self.ok + self.failed }
    fn scale(&mut self, weight: f64) { self.ok *= weight; self.failed *= weight; }
    fn observe(&mut self, ok: bool) {
        if ok { self.ok += 1.0; } else { self.failed += 1.0; }
        if self.count() > MAX_EFFECTIVE { self.scale(MAX_EFFECTIVE / self.count()); }
    }
    fn posterior(self, prior: f64) -> f64 {
        (self.ok + 4.0 * prior) / (self.count() + 4.0)
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct Performance {
    samples: f64,
    elapsed_ms: f64,
    first_samples: f64,
    first_ms: f64,
    token_samples: f64,
    token_elapsed_ms: f64,
    tokens: f64,
}
impl Performance {
    fn scale(&mut self, w: f64) {
        self.samples *= w; self.elapsed_ms *= w;
        self.first_samples *= w; self.first_ms *= w;
        self.token_samples *= w; self.token_elapsed_ms *= w; self.tokens *= w;
    }
    fn observe(&mut self, elapsed: Duration, first: Option<Duration>, tokens: Option<u32>) {
        let ms = elapsed.as_secs_f64() * 1000.0;
        if ms <= 0.0 || !ms.is_finite() { return; }
        self.samples += 1.0; self.elapsed_ms += ms;
        if let Some(first) = first {
            self.first_samples += 1.0; self.first_ms += first.min(elapsed).as_secs_f64()*1000.0;
        }
        if let Some(tokens) = tokens.filter(|n| *n > 0) {
            self.token_samples += 1.0; self.token_elapsed_ms += ms; self.tokens += f64::from(tokens);
        }
        if self.samples > MAX_EFFECTIVE { self.scale(MAX_EFFECTIVE/self.samples); }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct PreviewGoodput {
    last_sample: Option<Instant>,
    samples: f64,
    completed_tokens: f64,
    elapsed_secs: f64,
}

impl PreviewGoodput {
    fn weight(self, now: Instant) -> f64 {
        let Some(last) = self.last_sample else { return 0.0; };
        let age = now.saturating_duration_since(last);
        if age >= PREVIEW_MAX_AGE { return 0.0; }
        (-age.as_secs_f64() / PREVIEW_HALF_LIFE_SECS).exp2()
    }

    fn observe(&mut self, now: Instant, elapsed: Duration, tokens: u32) {
        if tokens == 0 || elapsed.is_zero() { return; }
        let weight = self.weight(now);
        let samples = self.samples * weight + 1.0;
        let bound = (PREVIEW_MAX_SAMPLES / samples).min(1.0);
        self.samples = samples * bound;
        self.completed_tokens = (self.completed_tokens * weight + f64::from(tokens)) * bound;
        self.elapsed_secs = (self.elapsed_secs * weight + elapsed.as_secs_f64()) * bound;
        self.last_sample = Some(now);
    }

    fn estimate(self, now: Instant) -> Option<f64> {
        if self.samples * self.weight(now) < PREVIEW_MIN_SAMPLES || self.elapsed_secs <= 0.0 {
            return None;
        }
        let tps = self.completed_tokens / self.elapsed_secs;
        (tps.is_finite() && tps > 0.0).then_some(tps)
    }
}

#[derive(Debug)]
struct ModelState {
    updated: Instant,
    execution: Evidence,
    quality: Evidence,
    tasks: [Evidence; 7],
    performance: [Performance; 8],
    // Streaming only: prompt-size bucket × tool-context class.
    preview: [PreviewGoodput; 8],
}
impl ModelState {
    fn new(now: Instant) -> Self {
        Self { updated: now, execution: Evidence::default(), quality: Evidence::default(),
            tasks: [Evidence::default();7], performance: [Performance::default();8],
            preview: [PreviewGoodput::default(); 8] }
    }
    fn age(&mut self, now: Instant) {
        let weight = decay(self.updated, now);
        self.execution.scale(weight); self.quality.scale(weight);
        for task in &mut self.tasks { task.scale(weight); }
        for perf in &mut self.performance { perf.scale(weight); }
        self.updated = self.updated.max(now);
    }
}

fn task_bucket(profile: &TaskProfile) -> usize {
    // One primary task; never sum correlated labels from the same request.
    for (task, index) in [(TaskKind::Vision,1),(TaskKind::Tools,2),(TaskKind::Coding,3),
        (TaskKind::Document,4),(TaskKind::LongContext,5),(TaskKind::Reasoning,6)] {
        if profile.task_kinds.contains(&task) { return index; }
    }
    0
}
fn performance_bucket(profile: &TaskProfile) -> usize {
    let size = match profile.estimated_prompt_tokens { 0..=1024 => 0, 1025..=8192 => 1, 8193..=32768 => 2, _ => 3 };
    size + if profile.streaming { 4 } else { 0 }
}

fn preview_bucket(profile: &TaskProfile) -> usize {
    performance_bucket(profile) % 4 + if profile.needs_tools { 4 } else { 0 }
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct RuntimeEstimate {
    execution: Evidence,
    quality: Evidence,
    task: Evidence,
    performance: Performance,
    preview_goodput: Option<f64>,
    streaming: bool,
}
impl RuntimeEstimate {
    pub(crate) fn recent_samples(self) -> f64 { self.execution.count() }
    pub(crate) fn task_samples(self) -> f64 { self.task.count() }
    pub(crate) fn performance_samples(self) -> f64 { self.performance.samples }
    pub(crate) fn preview_goodput(self) -> Option<f64> { self.preview_goodput }
    pub(crate) fn blended_reliability(self, baseline: f64) -> f64 {
        let n = self.execution.count();
        // Convex combination, not additive pseudo-counts (history may overlap).
        let influence = (n / (n + 4.0)).min(0.8);
        if n <= f64::EPSILON { baseline } else {
            (1.0-influence)*baseline + influence*(self.execution.ok/n)
        }
    }
    pub(crate) fn task_fit_points(self) -> i32 {
        let n = self.task.count();
        if n < 3.0 { return 0; }
        let baseline = self.quality.posterior(0.5);
        let task = self.task.posterior(baseline);
        ((task-baseline)*16.0).round().clamp(-6.0,6.0) as i32
    }
    pub(crate) fn completion_ms(self) -> Option<u64> {
        let p = self.performance;
        (p.samples >= MIN_PERF_SAMPLES).then(|| (p.elapsed_ms/p.samples).round() as u64)
    }
    pub(crate) fn first_usable_ms(self) -> Option<u64> {
        let p = self.performance;
        (p.first_samples >= MIN_PERF_SAMPLES).then(|| (p.first_ms/p.first_samples).round() as u64)
    }
    /// First-answer latency is an upper-bound proxy for first-event latency.
    /// Extend only with adequate evidence; never shorten the cold-start default
    /// based on successful samples alone (timeouts are censored observations).
    pub(crate) fn stream_open_timeout(self, default:Duration)->Duration {
        if self.performance.first_samples < 8.0 { return default; }
        let Some(ms)=self.first_usable_ms() else { return default; };
        default.max(Duration::from_millis(ms.saturating_mul(2).saturating_add(5000)))
            .min(default.max(Duration::from_secs(60)))
    }
    pub(crate) fn effective_tps(self) -> Option<f64> {
        let p = self.performance;
        (p.token_samples >= MIN_PERF_SAMPLES && p.token_elapsed_ms > 0.0)
            .then(|| p.tokens*1000.0/p.token_elapsed_ms)
    }
    pub(crate) fn performance_points(self) -> i32 {
        // Bounded tie-break signal; latency does not bypass hard capabilities.
        // Streaming responsiveness uses first usable output if available,
        // otherwise completion time. Absolute thresholds are initial defaults.
        // Missing first-answer evidence is not a slow first answer. Never
        // substitute total completion time for streaming responsiveness.
        let ms = if self.streaming { self.first_usable_ms() }
            else { self.completion_ms() };
        let raw = match ms { Some(0..=3000) => 4.0, Some(3001..=15000) => 2.0,
            Some(15001..=60000) => 0.0, Some(_) => -4.0, None => return 0 };
        let samples = if self.streaming { self.performance.first_samples } else { self.performance.samples };
        (raw * (samples / 8.0).min(1.0)).round() as i32
    }
}

#[derive(Default)]
pub(crate) struct RuntimeLearning {
    models: RwLock<HashMap<(String,String), ModelState>>,
}
impl RuntimeLearning {
    fn update(&self, provider: &str, model: &str, now: Instant, f: impl FnOnce(&mut ModelState)) {
        let mut models = self.models.write();
        let id = (provider.to_string(),model.to_string());
        if !models.contains_key(&id) && models.len() >= MAX_MODELS {
            if let Some(old) = models.iter().min_by_key(|(_,m)| m.updated).map(|(k,_)| k.clone()) {
                models.remove(&old);
            }
        }
        let state = models.entry(id).or_insert_with(|| ModelState::new(now));
        state.age(now);
        f(state);
    }
    pub(crate) fn observe_success(&self, provider: &str, model: &str, profile: &TaskProfile,
        elapsed: Duration, first_usable: Option<Duration>, tokens: Option<u32>, preview_tokens: Option<u32>) {
        let now = Instant::now();
        self.update(provider, model, now, |s| {
            s.execution.observe(true); s.quality.observe(true);
            s.tasks[task_bucket(profile)].observe(true);
            s.performance[performance_bucket(profile)].observe(elapsed, first_usable, tokens);
            if profile.streaming && let Some(tokens) = preview_tokens {
                s.preview[preview_bucket(profile)].observe(now, elapsed, tokens);
            }
        });
    }
    pub(crate) fn observe_quality_failure(&self, provider: &str, model: &str, profile: &TaskProfile) {
        self.update(provider, model, Instant::now(), |s| {
            s.execution.observe(false); s.quality.observe(false);
            s.tasks[task_bucket(profile)].observe(false);
            if profile.streaming { s.preview[preview_bucket(profile)] = PreviewGoodput::default(); }
        });
    }
    pub(crate) fn observe_error(&self, provider: &str, model: &str, profile: &TaskProfile, error: &GatewayError) {
        if error.is_client_disconnect() { return; }
        let kind = classify_error(error.http_status(), &reqwest::header::HeaderMap::new(), &error.to_string());
        // Key capacity/auth and incompatible requests are not model execution evidence.
        if matches!(kind, ErrorKind::ServerError | ErrorKind::Timeout | ErrorKind::ConnectionError) {
            self.update(provider, model, Instant::now(), |s| {
                s.execution.observe(false);
                // A survivor-only speed estimate must not boost a route that
                // just failed. Failures have no independent priority weight.
                if profile.streaming { s.preview[preview_bucket(profile)] = PreviewGoodput::default(); }
            });
        }
    }
    pub(crate) fn estimate(&self, provider: &str, model: &str, profile: &TaskProfile) -> RuntimeEstimate {
        self.estimate_at(provider, model, profile, Instant::now())
    }
    fn estimate_at(&self, provider: &str, model: &str, profile: &TaskProfile, now: Instant) -> RuntimeEstimate {
        let models = self.models.read();
        let Some(state) = models.get(&(provider.to_string(),model.to_string())) else { return RuntimeEstimate::default(); };
        let w = decay(state.updated, now);
        let mut e = RuntimeEstimate { execution: state.execution, quality: state.quality,
            task: state.tasks[task_bucket(profile)], performance: state.performance[performance_bucket(profile)],
            preview_goodput: if profile.streaming { state.preview[preview_bucket(profile)].estimate(now) }
                else { None }, streaming: profile.streaming };
        e.execution.scale(w); e.quality.scale(w); e.task.scale(w); e.performance.scale(w);
        e
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn profile(stream: bool, task: &str) -> TaskProfile {
        let r = serde_json::from_value(serde_json::json!({"model":"auto","stream":stream,
            "messages":[{"role":"user","content":"hello"}]})).unwrap();
        super::super::profile::build_task_profile(None,&r,Some(task))
    }
    #[test]
    fn recent_evidence_decays_without_double_counting_history() {
        let l = RuntimeLearning::default(); let now = Instant::now(); let p = profile(false,"coding");
        l.update("p","m",now,|s| for _ in 0..16 { s.execution.observe(false); });
        let fresh = l.estimate_at("p","m",&p,now);
        assert!(fresh.blended_reliability(0.9) < 0.3);
        let old = l.estimate_at("p","m",&p,now+Duration::from_secs(1800*10));
        assert!(old.blended_reliability(0.9) > 0.89);
        assert_eq!(l.estimate_at("q","m",&p,now).blended_reliability(0.9),0.9);
    }
    #[test]
    fn preview_goodput_is_recent_and_scoped_to_successful_compatible_streams() {
        let learning = RuntimeLearning::default();
        let mut p = profile(true, "coding");
        let now = Instant::now();
        for _ in 0..5 {
            learning.observe_success("p", "m", &p, Duration::from_secs(2), None, Some(120), Some(120));
        }
        let goodput = learning.estimate("p", "m", &p).preview_goodput().unwrap();
        assert!((goodput - 60.0).abs() < 0.1);
        p.needs_tools = true;
        assert_eq!(learning.estimate("p", "m", &p).preview_goodput(), None);
        for _ in 0..5 {
            learning.observe_success("p", "m", &p, Duration::from_secs(2), None, Some(120), None);
        }
        assert_eq!(learning.estimate("p", "m", &p).preview_goodput(), None, "estimated tokens are not speed evidence");
        p.needs_tools = false;
        assert_eq!(learning.estimate_at("p", "m", &p, now + Duration::from_secs(61)).preview_goodput(), None);
        learning.observe_quality_failure("p", "m", &p);
        assert_eq!(learning.estimate("p", "m", &p).preview_goodput(), None);
        for _ in 0..5 {
            learning.observe_success("p", "m", &p, Duration::from_secs(2), None, Some(120), Some(120));
        }
        learning.observe_error("p", "m", &p, &GatewayError::Timeout("fixture".into()));
        assert_eq!(learning.estimate("p", "m", &p).preview_goodput(), None);
    }

    #[test]
    fn performance_is_bucketed_and_unknown_until_supported() {
        let l = RuntimeLearning::default(); let p = profile(true,"coding"); let q = profile(false,"coding");
        let now = Instant::now();
        l.update("p","m",now,|s| for _ in 0..4 { s.performance[performance_bucket(&p)].observe(
            Duration::from_secs(20),Some(Duration::from_secs(2)),Some(100)); });
        let e=l.estimate_at("p","m",&p,now);
        assert_eq!(e.completion_ms(),Some(20000)); assert_eq!(e.first_usable_ms(),Some(2000));
        assert_eq!(e.effective_tps(),Some(5.0)); assert_eq!(l.estimate_at("p","m",&q,now).completion_ms(),None);
        assert_eq!(l.estimate_at("p","m",&p,now+Duration::from_secs(1800)).completion_ms(),None);
    }
    #[test]
    fn open_timeout_requires_evidence_and_is_bounded() {
        let l=RuntimeLearning::default(); let p=profile(true,"coding");let now=Instant::now();
        let base=Duration::from_secs(30);
        assert_eq!(l.estimate_at("p","m",&p,now).stream_open_timeout(base),base);
        l.update("p","m",now,|s|for _ in 0..9 {
            s.performance[performance_bucket(&p)].observe(Duration::from_secs(80),Some(Duration::from_secs(35)),Some(100));
        });
        assert_eq!(l.estimate_at("p","m",&p,now).stream_open_timeout(base),Duration::from_secs(60));
    }
    #[test]
    fn absent_first_answer_is_neutral_even_for_fast_completion() {
        let l = RuntimeLearning::default(); let p = profile(true,"coding"); let now = Instant::now();
        l.update("p","m",now,|s| for _ in 0..8 {
            s.performance[performance_bucket(&p)].observe(Duration::from_secs(1),None,Some(100));
        });
        let e = l.estimate_at("p","m",&p,now);
        assert_eq!(e.first_usable_ms(),None);
        assert_eq!(e.performance_points(),0);
    }
    #[test]
    fn quota_failures_do_not_teach_model_or_task_quality() {
        let l=RuntimeLearning::default(); let p=profile(false,"coding");
        l.observe_error("p","m",&p,&GatewayError::http_error(429,"rate limited",None));
        assert_eq!(l.estimate("p","m",&p).recent_samples(),0.0);
        assert_eq!(l.estimate("p","m",&p).task_samples(),0.0);
        l.observe_quality_failure("p","m",&p);
        assert!(l.estimate("p","m",&p).task_samples()>0.9);
    }
    #[test]
    fn task_fit_uses_primary_task_not_correlated_labels() {
        let l=RuntimeLearning::default(); let p=profile(false,"coding"); let q=profile(false,"reasoning");
        let now=Instant::now();
        l.update("p","m",now,|s| {
            for _ in 0..12 { s.quality.observe(true); s.tasks[task_bucket(&p)].observe(true); }
            for _ in 0..12 { s.quality.observe(false); s.tasks[task_bucket(&q)].observe(false); }
        });
        assert!(l.estimate_at("p","m",&p,now).task_fit_points()>0);
        assert!(l.estimate_at("p","m",&q,now).task_fit_points()<0);
    }
}
