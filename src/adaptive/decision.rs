//! Request-local Auto decision plan. No I/O, no global mutations.
//! Only reorders/suppresses candidates already admitted by the existing policy.
use super::AdaptiveSelection;
use crate::error::GatewayError;
use crate::error_classifier::{classify_error, ErrorKind};
use std::collections::{HashSet, VecDeque};

pub(super) struct CandidatePlan {
    remaining: VecDeque<AdaptiveSelection>,
    blocked: HashSet<(String, String)>,
    blocked_credentials: HashSet<(String, String)>,
    visited: usize,
    deferred: Option<(tokio::time::Instant, AdaptiveSelection)>,
    waited: bool,
}

impl CandidatePlan {
    pub(super) fn new(candidates: Vec<AdaptiveSelection>) -> Self {
        Self { remaining: candidates.into(), blocked: HashSet::new(), blocked_credentials: HashSet::new(), visited: 0, deferred: None, waited: false }
    }

    pub(super) fn next(&mut self) -> Option<(usize, AdaptiveSelection)> {
        while let Some(candidate) = self.remaining.pop_front() {
            let index = self.visited;
            self.visited += 1;
            if !self.blocked.contains(&(candidate.provider.clone(), candidate.model.clone()))
                && !self.blocked_credentials.contains(&credential_id(&candidate)) {
                return Some((index, candidate));
            }
        }
        None
    }

    // At most one re-admission of an undispatched candidate per request.
    // Ready alternatives always win; do not extend the common deadline.
    pub(super) fn defer(&mut self, candidate: &AdaptiveSelection, recovery_secs: u64) {
        if self.waited || !(1..=2).contains(&recovery_secs) { return; }
        let at = tokio::time::Instant::now() + std::time::Duration::from_secs(recovery_secs);
        if self.deferred.as_ref().is_none_or(|(old, _)| at < *old) {
            self.deferred = Some((at, candidate.clone()));
        }
    }
    pub(super) async fn next_ready(&mut self, budget: &crate::router::core::AttemptBudget)
        -> Option<(usize, AdaptiveSelection)> {
        if let Some(next) = self.next() { return Some(next); }
        let (at, candidate) = self.deferred.take()?;
        if self.waited || !budget.available()
            || self.blocked.contains(&(candidate.provider.clone(), candidate.model.clone()))
            || self.blocked_credentials.contains(&credential_id(&candidate))
            || at + std::time::Duration::from_secs(3) >= budget.deadline() {
            return None;
        }
        self.waited = true;
        tracing::debug!(stage = "adaptive_bounded_wait", provider = %candidate.provider,
            model = %candidate.model, "Recheck previously admitted candidate after local cooldown");
        tokio::time::sleep_until(at).await;
        if !budget.available() { return None; }
        let index = self.visited;
        self.visited += 1;
        Some((index, candidate))
    }

    #[cfg(test)]
    pub(super) fn remaining_count(&self) -> usize { self.remaining.len() }

    pub(super) fn block_deployment(&mut self, candidate: &AdaptiveSelection) {
        self.blocked.insert((candidate.provider.clone(), candidate.model.clone()));
    }

    pub(super) fn on_failure(&mut self, candidate: &AdaptiveSelection, error: &GatewayError) {
        let kind = classify_error(error.http_status(), &reqwest::header::HeaderMap::new(), &error.to_string());
        match kind {
            ErrorKind::ServerError | ErrorKind::UpstreamSharedRateLimit => self.block_deployment(candidate),
            // Timeout/connection failures are key-attributed in the current
            // classifier. Defer siblings without excluding healthy credentials.
            ErrorKind::Timeout | ErrorKind::ConnectionError => self.on_quality_rejection(candidate),
            // A different credential may solve an independent credential failure.
            // Promote at most one already admitted sibling, never add an attempt.
            ErrorKind::AuthenticationFailed | ErrorKind::RateLimitTransient | ErrorKind::QuotaExhausted => {
                // Authentication is a credential-wide fact. A generic quota
                // error can be model-scoped, so do not infer shared capacity.
                if kind == ErrorKind::AuthenticationFailed {
                    self.blocked_credentials.insert(credential_id(candidate));
                }
                if let Some(index) = self.remaining.iter().position(|c|
                    same_deployment(c, candidate) && c.api_key != candidate.api_key) {
                    if let Some(next) = self.remaining.remove(index) {
                        self.remaining.push_front(next);
                    }
                }
            }
            _ => {}
        }
    }

    pub(super) fn on_quality_rejection(&mut self, candidate: &AdaptiveSelection) {
        // Do not permanently disable a model based on one output. Prefer a
        // different deployment first, retaining siblings as bounded fallbacks.
        // Stable partition: other deployments first, same deployment last.
        let (other, siblings): (VecDeque<_>, VecDeque<_>) =
            self.remaining.drain(..).partition(|c| !same_deployment(c, candidate));
        self.remaining = other;
        self.remaining.extend(siblings);
    }
}

fn credential_id(candidate: &AdaptiveSelection) -> (String, String) {
    (candidate.provider.clone(), crate::keyhub::key_fingerprint(&candidate.api_key))
}

fn same_deployment(a: &AdaptiveSelection, b: &AdaptiveSelection) -> bool {
    a.provider == b.provider && a.model == b.model
}

#[cfg(test)]
mod tests {
    use super::*;

    fn c(provider: &str, model: &str, key: &str) -> AdaptiveSelection {
        AdaptiveSelection { allow_paid: false, provider: provider.into(), model: model.into(),
            api_key: key.into(), score: 0, task_kinds: Vec::new() }
    }
    fn fixture() -> CandidatePlan {
        CandidatePlan::new(vec![c("p","m","a"),c("q","m","b"),c("p","m","c"),c("p","n","a")])
    }

    #[test]
    fn key_failure_prefers_an_admitted_sibling() {
        let mut p = fixture();
        let (_, first) = p.next().unwrap();
        p.on_failure(&first, &GatewayError::AuthFailed);
        assert_eq!(p.next().unwrap().1.api_key, "c");
        assert_eq!(p.next().unwrap().1.provider, "q");
    }

    #[test]
    fn transport_failure_defers_but_retains_healthy_siblings() {
        let mut p = fixture();
        let (_, first) = p.next().unwrap();
        p.on_failure(&first, &GatewayError::Timeout("upstream timeout".into()));
        assert_eq!(p.next().unwrap().1.provider, "q");
        assert_eq!(p.next().unwrap().1.model, "n");
        assert_eq!(p.next().unwrap().1.api_key, "c");
        assert!(p.next().is_none());
    }

    #[test]
    fn auth_failure_excludes_same_credential_across_models() {
        let mut p = fixture();
        let (_, first) = p.next().unwrap();
        p.on_failure(&first, &GatewayError::AuthFailed);
        assert_eq!(p.next().unwrap().1.api_key, "c");
        assert_eq!(p.next().unwrap().1.provider, "q");
        assert!(p.next().is_none());
    }

    #[test]
    fn shared_pool_failure_does_not_exclude_unrelated_models() {
        let mut p = fixture();
        let (_, first) = p.next().unwrap();
        let error = GatewayError::http_error(429,
            r#"{"error":{"metadata":{"limit_source":"upstream_provider_shared_pool"}}}"#, None);
        p.on_failure(&first, &error);
        assert_eq!(p.next().unwrap().1.provider, "q");
        assert_eq!(p.next().unwrap().1.model, "n");
        assert!(p.next().is_none());
    }

    #[test]
    fn output_failure_retains_siblings_but_prefers_other_deployments() {
        let mut p = fixture();
        let (_, first) = p.next().unwrap();
        p.on_quality_rejection(&first);
        assert_eq!(p.next().unwrap().1.provider, "q");
        assert_eq!(p.next().unwrap().1.model, "n");
        assert_eq!(p.next().unwrap().1.api_key, "c");
        assert!(p.next().is_none());
    }
    #[tokio::test]
    async fn ready_alternative_precedes_deferred_candidate_and_deadline_wins() {
        let mut p = fixture();
        let (_, first) = p.next().unwrap();
        p.defer(&first, 1);
        let mut budget = crate::router::core::AttemptBudget::new(10,None);
        assert_eq!(p.next_ready(&budget).await.unwrap().1.provider,"q");
        while p.next().is_some() {}
        budget.restrict_deadline(tokio::time::Instant::now());
        assert!(p.next_ready(&budget).await.is_none());
    }

    #[tokio::test]
    async fn deferred_candidate_is_rechecked_only_once() {
        let first = c("p","m","a");
        let mut p = CandidatePlan::new(vec![]);
        p.defer(&first, 1);
        // Avoid a wall-clock sleep in the unit test.
        p.deferred.as_mut().unwrap().0 = tokio::time::Instant::now();
        let budget = crate::router::core::AttemptBudget::new(10,None);
        assert_eq!(p.next_ready(&budget).await.unwrap().1.api_key,"a");
        p.defer(&first,1);
        assert!(p.next_ready(&budget).await.is_none());
    }

}
