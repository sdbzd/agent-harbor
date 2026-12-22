//! Common terminal success path for both Auto protocols.
use super::*;
#[allow(clippy::too_many_arguments)]
pub(super) fn record_success(state: &AppState, scope: &AdaptiveScope, profile: &profile::TaskProfile,
    selection: &AdaptiveSelection, request_id: &str, dispatch_id: i64, status: u16,
    elapsed: std::time::Duration, first_usable: Option<std::time::Duration>,
    usage: (Option<u32>, Option<u32>), reported: impl Into<crate::metadata::usage::TokenSources>) {
    let reported = reported.into();
    let ms = elapsed.as_millis().min(i64::MAX as u128) as i64;
    state.keyhub.report_reserved_success(&selection.provider, &selection.api_key, usage.0, usage.1);
    if let Some(meta) = &state.model_meta {
        meta.learn_from_request_with_token_source(&selection.provider, &selection.model, true,
            usage.0.map(i64::from), usage.1.map(i64::from), reported, ms);
        for task in &selection.task_kinds {
            let _ = meta.record_task_usage(&selection.provider, &selection.model, scope_agent(scope),
                &task_kind_name(task), true, ms, usage.0.map(i64::from), usage.1.map(i64::from));
        }
    }
    record_profile_observations(state, &selection.provider, &selection.model, profile, "success");
    record_request_attempt(&state.model_meta, request_id, dispatch_id, &selection.provider,
        &selection.model, &selection.api_key, true, "success", Some(status), None, None, dispatch_id > 1);
    state.scoring.adaptive_learning.observe_success(&selection.provider, &selection.model, profile,
        elapsed, first_usable, usage.1,
        if reported.completion_reported && profile.streaming && super::selection::realtime_throughput_guard_enabled() {
            usage.1
        } else {
            None
        });
}
