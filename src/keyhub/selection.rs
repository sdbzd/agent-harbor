//! key 选择打分/排序/配额容量纯函数（2026-11-23 拆分）
/// - Key recovery after cooldown expiry


use crate::models::{KeyState, KeyStatus};

pub(super) fn key_usage_score(key: &KeyState, now_secs: u64, pending: u32) -> u32 {
    let now_min = now_secs / 60;
    let now_day = (now_secs as i64).saturating_add(key.daily_reset_offset_secs).max(0) as u64 / 86400;
    let rpm_pct = key
        .rpm_limit
        .map(|limit| {
            percent_used(
                current_minute_count(key.rpm_window_start, key.rpm_count, now_min),
                limit,
            )
        })
        .unwrap_or(0);
    let rpd_pct = key
        .rpd_limit
        .map(|limit| {
            percent_used(
                current_day_count(key.rpd_window_start, key.rpd_count, now_day),
                limit,
            )
        })
        .unwrap_or(0);
    let tpm_used = current_minute_count(
        key.rpm_window_start,
        key.tpm_prompt_count
            .saturating_add(key.tpm_completion_count).saturating_add(key.recovered_tpm_hold),
        now_min,
    );
    let tpd_used = current_day_count(
        key.rpd_window_start,
        key.tpd_prompt_count
            .saturating_add(key.tpd_completion_count).saturating_add(key.recovered_tpd_hold),
        now_day,
    );
    let tpm_pct = key
        .tpm_limit
        .map(|limit| percent_used(tpm_used.saturating_add(pending), limit))
        .unwrap_or(0);
    let tpd_pct = key
        .tpd_limit
        .map(|limit| percent_used(tpd_used.saturating_add(pending), limit))
        .unwrap_or(0);

    rpm_pct.max(rpd_pct).max(tpm_pct).max(tpd_pct)
}

pub(super) fn key_usage_sort_key(key: &KeyState, now_secs: u64, pending: u32) -> (u32, u32, u32, u32, u32, u32) {
    let now_min = now_secs / 60;
    let now_day = (now_secs as i64).saturating_add(key.daily_reset_offset_secs).max(0) as u64 / 86400;
    let minute_count = current_minute_count(key.rpm_window_start, key.rpm_count, now_min);
    let day_count = current_day_count(key.rpd_window_start, key.rpd_count, now_day);
    (
        key_usage_score(key, now_secs, pending),
        key_capacity_penalty(key),
        day_count,
        minute_count,
        key.fail_count,
        key.total_fail_count.min(u32::MAX as u64) as u32,
    )
}

pub(super) fn key_capacity_penalty(key: &KeyState) -> u32 {
    let request_capacity = key
        .rpd_limit
        .unwrap_or(0)
        .saturating_mul(100)
        .saturating_add(key.rpm_limit.unwrap_or(0));
    let token_capacity = key
        .tpd_limit
        .unwrap_or(0)
        .saturating_add(key.tpm_limit.unwrap_or(0));
    let capacity = request_capacity.max(token_capacity);
    u32::MAX.saturating_sub(capacity)
}

pub(super) fn key_quota_headroom(key: &KeyState, now_secs: u64, pending: u32) -> Option<u32> {
    if [key.rpm_limit, key.rpd_limit, key.tpm_limit, key.tpd_limit]
        .iter().all(Option::is_none)
    {
        return None;
    }
    Some(100u32.saturating_sub(key_usage_score(key, now_secs, pending).min(100)))
}

pub(super) fn key_request_capacity(key: &KeyState) -> u32 {
    key.rpd_limit
        .unwrap_or_else(|| key.rpm_limit.unwrap_or(0).saturating_mul(60))
}

pub(super) fn current_minute_count(window_start: u64, count: u32, now_min: u64) -> u32 {
    if window_start == now_min { count } else { 0 }
}

pub(super) fn current_day_count(window_start: u64, count: u32, now_day: u64) -> u32 {
    if window_start == now_day { count } else { 0 }
}

pub(super) fn percent_used(used: u32, limit: u32) -> u32 {
    if limit == 0 {
        return 100;
    }
    ((u64::from(used) * 100 / u64::from(limit)).min(u64::from(u32::MAX))) as u32
}

pub(super) fn is_request_selectable(key: &KeyState, now_secs: u64) -> bool {
    // R48（用户裁定 2026-11-16）：Probing 不再参与请求选择——旧语义让
    // 用户流量给限流 key 验活，形成「到期→Probing→被用户请求打→又 429→
    // 重新冷却」的重复探测循环。限流 key 的恢复只走 recover_expired 的
    // 到期直通路径；state.json 里遗留的 Probing 态视为不可选（recover_expired
    // 会把它迁回 Available）。
    key.status == KeyStatus::Available && !key.is_rate_limited(now_secs)
}

pub(super) fn key_usage_sort_key_for_selection(
    key: &KeyState,
    now_secs: u64,
    pending: u32,
) -> (u32, u32, u32, u32, u32, u32) {
    let mut sort_key = key_usage_sort_key(key, now_secs, pending);
    // ㉔ 忙碌感知:in-flight 计入首键(余量%同量级),并发多的 key 排后
    sort_key.0 = sort_key.0.saturating_add(
        key.in_flight.load(std::sync::atomic::Ordering::Relaxed).saturating_mul(10),
    );
    if key.status == KeyStatus::Probing {
        sort_key.0 = sort_key.0.saturating_add(1000);
    }
    sort_key
}

pub(super) fn tighten_observed_limit(limit: &mut Option<u32>, observed: u32) {
    if observed == 0 {
        return;
    }
    *limit = Some(limit.map_or(observed, |current| current.min(observed)));
}

pub(super) fn can_observed_limit_update(source: &Option<String>) -> bool {
    !matches!(source.as_deref(), Some("config" | "official_api"))
}

pub(super) fn set_request_limit(
    limit: &mut Option<u32>,
    source: &mut Option<String>,
    value: u32,
    new_source: &str,
) {
    if value == 0 {
        return;
    }
    if matches!(source.as_deref(), Some("config")) && new_source != "config" {
        return;
    }
    *limit = Some(value);
    *source = Some(new_source.to_string());
}


#[cfg(test)]
mod quota_headroom_tests {
    use super::*;

    #[test]
    fn distinguishes_unknown_from_unused_and_partially_used() {
        let mut key = KeyState::new("test".to_owned());
        assert_eq!(key_quota_headroom(&key, 60, 0), None);
        key.tpm_limit = Some(100);
        assert_eq!(key_quota_headroom(&key, 60, 80), Some(20));
        key.rpm_limit = Some(20);
        key.rpm_window_start = 1;
        assert_eq!(key_quota_headroom(&key, 60, 0), Some(100));
        key.rpm_count = 15;
        assert_eq!(key_quota_headroom(&key, 60, 0), Some(25));
    }
}
