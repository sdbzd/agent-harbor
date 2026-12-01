//! 全局降级状态机（借鉴 freellmapi degradation #904 的设计，按本项目现实裁剪）。
//!
//! 当「健康渠道比例」持续低于低位阈值达到观察窗，网关进入降级模式：
//! - /health、/admin/status、SSE 与 admin UI 顶部横幅如实报告（用户裁决权）
//! - chat 路径停止「放宽探测」（不再对限流冷却的 key 做宽容尝试）——
//!   降级期的语义是"只走已验证健康的路，不烧重试预算"，回退链本身保留
//! 健康比例回升越过高位阈值即恢复（滞回，避免抖动）。

use std::time::{Duration, Instant};

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DegradationConfig {
    /// 是否启用全局降级判定（false = 永不降级，只报告比例）
    pub enabled: bool,
    /// 健康渠道比例低于此值并持续 window_secs → 进入降级
    pub low_ratio: f64,
    /// 健康比例高于此值 → 立即恢复（滞回高位）
    pub high_ratio: f64,
    /// 低于低位阈值需持续多久才降级
    pub window_secs: u64,
    /// 健康度采样周期
    pub interval_secs: u64,
}

impl Default for DegradationConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            low_ratio: 0.4,
            high_ratio: 0.7,
            window_secs: 600,
            interval_secs: 60,
        }
    }
}

#[derive(Debug)]
struct Inner {
    /// 当前是否处于降级模式
    degraded: bool,
    /// 最近一次计算的健康比例（供 UI 展示）
    last_ratio: f64,
    /// 本次降级自何时起（None = 未降级）
    degraded_since: Option<Instant>,
    /// 比例低于低位阈值的起点（None = 未处于低位）
    low_since: Option<Instant>,
}

/// 全局降级状态机：`evaluate` 由周期任务喂入健康比例，内部完成滞回判定。
pub struct Degradation {
    config: DegradationConfig,
    inner: RwLock<Inner>,
}

impl Degradation {
    pub fn new(config: DegradationConfig) -> Self {
        Self {
            config,
            inner: RwLock::new(Inner {
                degraded: false,
                last_ratio: 1.0,
                degraded_since: None,
                low_since: None,
            }),
        }
    }

    /// 用健康比例推进状态机；返回 Some(true/false) 表示状态发生迁移（进入/退出降级）。
    pub fn evaluate(&self, healthy_ratio: f64) -> Option<bool> {
        if !self.config.enabled {
            let mut inner = self.inner.write();
            inner.last_ratio = healthy_ratio;
            return None;
        }
        let now = Instant::now();
        let window = Duration::from_secs(self.config.window_secs);
        let mut inner = self.inner.write();
        inner.last_ratio = healthy_ratio;

        if inner.degraded {
            if healthy_ratio >= self.config.high_ratio {
                inner.degraded = false;
                inner.degraded_since = None;
                inner.low_since = None;
                return Some(false);
            }
            // 仍在降级：保持
            return None;
        }

        // 未降级：低位持续满窗才进入
        if healthy_ratio < self.config.low_ratio {
            let since = *inner.low_since.get_or_insert(now);
            if now.duration_since(since) >= window {
                inner.degraded = true;
                inner.degraded_since = Some(now);
                return Some(true);
            }
        } else {
            // 高于低位阈值：清空低位计时（含滞回高位与中间带）
            inner.low_since = None;
        }
        None
    }

    pub fn is_degraded(&self) -> bool {
        self.inner.read().degraded
    }

    /// 供 /health、/admin/status 与 UI 横幅的快照。
    pub fn snapshot(&self) -> (bool, f64, Option<Duration>) {
        let inner = self.inner.read();
        (
            inner.degraded,
            inner.last_ratio,
            inner
                .degraded_since
                .map(|t| Instant::now().duration_since(t)),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn machine() -> Degradation {
        Degradation::new(DegradationConfig {
            enabled: true,
            low_ratio: 0.4,
            high_ratio: 0.7,
            window_secs: 0, // 测试用 0 秒窗：一次低位即触发
            interval_secs: 60,
        })
    }

    #[test]
    fn enters_degraded_after_window_and_recovers_at_high_ratio() {
        let d = machine();
        // 低位 + 满窗（window=0）→ 进入降级
        assert_eq!(d.evaluate(0.2), Some(true));
        assert!(d.is_degraded());
        // 中间带（0.4~0.7）不恢复（滞回高位才恢复）
        assert_eq!(d.evaluate(0.5), None);
        assert!(d.is_degraded());
        // 越过高位 → 恢复
        assert_eq!(d.evaluate(0.8), Some(false));
        assert!(!d.is_degraded());
    }

    #[test]
    fn healthy_ratio_resets_the_low_timer() {
        let d = Degradation::new(DegradationConfig {
            enabled: true,
            low_ratio: 0.4,
            high_ratio: 0.7,
            window_secs: 600, // 长窗：未满窗不得进入
            interval_secs: 60,
        });
        assert_eq!(d.evaluate(0.2), None);
        assert!(!d.is_degraded(), "低位但未满窗，不得降级");
        // 回升清零计时
        assert_eq!(d.evaluate(0.9), None);
        assert_eq!(d.evaluate(0.2), None);
        assert!(!d.is_degraded(), "计时被回升清零，重新起算");
    }

    #[test]
    fn disabled_config_never_degrades() {
        let d = Degradation::new(DegradationConfig {
            enabled: false,
            ..Default::default()
        });
        assert_eq!(d.evaluate(0.0), None);
        assert!(!d.is_degraded());
    }
}
