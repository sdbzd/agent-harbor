//! ⑪ 限速语法人性化（litellm/gpt-load 风格）：
//! KeyConfig::Detailed 的限速字段既接受数字（旧形态，100% 兼容），
//! 也接受 `"10/day"`、`"50k/min"` 这类字符串。
//!
//! 语法：`<数字>[kKmM]/<单位>`，单位必须与字段语义一致——
//!   rpm_limit/tpm_limit → `/min`；rpd_limit/tpd_limit → `/day`。
//! 单位不符 = 配置错误，serde 直接拒绝加载（错误信息带字段语义），
//! 不猜不纠正——统一闸原则：错误如实上浮，由操作者裁决。
//!
//! k/K=×1000，m/M=×1_000_000（大小写不敏感）；纯数字按旧语义原样接受。

use serde::Deserialize;

/// 解析单个限速规格：数字原样；字符串按 `<n>[kKmM]/<unit>` 解析。
/// `unit_kind` 是字段语义（"min" 或 "day"），仅用于错误信息与校验。
pub fn parse_limit_spec(
    v: &serde_json::Value,
    unit_kind: &'static str,
) -> Result<Option<u32>, String> {
    match v {
        // 旧形态：纯数字，原样
        serde_json::Value::Number(n) => n
            .as_u64()
            .and_then(|x| u32::try_from(x).ok())
            .map(Some)
            .ok_or_else(|| format!("limit out of range: {v}")),
        serde_json::Value::Null => Ok(None),
        // 新形态：人性化字符串
        serde_json::Value::String(s) => {
            let s = s.trim();
            let (num_part, unit) = s
                .split_once('/')
                .ok_or_else(|| format!("invalid limit {s:?}: expected `<n>[k|m]/{unit_kind}`"))?;
            let unit = unit.trim().to_ascii_lowercase();
            let expected = match unit_kind {
                "min" => "min",
                "day" => "day",
                _ => unreachable!("limit unit kind must be min or day"),
            };
            if unit != expected {
                return Err(format!(
                    "unit mismatch in {s:?}: this field counts per {unit_kind}, got per {unit}"
                ));
            }
            // 数值部分：可带 k/m 后缀
            let num_str = num_part.trim();
            let (digits, mult) = match num_str.chars().last() {
                Some('k' | 'K') => (&num_str[..num_str.len() - 1], 1_000u64),
                Some('m' | 'M') => (&num_str[..num_str.len() - 1], 1_000_000u64),
                Some(_) => (num_str, 1),
                None => return Err(format!("invalid limit {s:?}: empty number")),
            };
            let base: f64 = digits
                .trim()
                .parse()
                .map_err(|_| format!("invalid number in {s:?}"))?;
            if base < 0.0 {
                return Err(format!("limit must be non-negative: {s:?}"));
            }
            let value = (base * mult as f64) as u64;
            u32::try_from(value)
                .map(Some)
                .map_err(|_| format!("limit out of range: {s:?}"))
        }
        other => Err(format!(
            "invalid limit {other}: expected number or \"<n>[k|m]/{unit_kind}\""
        )),
    }
}

/// serde 桥：给 rpm/tpm（每分钟）字段用的反序列化器
pub fn deserialize_per_min<'de, D>(deserializer: D) -> Result<Option<u32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = serde_json::Value::deserialize(deserializer)?;
    parse_limit_spec(&v, "min").map_err(serde::de::Error::custom)
}

/// serde 桥：给 rpd/tpd（每天）字段用的反序列化器
pub fn deserialize_per_day<'de, D>(deserializer: D) -> Result<Option<u32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = serde_json::Value::deserialize(deserializer)?;
    parse_limit_spec(&v, "day").map_err(serde::de::Error::custom)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_humanized_specs() {
        let j = serde_json::json!("10/day");
        assert_eq!(parse_limit_spec(&j, "day").unwrap(), Some(10));
        // k/m 后缀
        let j = serde_json::json!("50k/min");
        assert_eq!(parse_limit_spec(&j, "min").unwrap(), Some(50_000));
        let j = serde_json::json!("2M/day");
        assert_eq!(parse_limit_spec(&j, "day").unwrap(), Some(2_000_000));
        // 纯数字（旧形态）兼容
        let j = serde_json::json!(123);
        assert_eq!(parse_limit_spec(&j, "day").unwrap(), Some(123));
        // null = 不限
        assert_eq!(parse_limit_spec(&serde_json::Value::Null, "min").unwrap(), None);
    }

    #[test]
    fn rejects_unit_mismatch() {
        // rpd 字段给了 /min：明确拒绝，不猜
        let j = serde_json::json!("10/min");
        assert!(parse_limit_spec(&j, "day").is_err());
        // 缺单位
        assert!(parse_limit_spec(&serde_json::json!("10"), "day").is_err());
        // 非法数字
        assert!(parse_limit_spec(&serde_json::json!("abc/day"), "day").is_err());
    }
}

#[cfg(test)]
mod serde_bridge_tests {
    /// ⑩ 端到端小验证：带人性化字符串的 key 配置能被 serde 真实反序列化
    #[test]
    fn deserializes_humanized_key_config() {
        let raw = serde_json::json!({
            "value": "sk-test",
            "rpm_limit": "30/min",
            "rpd_limit": "1k/day",
            "tpm_limit": 50000,
            "tpd_limit": null
        });
        let cfg: crate::config::KeyConfig = serde_json::from_value(raw).unwrap();
        match cfg {
            crate::config::KeyConfig::Detailed { rpm_limit, rpd_limit, .. } => {
                assert_eq!(rpm_limit, Some(30));
                assert_eq!(rpd_limit, Some(1_000));
            }
            _ => panic!("expected Detailed"),
        }
    }
}
