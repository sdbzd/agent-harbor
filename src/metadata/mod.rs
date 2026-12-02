/// Model metadata store — SQLite-backed auto-learning database.
///
/// Three data sources:
/// 1. **Public sync**: Fetch model catalogs from OpenRouter / NVIDIA APIs
/// 2. **Runtime learning**: Parse 429 errors, provider model lists, usage stats
/// 3. **HTTP middleware**: Intercept model responses to extract metadata
pub mod learner;
pub mod sync;
pub mod store;
mod telemetry;
pub mod model_meta;
pub mod usage;
pub mod rate_limit;
pub mod errors;
pub mod sync_attempts;
pub mod rows;

pub use rows::*;
pub use store::ModelMetaStore;

#[allow(unused)]
fn coverage(numerator: i64, denominator: i64) -> Option<f64> {
    if denominator > 0 {
        Some(numerator as f64 / denominator as f64)
    } else {
        None
    }
}

fn unix_timestamp() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
