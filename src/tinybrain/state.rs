use std::{collections::HashMap, time::Instant};

use super::{Route, model::MEAN};

#[derive(Default)]
struct KeyState {
    success: f64,
    headers_ms: Option<f64>,
    attempts: u64,
    fail_streak: u64,
    last_dispatch: Option<Instant>,
    last_failed_dispatch: Option<Instant>,
}

pub(super) struct State {
    global: f64,
    keys: HashMap<u64, KeyState>,
    key_models: HashMap<u64, HashMap<String, (f64, u64)>>,
    providers: HashMap<String, f64>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            global: MEAN[7],
            keys: HashMap::new(),
            key_models: HashMap::new(),
            providers: HashMap::new(),
        }
    }
}

fn elapsed(now: Instant, previous: Option<Instant>) -> f64 {
    previous.map_or(0.0, |ts| {
        now.saturating_duration_since(ts).as_secs_f64().ln_1p()
    })
}

fn ewma(prior: f64, value: f64, alpha: f64) -> f64 {
    prior + alpha * (value - prior)
}

impl State {
    pub(super) fn features(&self, route: &Route, now: Instant, hour: u32) -> [f64; 14] {
        let key = self.keys.get(&route.key_id);
        let (key_model, model_attempts) = self
            .key_models
            .get(&route.key_id)
            .and_then(|models| models.get(&route.model))
            .copied()
            .unwrap_or((self.global, 0));
        let angle = std::f64::consts::TAU * f64::from(hour) / 24.0;
        [
            0.0,
            0.0,
            angle.sin(),
            angle.cos(),
            key.map_or(self.global, |key| key.success),
            key_model,
            self.providers
                .get(&route.provider)
                .copied()
                .unwrap_or(self.global),
            self.global,
            key.and_then(|key| key.headers_ms)
                .map_or(MEAN[8], f64::ln_1p),
            key.map_or(0, |key| key.attempts) as f64,
            model_attempts as f64,
            key.map_or(0, |key| key.fail_streak.min(20)) as f64,
            elapsed(now, key.and_then(|key| key.last_dispatch)),
            elapsed(now, key.and_then(|key| key.last_failed_dispatch)),
        ]
    }

    pub(super) fn observe(
        &mut self,
        route: &Route,
        dispatched: Instant,
        success: bool,
        headers_ms: Option<f64>,
    ) {
        let value = f64::from(u8::from(success));
        let prior = self.global;
        let key = self.keys.entry(route.key_id).or_insert_with(|| KeyState {
            success: prior,
            ..KeyState::default()
        });
        let model = self
            .key_models
            .entry(route.key_id)
            .or_default()
            .entry(route.model.clone())
            .or_insert((prior, 0));
        let provider = self
            .providers
            .entry(route.provider.clone())
            .or_insert(prior);
        self.global = ewma(prior, value, 0.001);
        *provider = ewma(*provider, value, 0.05);
        model.0 = ewma(model.0, value, 0.3);
        model.1 += 1;
        key.success = ewma(key.success, value, 0.1);
        key.attempts += 1;
        key.last_dispatch = key.last_dispatch.max(Some(dispatched));
        if success {
            key.fail_streak = 0;
        } else {
            key.fail_streak += 1;
            key.last_failed_dispatch = key.last_failed_dispatch.max(Some(dispatched));
        }
        if let Some(ms) = headers_ms {
            key.headers_ms = Some(key.headers_ms.map_or(ms, |prior| ewma(prior, ms, 0.2)));
        }
    }
}
