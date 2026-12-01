/// Admin HTML dashboard — self-contained monitoring page.
use std::{env, path::PathBuf};

use axum::{extract::State, http::StatusCode, response::Html};

use crate::AppState;

/// GET /admin — Serve the admin dashboard HTML.
pub async fn admin_index(State(_state): State<AppState>) -> Result<Html<String>, StatusCode> {
    load_admin_ui().await.map(Html)
}

pub async fn admin_usage_index(State(_state): State<AppState>) -> Result<Html<String>, StatusCode> {
    load_admin_ui().await.map(Html)
}

fn admin_ui_path() -> PathBuf {
    env::var_os("FAG_ADMIN_UI_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("web/admin/build/index.html"))
}

/// Public static console shell; all diagnostic data still requires management auth.
pub async fn console_index() -> Html<&'static str> {
    Html(include_str!("../../web/admin/index.html"))
}

async fn load_admin_ui() -> Result<String, StatusCode> {
    let path = admin_ui_path();
    if env::var_os("FAG_ADMIN_UI_PATH").is_none() && !path.exists() {
        return Ok(include_str!("../../web/admin/index.html").to_owned());
    }
    tokio::fs::read_to_string(&path).await.map_err(|error| {
        tracing::error!(path = %path.display(), %error, "Could not load admin UI; set FAG_ADMIN_UI_PATH to the built index.html");
        StatusCode::INTERNAL_SERVER_ERROR
    })
}
