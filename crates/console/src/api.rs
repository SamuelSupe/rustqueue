use crate::app::AppState;
use crate::management::authorize_read;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;

pub async fn snapshot(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(error) = authorize_read(&state, &headers).await {
        return error.into_response();
    }
    match state.live.snapshot() {
        Some(snapshot) => Json(snapshot).into_response(),
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "status": "collecting",
                "message": "The first cluster snapshot is not ready"
            })),
        )
            .into_response(),
    }
}

pub async fn health() -> Json<serde_json::Value> {
    Json(json!({"status": "ok"}))
}

pub async fn ready(State(state): State<AppState>) -> Response {
    let max_age = state
        .config
        .poll_interval
        .saturating_mul(3)
        .max(std::time::Duration::from_secs(10));
    if state.live.is_fresh(max_age) {
        Json(json!({"status": "ready"})).into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "stale"})),
        )
            .into_response()
    }
}
