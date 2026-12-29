use super::{ensure_enabled, ManagementError};
use crate::app::AppState;
use axum::extract::{ConnectInfo, State};
use axum::http::{header, HeaderMap, HeaderValue};
use axum::response::{IntoResponse, Response};
use axum::Json;
use rustqueue_telemetry::constant_time_eq;
use serde::Deserialize;
use serde_json::json;
use std::net::SocketAddr;

const COOKIE_NAME: &str = "rustqueue_console_session";

#[derive(Deserialize)]
pub struct UnlockRequest {
    confirmation: String,
    #[serde(default)]
    auth_token: Option<String>,
}

pub async fn status(State(state): State<AppState>, headers: HeaderMap) -> Json<serde_json::Value> {
    let session = session_id(&headers).and_then(|id| state.sessions.get(&id));
    Json(json!({
        "enabled": state.config.management_enabled,
        "unlocked": session.is_some(),
        "auth_required": state.config.auth_token_file.is_some(),
        "unlock_seconds": state.config.management_unlock.as_secs(),
        "expires_at_ms": session.as_ref().map(|session| session.expires_at_ms),
        "csrf_token": session.as_ref().map(|session| session.csrf.as_str()),
        "confirmation": format!("{}/{}", state.config.namespace, state.config.queue_name),
    }))
}

pub async fn unlock(
    State(state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(request): Json<UnlockRequest>,
) -> Result<Response, ManagementError> {
    ensure_enabled(&state)?;
    validate_same_origin_json(&headers, state.config.secure_cookie)?;
    if !state.sessions.check_unlock_rate_limit(peer.ip()) {
        return Err(ManagementError::too_many_requests(
            "too many management unlock attempts; try again later",
        ));
    }
    verify_caller_auth(&state, &headers, request.auth_token.as_deref()).await?;
    let expected = format!("{}/{}", state.config.namespace, state.config.queue_name);
    if !constant_time_eq(request.confirmation.as_bytes(), expected.as_bytes()) {
        return Err(ManagementError::bad_request(
            "E_CONFIRMATION_MISMATCH",
            "namespace/queue confirmation does not match",
        ));
    }
    let Some((id, session)) = state.sessions.create() else {
        return Err(ManagementError::unavailable(
            "management session capacity reached; try again after existing sessions expire",
        ));
    };
    let max_age = state.config.management_unlock.as_secs();
    let mut response = Json(json!({
        "enabled": true,
        "unlocked": true,
        "auth_required": state.config.auth_token_file.is_some(),
        "expires_at_ms": session.expires_at_ms,
        "csrf_token": session.csrf,
    }))
    .into_response();
    response.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_str(&session_cookie(&id, max_age, state.config.secure_cookie))
            .map_err(|_| ManagementError::internal("build management cookie"))?,
    );
    Ok(response)
}

pub async fn lock(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, ManagementError> {
    ensure_enabled(&state)?;
    let (id, _) = authorize_mutation(&state, &headers)?;
    state.sessions.remove(&id);
    let mut response = Json(json!({"enabled": true, "unlocked": false})).into_response();
    response.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_str(&session_cookie("", 0, state.config.secure_cookie))
            .map_err(|_| ManagementError::internal("build management cookie"))?,
    );
    Ok(response)
}

pub async fn authorize_read(state: &AppState, headers: &HeaderMap) -> Result<(), ManagementError> {
    if !state.config.require_auth_for_reads {
        return Ok(());
    }
    if session_id(headers)
        .and_then(|id| state.sessions.get(&id))
        .is_some()
    {
        return Ok(());
    }
    verify_caller_auth(state, headers, None).await
}

async fn verify_caller_auth(
    state: &AppState,
    headers: &HeaderMap,
    body_token: Option<&str>,
) -> Result<(), ManagementError> {
    let Some(path) = state.config.auth_token_file.as_deref() else {
        if state.config.management_enabled && !state.config.allow_unauthenticated_proxy {
            return Err(ManagementError::unavailable(
                "console caller authentication is not configured",
            ));
        }
        return Ok(());
    };
    let expected = tokio::fs::read_to_string(path)
        .await
        .map_err(|_| ManagementError::unavailable("console auth token file is unreadable"))?;
    let expected = expected.trim();
    if expected.is_empty() {
        return Err(ManagementError::unavailable(
            "console auth token file is empty",
        ));
    }
    let provided = bearer_token(headers).or(body_token).ok_or_else(|| {
        ManagementError::auth_required("console authentication token is required")
    })?;
    if !constant_time_eq(expected.as_bytes(), provided.as_bytes()) {
        return Err(ManagementError::auth_required(
            "console authentication token is invalid",
        ));
    }
    Ok(())
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
        .filter(|value| !value.is_empty())
}

fn session_cookie(id: &str, max_age: u64, secure: bool) -> String {
    if secure {
        format!(
            "{COOKIE_NAME}={id}; Path=/api/v1; HttpOnly; SameSite=Strict; Secure; Max-Age={max_age}"
        )
    } else {
        format!("{COOKIE_NAME}={id}; Path=/api/v1; HttpOnly; SameSite=Strict; Max-Age={max_age}")
    }
}

pub fn authorize_mutation(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(String, String), ManagementError> {
    validate_same_origin_json(headers, state.config.secure_cookie)?;
    let id = session_id(headers)
        .ok_or_else(|| ManagementError::unauthorized("management session is locked or expired"))?;
    let csrf = headers
        .get("x-rustqueue-csrf")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| ManagementError::unauthorized("CSRF token is required"))?;
    if !state.sessions.validate_csrf(&id, csrf) {
        return Err(ManagementError::unauthorized(
            "management session or CSRF token is invalid",
        ));
    }
    Ok((id, csrf.into()))
}

fn validate_same_origin_json(
    headers: &HeaderMap,
    secure_cookie: bool,
) -> Result<(), ManagementError> {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    if !content_type
        .split(';')
        .next()
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"))
    {
        return Err(ManagementError::bad_request(
            "E_CONTENT_TYPE",
            "management requests require application/json",
        ));
    }
    let host = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| ManagementError::bad_request("E_ORIGIN", "Host header is required"))?;
    let origin = headers
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| ManagementError::bad_request("E_ORIGIN", "Origin header is required"))?;
    let origin_host = if secure_cookie {
        origin.strip_prefix("https://")
    } else {
        origin
            .strip_prefix("http://")
            .or_else(|| origin.strip_prefix("https://"))
    };
    if origin_host != Some(host) {
        return Err(ManagementError::bad_request(
            "E_ORIGIN",
            "cross-origin management requests are rejected",
        ));
    }
    Ok(())
}

fn session_id(headers: &HeaderMap) -> Option<String> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|cookie| cookie.split(';'))
        .filter_map(|part| part.trim().split_once('='))
        .find_map(|(name, value)| (name == COOKIE_NAME).then(|| value.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::state::LiveState;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Mutex;

    fn test_state(auth_token_file: Option<std::path::PathBuf>, secure_cookie: bool) -> AppState {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let config = Config {
            address: "127.0.0.1:4180".parse().unwrap(),
            namespace: "default".into(),
            queue_name: "rustqueue".into(),
            console_token_file: "/nonexistent".into(),
            static_dir: "/nonexistent".into(),
            poll_interval: Duration::from_secs(2),
            catalog_refresh_interval: Duration::from_secs(30),
            history_minutes: 10,
            broker_http_port: 4151,
            discovery_http_port: 4161,
            max_broker_response_bytes: Default::default(),
            management_enabled: true,
            management_unlock: Duration::from_secs(600),
            tombstone_ttl: Duration::from_secs(600),
            secure_cookie,
            auth_token_file,
            require_auth_for_reads: true,
            allow_unauthenticated_proxy: false,
        };
        let kube_config = kube::Config::new("https://127.0.0.1:1".parse().unwrap());
        let client = kube::Client::try_from(kube_config).unwrap();
        AppState::new(
            config,
            client,
            reqwest::Client::new(),
            Arc::new(LiveState::new(10)),
            Arc::new(Mutex::new(())),
        )
    }

    #[test]
    fn origin_must_match_host_scheme_and_json_is_required() {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, HeaderValue::from_static("console:4180"));
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        );
        headers.insert(
            header::ORIGIN,
            HeaderValue::from_static("http://console:4180"),
        );
        assert!(validate_same_origin_json(&headers, false).is_ok());
        assert!(
            validate_same_origin_json(&headers, true).is_err(),
            "secure_cookie=true must reject http:// Origin"
        );
        headers.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://console:4180"),
        );
        assert!(validate_same_origin_json(&headers, true).is_ok());

        headers.insert(
            header::ORIGIN,
            HeaderValue::from_static("http://attacker.invalid"),
        );
        assert!(validate_same_origin_json(&headers, false).is_err());
    }

    #[test]
    fn session_id_reads_across_multiple_http2_cookie_headers() {
        let mut headers = HeaderMap::new();
        headers.append(header::COOKIE, HeaderValue::from_static("theme=dark"));
        headers.append(
            header::COOKIE,
            HeaderValue::from_static("rustqueue_console_session=tok-123"),
        );
        assert_eq!(session_id(&headers).as_deref(), Some("tok-123"));
    }

    #[test]
    fn session_cookie_honors_secure_flag() {
        let plain = session_cookie("abc", 1800, false);
        assert!(plain.contains("Path=/api/v1; HttpOnly; SameSite=Strict; Max-Age=1800"));
        assert!(!plain.contains("Secure"));

        let secure = session_cookie("abc", 1800, true);
        assert!(secure.contains("Path=/api/v1; HttpOnly; SameSite=Strict; Secure; Max-Age=1800"));

        let cleared = session_cookie("", 0, true);
        assert!(cleared.contains("Secure; Max-Age=0"));
    }

    #[tokio::test]
    async fn caller_auth_verifies_bearer_and_body_tokens_and_fails_closed() {
        let path =
            std::env::temp_dir().join(format!("rq-console-auth-test-{}.token", std::process::id()));
        std::fs::write(&path, "super-secret-token\n").unwrap();

        let state = test_state(Some(path.clone()), false);
        let empty_headers = HeaderMap::new();
        assert!(verify_caller_auth(&state, &empty_headers, None)
            .await
            .is_err());
        assert!(verify_caller_auth(&state, &empty_headers, Some("wrong"))
            .await
            .is_err());
        assert!(
            verify_caller_auth(&state, &empty_headers, Some("super-secret-token"))
                .await
                .is_ok()
        );

        let mut bearer_headers = HeaderMap::new();
        bearer_headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer super-secret-token"),
        );
        assert!(verify_caller_auth(&state, &bearer_headers, None)
            .await
            .is_ok());
        assert!(authorize_read(&state, &bearer_headers).await.is_ok());
        assert!(authorize_read(&state, &empty_headers).await.is_err());

        // Unlocked session cookie also authorizes reads.
        let (sid, _) = state.sessions.create().unwrap();
        let mut cookie_headers = HeaderMap::new();
        cookie_headers.insert(
            header::COOKIE,
            HeaderValue::from_str(&format!("{COOKIE_NAME}={sid}")).unwrap(),
        );
        assert!(authorize_read(&state, &cookie_headers).await.is_ok());

        // Without auth_token_file and allow_unauthenticated_proxy=false, fails closed.
        let unconfigured = test_state(None, false);
        assert!(verify_caller_auth(&unconfigured, &empty_headers, None)
            .await
            .is_err());

        let _ = std::fs::remove_file(&path);
    }
}
