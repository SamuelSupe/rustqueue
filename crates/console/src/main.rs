mod api;
mod app;
mod collector;
mod config;
mod kubernetes;
mod managed_view;
mod management;
mod model;
mod resources;
mod session;
mod state;

use anyhow::Context;
use app::AppState;
use axum::body::Body;
use axum::http::{header, HeaderValue, Request};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router;
use collector::Collector;
use config::Config;
use state::LiveState;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tower_http::services::{ServeDir, ServeFile};
use tower_http::timeout::RequestBodyTimeoutLayer;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| "rustqueue_console=info".into()),
        )
        .json()
        .init();
    let config = Config::from_environment()?;
    let client = kube::Client::try_default()
        .await
        .context("create Kubernetes client")?;
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_millis(500))
        .timeout(Duration::from_millis(1500))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let history_capacity = config.history_minutes * 60 / config.poll_interval.as_secs() as usize;
    let live = Arc::new(LiveState::new(history_capacity));
    let mutation_lock = Arc::new(Mutex::new(()));
    let state = AppState::new(
        config.clone(),
        client.clone(),
        http.clone(),
        Arc::clone(&live),
        Arc::clone(&mutation_lock),
    );
    let mut collector =
        tokio::spawn(Collector::new(config.clone(), client, http, live, mutation_lock).run());
    let management_enabled = config.management_enabled;
    let mut reconciler = tokio::spawn({
        let state = state.clone();
        async move {
            if management_enabled {
                management::Reconciler::new(state).run().await;
            } else {
                std::future::pending::<()>().await;
            }
        }
    });

    let index = config.static_dir.join("index.html");
    let static_files = ServeDir::new(&config.static_dir).not_found_service(ServeFile::new(index));
    let mut app = Router::new()
        .route("/api/v1/snapshot", get(api::snapshot))
        .route("/api/v1/management", get(management::status))
        .route("/healthz", get(api::health))
        .route("/readyz", get(api::ready))
        .fallback_service(static_files);
    if config.management_enabled {
        app = app
            .route("/api/v1/management/unlock", post(management::unlock))
            .route("/api/v1/management/lock", post(management::lock))
            .route("/api/v1/management/preview", post(management::preview))
            .route("/api/v1/management/apply", post(management::apply));
    }
    let app = app
        .with_state(state)
        .layer(middleware::from_fn(security_headers))
        .layer(RequestBodyTimeoutLayer::new(Duration::from_secs(10)));
    let listener = TcpListener::bind(config.address).await?;
    tracing::info!(address = %config.address, queue = %config.queue_name, namespace = %config.namespace, "RustQueue Console listening");
    let server = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    );
    tokio::select! {
        result = server => result.context("console HTTP server stopped"),
        result = &mut collector => anyhow::bail!("console collector stopped unexpectedly: {result:?}"),
        result = &mut reconciler => anyhow::bail!("console management reconciler stopped unexpectedly: {result:?}"),
    }
}

async fn security_headers(request: Request<Body>, next: Next) -> Response {
    let is_api = request.uri().path().starts_with("/api/v1/");
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; script-src 'self'; connect-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'self'",
        ),
    );
    if is_api {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        headers.insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn console_responses_include_baseline_security_headers() {
        let app = Router::new()
            .route("/healthz", get(api::health))
            .route("/api/v1/management", get(api::health))
            .layer(middleware::from_fn(security_headers));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let response = reqwest::get(format!("http://{addr}/healthz"))
            .await
            .unwrap();
        assert_eq!(
            response
                .headers()
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .unwrap(),
            "nosniff"
        );
        assert_eq!(
            response.headers().get(header::X_FRAME_OPTIONS).unwrap(),
            "DENY"
        );
        assert_eq!(
            response.headers().get(header::REFERRER_POLICY).unwrap(),
            "no-referrer"
        );
        assert!(response
            .headers()
            .get(header::CONTENT_SECURITY_POLICY)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("frame-ancestors 'none'"));
        assert!(response.headers().get(header::CACHE_CONTROL).is_none());

        let api_response = reqwest::get(format!("http://{addr}/api/v1/management"))
            .await
            .unwrap();
        assert_eq!(
            api_response.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );

        server.abort();
    }
}
