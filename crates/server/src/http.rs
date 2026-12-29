mod compat;
mod helpers;
mod manage;
mod native;
mod nsq_stats;
mod tokens;
mod websocket;

use compat::*;
use helpers::*;
use manage::*;
use native::*;
use nsq_stats::*;
use tokens::TokenSet;
use websocket::{lookup_cors, WebSocketRuntime};

use crate::admission::PublishAdmission;
use crate::auth::Authenticator;
use crate::config::Config;
use crate::metrics::Metrics;
use crate::subscriptions::SubscriptionRegistry;
use crate::tcp::EphemeralConsumers;
use crate::tls;
use axum::body::{Body, Bytes};
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use rustqueue_queue::{Broker, BrokerError, BrokerStats};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_rustls::TlsAcceptor;
use tower_http::timeout::RequestBodyTimeoutLayer;
use tracing::info;

const HTTP_HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Debug)]
pub(super) struct HttpConnectionInfo {
    pub peer: SocketAddr,
    pub tls: bool,
    pub common_name: String,
}

impl Default for HttpConnectionInfo {
    fn default() -> Self {
        Self {
            peer: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            tls: false,
            common_name: String::new(),
        }
    }
}

impl<S> axum::extract::FromRequestParts<S> for HttpConnectionInfo
where
    S: Send + Sync,
{
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        Ok(parts
            .extensions
            .get::<ConnectInfo<HttpConnectionInfo>>()
            .map(|ConnectInfo(info)| info.clone())
            .unwrap_or_default())
    }
}

#[derive(Clone)]
struct AppState {
    config: Arc<Config>,
    broker: Arc<Broker>,
    metrics: Arc<Metrics>,
    tokens: TokenSet,
    accepting: Arc<AtomicBool>,
    delivering: Arc<AtomicBool>,
    publish_admission: Arc<PublishAdmission>,
    subscriptions: SubscriptionRegistry,
    authenticator: Option<Arc<Authenticator>>,
    ephemeral_consumers: EphemeralConsumers,
    websocket: WebSocketRuntime,
    shutdown: tokio::sync::watch::Receiver<bool>,
    started_at: i64,
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    code: &'static str,
    detail: String,
}

#[derive(Deserialize)]
struct PublishQuery {
    topic: String,
    #[serde(default)]
    defer: u64,
}

#[derive(Deserialize)]
struct MultiPublishQuery {
    topic: String,
    #[serde(default)]
    binary: bool,
    #[serde(default)]
    defer: u64,
}

#[derive(Deserialize)]
struct TopicQuery {
    topic: String,
}

#[derive(Deserialize)]
struct ChannelQuery {
    topic: String,
    channel: String,
}

#[derive(Deserialize)]
struct StatsQuery {
    format: Option<String>,
    topic: Option<String>,
    channel: Option<String>,
    include_clients: Option<bool>,
}

#[derive(Serialize)]
struct LookupResponse {
    channels: Vec<String>,
    producers: Vec<Producer>,
}

#[derive(Clone, Serialize)]
struct Producer {
    remote_address: String,
    hostname: String,
    broadcast_address: String,
    tcp_port: u16,
    http_port: u16,
    version: &'static str,
}

#[allow(clippy::too_many_arguments)]
pub async fn serve(
    config: Arc<Config>,
    broker: Arc<Broker>,
    metrics: Arc<Metrics>,
    accepting: Arc<AtomicBool>,
    delivering: Arc<AtomicBool>,
    publish_admission: Arc<PublishAdmission>,
    subscriptions: SubscriptionRegistry,
    authenticator: Option<Arc<Authenticator>>,
    ephemeral_consumers: EphemeralConsumers,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let state = app_state(
        config,
        broker,
        metrics,
        accepting,
        delivering,
        publish_admission,
        subscriptions,
        authenticator,
        ephemeral_consumers,
        shutdown.clone(),
    )?;
    let lookup_route = match lookup_cors(&state.config.websocket.allowed_origins) {
        Some(cors) => get(lookup).layer(cors),
        None => get(lookup),
    };
    let mut router = Router::new()
        .route("/ping", get(ping))
        .route("/info", get(info_handler))
        .route("/pub", post(publish))
        .route("/mpub", post(multi_publish))
        .route("/stats", get(stats))
        .route("/lookup", lookup_route)
        .route("/topics", get(topics))
        .route("/channels", get(channels))
        .route("/nodes", get(nodes))
        .route("/metrics", get(metrics_handler))
        .route("/topic/create", post(create_topic))
        .route("/topic/delete", post(delete_topic))
        .route("/topic/empty", post(empty_topic))
        .route("/topic/pause", post(pause_topic))
        .route("/topic/unpause", post(unpause_topic))
        .route("/channel/create", post(create_channel))
        .route("/channel/delete", post(delete_channel))
        .route("/channel/empty", post(empty_channel))
        .route("/channel/pause", post(pause_channel))
        .route("/channel/unpause", post(unpause_channel))
        .route("/v1/health", get(health))
        .route("/v1/capabilities", get(capabilities))
        .route("/v1/registry/head", get(registry_head))
        .route("/v1/registry", get(registry))
        .route("/v1/drain", get(drain_status).post(set_drain))
        .route("/v1/stats", get(native_stats))
        .route("/v1/observe", get(observe))
        .route("/v1/observe/head", get(observe_head))
        .route("/v1/storage/scrub", post(scrub))
        .layer(middleware::from_fn(nsq_content_negotiation));
    if state.config.websocket.enabled {
        router = router.route("/v1/ws/topics/{topic}", get(websocket::subscribe_topic));
    }
    if state.config.security.console_management_enabled {
        router = router
            .route("/v1/manage/topics/{action}", post(manage_topic))
            .route("/v1/manage/channels/{action}", post(manage_channel))
            .route("/v1/manage/fences/sync", post(sync_fences));
    }
    let timeout = state.config.limits.http_body_timeout_ms;
    let handshake_timeout = Duration::from_millis(state.config.limits.client_handshake_timeout_ms);
    let max_connections = state.config.limits.max_connections;
    let address = state.config.network.http_address;
    let tls_acceptor = tls::http_acceptor(state.config.security.tls.as_ref())?;
    let tokens = state.tokens.clone();
    let token_shutdown = shutdown.clone();
    let router = router
        .with_state(state)
        .layer(RequestBodyTimeoutLayer::new(Duration::from_millis(timeout)));
    let listener = TcpListener::bind(address).await?;
    info!(%address, tls = tls_acceptor.is_some(), "HTTP API listening");
    let http_listener = HttpListener::new(
        listener,
        tls_acceptor,
        max_connections,
        handshake_timeout,
        HTTP_HEADER_TIMEOUT,
        HTTP_IDLE_TIMEOUT,
    )?;
    let reloader = tokio::spawn(tokens.reload(token_shutdown));
    let result = axum::serve(
        http_listener,
        router.into_make_service_with_connect_info::<HttpConnectionInfo>(),
    )
    .with_graceful_shutdown(wait_for_shutdown(shutdown))
    .await;
    reloader.abort();
    result?;
    Ok(())
}

struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct HttpListener {
    local_addr: SocketAddr,
    ready_rx: tokio::sync::mpsc::Receiver<(BoundedHttpStream, HttpConnectionInfo)>,
    _accept_task: AbortOnDrop,
}

impl HttpListener {
    fn new(
        listener: TcpListener,
        tls_acceptor: Option<TlsAcceptor>,
        max_connections: usize,
        handshake_timeout: Duration,
        header_timeout: Duration,
        idle_timeout: Duration,
    ) -> io::Result<Self> {
        let local_addr = listener.local_addr()?;
        let permits = Arc::new(Semaphore::new(max_connections.max(1)));
        let (ready_tx, ready_rx) = tokio::sync::mpsc::channel(256);
        let accept_task = tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, peer)) => {
                        let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
                            tracing::warn!(
                                %peer,
                                "rejecting HTTP connection because max_connections is reached"
                            );
                            continue;
                        };
                        let _ = stream.set_nodelay(true);
                        if let Some(acceptor) = tls_acceptor.clone() {
                            let ready_tx = ready_tx.clone();
                            tokio::spawn(async move {
                                let mut first = [0u8; 1];
                                let peeked = tokio::time::timeout(
                                    handshake_timeout,
                                    stream.peek(&mut first),
                                )
                                .await;
                                let Ok(Ok(n)) = peeked else {
                                    return;
                                };
                                if n == 0 {
                                    return;
                                }
                                let (io, info) = if first[0] == 0x16 {
                                    let Ok(Ok(tls_stream)) = tokio::time::timeout(
                                        handshake_timeout,
                                        acceptor.accept(stream),
                                    )
                                    .await
                                    else {
                                        return;
                                    };
                                    let common_name = tls::peer_common_name(&tls_stream);
                                    (
                                        HttpIo::Tls(Box::new(tls_stream)),
                                        HttpConnectionInfo {
                                            peer,
                                            tls: true,
                                            common_name,
                                        },
                                    )
                                } else {
                                    (
                                        HttpIo::Plain(stream),
                                        HttpConnectionInfo {
                                            peer,
                                            tls: false,
                                            common_name: String::new(),
                                        },
                                    )
                                };
                                let bounded = BoundedHttpStream::new(
                                    io,
                                    permit,
                                    header_timeout,
                                    idle_timeout,
                                );
                                let _ = ready_tx.send((bounded, info)).await;
                            });
                        } else {
                            let info = HttpConnectionInfo {
                                peer,
                                tls: false,
                                common_name: String::new(),
                            };
                            let bounded = BoundedHttpStream::new(
                                HttpIo::Plain(stream),
                                permit,
                                header_timeout,
                                idle_timeout,
                            );
                            if ready_tx.send((bounded, info)).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(error) => {
                        if !matches!(
                            error.kind(),
                            io::ErrorKind::ConnectionReset
                                | io::ErrorKind::ConnectionAborted
                                | io::ErrorKind::BrokenPipe
                        ) {
                            tracing::warn!(%error, "HTTP accept error; backing off");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
            }
        });
        Ok(Self {
            local_addr,
            ready_rx,
            _accept_task: AbortOnDrop(accept_task.abort_handle()),
        })
    }
}

impl axum::serve::Listener for HttpListener {
    type Io = BoundedHttpStream;
    type Addr = HttpConnectionInfo;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.ready_rx.recv().await {
            Some(pair) => pair,
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(HttpConnectionInfo {
            peer: self.local_addr,
            tls: false,
            common_name: String::new(),
        })
    }
}

impl axum::extract::connect_info::Connected<axum::serve::IncomingStream<'_, HttpListener>>
    for HttpConnectionInfo
{
    fn connect_info(stream: axum::serve::IncomingStream<'_, HttpListener>) -> Self {
        stream.remote_addr().clone()
    }
}

enum HttpIo {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::server::TlsStream<TcpStream>>),
}

impl AsyncRead for HttpIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.as_mut().get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Tls(stream) => Pin::new(stream).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for HttpIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.as_mut().get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Tls(stream) => Pin::new(stream).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.as_mut().get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Self::Tls(stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.as_mut().get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Tls(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

enum HttpReadPhase {
    ReadingHeaders {
        deadline: Pin<Box<tokio::time::Sleep>>,
        tail: [u8; 4],
        tail_len: usize,
    },
    Active,
    Idle {
        deadline: Pin<Box<tokio::time::Sleep>>,
    },
    Upgraded,
}

struct BoundedHttpStream {
    inner: HttpIo,
    _permit: OwnedSemaphorePermit,
    header_timeout: Duration,
    idle_timeout: Duration,
    phase: HttpReadPhase,
}

impl BoundedHttpStream {
    fn new(
        inner: HttpIo,
        permit: OwnedSemaphorePermit,
        header_timeout: Duration,
        idle_timeout: Duration,
    ) -> Self {
        Self {
            inner,
            _permit: permit,
            header_timeout,
            idle_timeout,
            phase: HttpReadPhase::ReadingHeaders {
                deadline: Box::pin(tokio::time::sleep(header_timeout)),
                tail: [0; 4],
                tail_len: 0,
            },
        }
    }

    fn advance_header_scan(&mut self, bytes: &[u8]) {
        if matches!(self.phase, HttpReadPhase::Upgraded) {
            return;
        }
        if matches!(self.phase, HttpReadPhase::Idle { .. }) {
            self.phase = HttpReadPhase::ReadingHeaders {
                deadline: Box::pin(tokio::time::sleep(self.header_timeout)),
                tail: [0; 4],
                tail_len: 0,
            };
        }
        if let HttpReadPhase::ReadingHeaders { tail, tail_len, .. } = &mut self.phase {
            if scan_header_end(tail, tail_len, bytes) {
                self.phase = HttpReadPhase::Active;
            }
        }
    }
}

fn scan_header_end(tail: &mut [u8; 4], tail_len: &mut usize, bytes: &[u8]) -> bool {
    for &byte in bytes {
        if *tail_len < 4 {
            tail[*tail_len] = byte;
            *tail_len += 1;
        } else {
            tail.copy_within(1..4, 0);
            tail[3] = byte;
        }
        let len = *tail_len;
        if (len >= 4 && &tail[..4] == b"\r\n\r\n") || (len >= 2 && &tail[len - 2..len] == b"\n\n") {
            return true;
        }
    }
    false
}

impl AsyncRead for BoundedHttpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        match &mut this.phase {
            HttpReadPhase::ReadingHeaders { deadline, .. } => {
                if deadline.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "HTTP header read timed out",
                    )));
                }
            }
            HttpReadPhase::Idle { deadline } => {
                if deadline.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "HTTP keep-alive idle timed out",
                    )));
                }
            }
            HttpReadPhase::Active | HttpReadPhase::Upgraded => {}
        }
        let before = buf.filled().len();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(())) => {
                let filled = buf.filled();
                if filled.len() > before {
                    this.advance_header_scan(&filled[before..]);
                }
                Poll::Ready(Ok(()))
            }
        }
    }
}

impl AsyncWrite for BoundedHttpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.as_mut().get_mut();
        match Pin::new(&mut this.inner).poll_write(cx, buf) {
            Poll::Ready(Ok(written)) => {
                if written > 0 {
                    let chunk = &buf[..written];
                    if chunk.starts_with(b"HTTP/1.1 101 ") {
                        this.phase = HttpReadPhase::Upgraded;
                    } else {
                        match &mut this.phase {
                            HttpReadPhase::Active | HttpReadPhase::ReadingHeaders { .. } => {
                                if chunk.starts_with(b"HTTP/1.")
                                    && !chunk.starts_with(b"HTTP/1.1 100 ")
                                {
                                    let mut deadline =
                                        Box::pin(tokio::time::sleep(this.idle_timeout));
                                    let _ = deadline.as_mut().poll(cx);
                                    this.phase = HttpReadPhase::Idle { deadline };
                                }
                            }
                            HttpReadPhase::Idle { deadline } => {
                                deadline
                                    .as_mut()
                                    .reset(tokio::time::Instant::now() + this.idle_timeout);
                                let _ = deadline.as_mut().poll(cx);
                            }
                            HttpReadPhase::Upgraded => {}
                        }
                    }
                }
                Poll::Ready(Ok(written))
            }
            other => other,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        if let HttpReadPhase::Idle { deadline } = &mut this.phase {
            let _ = deadline.as_mut().poll(cx);
        }
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.as_mut().get_mut().inner).poll_shutdown(cx)
    }
}

async fn wait_for_shutdown(mut shutdown: tokio::sync::watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    while shutdown.changed().await.is_ok() {
        if *shutdown.borrow() {
            return;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn app_state(
    config: Arc<Config>,
    broker: Arc<Broker>,
    metrics: Arc<Metrics>,
    accepting: Arc<AtomicBool>,
    delivering: Arc<AtomicBool>,
    publish_admission: Arc<PublishAdmission>,
    subscriptions: SubscriptionRegistry,
    authenticator: Option<Arc<Authenticator>>,
    ephemeral_consumers: EphemeralConsumers,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<AppState> {
    Ok(AppState {
        tokens: TokenSet::from_config(&config)?,
        config: Arc::clone(&config),
        broker,
        metrics,
        accepting,
        delivering,
        publish_admission,
        subscriptions,
        authenticator,
        ephemeral_consumers,
        websocket: WebSocketRuntime::new(&config.websocket),
        shutdown,
        started_at: unix_seconds(),
    })
}

use rustqueue_telemetry::unix_seconds;

async fn nsq_content_negotiation(request: Request<Body>, next: Next) -> Response {
    let v1 = request
        .headers()
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("application/vnd.nsq") && v.contains("version=1.0"));
    let mut response = next.run(request).await;
    if v1 {
        response.headers_mut().insert(
            "x-nsq-content-type",
            HeaderValue::from_static("nsq; version=1.0"),
        );
    }
    response
}

impl ApiError {
    fn bad_request(code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code,
            detail: detail.into(),
        }
    }
    fn unavailable(code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code,
            detail: detail.into(),
        }
    }
    fn throttled(detail: impl Into<String>) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            code: "E_THROTTLED",
            detail: detail.into(),
        }
    }
    fn conflict(code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code,
            detail: detail.into(),
        }
    }
    fn timeout(code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            status: StatusCode::REQUEST_TIMEOUT,
            code,
            detail: detail.into(),
        }
    }
}

impl From<BrokerError> for ApiError {
    fn from(error: BrokerError) -> Self {
        let (status, code) = match error {
            BrokerError::TopicNotFound => (StatusCode::NOT_FOUND, "E_BAD_TOPIC"),
            BrokerError::TopicRetiring => (StatusCode::CONFLICT, "E_TOPIC_RETIRING"),
            BrokerError::TopicTombstoned => (StatusCode::CONFLICT, "E_TOPIC_TOMBSTONED"),
            BrokerError::InvalidTopic => (StatusCode::BAD_REQUEST, "E_BAD_TOPIC"),
            BrokerError::ChannelNotFound => (StatusCode::NOT_FOUND, "E_BAD_CHANNEL"),
            BrokerError::ChannelTombstoned => (StatusCode::CONFLICT, "E_CHANNEL_TOMBSTONED"),
            BrokerError::ChannelNotIdle { .. } => (StatusCode::CONFLICT, "E_CHANNEL_NOT_IDLE"),
            BrokerError::ManagementUnavailable => {
                (StatusCode::SERVICE_UNAVAILABLE, "E_MANAGEMENT_UNAVAILABLE")
            }
            BrokerError::RevisionConflict { .. } => (StatusCode::CONFLICT, "E_REVISION_CONFLICT"),
            BrokerError::OperationConflict => (StatusCode::CONFLICT, "E_OPERATION_CONFLICT"),
            BrokerError::InvalidTombstone => (StatusCode::BAD_REQUEST, "E_BAD_TOMBSTONE"),
            BrokerError::InvalidTopicPolicy(_) => (StatusCode::BAD_REQUEST, "E_BAD_TOPIC_POLICY"),
            BrokerError::InvalidChannel => (StatusCode::BAD_REQUEST, "E_BAD_CHANNEL"),
            BrokerError::MessageTooLarge | BrokerError::BatchTooLarge => {
                (StatusCode::BAD_REQUEST, "E_BAD_MESSAGE")
            }
            BrokerError::TopicLimit
            | BrokerError::PublishWorkerLimit
            | BrokerError::ChannelWorkerLimit
            | BrokerError::ChannelLimit => (StatusCode::TOO_MANY_REQUESTS, "E_THROTTLED"),
            BrokerError::StorageUnavailable
            | BrokerError::Storage(_)
            | BrokerError::Io(_)
            | BrokerError::InvalidRecord(_) => (StatusCode::SERVICE_UNAVAILABLE, "E_STORAGE"),
            _ => (StatusCode::INTERNAL_SERVER_ERROR, "E_INTERNAL"),
        };
        Self {
            status,
            code,
            detail: error.to_string(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let retry = self.status == StatusCode::TOO_MANY_REQUESTS;
        let mut response = (
            self.status,
            Json(json!({"message": self.code, "detail": self.detail})),
        )
            .into_response();
        if retry {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustqueue_queue::{ChannelStats, TopicStats};

    #[test]
    fn parses_binary_mpub_strictly() {
        let mut body = 2u32.to_be_bytes().to_vec();
        body.extend_from_slice(&3u32.to_be_bytes());
        body.extend_from_slice(b"one");
        body.extend_from_slice(&3u32.to_be_bytes());
        body.extend_from_slice(b"two");
        assert_eq!(
            parse_binary_mpub(Bytes::from(body.clone()), 10)
                .unwrap()
                .len(),
            2
        );
        body.push(0);
        assert!(parse_binary_mpub(Bytes::from(body), 10).is_err());
    }

    #[test]
    fn durable_record_failures_are_reported_as_storage_unavailable() {
        let error = ApiError::from(BrokerError::InvalidRecord("corrupt local state".into()));
        assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(error.code, "E_STORAGE");
    }

    #[test]
    fn registry_exposes_channel_names_instead_of_internal_stats() {
        let topics = registry_topics(&BrokerStats {
            io_uring_enabled: false,
            publish_group_commit: Default::default(),
            channel_group_commit: Default::default(),
            latency: Default::default(),
            delivery_budget: Default::default(),
            aggregate: Default::default(),
            ttl_discarded_messages: 0,
            topics: vec![TopicStats {
                name: "events".into(),
                paused: false,
                delivery_mode: Default::default(),
                message_ttl_seconds: None,
                ttl_discarded_messages: 0,
                published_count: 3,
                message_count: 3,
                segment_count: 1,
                segment_bytes: 256,
                last_durable_position: 3,
                unsynced_messages: 0,
                unsynced_bytes: 0,
                sync_lag_ms: 0,
                channels: vec![ChannelStats {
                    name: "workers".into(),
                    depth: 2,
                    message_count: 3,
                    in_flight_count: 1,
                    deferred_count: 0,
                    requeue_count: 0,
                    timeout_count: 0,
                    paused: false,
                    ephemeral: false,
                    ack_cursor: 1,
                    ack_gap: 0,
                }],
            }],
        });
        assert_eq!(topics[0]["channels"], json!(["workers"]));
    }

    #[test]
    fn console_token_is_read_only_and_distinct_from_admin() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer console-secret"),
        );
        let console = tokens::TokenSource::fixed("console", "console-secret");
        let admin = tokens::TokenSource::fixed("admin", "admin-secret");
        let registry = tokens::TokenSource::fixed("registry", "registry-secret");
        assert!(authorize(&headers, &console, "console").is_ok());
        assert!(authorize(&headers, &admin, "admin").is_err());
        assert!(authorize_any(&headers, &[&registry, &console], "read-only").is_ok());
    }

    #[test]
    fn kodo_cleanup_token_is_distinct_from_admin() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer cleanup-secret"),
        );
        let cleanup = tokens::TokenSource::fixed("Kodo cleanup", "cleanup-secret");
        let admin = tokens::TokenSource::fixed("admin", "admin-secret");
        assert!(authorize(&headers, &cleanup, "Kodo cleanup").is_ok());
        assert!(authorize(&headers, &admin, "admin").is_err());
    }

    #[tokio::test]
    async fn http_publish_enforces_external_auth_and_tls_required() {
        let root = tempfile::tempdir().unwrap();
        let broker = Arc::new(
            Broker::open(rustqueue_queue::BrokerConfig {
                data_path: root.path().to_path_buf(),
                ..rustqueue_queue::BrokerConfig::default()
            })
            .unwrap(),
        );
        // Mock external auth service allowing publish only to "^allowed$" for secret "good"
        let auth_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let auth_addr = auth_listener.local_addr().unwrap();
        let auth_task =
            tokio::spawn(async move {
                let app = Router::new().route(
                "/auth",
                get(|Query(params): Query<std::collections::HashMap<String, String>>| async move {
                    if params.get("auth_secret").map(String::as_str) != Some("good") {
                        return (StatusCode::FORBIDDEN, "denied").into_response();
                    }
                    Json(json!({
                        "ttl": 60,
                        "identity": "client",
                        "authorizations": [{
                            "permissions": ["publish"],
                            "topic": "^allowed$",
                            "channels": []
                        }]
                    }))
                    .into_response()
                }),
            );
                axum::serve(auth_listener, app).await.unwrap();
            });

        let mut config = Config::default();
        config.security.auth_http_addresses = vec![format!("http://{auth_addr}")];
        config.security.tls = Some(crate::config::TlsConfig {
            required: true,
            ..Default::default()
        });
        let authenticator = Authenticator::new(&config).unwrap().map(Arc::new);
        let metrics = Arc::new(Metrics::default());
        let state = AppState {
            tokens: TokenSet::from_config(&config).unwrap(),
            config: Arc::new(config),
            broker,
            metrics: Arc::clone(&metrics),
            accepting: Arc::new(AtomicBool::new(true)),
            delivering: Arc::new(AtomicBool::new(true)),
            publish_admission: Arc::new(PublishAdmission::new(1024 * 1024, metrics)),
            subscriptions: SubscriptionRegistry::default(),
            authenticator,
            ephemeral_consumers: EphemeralConsumers::default(),
            websocket: WebSocketRuntime::new(&Config::default().websocket),
            shutdown: tokio::sync::watch::channel(false).1,
            started_at: 1,
        };

        let plain = HttpConnectionInfo {
            tls: false,
            ..Default::default()
        };
        let tls_conn = HttpConnectionInfo {
            tls: true,
            common_name: "client".into(),
            ..Default::default()
        };
        let mut good_headers = HeaderMap::new();
        good_headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer good"),
        );

        // Plaintext HTTP publish is rejected when tls.required = true
        let err = authorize_publish(&state, &good_headers, &plain, "allowed")
            .await
            .unwrap_err();
        assert_eq!(err.code, "E_TLS_REQUIRED");

        // Missing token over TLS is rejected
        let err = authorize_publish(&state, &HeaderMap::new(), &tls_conn, "allowed")
            .await
            .unwrap_err();
        assert_eq!(err.status, StatusCode::UNAUTHORIZED);

        // Disallowed topic over TLS is forbidden
        let err = authorize_publish(&state, &good_headers, &tls_conn, "forbidden")
            .await
            .unwrap_err();
        assert_eq!(err.status, StatusCode::FORBIDDEN);

        // Allowed topic over TLS succeeds
        assert!(
            authorize_publish(&state, &good_headers, &tls_conn, "allowed")
                .await
                .is_ok()
        );

        // Admin endpoint fails closed when external auth is enabled without admin_token_file
        assert_eq!(
            authorize_admin(&state, &good_headers).unwrap_err().status,
            StatusCode::UNAUTHORIZED
        );

        auth_task.abort();
    }

    #[tokio::test]
    async fn stats_endpoints_require_token_while_nsq_discovery_routes_stay_open() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let root = tempfile::tempdir().unwrap();
        let broker = Arc::new(
            Broker::open(rustqueue_queue::BrokerConfig {
                data_path: root.path().to_path_buf(),
                ..rustqueue_queue::BrokerConfig::default()
            })
            .unwrap(),
        );
        broker.create_topic("events").await.unwrap();

        let registry = tokens::TokenSource::fixed("registry", "reg-secret");
        let unconfigured = tokens::TokenSource::unconfigured("unused");
        let token_set = TokenSet {
            admin: unconfigured.clone(),
            publish: unconfigured.clone(),
            registry,
            console: unconfigured.clone(),
            kodo_cleanup: unconfigured,
        };
        assert_eq!(
            authorize_read(&HeaderMap::new(), &token_set)
                .unwrap_err()
                .status,
            StatusCode::UNAUTHORIZED
        );
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer reg-secret"),
        );
        assert!(authorize_read(&headers, &token_set).is_ok());

        let config = Config::default();
        let metrics = Arc::new(Metrics::default());
        let state = AppState {
            tokens: token_set,
            config: Arc::new(config.clone()),
            broker,
            metrics: Arc::clone(&metrics),
            accepting: Arc::new(AtomicBool::new(true)),
            delivering: Arc::new(AtomicBool::new(true)),
            publish_admission: Arc::new(PublishAdmission::new(1024 * 1024, metrics)),
            subscriptions: SubscriptionRegistry::default(),
            authenticator: None,
            ephemeral_consumers: EphemeralConsumers::default(),
            websocket: WebSocketRuntime::new(&config.websocket),
            shutdown: tokio::sync::watch::channel(false).1,
            started_at: 1,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let accepting = Arc::clone(&state.accepting);
        let server = tokio::spawn(async move {
            let app = Router::new()
                .route("/ping", get(ping))
                .route("/v1/health", get(health))
                .route("/stats", get(stats))
                .route("/v1/stats", get(native_stats))
                .route("/lookup", get(lookup))
                .route("/topics", get(topics))
                .route("/channels", get(channels))
                .route("/nodes", get(nodes))
                .with_state(state);
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await
                .unwrap();
        });

        async fn send(addr: SocketAddr, path: &str, auth: Option<&str>) -> String {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let auth_header = auth
                .map(|token| format!("Authorization: Bearer {token}\r\n"))
                .unwrap_or_default();
            let req = format!(
                "GET {path} HTTP/1.1\r\nHost: localhost\r\n{auth_header}Connection: close\r\n\r\n"
            );
            stream.write_all(req.as_bytes()).await.unwrap();
            let mut resp = String::new();
            stream.read_to_string(&mut resp).await.unwrap();
            resp
        }

        // /stats and /v1/stats enforce read token when configured
        for path in ["/stats?format=json", "/v1/stats"] {
            assert!(
                send(addr, path, None).await.starts_with("HTTP/1.1 401 "),
                "{path}"
            );
            assert!(
                send(addr, path, Some("reg-secret"))
                    .await
                    .starts_with("HTTP/1.1 200 "),
                "{path}"
            );
        }
        // Standard NSQ discovery routes remain accessible without Bearer auth
        for path in [
            "/lookup?topic=events",
            "/topics",
            "/channels?topic=events",
            "/nodes",
        ] {
            assert!(
                send(addr, path, None).await.starts_with("HTTP/1.1 200 "),
                "{path}"
            );
        }

        for (ready, expected) in [(true, "OK"), (false, "draining")] {
            accepting.store(ready, Ordering::Release);
            let response = send(addr, "/stats?format=json", Some("reg-secret")).await;
            let (_, body) = response.split_once("\r\n\r\n").unwrap();
            let snapshot: Value = serde_json::from_str(body).unwrap();
            assert_eq!(snapshot["health"], expected);
            let ping = send(addr, "/ping", None).await;
            assert!(ping.starts_with("HTTP/1.1 200 ") && ping.ends_with("\r\n\r\nOK"));
            let reason = if ready { "ready" } else { expected };
            assert!(ping.contains(&format!("x-rustqueue-readiness: {reason}\r\n")));
            let status = if ready { 200 } else { 503 };
            assert!(send(addr, "/v1/health", None)
                .await
                .starts_with(&format!("HTTP/1.1 {status} ")));
        }

        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
    }

    #[tokio::test]
    async fn chunked_http_publish_shrinks_reservation_to_actual_body_size() {
        let root = tempfile::tempdir().unwrap();
        let broker = Arc::new(
            Broker::open(rustqueue_queue::BrokerConfig {
                data_path: root.path().to_path_buf(),
                ..rustqueue_queue::BrokerConfig::default()
            })
            .unwrap(),
        );
        let config = Config::default();
        let metrics = Arc::new(Metrics::default());
        let admission = Arc::new(PublishAdmission::new(
            config.limits.node_publish_inflight_bytes,
            Arc::clone(&metrics),
        ));
        let state = AppState {
            tokens: TokenSet::from_config(&config).unwrap(),
            config: Arc::new(config),
            broker,
            metrics: Arc::clone(&metrics),
            accepting: Arc::new(AtomicBool::new(true)),
            delivering: Arc::new(AtomicBool::new(true)),
            publish_admission: admission,
            subscriptions: SubscriptionRegistry::default(),
            authenticator: None,
            ephemeral_consumers: EphemeralConsumers::default(),
            websocket: WebSocketRuntime::new(&Config::default().websocket),
            shutdown: tokio::sync::watch::channel(false).1,
            started_at: 1,
        };
        // No Content-Length header (simulating chunked transfer encoding) with small 5-byte body
        let request = Request::builder()
            .method("POST")
            .uri("/pub?topic=events")
            .body(Body::from("hello"))
            .unwrap();
        let (body, reservation) = read_publish_body(
            &state,
            request,
            state.config.queue.max_message_bytes,
            crate::admission::PublishShape::Single,
        )
        .await
        .unwrap();
        assert_eq!(body.as_ref(), b"hello");
        // Reservation must reflect the small 5-byte message working set, NOT 20 MiB!
        assert!(metrics.publish_inflight_bytes.load(Ordering::Relaxed) < 4096);
        drop(reservation);
        assert_eq!(metrics.publish_inflight_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn http_listener_enforces_header_timeout_and_connection_limit() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let http_listener = HttpListener::new(
            listener,
            None,
            1,
            Duration::from_secs(1),
            Duration::from_millis(80),
            Duration::from_millis(120),
        )
        .unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let app = Router::new().route("/ping", get(|| async { "OK" }));
            axum::serve(
                http_listener,
                app.into_make_service_with_connect_info::<HttpConnectionInfo>(),
            )
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
        });

        let mut slow = TcpStream::connect(addr).await.unwrap();
        slow.write_all(b"GET /ping HTTP/1.1\r\nX-Slow: ")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut second = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 16];
        let second_read = tokio::time::timeout(Duration::from_millis(200), second.read(&mut buf))
            .await
            .unwrap();
        assert!(matches!(second_read, Ok(0) | Err(_)));

        let slow_read = tokio::time::timeout(Duration::from_millis(500), slow.read(&mut buf))
            .await
            .unwrap();
        assert!(matches!(slow_read, Ok(0) | Err(_)));

        // Also verify idle keep-alive timeout closes idle HTTP/1.1 connections promptly
        let mut keepalive = TcpStream::connect(addr).await.unwrap();
        keepalive
            .write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut resp = String::new();
        tokio::time::timeout(Duration::from_secs(1), keepalive.read_to_string(&mut resp))
            .await
            .expect("idle keep-alive connection must be closed by idle_timeout")
            .unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 "), "resp={resp}");

        let _ = shutdown_tx.send(());
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn http_listener_terminates_mtls_and_propagates_tls_and_common_name() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let certs_dir = tls::generate_test_certs();
        let certs = certs_dir.path();
        let root = tempfile::tempdir().unwrap();
        let broker = Arc::new(
            Broker::open(rustqueue_queue::BrokerConfig {
                data_path: root.path().to_path_buf(),
                ..rustqueue_queue::BrokerConfig::default()
            })
            .unwrap(),
        );

        let auth_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let auth_addr = auth_listener.local_addr().unwrap();
        let auth_task =
            tokio::spawn(async move {
                let app = Router::new().route(
                "/auth",
                get(|Query(params): Query<std::collections::HashMap<String, String>>| async move {
                    if params.get("tls").map(String::as_str) == Some("true")
                        && params.get("common_name").map(String::as_str) == Some("rustqueue-1")
                        && params.get("auth_secret").map(String::as_str) == Some("mtls-secret")
                    {
                        return Json(json!({
                            "ttl": 60,
                            "identity": "rustqueue-1",
                            "authorizations": [{
                                "permissions": ["publish"],
                                "topic": "^events$",
                                "channels": []
                            }]
                        }))
                        .into_response();
                    }
                    (StatusCode::FORBIDDEN, "denied").into_response()
                }),
            );
                axum::serve(auth_listener, app).await.unwrap();
            });

        let mut config = Config::default();
        config.security.auth_http_addresses = vec![format!("http://{auth_addr}")];
        config.security.tls = Some(crate::config::TlsConfig {
            certificate_file: certs.join("node-1.pem"),
            private_key_file: certs.join("node-1.key"),
            client_ca_file: Some(certs.join("ca.pem")),
            require_client_certificate: true,
            required: true,
        });
        let tls_acceptor = tls::http_acceptor(config.security.tls.as_ref()).unwrap();
        let authenticator = Authenticator::new(&config).unwrap().map(Arc::new);
        let metrics = Arc::new(Metrics::default());
        let state = AppState {
            tokens: TokenSet::from_config(&config).unwrap(),
            config: Arc::new(config),
            broker: Arc::clone(&broker),
            metrics: Arc::clone(&metrics),
            accepting: Arc::new(AtomicBool::new(true)),
            delivering: Arc::new(AtomicBool::new(true)),
            publish_admission: Arc::new(PublishAdmission::new(1024 * 1024, metrics)),
            subscriptions: SubscriptionRegistry::default(),
            authenticator,
            ephemeral_consumers: EphemeralConsumers::default(),
            websocket: WebSocketRuntime::new(&Config::default().websocket),
            shutdown: tokio::sync::watch::channel(false).1,
            started_at: 1,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let http_listener = HttpListener::new(
            listener,
            tls_acceptor,
            16,
            Duration::from_secs(2),
            Duration::from_secs(2),
            Duration::from_secs(5),
        )
        .unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let app = Router::new()
                .route("/ping", get(ping))
                .route("/pub", post(publish))
                .with_state(state);
            axum::serve(
                http_listener,
                app.into_make_service_with_connect_info::<HttpConnectionInfo>(),
            )
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
        });

        // 1. Plaintext /ping probe still succeeds when tls.required = true
        let mut plain_ping = TcpStream::connect(addr).await.unwrap();
        plain_ping
            .write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        plain_ping.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "response={response}");

        // 2. Plaintext /pub is rejected with 403 E_TLS_REQUIRED
        let mut plain_pub = TcpStream::connect(addr).await.unwrap();
        plain_pub
            .write_all(
                b"POST /pub?topic=events HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer mtls-secret\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello",
            )
            .await
            .unwrap();
        let mut response = String::new();
        plain_pub.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 403 "), "response={response}");
        assert!(response.contains("E_TLS_REQUIRED"), "response={response}");

        // 3. HTTPS + mTLS /pub succeeds and passes tls=true + common_name=rustqueue-1 to AUTH
        let ca_pem = std::fs::read(certs.join("ca.pem")).unwrap();
        let client_cert = std::fs::read(certs.join("node-1.pem")).unwrap();
        let client_key = std::fs::read(certs.join("node-1.key")).unwrap();
        let mut identity_pem = client_cert;
        identity_pem.extend_from_slice(&client_key);
        let client = reqwest::Client::builder()
            .no_proxy()
            .add_root_certificate(reqwest::Certificate::from_pem(&ca_pem).unwrap())
            .identity(reqwest::Identity::from_pem(&identity_pem).unwrap())
            .build()
            .unwrap();
        let resp = client
            .post(format!(
                "https://localhost:{}/pub?topic=events",
                addr.port()
            ))
            .bearer_auth("mtls-secret")
            .body("hello-mtls")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.text().await.unwrap(), "OK");

        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
        auth_task.abort();
    }

    #[tokio::test]
    async fn websocket_auth_header_runs_before_topic_existence_and_policy_checks() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let root = tempfile::tempdir().unwrap();
        let broker = Arc::new(
            Broker::open(rustqueue_queue::BrokerConfig {
                data_path: root.path().to_path_buf(),
                ..rustqueue_queue::BrokerConfig::default()
            })
            .unwrap(),
        );
        broker.create_topic("reliable-topic").await.unwrap();

        let auth_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let auth_addr = auth_listener.local_addr().unwrap();
        let auth_task = tokio::spawn(async move {
            let app = Router::new().route(
                "/auth",
                get(|| async { (StatusCode::FORBIDDEN, "denied").into_response() }),
            );
            axum::serve(auth_listener, app).await.unwrap();
        });

        let mut config = Config::default();
        config.websocket.enabled = true;
        config.security.auth_http_addresses = vec![format!("http://{auth_addr}")];
        let authenticator = Authenticator::new(&config).unwrap().map(Arc::new);
        let metrics = Arc::new(Metrics::default());
        let state = AppState {
            tokens: TokenSet::from_config(&config).unwrap(),
            config: Arc::new(config.clone()),
            broker,
            metrics: Arc::clone(&metrics),
            accepting: Arc::new(AtomicBool::new(true)),
            delivering: Arc::new(AtomicBool::new(true)),
            publish_admission: Arc::new(PublishAdmission::new(1024 * 1024, Arc::clone(&metrics))),
            subscriptions: SubscriptionRegistry::default(),
            authenticator,
            ephemeral_consumers: EphemeralConsumers::default(),
            websocket: WebSocketRuntime::new(&config.websocket),
            shutdown: tokio::sync::watch::channel(false).1,
            started_at: 1,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let http_listener = HttpListener::new(
            listener,
            None,
            16,
            Duration::from_secs(2),
            Duration::from_secs(2),
            Duration::from_millis(120),
        )
        .unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let app = Router::new()
                .route("/v1/ws/topics/{topic}", get(websocket::subscribe_topic))
                .with_state(state);
            axum::serve(
                http_listener,
                app.into_make_service_with_connect_info::<HttpConnectionInfo>(),
            )
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
        });

        for topic in ["missing-topic", "reliable-topic"] {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let req = format!(
                "GET /v1/ws/topics/{topic} HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: rustqueue.live.v1\r\nAuthorization: Bearer wrong\r\n\r\n"
            );
            stream.write_all(req.as_bytes()).await.unwrap();
            let mut resp = String::new();
            stream.read_to_string(&mut resp).await.unwrap();
            assert!(
                resp.starts_with("HTTP/1.1 403 "),
                "topic={topic} resp={resp}"
            );
            assert!(resp.contains("E_UNAUTHORIZED"), "topic={topic} resp={resp}");
            assert!(!resp.contains("E_BAD_TOPIC"), "topic={topic} resp={resp}");
            assert!(
                !resp.contains("E_WS_TTL_REQUIRED"),
                "topic={topic} resp={resp}"
            );
        }
        assert_eq!(
            metrics.websocket_non_ttl_rejections.load(Ordering::Relaxed),
            0
        );

        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
        auth_task.abort();
    }
}
