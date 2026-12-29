use crate::backend::BackendPool;
use crate::kodo::{self, KodoConfig};
use crate::metrics::ProxyMetrics;
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::State;
use axum::http::{header, HeaderMap, HeaderName, Method, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::{Json, Router};
use rustqueue_proxy::{parse_forward_metadata, ForwardMetadataError};
use rustqueue_telemetry::routing::kodo::{
    METRICS_HTTP_PORT as KODO_METRICS_HTTP_PORT, STATS_HTTP_PORTS as KODO_STATS_HTTP_PORTS,
};
use serde_json::json;
use std::collections::HashSet;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};

const MAX_BACKEND_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const MAX_CONCURRENT_BACKEND_RESPONSES: usize = 32;
const INITIAL_BODY_CHUNK_BYTES: usize = 64 * 1024;
const HTTP_HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const KODO_STATS_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
struct ProxyState {
    pool: BackendPool,
    broker_pool: BackendPool,
    client: reqwest::Client,
    max_body_bytes: usize,
    body_timeout: Duration,
    inflight_bytes: Arc<Semaphore>,
    stats_budget: Arc<Semaphore>,
    response_permits: Arc<Semaphore>,
    metrics: ProxyMetrics,
    kodo: Option<KodoConfig>,
}

pub struct Limits {
    pub max_connections: usize,
    pub max_body_bytes: usize,
    pub max_inflight_bytes: usize,
    pub inflight_bytes: Arc<Semaphore>,
    pub body_timeout: Duration,
}

pub async fn serve(
    address: SocketAddr,
    pool: BackendPool,
    broker_pool: BackendPool,
    limits: Limits,
    metrics: ProxyMetrics,
    kodo: Option<KodoConfig>,
    shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_millis(500))
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let stats_budget_bytes = kodo::STATS_WORKING_SET_BYTES.min(limits.max_inflight_bytes.max(1));
    let state = ProxyState {
        pool,
        broker_pool,
        client,
        max_body_bytes: limits.max_body_bytes,
        body_timeout: limits.body_timeout,
        inflight_bytes: limits.inflight_bytes,
        stats_budget: Arc::new(Semaphore::new(stats_budget_bytes)),
        response_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_BACKEND_RESPONSES)),
        metrics,
        kodo,
    };
    let max_connections = limits.max_connections.max(1);
    if state.kodo.is_some() {
        if address.port() != KODO_STATS_HTTP_PORTS[0] {
            anyhow::bail!("Kodo Gateway HTTP address must use port 4151");
        }
        let first = state_for_stats_shard(&state, 0);
        let second = state_for_stats_shard(&state, 1);
        let third = state_for_stats_shard(&state, 2);
        let mut second_address = address;
        second_address.set_port(KODO_STATS_HTTP_PORTS[1]);
        let mut third_address = address;
        third_address.set_port(KODO_STATS_HTTP_PORTS[2]);
        let mut metrics_address = address;
        metrics_address.set_port(KODO_METRICS_HTTP_PORT);
        let metrics = state.clone();
        tokio::try_join!(
            serve_one(address, first, max_connections, shutdown.clone()),
            serve_one(second_address, second, max_connections, shutdown.clone()),
            serve_one(third_address, third, max_connections, shutdown.clone()),
            serve_metrics(metrics_address, metrics, max_connections, shutdown),
        )?;
        return Ok(());
    }
    serve_one(address, state, max_connections, shutdown).await
}

fn state_for_stats_shard(state: &ProxyState, ordinal: usize) -> ProxyState {
    let mut state = state.clone();
    state.kodo.as_mut().expect("Kodo state was checked").ordinal = ordinal;
    state
}

async fn serve_one(
    address: SocketAddr,
    state: ProxyState,
    max_connections: usize,
    shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let router = Router::new()
        .route("/ping", get(ping))
        .route("/v1/health", get(health))
        .route("/metrics", get(prometheus))
        .route("/stats", get(kodo_stats))
        .route("/channel/delete", axum::routing::post(kodo_delete_channel))
        .fallback(any(forward))
        .with_state(state);
    let listener = TcpListener::bind(address).await?;
    tracing::info!(%address, "producer HTTP proxy listening");
    let bounded = BoundedHttpListener::new(
        listener,
        max_connections,
        HTTP_HEADER_TIMEOUT,
        HTTP_IDLE_TIMEOUT,
    );
    axum::serve(bounded, router)
        .with_graceful_shutdown(wait_for_shutdown(shutdown))
        .await?;
    Ok(())
}

async fn serve_metrics(
    address: SocketAddr,
    state: ProxyState,
    max_connections: usize,
    shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let router = Router::new()
        .route("/ping", get(ping))
        .route("/metrics", get(prometheus))
        .with_state(state);
    let listener = TcpListener::bind(address).await?;
    tracing::info!(%address, "Kodo Gateway metrics listening");
    let bounded = BoundedHttpListener::new(
        listener,
        max_connections.clamp(1, 256),
        HTTP_HEADER_TIMEOUT,
        HTTP_IDLE_TIMEOUT,
    );
    axum::serve(bounded, router)
        .with_graceful_shutdown(wait_for_shutdown(shutdown))
        .await?;
    Ok(())
}

async fn wait_for_shutdown(mut shutdown: watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    while shutdown.changed().await.is_ok() {
        if *shutdown.borrow() {
            return;
        }
    }
}

async fn kodo_stats(State(state): State<ProxyState>, request: Request<Body>) -> Response {
    let Some(config) = &state.kodo else {
        return forward(State(state), request).await;
    };
    let Ok(permits) = u32::try_from(kodo::STATS_WORKING_SET_BYTES) else {
        return stats_throttled();
    };
    let Ok(_permit) = Arc::clone(&state.stats_budget).try_acquire_many_owned(permits) else {
        return stats_throttled();
    };
    let path_and_query = request
        .uri()
        .path_and_query()
        .map_or("/stats", |pq| pq.as_str());
    match tokio::time::timeout(
        KODO_STATS_TIMEOUT,
        kodo::stats(config, &state.broker_pool, &state.client, path_and_query),
    )
    .await
    {
        Ok(response) => response,
        Err(_) => stats_timeout(),
    }
}

#[derive(serde::Deserialize)]
struct ChannelQuery {
    topic: String,
    channel: String,
}

async fn kodo_delete_channel(State(state): State<ProxyState>, request: Request<Body>) -> Response {
    let Some(config) = &state.kodo else {
        return forward(State(state), request).await;
    };
    let Ok(axum::extract::Query(query)) =
        axum::extract::Query::<ChannelQuery>::try_from_uri(request.uri())
    else {
        return (
            StatusCode::BAD_REQUEST,
            "E_BAD_REQUEST topic and channel are required",
        )
            .into_response();
    };
    kodo::delete_channel(
        config,
        &state.broker_pool,
        &state.client,
        &query.topic,
        &query.channel,
    )
    .await
}

async fn prometheus(State(state): State<ProxyState>) -> String {
    let mut output = state.metrics.render();
    output.push_str(
        "# HELP rustqueue_proxy_publish_backends Number of publish-ready Brokers known to the proxy.\n\
# TYPE rustqueue_proxy_publish_backends gauge\n\
# HELP rustqueue_proxy_broker_backends Number of Brokers known to the proxy for compatibility reads.\n\
# TYPE rustqueue_proxy_broker_backends gauge\n\
# HELP rustqueue_proxy_kodo_gateway Whether this process terminates the Kodo producer protocol.\n\
# TYPE rustqueue_proxy_kodo_gateway gauge\n",
    );
    output.push_str(&format!(
        "rustqueue_proxy_publish_backends {}\n\
rustqueue_proxy_broker_backends {}\n\
rustqueue_proxy_kodo_gateway {}\n",
        state.pool.len(),
        state.broker_pool.len(),
        u8::from(state.kodo.is_some()),
    ));
    output
}

async fn ping() -> &'static str {
    "OK"
}

async fn health(State(state): State<ProxyState>) -> Response {
    let count = state.pool.len();
    let status = if count > 0 {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(json!({"status": if count > 0 {"ready"} else {"not_ready"}, "brokers": count})),
    )
        .into_response()
}

fn is_allowed_producer_route(method: &Method, path: &str) -> bool {
    matches!(
        (method, path),
        (
            &Method::POST,
            "/pub" | "/mpub" | "/topic/create" | "/channel/create" | "/channel/delete"
        )
    )
}

fn hop_by_hop_headers(headers: &HeaderMap) -> HashSet<HeaderName> {
    let mut names = HashSet::new();
    for value in headers.get_all(header::CONNECTION) {
        if let Ok(text) = value.to_str() {
            for item in text.split(',') {
                let item = item.trim();
                if let Ok(name) = HeaderName::from_bytes(item.as_bytes()) {
                    names.insert(name);
                }
            }
        }
    }
    names
}

fn is_hop_by_hop(name: &HeaderName, connection_nominated: &HashSet<HeaderName>) -> bool {
    *name == header::CONNECTION
        || *name == header::TRANSFER_ENCODING
        || *name == header::UPGRADE
        || *name == header::TE
        || *name == header::TRAILER
        || *name == header::PROXY_AUTHENTICATE
        || *name == header::PROXY_AUTHORIZATION
        || name.as_str().eq_ignore_ascii_case("keep-alive")
        || name.as_str().eq_ignore_ascii_case("proxy-connection")
        || connection_nominated.contains(name)
}

enum ReadBodyFailure {
    TooLarge,
    Throttled,
    Timeout,
}

async fn read_body_incremental(
    mut body: Body,
    declared: Option<usize>,
    limit: usize,
    timeout: Duration,
    inflight_bytes: &Arc<Semaphore>,
) -> Result<(Bytes, OwnedSemaphorePermit), ReadBodyFailure> {
    let initial = declared
        .map_or(1, |bytes| bytes.clamp(1, INITIAL_BODY_CHUNK_BYTES))
        .min(limit.max(1));
    let Ok(initial_u32) = u32::try_from(initial) else {
        return Err(ReadBodyFailure::Throttled);
    };
    let Ok(mut permit) = Arc::clone(inflight_bytes).try_acquire_many_owned(initial_u32) else {
        return Err(ReadBodyFailure::Throttled);
    };
    let mut held = initial;
    let mut buffer = Vec::with_capacity(initial.min(INITIAL_BODY_CHUNK_BYTES));
    let read_result = tokio::time::timeout(timeout, async {
        while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
        {
            let frame = frame.map_err(|_| ReadBodyFailure::TooLarge)?;
            let Ok(data) = frame.into_data() else {
                continue;
            };
            let next_len = buffer
                .len()
                .checked_add(data.len())
                .ok_or(ReadBodyFailure::TooLarge)?;
            if next_len > limit {
                return Err(ReadBodyFailure::TooLarge);
            }
            if next_len > held {
                let extra = next_len - held;
                let extra_u32 = u32::try_from(extra).map_err(|_| ReadBodyFailure::Throttled)?;
                let more = Arc::clone(inflight_bytes)
                    .try_acquire_many_owned(extra_u32)
                    .map_err(|_| ReadBodyFailure::Throttled)?;
                permit.merge(more);
                held = next_len;
            }
            buffer.extend_from_slice(&data);
        }
        Ok(())
    })
    .await;
    match read_result {
        Ok(Ok(())) => {}
        Ok(Err(err)) => return Err(err),
        Err(_) => return Err(ReadBodyFailure::Timeout),
    }
    let actual = buffer.len().max(1);
    if actual < held {
        let _ = permit.split(held - actual);
    }
    Ok((Bytes::from(buffer), permit))
}

async fn forward(State(state): State<ProxyState>, request: Request<Body>) -> Response {
    if state.kodo.is_some() {
        return (
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND Kodo Gateway HTTP forwarding is disabled",
        )
            .into_response();
    }
    let (parts, body) = request.into_parts();
    let content_length = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok());
    let metadata = match parse_forward_metadata(
        &parts.uri.to_string(),
        content_length,
        state.max_body_bytes,
    ) {
        Ok(metadata) => metadata,
        Err(ForwardMetadataError::BodyTooLarge) => return body_too_large(),
        Err(ForwardMetadataError::Invalid) => {
            return (
                StatusCode::BAD_REQUEST,
                "E_BAD_REQUEST invalid proxy request",
            )
                .into_response()
        }
    };
    let route_path = metadata
        .path_and_query
        .split_once('?')
        .map_or(metadata.path_and_query.as_str(), |(path, _)| path);
    if !is_allowed_producer_route(&parts.method, route_path) {
        return (
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND route is not exposed by the producer proxy",
        )
            .into_response();
    }
    let (body, _permit) = match read_body_incremental(
        body,
        metadata.declared_bytes,
        state.max_body_bytes,
        state.body_timeout,
        &state.inflight_bytes,
    )
    .await
    {
        Ok(pair) => pair,
        Err(ReadBodyFailure::TooLarge) => return body_too_large(),
        Err(ReadBodyFailure::Throttled) => return throttled(),
        Err(ReadBodyFailure::Timeout) => return body_timeout(),
    };
    let path = metadata.path_and_query;
    let retry_safe = retry_safe_method(&parts.method);
    let backends = state.pool.shuffled(if retry_safe { 2 } else { 1 });
    if backends.is_empty() {
        return unavailable();
    }
    let Ok(_response_permit) = Arc::clone(&state.response_permits).try_acquire_owned() else {
        return throttled();
    };
    let req_hop = hop_by_hop_headers(&parts.headers);
    let mut last_error = None;
    for backend in backends {
        let _backend_timer = state.metrics.backend.timer();
        let url = format!("{}{path}", backend.http_origin());
        let mut outgoing = state
            .client
            .request(parts.method.clone(), url)
            .body(body.clone());
        for (name, value) in &parts.headers {
            if *name != header::HOST
                && *name != header::CONTENT_LENGTH
                && !is_hop_by_hop(name, &req_hop)
            {
                outgoing = outgoing.header(name, value);
            }
        }
        match outgoing.send().await {
            Ok(response) => {
                return backend_response(response, retry_safe, &state.metrics).await;
            }
            Err(error) => last_error = Some(error),
        }
    }
    if let Some(error) = last_error {
        tracing::debug!(%error, "producer HTTP backend failed");
        if !retry_safe {
            state
                .metrics
                .producer_ambiguous_failures
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return ambiguous();
        }
    }
    unavailable()
}

fn retry_safe_method(method: &Method) -> bool {
    method == Method::GET || method == Method::HEAD || method == Method::OPTIONS
}

async fn backend_response(
    response: reqwest::Response,
    retry_safe: bool,
    metrics: &ProxyMetrics,
) -> Response {
    let status = response.status();
    let headers = response.headers().clone();
    let body = match read_body_bounded(response, MAX_BACKEND_RESPONSE_BYTES).await {
        Some(body) => body,
        None => {
            tracing::debug!("backend response body failed or exceeded its limit");
            if retry_safe {
                return unavailable();
            }
            metrics
                .producer_ambiguous_failures
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return ambiguous();
        }
    };
    let resp_hop = hop_by_hop_headers(&headers);
    let mut output = Response::builder().status(status);
    for (name, value) in &headers {
        if *name != header::CONTENT_LENGTH && !is_hop_by_hop(name, &resp_hop) {
            output = output.header(name, value);
        }
    }
    output
        .body(Body::from(body))
        .unwrap_or_else(|_| unavailable())
}

async fn read_body_bounded(response: reqwest::Response, maximum: usize) -> Option<Bytes> {
    rustqueue_telemetry::read_body_bounded(response, maximum)
        .await
        .ok()
}

fn unavailable() -> Response {
    let mut response = (
        StatusCode::SERVICE_UNAVAILABLE,
        "E_NO_BROKER no publish-ready broker",
    )
        .into_response();
    response.headers_mut().insert(
        header::RETRY_AFTER,
        axum::http::HeaderValue::from_static("1"),
    );
    response
}

fn ambiguous() -> Response {
    (
        StatusCode::BAD_GATEWAY,
        "E_AMBIGUOUS backend may have committed the request; automatic retry is unsafe",
    )
        .into_response()
}

fn body_too_large() -> Response {
    (
        StatusCode::PAYLOAD_TOO_LARGE,
        "E_BAD_BODY body exceeds proxy limit",
    )
        .into_response()
}

fn body_timeout() -> Response {
    (
        StatusCode::REQUEST_TIMEOUT,
        "E_BODY_TIMEOUT proxy request body read timed out",
    )
        .into_response()
}

fn throttled() -> Response {
    let mut response = (
        StatusCode::TOO_MANY_REQUESTS,
        "E_THROTTLED proxy publish byte budget is exhausted",
    )
        .into_response();
    response.headers_mut().insert(
        header::RETRY_AFTER,
        axum::http::HeaderValue::from_static("1"),
    );
    response
}

fn stats_throttled() -> Response {
    let mut response = (
        StatusCode::TOO_MANY_REQUESTS,
        "E_THROTTLED proxy stats byte budget is exhausted",
    )
        .into_response();
    response.headers_mut().insert(
        header::RETRY_AFTER,
        axum::http::HeaderValue::from_static("1"),
    );
    response
}

fn stats_timeout() -> Response {
    (
        StatusCode::GATEWAY_TIMEOUT,
        "E_STATS_TIMEOUT proxy stats collection timed out",
    )
        .into_response()
}

struct BoundedHttpListener {
    listener: TcpListener,
    permits: Arc<Semaphore>,
    header_timeout: Duration,
    idle_timeout: Duration,
}

impl BoundedHttpListener {
    fn new(
        listener: TcpListener,
        max_connections: usize,
        header_timeout: Duration,
        idle_timeout: Duration,
    ) -> Self {
        Self {
            listener,
            permits: Arc::new(Semaphore::new(max_connections.max(1))),
            header_timeout,
            idle_timeout,
        }
    }
}

impl axum::serve::Listener for BoundedHttpListener {
    type Io = BoundedHttpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.listener.accept().await {
                Ok((stream, addr)) => {
                    let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else {
                        tracing::warn!(
                            %addr,
                            "rejecting proxy HTTP connection because limit is reached"
                        );
                        continue;
                    };
                    let _ = stream.set_nodelay(true);
                    return (
                        BoundedHttpStream::new(
                            stream,
                            permit,
                            self.header_timeout,
                            self.idle_timeout,
                        ),
                        addr,
                    );
                }
                Err(error) => {
                    if !matches!(
                        error.kind(),
                        io::ErrorKind::ConnectionReset
                            | io::ErrorKind::ConnectionAborted
                            | io::ErrorKind::BrokenPipe
                    ) {
                        tracing::warn!(%error, "proxy HTTP accept error; retrying");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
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
}

struct BoundedHttpStream {
    inner: TcpStream,
    _permit: OwnedSemaphorePermit,
    header_timeout: Duration,
    idle_timeout: Duration,
    phase: HttpReadPhase,
}

impl BoundedHttpStream {
    fn new(
        inner: TcpStream,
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
            HttpReadPhase::Active => {}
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
                    match &mut this.phase {
                        HttpReadPhase::Active | HttpReadPhase::ReadingHeaders { .. } => {
                            if chunk.starts_with(b"HTTP/1.")
                                && !chunk.starts_with(b"HTTP/1.1 100 ")
                                && !chunk.starts_with(b"HTTP/1.1 101 ")
                            {
                                let mut deadline = Box::pin(tokio::time::sleep(this.idle_timeout));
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::Backend;
    use tower::ServiceExt;

    fn test_state(
        pool: BackendPool,
        inflight_bytes: usize,
        stats_budget: usize,
        kodo: Option<KodoConfig>,
    ) -> ProxyState {
        ProxyState {
            pool,
            broker_pool: BackendPool::default(),
            client: reqwest::Client::new(),
            max_body_bytes: 1024,
            body_timeout: Duration::from_secs(1),
            inflight_bytes: Arc::new(Semaphore::new(inflight_bytes)),
            stats_budget: Arc::new(Semaphore::new(stats_budget)),
            response_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_BACKEND_RESPONSES)),
            metrics: ProxyMetrics::default(),
            kodo,
        }
    }

    #[test]
    fn kodo_stats_ports_override_the_pod_ordinal() {
        let state = test_state(
            BackendPool::default(),
            1024,
            1024,
            Some(KodoConfig {
                ordinal: 2,
                cleanup_enabled: false,
                cleanup_token: None,
                registry_token: None,
            }),
        );
        assert_eq!(state_for_stats_shard(&state, 0).kodo.unwrap().ordinal, 0);
        assert_eq!(state_for_stats_shard(&state, 1).kodo.unwrap().ordinal, 1);
    }

    #[test]
    fn mutating_http_requests_never_fail_over_after_an_ambiguous_send() {
        assert!(!retry_safe_method(&Method::POST));
        assert!(!retry_safe_method(&Method::PUT));
        assert!(retry_safe_method(&Method::GET));
        assert!(retry_safe_method(&Method::HEAD));
    }

    #[tokio::test]
    async fn ping_does_not_depend_on_backend_health() {
        assert_eq!(ping().await, "OK");
    }

    #[tokio::test]
    async fn metrics_expose_backend_inventory() {
        let state = test_state(BackendPool::default(), 1024, 1024, None);
        let body = prometheus(State(state)).await;
        assert!(body.contains("rustqueue_proxy_publish_backends 0\n"));
        assert!(body.contains("rustqueue_proxy_broker_backends 0\n"));
        assert!(body.contains("rustqueue_proxy_kodo_gateway 0\n"));
    }

    #[tokio::test]
    async fn no_backend_is_retryable() {
        let state = test_state(BackendPool::default(), 1024, 1024, None);
        let response = Router::new()
            .fallback(any(forward))
            .with_state(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/pub?topic=x")
                    .body(Body::from(axum::body::Bytes::from_static(b"x")))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers().get(header::RETRY_AFTER).unwrap(), "1");
    }

    #[tokio::test]
    async fn blocks_internal_control_plane_routes_on_producer_proxy() {
        let state = test_state(BackendPool::default(), 1024, 1024, None);
        let app = Router::new().fallback(any(forward)).with_state(state);
        for (method, uri) in [
            ("POST", "/v1/manage/topics/delete"),
            ("POST", "/v1/drain"),
            ("GET", "/v1/observe"),
            ("GET", "/v1/registry"),
            ("POST", "/v1/storage/scrub"),
            ("GET", "/v1/stats"),
            ("POST", "/topic/delete?topic=events"),
            ("POST", "/topic/empty?topic=events"),
            ("POST", "/channel/empty?topic=events&channel=workers"),
            ("GET", "/stats"),
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::NOT_FOUND,
                "expected 404 for {method} {uri}"
            );
        }
        // Topic/channel creation routes are permitted on the producer proxy (gated by broker admin-token)
        assert!(is_allowed_producer_route(&Method::POST, "/topic/create"));
        assert!(is_allowed_producer_route(&Method::POST, "/channel/create"));
        assert!(!is_allowed_producer_route(&Method::GET, "/topic/create"));
        assert!(!is_allowed_producer_route(&Method::GET, "/channel/create"));
    }

    #[tokio::test]
    async fn strips_hop_by_hop_and_connection_nominated_headers() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let backend = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new().route(
                    "/pub",
                    axum::routing::post(|headers: HeaderMap| async move {
                        assert!(headers.get(header::CONNECTION).is_none());
                        assert!(headers.get(header::UPGRADE).is_none());
                        assert!(headers.get("x-secret-hop").is_none());
                        assert_eq!(
                            headers.get("x-keep").and_then(|v| v.to_str().ok()),
                            Some("yes")
                        );
                        (
                            StatusCode::OK,
                            [
                                (header::CONNECTION, "x-resp-hop"),
                                (HeaderName::from_static("x-resp-hop"), "drop-me"),
                                (HeaderName::from_static("x-resp-keep"), "ok"),
                            ],
                            "OK",
                        )
                    }),
                ),
            )
            .await
            .unwrap();
        });
        let pool = BackendPool::default();
        pool.replace(vec![Backend {
            broadcast_address: address.ip().to_string(),
            tcp_port: 4150,
            http_port: address.port(),
            node_id: 1,
        }]);
        let state = test_state(pool, 1024, 1024, None);
        let response = Router::new()
            .fallback(any(forward))
            .with_state(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/pub?topic=x")
                    .header(header::CONNECTION, "close, x-secret-hop")
                    .header(header::UPGRADE, "websocket")
                    .header("x-secret-hop", "should-not-forward")
                    .header("x-keep", "yes")
                    .body(Body::from("ok"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().get("x-resp-hop").is_none());
        assert_eq!(response.headers().get("x-resp-keep").unwrap(), "ok");
        backend.abort();
    }

    #[tokio::test]
    async fn kodo_gateway_does_not_expose_the_http_publish_proxy() {
        let state = test_state(
            BackendPool::default(),
            1024,
            1024,
            Some(KodoConfig {
                ordinal: 0,
                cleanup_enabled: false,
                cleanup_token: None,
                registry_token: None,
            }),
        );
        let response = Router::new()
            .fallback(any(forward))
            .with_state(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/pub?topic=x")
                    .body(Body::from("message"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn kodo_stats_uses_dedicated_budget_isolated_from_producer_inflight_bytes() {
        let state = test_state(
            BackendPool::default(),
            1024,
            1,
            Some(KodoConfig {
                ordinal: 0,
                cleanup_enabled: false,
                cleanup_token: None,
                registry_token: None,
            }),
        );
        let inflight_ref = Arc::clone(&state.inflight_bytes);
        let response = Router::new()
            .route("/stats", get(kodo_stats))
            .with_state(state)
            .oneshot(
                Request::builder()
                    .uri("/stats")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers().get(header::RETRY_AFTER).unwrap(), "1");
        // Producer inflight byte budget remains completely untouched.
        assert_eq!(inflight_ref.available_permits(), 1024);
    }

    #[tokio::test]
    async fn rejects_a_request_that_exceeds_the_node_inflight_budget() {
        let state = test_state(BackendPool::default(), 1, 1024, None);
        let response = Router::new()
            .fallback(any(forward))
            .with_state(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/pub?topic=x")
                    .header(header::CONTENT_LENGTH, "2")
                    .body(Body::from("xx"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers().get(header::RETRY_AFTER).unwrap(), "1");
    }

    #[tokio::test]
    async fn non_kodo_channel_delete_is_forwarded_to_the_backend() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let backend = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new().route(
                    "/channel/delete",
                    axum::routing::post(|| async { StatusCode::ACCEPTED }),
                ),
            )
            .await
            .unwrap();
        });
        let pool = BackendPool::default();
        pool.replace(vec![Backend {
            broadcast_address: address.ip().to_string(),
            tcp_port: 4150,
            http_port: address.port(),
            node_id: 1,
        }]);
        let state = test_state(pool, 1024, 1024, None);
        let response = Router::new()
            .route("/channel/delete", axum::routing::post(kodo_delete_channel))
            .fallback(any(forward))
            .with_state(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/channel/delete?topic=events&channel=workers")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        backend.abort();
    }
}
