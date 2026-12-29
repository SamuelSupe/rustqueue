use crate::Directory;
use axum::body::Body;
use axum::extract::{Query, State};
use axum::http::{header, HeaderValue, Request};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::timeout::RequestBodyTimeoutLayer;

pub const DEFAULT_BROADCAST_ADDRESS: &str = "rustqueue-discovery";
const MAX_HTTP_CONNECTIONS: usize = 1024;
const HTTP_HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const HTTP_BODY_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Deserialize)]
struct TopicQuery {
    topic: String,
}

#[derive(Deserialize)]
struct ChannelQuery {
    topic: String,
    channel: String,
}

pub fn router(directory: Directory) -> Router {
    router_with_origins(directory, &[])
}

pub fn router_with_origins(directory: Directory, allowed_origins: &[String]) -> Router {
    router_with_endpoint(
        directory,
        allowed_origins,
        DEFAULT_BROADCAST_ADDRESS.to_owned(),
        4161,
    )
}

fn router_with_endpoint(
    directory: Directory,
    allowed_origins: &[String],
    broadcast_address: String,
    http_port: u16,
) -> Router {
    let lookup_route = if allowed_origins.is_empty() {
        get(lookup)
    } else {
        let origins = allowed_origins
            .iter()
            .filter_map(|origin| HeaderValue::from_str(origin).ok())
            .collect::<Vec<_>>();
        get(lookup).layer(
            CorsLayer::new()
                .allow_origin(AllowOrigin::list(origins))
                .allow_methods([axum::http::Method::GET])
                .allow_headers([header::ACCEPT])
                .max_age(Duration::from_secs(600)),
        )
    };
    Router::new()
        .route("/ping", get(|| async { "OK" }))
        .route(
            "/info",
            get(move |State(directory)| info(directory, broadcast_address, http_port)),
        )
        .route("/lookup", lookup_route)
        .route("/topics", get(topics))
        .route("/channels", get(channels))
        .route("/nodes", get(nodes))
        .route("/channel/delete", post(delete_channel))
        .route("/v1/publishers/head", get(publishers_head))
        .route("/v1/publishers", get(publishers))
        .route("/v1/brokers", get(brokers))
        .route("/v1/health", get(health))
        .route("/metrics", get(prometheus))
        .layer(middleware::from_fn(nsq_content_negotiation))
        .layer(RequestBodyTimeoutLayer::new(HTTP_BODY_TIMEOUT))
        .with_state(directory)
}

async fn prometheus(State(directory): State<Directory>) -> String {
    let mut output = directory.metrics().render();
    output.push_str(
        "# HELP rustqueue_discovery_source_ready Whether the Kubernetes and Broker registry source is fresh.\n\
# TYPE rustqueue_discovery_source_ready gauge\n\
# HELP rustqueue_discovery_lookup_ready Whether lookup responses have a complete compatible Broker inventory.\n\
# TYPE rustqueue_discovery_lookup_ready gauge\n\
# HELP rustqueue_discovery_brokers Number of consume-ready Brokers in the current inventory.\n\
# TYPE rustqueue_discovery_brokers gauge\n\
# HELP rustqueue_discovery_publishers Number of publish-ready Brokers in the current inventory.\n\
# TYPE rustqueue_discovery_publishers gauge\n",
    );
    output.push_str(&format!(
        "rustqueue_discovery_source_ready {}\n\
rustqueue_discovery_lookup_ready {}\n\
rustqueue_discovery_brokers {}\n\
rustqueue_discovery_publishers {}\n",
        u8::from(directory.source_ready()),
        u8::from(directory.lookup_ready()),
        directory.broker_count(),
        directory.publisher_count(),
    ));
    output
}

async fn nsq_content_negotiation(request: Request<Body>, next: Next) -> Response {
    let v1 = request
        .headers()
        .get(header::ACCEPT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value.contains("application/vnd.nsq") && value.contains("version=1.0")
        });
    let mut response = next.run(request).await;
    if v1 {
        response.headers_mut().insert(
            "x-nsq-content-type",
            HeaderValue::from_static("nsq; version=1.0"),
        );
    }
    response
}

pub async fn serve(
    address: SocketAddr,
    directory: Directory,
    allowed_origins: Vec<String>,
) -> anyhow::Result<()> {
    serve_with_shutdown(
        address,
        directory,
        allowed_origins,
        std::future::pending::<()>(),
    )
    .await
}

pub async fn serve_with_shutdown<F>(
    address: SocketAddr,
    directory: Directory,
    allowed_origins: Vec<String>,
    shutdown: F,
) -> anyhow::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    serve_named_with_shutdown(
        address,
        DEFAULT_BROADCAST_ADDRESS.to_owned(),
        directory,
        allowed_origins,
        shutdown,
    )
    .await
}

/// Advertise the configured Discovery service name and the bound HTTP port
/// independently of Broker addresses returned by lookup.
pub async fn serve_named_with_shutdown<F>(
    address: SocketAddr,
    broadcast_address: String,
    directory: Directory,
    allowed_origins: Vec<String>,
    shutdown: F,
) -> anyhow::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    anyhow::ensure!(
        crate::is_valid_broadcast_address(&broadcast_address),
        "Discovery broadcast address must be a valid hostname or IP literal"
    );
    let listener = TcpListener::bind(address).await?;
    let address = listener.local_addr()?;
    tracing::info!(%address, "RustQueue discovery API listening");
    let bounded = BoundedHttpListener::new(
        listener,
        MAX_HTTP_CONNECTIONS,
        HTTP_HEADER_TIMEOUT,
        HTTP_IDLE_TIMEOUT,
    );
    axum::serve(
        bounded,
        router_with_endpoint(
            directory,
            &allowed_origins,
            broadcast_address,
            address.port(),
        ),
    )
    .with_graceful_shutdown(shutdown)
    .await?;
    Ok(())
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
                            "rejecting discovery HTTP connection because limit is reached"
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
                Err(error) => handle_accept_error(&error).await,
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

async fn handle_accept_error(error: &io::Error) {
    if matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
    ) {
        return;
    }
    tracing::warn!(%error, "discovery HTTP accept error; retrying");
    tokio::time::sleep(Duration::from_millis(50)).await;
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

async fn info(directory: Directory, broadcast_address: String, http_port: u16) -> Json<Value> {
    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "broadcast_address": broadcast_address,
        "hostname": broadcast_address,
        "tcp_port": 0,
        "http_port": http_port,
        "broker_count": directory.broker_count(),
    }))
}

async fn lookup(State(directory): State<Directory>, Query(query): Query<TopicQuery>) -> Response {
    // A Broker outage must not block consumers from discovering the remaining
    // topic shards. The complete-inventory signal is still exposed for
    // monitoring and gates operations that require all three Brokers.
    if !directory.source_ready() {
        return source_unavailable();
    }
    Json(json!({
        "channels": directory.channels(&query.topic),
        "producers": directory.producers(Some(&query.topic)),
    }))
    .into_response()
}

async fn topics(State(directory): State<Directory>) -> Response {
    if !directory.source_ready() {
        return source_unavailable();
    }
    Json(json!({"topics": directory.topics()})).into_response()
}

async fn channels(State(directory): State<Directory>, Query(query): Query<TopicQuery>) -> Response {
    if !directory.source_ready() {
        return source_unavailable();
    }
    Json(json!({"channels": directory.channels(&query.topic)})).into_response()
}

async fn nodes(State(directory): State<Directory>) -> Response {
    if !directory.source_ready() || !directory.kodo_nodes_ready() {
        return source_unavailable();
    }
    Json(json!({"producers": directory.node_producers()})).into_response()
}

async fn publishers(State(directory): State<Directory>) -> Response {
    if !directory.source_ready() {
        return source_unavailable();
    }
    let (revision, producers) = directory.publisher_snapshot();
    Json(json!({
        "revision": revision,
        "producers": producers,
    }))
    .into_response()
}

async fn publishers_head(State(directory): State<Directory>) -> Response {
    if !directory.source_ready() {
        return source_unavailable();
    }
    let (revision, broker_count) = directory.publisher_head();
    Json(json!({
        "revision": revision,
        "broker_count": broker_count,
    }))
    .into_response()
}

async fn brokers(State(directory): State<Directory>) -> Response {
    if !directory.source_ready() {
        return source_unavailable();
    }
    let (revision, producers) = directory.broker_snapshot();
    Json(json!({
        "revision": revision,
        "producers": producers,
    }))
    .into_response()
}

fn source_unavailable() -> Response {
    (
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"message": "discovery source is not ready"})),
    )
        .into_response()
}

async fn delete_channel(
    State(directory): State<Directory>,
    Query(query): Query<ChannelQuery>,
) -> Response {
    if !directory.kodo_cleanup_enabled() {
        return (
            axum::http::StatusCode::NOT_FOUND,
            "E_NOT_FOUND Kodo cleanup compatibility is disabled",
        )
            .into_response();
    }
    if query.topic.is_empty() || query.channel.is_empty() {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            "E_BAD_REQUEST topic and channel are required",
        )
            .into_response();
    }
    if directory.broker_count() != rustqueue_telemetry::routing::kodo::SHARDS {
        return (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE Kodo cleanup requires all three Brokers",
        )
            .into_response();
    }
    "OK".into_response()
}

async fn health(State(directory): State<Directory>) -> Response {
    let ready = directory.source_ready();
    (
        if ready {
            axum::http::StatusCode::OK
        } else {
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        },
        Json(json!({
            "status": if ready { "ready" } else { "source-unavailable" },
            "broker_count": directory.broker_count(),
            "lookup_ready": directory.lookup_ready()
        })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Producer;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    #[tokio::test]
    async fn info_advertises_the_discovery_endpoint_and_preserves_the_default() {
        for (app, host, port) in [
            (router(Directory::default()), "rustqueue-discovery", 4161),
            (
                router_with_endpoint(Directory::default(), &[], "orders-discovery".into(), 14161),
                "orders-discovery",
                14161,
            ),
        ] {
            let response = app
                .oneshot(Request::builder().uri("/info").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), axum::http::StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            let value: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(value["hostname"], host);
            assert_eq!(value["broadcast_address"], host);
            assert_eq!(value["http_port"], port);
            assert_eq!(value["tcp_port"], 0);
        }
    }

    #[tokio::test]
    async fn lookup_shape_matches_nsqlookupd() {
        let directory = Directory::default();
        directory.configure_source_health(std::time::Duration::from_secs(5));
        directory.mark_source_success();
        let response = router(directory)
            .oneshot(
                Request::builder()
                    .uri("/lookup?topic=events")
                    .header("accept", "application/vnd.nsq; version=1.0")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        assert_eq!(
            response.headers().get("x-nsq-content-type").unwrap(),
            "nsq; version=1.0"
        );
    }

    #[tokio::test]
    async fn nodes_use_stable_kodo_gateways_without_changing_lookup() {
        let directory = Directory::default();
        directory.configure_kodo(
            (0..3)
                .map(|ordinal| Producer::gateway("gateway".into(), ordinal))
                .collect(),
            false,
        );
        directory.configure_source_health(std::time::Duration::from_secs(5));
        directory.mark_source_success();
        let response = router(directory)
            .oneshot(
                Request::builder()
                    .uri("/nodes")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&body).unwrap();
        let producers = value["producers"].as_array().unwrap();
        assert_eq!(producers.len(), 3);
        assert!(producers
            .iter()
            .all(|producer| producer["broadcast_address"] == "gateway"));
        assert_eq!(
            producers
                .iter()
                .map(|producer| producer["tcp_port"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            vec![4150, 4152, 4153]
        );
        assert_eq!(
            producers
                .iter()
                .map(|producer| producer["http_port"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            vec![4151, 4154, 4155]
        );
    }

    #[tokio::test]
    async fn kodo_lookup_serves_healthy_shards_while_inventory_is_incomplete() {
        let directory = Directory::default();
        directory.configure_source_health(std::time::Duration::from_secs(5));
        directory.configure_kodo(
            (0..3)
                .map(|ordinal| Producer::gateway("gateway".into(), ordinal))
                .collect(),
            false,
        );
        for node_id in 1..=2 {
            let endpoint = crate::BrokerEndpoint {
                address: format!("127.0.0.{node_id}").parse().unwrap(),
                http_port: 4151,
            };
            directory.observe(
                endpoint,
                crate::BrokerRegistry {
                    format: 7,
                    revision: node_id,
                    node_id,
                    ready: true,
                    publish_ready: true,
                    consume_ready: true,
                    broadcast_address: format!("broker-{node_id}"),
                    tcp_port: 4150,
                    http_port: 4151,
                    stored_messages: 0,
                    depth: 0,
                    in_flight: 0,
                    topics: vec![crate::RegistryTopic {
                        name: "events".into(),
                        paused: false,
                        channels: vec!["workers".into()],
                        stored_messages: 0,
                    }],
                    compatibility: None,
                },
            );
        }
        directory.mark_source_success();

        let lookup = router(directory.clone())
            .oneshot(
                Request::builder()
                    .uri("/lookup?topic=events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(lookup.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(lookup.into_body(), usize::MAX)
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["producers"].as_array().unwrap().len(), 2);
        assert!(!directory.lookup_ready());
        let nodes = router(directory.clone())
            .oneshot(
                Request::builder()
                    .uri("/nodes")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(nodes.status(), axum::http::StatusCode::OK);

        let endpoint = crate::BrokerEndpoint {
            address: "127.0.0.3".parse().unwrap(),
            http_port: 4151,
        };
        directory.observe(
            endpoint,
            crate::BrokerRegistry {
                format: 7,
                revision: 3,
                node_id: 3,
                ready: true,
                publish_ready: true,
                consume_ready: true,
                broadcast_address: "broker-3".into(),
                tcp_port: 4150,
                http_port: 4151,
                stored_messages: 0,
                depth: 0,
                in_flight: 0,
                topics: vec![crate::RegistryTopic {
                    name: "events".into(),
                    paused: false,
                    channels: vec!["workers".into()],
                    stored_messages: 0,
                }],
                compatibility: None,
            },
        );
        let lookup = router(directory.clone())
            .oneshot(
                Request::builder()
                    .uri("/lookup?topic=events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(lookup.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(lookup.into_body(), usize::MAX)
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["producers"].as_array().unwrap().len(), 3);
        assert!(directory.lookup_ready());
    }

    #[tokio::test]
    async fn nodes_and_health_fail_closed_until_the_source_is_ready() {
        let directory = Directory::default();
        directory.configure_source_health(std::time::Duration::from_secs(5));
        directory.configure_kodo(Vec::new(), false);
        for uri in [
            "/nodes",
            "/lookup?topic=events",
            "/topics",
            "/channels?topic=events",
            "/v1/publishers/head",
            "/v1/publishers",
            "/v1/brokers",
            "/v1/health",
        ] {
            let response = router(directory.clone())
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                axum::http::StatusCode::SERVICE_UNAVAILABLE
            );
        }
        directory.mark_source_success();
        let response = router(directory)
            .oneshot(
                Request::builder()
                    .uri("/v1/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
    }

    #[tokio::test]
    async fn cleanup_fails_closed_without_the_complete_broker_inventory() {
        let directory = Directory::default();
        directory.configure_kodo(
            (0..3)
                .map(|ordinal| Producer::gateway(format!("gateway-{ordinal}"), ordinal))
                .collect(),
            true,
        );
        let response = router(directory)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/channel/delete?topic=events&channel=workers")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[tokio::test]
    async fn metrics_expose_source_and_lookup_readiness() {
        let directory = Directory::default();
        directory.configure_source_health(std::time::Duration::from_secs(5));
        directory.mark_source_success();
        let response = router(directory)
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert!(body.contains("rustqueue_discovery_source_ready 1\n"));
        assert!(body.contains("rustqueue_discovery_lookup_ready 1\n"));
    }

    #[tokio::test]
    async fn slowloris_incomplete_headers_time_out_and_connection_cap_enforced() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let bounded = BoundedHttpListener::new(
            listener,
            1,
            Duration::from_millis(80),
            Duration::from_secs(5),
        );
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            axum::serve(bounded, router(Directory::default()))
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

        // While the single permit is held, a second connection is dropped immediately.
        tokio::time::sleep(Duration::from_millis(15)).await;
        let mut rejected = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 16];
        let rejected_read =
            tokio::time::timeout(Duration::from_millis(200), rejected.read(&mut buf))
                .await
                .unwrap();
        assert!(matches!(rejected_read, Ok(0) | Err(_)));

        // The slowloris client is closed once header_timeout fires.
        let slow_read = tokio::time::timeout(Duration::from_millis(500), slow.read(&mut buf))
            .await
            .unwrap();
        assert!(matches!(slow_read, Ok(0) | Err(_)));

        let _ = shutdown_tx.send(());
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
    }
}
