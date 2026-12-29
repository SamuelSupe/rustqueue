use clap::Parser;
use rustqueue_discovery::{
    is_valid_broadcast_address, run_refresh_loop_with_registry_timeouts, serve_named_with_shutdown,
    Directory, RefreshConfig,
};
use rustqueue_telemetry::routing::{discovery, kodo};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "rustqueue-discovery", version)]
struct Cli {
    #[arg(long, env = "POD_NAMESPACE", default_value = "default")]
    namespace: String,
    #[arg(
        long,
        env = "RUSTQUEUE_BROKER_SERVICE",
        default_value = "rustqueue-brokers"
    )]
    broker_service: String,
    #[arg(
        long,
        env = "RUSTQUEUE_DISCOVERY_ADDRESS",
        default_value = "0.0.0.0:4161"
    )]
    address: SocketAddr,
    #[arg(long, env = "RUSTQUEUE_DISCOVERY_BROADCAST_ADDRESS", default_value = rustqueue_discovery::DEFAULT_BROADCAST_ADDRESS)]
    broadcast_address: String,
    #[arg(long, env = "RUSTQUEUE_BROKER_HTTP_PORT", default_value_t = 4151)]
    broker_http_port: u16,
    #[arg(
        long,
        env = "RUSTQUEUE_ENDPOINT_SLICE_TIMEOUT_MS",
        default_value_t = discovery::ENDPOINT_SLICE_TIMEOUT_MS
    )]
    endpoint_slice_timeout_ms: u64,
    #[arg(long, env = "RUSTQUEUE_DISCOVERY_POLL_INTERVAL_MS", default_value_t = discovery::POLL_INTERVAL_MS)]
    poll_interval_ms: u64,
    #[arg(long, env = "RUSTQUEUE_DISCOVERY_STALE_AFTER_MS", default_value_t = discovery::STALE_AFTER_MS)]
    stale_after_ms: u64,
    #[arg(long, env = "RUSTQUEUE_DISCOVERY_REGISTRY_CONNECT_TIMEOUT_MS", default_value_t = discovery::REGISTRY_CONNECT_TIMEOUT_MS)]
    registry_connect_timeout_ms: u64,
    #[arg(long, env = "RUSTQUEUE_DISCOVERY_REGISTRY_TIMEOUT_MS", default_value_t = discovery::REGISTRY_TIMEOUT_MS)]
    registry_timeout_ms: u64,
    #[arg(long, env = "RUSTQUEUE_DISCOVERY_MAX_PARALLEL_POLLS", default_value_t = discovery::MAX_PARALLEL_POLLS)]
    max_parallel_polls: usize,
    #[arg(long, env = "RUSTQUEUE_REGISTRY_TOKEN_FILE")]
    registry_token_file: Option<PathBuf>,
    #[arg(
        long,
        env = "RUSTQUEUE_KODO_COMPATIBILITY_ENABLED",
        default_value_t = false
    )]
    kodo_compatibility_enabled: bool,
    #[arg(long, env = "RUSTQUEUE_KODO_GATEWAY_ADDRESS")]
    kodo_gateway_address: Option<String>,
    #[arg(long, env = "RUSTQUEUE_KODO_CLEANUP_ENABLED", default_value_t = false)]
    kodo_cleanup_enabled: bool,
    #[arg(
        long,
        env = "RUSTQUEUE_WEBSOCKET_ALLOWED_ORIGINS",
        value_delimiter = ','
    )]
    websocket_allowed_origins: Vec<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let cli = Cli::parse();
    if cli.broker_http_port == 0 {
        anyhow::bail!("broker HTTP port must be greater than zero");
    }
    if rustqueue_telemetry::has_invalid_allowed_origin(&cli.websocket_allowed_origins) {
        anyhow::bail!(
            "WebSocket allowed origins must be exact HTTP origins without paths or wildcards"
        );
    }
    if cli.kodo_cleanup_enabled {
        anyhow::bail!(
            "Kodo automatic cleanup is disabled until cluster-wide atomic deletion is available"
        );
    }
    if cli.kodo_compatibility_enabled {
        let gateway_address = cli
            .kodo_gateway_address
            .as_deref()
            .map(str::trim)
            .filter(|address| !address.is_empty())
            .ok_or_else(|| {
                anyhow::anyhow!("Kodo Gateway address is required and cannot be empty")
            })?;
        if !is_valid_broadcast_address(gateway_address) {
            anyhow::bail!("Kodo Gateway address must be a valid hostname or IP literal");
        }
    } else if cli.kodo_cleanup_enabled || cli.kodo_gateway_address.is_some() {
        anyhow::bail!("Kodo cleanup and Gateway address require Kodo compatibility");
    }
    let directory = Directory::default();
    if cli.kodo_compatibility_enabled {
        directory.configure_kodo(
            cli.kodo_gateway_address
                .map(|address| {
                    let address = address.trim().to_owned();
                    (0..kodo::SHARDS)
                        .map(|ordinal| {
                            rustqueue_discovery::Producer::gateway(address.clone(), ordinal)
                        })
                        .collect()
                })
                .expect("validated Kodo Gateway address"),
            cli.kodo_cleanup_enabled,
        );
    }
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut refresh = Box::pin(run_refresh_loop_with_registry_timeouts(
        directory.clone(),
        RefreshConfig {
            namespace: cli.namespace,
            service_name: cli.broker_service,
            fallback_http_port: cli.broker_http_port,
            poll_interval: Duration::from_millis(cli.poll_interval_ms),
            endpoint_slice_timeout: Duration::from_millis(cli.endpoint_slice_timeout_ms),
            stale_after: Duration::from_millis(cli.stale_after_ms),
            registry_token_file: cli.registry_token_file,
            max_parallel_polls: cli.max_parallel_polls,
        },
        shutdown_rx.clone(),
        Duration::from_millis(cli.registry_connect_timeout_ms),
        Duration::from_millis(cli.registry_timeout_ms),
    ));
    let mut http_shutdown = shutdown_rx.clone();
    let mut api = Box::pin(serve_named_with_shutdown(
        cli.address,
        cli.broadcast_address,
        directory,
        cli.websocket_allowed_origins,
        async move {
            if *http_shutdown.borrow() {
                return;
            }
            while http_shutdown.changed().await.is_ok() {
                if *http_shutdown.borrow() {
                    return;
                }
            }
        },
    ));
    let outcome = tokio::select! {
        result = &mut refresh => result,
        result = &mut api => result,
        _ = shutdown_signal() => {
            tracing::info!("discovery shutdown signal received");
            let _ = shutdown_tx.send(true);
            let _ = tokio::time::timeout(Duration::from_secs(10), async {
                let _ = tokio::join!(&mut refresh, &mut api);
            })
            .await;
            Ok(())
        }
    };
    let _ = shutdown_tx.send(true);
    outcome
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
