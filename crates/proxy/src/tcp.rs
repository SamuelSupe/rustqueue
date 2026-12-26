#[path = "tcp/gateway.rs"]
mod gateway;

use crate::backend::BackendPool;
use crate::metrics::ProxyMetrics;
use rand::Rng;
use rustqueue_protocol::{Command, MAX_IDENTIFY_BODY_BYTES, MAX_MPUB_MESSAGES};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;

pub(crate) const MAX_CONTROL_BODY_BYTES: usize = 1024 * 1024;
const IDENTIFY_WORKING_SET_COPIES: usize = 3;
const IDENTIFY_FIXED_WORKING_BYTES: usize = 4096;
const MPUB_MESSAGE_WORKING_BYTES: usize = 128;

fn command_working_set(command: &Command, bytes: usize) -> usize {
    match command {
        Command::Identify => bytes
            .saturating_mul(IDENTIFY_WORKING_SET_COPIES)
            .saturating_add(IDENTIFY_FIXED_WORKING_BYTES),
        Command::MultiPublish { .. } => {
            bytes.saturating_add(MAX_MPUB_MESSAGES.saturating_mul(MPUB_MESSAGE_WORKING_BYTES))
        }
        _ => bytes,
    }
}

pub(crate) fn maximum_gateway_working_set(
    max_message_bytes: usize,
    max_body_bytes: usize,
) -> usize {
    command_working_set(&Command::Identify, MAX_IDENTIFY_BODY_BYTES)
        .max(command_working_set(
            &Command::MultiPublish {
                topic: String::new(),
            },
            max_body_bytes,
        ))
        .max(max_message_bytes)
}

pub struct Limits {
    pub max_connections: usize,
    pub max_connection_age: Duration,
    pub terminate_producer_protocol: bool,
    pub max_message_bytes: usize,
    pub max_body_bytes: usize,
    pub command_timeout: Duration,
    pub inflight_bytes: Arc<Semaphore>,
}

pub async fn serve(
    address: SocketAddr,
    pool: BackendPool,
    limits: Limits,
    metrics: ProxyMetrics,
    mut shutdown: watch::Receiver<bool>,
    shutdown_grace: Duration,
) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(address).await?;
    let connections = Arc::new(Semaphore::new(limits.max_connections));
    let mut sessions = JoinSet::new();
    tracing::info!(%address, "producer TCP proxy listening");
    loop {
        let accepted = tokio::select! {
            result = listener.accept() => match result {
                Ok(pair) => Some(pair),
                Err(error) => {
                    handle_accept_error(&error).await;
                    None
                }
            },
            result = sessions.join_next(), if !sessions.is_empty() => {
                log_session_result(result);
                None
            }
            _ = shutdown.changed() => break,
        };
        let Some((mut client, peer)) = accepted else {
            continue;
        };
        if *shutdown.borrow() {
            break;
        }
        let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
            tracing::debug!(%peer, "rejecting producer because proxy connection limit is reached");
            continue;
        };
        let metrics = metrics.clone();
        if limits.terminate_producer_protocol {
            let pool = pool.clone();
            let gateway_limits = gateway::Limits {
                max_message_bytes: limits.max_message_bytes,
                max_body_bytes: limits.max_body_bytes,
                command_timeout: limits.command_timeout,
                inflight_bytes: Arc::clone(&limits.inflight_bytes),
            };
            let session_shutdown = shutdown.clone();
            sessions.spawn(async move {
                let _permit = permit;
                let _ = client.set_nodelay(true);
                if let Err(error) =
                    gateway::run(client, pool, gateway_limits, metrics, session_shutdown).await
                {
                    tracing::debug!(%peer, %error, "producer Gateway session closed");
                }
            });
            continue;
        }
        let Some(backend) = pool.lease() else {
            tracing::debug!(%peer, "rejecting producer because no broker is ready");
            continue;
        };
        let connection_age = jittered_connection_age(limits.max_connection_age);
        let mut tunnel_shutdown = shutdown.clone();
        sessions.spawn(async move {
            let _permit = permit;
            let _backend_lease = backend;
            let mut invalidation = _backend_lease.invalidation();
            let connect_timer = metrics.backend.timer();
            let connect = tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut tunnel_shutdown) => return,
                result = tokio::time::timeout(
                    Duration::from_secs(2),
                    tokio::net::TcpStream::connect(_backend_lease.tcp_address()),
                ) => result,
            };
            match connect {
                Ok(Ok(mut broker)) => {
                    drop(connect_timer);
                    let _ = client.set_nodelay(true);
                    let _ = broker.set_nodelay(true);
                    let tunnel = tokio::io::copy_bidirectional(&mut client, &mut broker);
                    tokio::select! {
                        result = tunnel => {
                            if let Err(error) = result {
                                tracing::debug!(%peer, %error, "producer TCP proxy closed");
                            }
                        }
                        _ = wait_for_shutdown(&mut tunnel_shutdown) => {
                            tracing::debug!(
                                %peer,
                                node_id = _backend_lease.node_id,
                                "closing producer tunnel on proxy shutdown"
                            );
                        }
                        _ = invalidation.changed() => {
                            metrics.tcp_connection_rotations.fetch_add(1, Ordering::Relaxed);
                            tracing::debug!(
                                %peer,
                                node_id = _backend_lease.node_id,
                                "closing producer tunnel because backend left discovery"
                            );
                        }
                        _ = async {
                            if let Some(connection_age) = connection_age {
                                tokio::time::sleep(connection_age).await;
                            } else {
                                std::future::pending::<()>().await;
                            }
                        } => {
                            metrics.tcp_connection_rotations.fetch_add(1, Ordering::Relaxed);
                            tracing::debug!(
                                %peer,
                                node_id = _backend_lease.node_id,
                                max_age_seconds = connection_age.map_or(0, |age| age.as_secs()),
                                "rotating producer TCP connection"
                            );
                        }
                    }
                }
                Ok(Err(error)) => {
                    drop(connect_timer);
                    tracing::debug!(%peer, %error, node_id = _backend_lease.node_id, "broker connect failed")
                }
                Err(_) => {
                    drop(connect_timer);
                    tracing::debug!(%peer, node_id = _backend_lease.node_id, "broker connect timed out")
                }
            }
        });
    }
    tracing::info!("producer TCP proxy stopped accepting new connections");
    if tokio::time::timeout(shutdown_grace, drain_sessions(&mut sessions))
        .await
        .is_err()
    {
        tracing::warn!(
            active_sessions = sessions.len(),
            "producer TCP proxy shutdown grace expired"
        );
        sessions.abort_all();
        drain_sessions(&mut sessions).await;
    }
    Ok(())
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    while shutdown.changed().await.is_ok() {
        if *shutdown.borrow() {
            return;
        }
    }
}

fn is_per_connection_accept_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
    )
}

async fn handle_accept_error(error: &io::Error) {
    if is_per_connection_accept_error(error) {
        return;
    }
    tracing::warn!(%error, "producer TCP accept error; backing off");
    tokio::time::sleep(Duration::from_millis(50)).await;
}

async fn drain_sessions(sessions: &mut JoinSet<()>) {
    while let Some(result) = sessions.join_next().await {
        log_session_result(Some(result));
    }
}

fn log_session_result(result: Option<Result<(), tokio::task::JoinError>>) {
    if let Some(Err(error)) = result {
        tracing::warn!(%error, "producer proxy session task failed");
    }
}

fn jittered_connection_age(base: Duration) -> Option<Duration> {
    if base.is_zero() {
        return None;
    }
    let seconds = base.as_secs().max(1);
    let jitter = (seconds / 10).max(1).min(seconds);
    let lower = seconds.saturating_sub(jitter).max(1);
    let upper = seconds.saturating_add(jitter);
    Some(Duration::from_secs(
        rand::thread_rng().gen_range(lower..=upper),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::Backend;
    use tokio::io::AsyncReadExt;

    #[test]
    fn zero_age_disables_rotation() {
        assert_eq!(jittered_connection_age(Duration::ZERO), None);
    }

    #[test]
    fn connection_age_has_bounded_jitter() {
        for _ in 0..100 {
            let age = jittered_connection_age(Duration::from_secs(300)).unwrap();
            assert!((270..=330).contains(&age.as_secs()));
        }
    }

    #[test]
    fn transient_accept_errors_are_classified_for_retry() {
        assert!(is_per_connection_accept_error(&io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "aborted"
        )));
        assert!(is_per_connection_accept_error(&io::Error::new(
            io::ErrorKind::ConnectionReset,
            "reset"
        )));
        assert!(!is_per_connection_accept_error(
            &io::Error::from_raw_os_error(libc_emfile())
        ));
    }

    fn libc_emfile() -> i32 {
        #[cfg(target_os = "linux")]
        {
            24
        }
        #[cfg(not(target_os = "linux"))]
        {
            24
        }
    }

    #[tokio::test]
    async fn tcp_tunnel_closes_promptly_on_shutdown_signal() {
        let backend_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = backend_listener.local_addr().unwrap();
        let backend_task = tokio::spawn(async move {
            let (mut sock, _) = backend_listener.accept().await.unwrap();
            let mut buf = [0u8; 16];
            let _ = sock.read(&mut buf).await;
        });

        let pool = BackendPool::default();
        pool.replace(vec![Backend {
            broadcast_address: backend_addr.ip().to_string(),
            tcp_port: backend_addr.port(),
            http_port: 4151,
            node_id: 1,
        }]);

        let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = probe.local_addr().unwrap();
        drop(probe);

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let server = tokio::spawn(serve(
            proxy_addr,
            pool,
            Limits {
                max_connections: 16,
                max_connection_age: Duration::ZERO,
                terminate_producer_protocol: false,
                max_message_bytes: 1024,
                max_body_bytes: 1024,
                command_timeout: Duration::from_secs(5),
                inflight_bytes: Arc::new(Semaphore::new(4096)),
            },
            ProxyMetrics::default(),
            shutdown_rx,
            Duration::from_secs(10),
        ));

        let mut client = None;
        for _ in 0..50 {
            if let Ok(stream) = tokio::net::TcpStream::connect(proxy_addr).await {
                client = Some(stream);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let mut client = client.expect("connected to proxy TCP");
        tokio::time::sleep(Duration::from_millis(30)).await;

        let started = std::time::Instant::now();
        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("proxy TCP shutdown must not wait full shutdown_grace")
            .unwrap()
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        let mut buf = [0u8; 1];
        let _ = client.read(&mut buf).await;
        backend_task.abort();
    }
}
