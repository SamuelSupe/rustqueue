use crate::{BrokerEndpoint, BrokerRegistry, BrokerRegistryHead, Directory};
use anyhow::Context;
use futures::stream::{FuturesUnordered, StreamExt};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use kube::api::{Api, ListParams};
use kube::Client;
use rustqueue_telemetry::routing::discovery;
use std::collections::BTreeSet;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{watch, Semaphore};

const MAX_HEAD_BYTES: usize = 64 * 1024;
const MAX_REGISTRY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct RefreshConfig {
    pub namespace: String,
    pub service_name: String,
    pub fallback_http_port: u16,
    pub poll_interval: Duration,
    pub endpoint_slice_timeout: Duration,
    pub stale_after: Duration,
    pub registry_token_file: Option<PathBuf>,
    pub max_parallel_polls: usize,
}

pub async fn run_refresh_loop(directory: Directory, config: RefreshConfig) -> anyhow::Result<()> {
    let (_tx, shutdown) = watch::channel(false);
    run_refresh_loop_with_shutdown(directory, config, shutdown).await
}

pub async fn run_refresh_loop_with_shutdown(
    directory: Directory,
    config: RefreshConfig,
    shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    run_refresh_loop_with_registry_timeouts(
        directory,
        config,
        shutdown,
        Duration::from_millis(discovery::REGISTRY_CONNECT_TIMEOUT_MS),
        Duration::from_millis(discovery::REGISTRY_TIMEOUT_MS),
    )
    .await
}

/// The registry deadlines apply to each HTTP request. EndpointSlice listing
/// uses its own deadline in `RefreshConfig`.
pub async fn run_refresh_loop_with_registry_timeouts(
    directory: Directory,
    config: RefreshConfig,
    mut shutdown: watch::Receiver<bool>,
    registry_connect_timeout: Duration,
    registry_timeout: Duration,
) -> anyhow::Result<()> {
    discovery::validate(
        config.poll_interval,
        config.stale_after,
        config.endpoint_slice_timeout,
        registry_connect_timeout,
        registry_timeout,
        config.max_parallel_polls,
    )
    .map_err(anyhow::Error::msg)?;
    directory.configure_source_health(config.stale_after);
    let client = Client::try_default()
        .await
        .context("create Kubernetes client")?;
    let api: Api<EndpointSlice> = Api::namespaced(client, &config.namespace);
    let http = reqwest::Client::builder()
        .connect_timeout(registry_connect_timeout)
        .timeout(registry_timeout)
        .pool_idle_timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let selector = format!("kubernetes.io/service-name={}", config.service_name);
    let mut interval = tokio::time::interval(config.poll_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
                continue;
            }
            _ = interval.tick() => {}
        }
        let cycle_started = Instant::now();
        let _refresh_timer = directory.metrics().refresh.timer();
        match tokio::time::timeout(
            config.endpoint_slice_timeout,
            api.list(&ListParams::default().labels(&selector)),
        )
        .await
        {
            Ok(Ok(slices)) => {
                let endpoints = endpoints_from_slices(&slices.items, config.fallback_http_port);
                let endpoints_empty = endpoints.is_empty();
                directory.replace_endpoints(endpoints);
                let token = match load_registry_token(config.registry_token_file.as_deref()).await {
                    Ok(token) => token,
                    Err(error) => {
                        tracing::warn!(%error, "registry token reload failed");
                        directory.expire_before(cycle_started.checked_sub(config.stale_after));
                        continue;
                    }
                };
                let successful_polls =
                    poll_registries(&directory, &http, &config, token.as_deref()).await;
                if endpoints_empty || successful_polls > 0 {
                    directory.mark_source_success();
                }
            }
            Ok(Err(error)) => tracing::warn!(%error, "EndpointSlice refresh failed"),
            Err(_) => {
                directory
                    .metrics()
                    .endpoint_slice_timeouts
                    .fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    timeout_ms = config.endpoint_slice_timeout.as_millis(),
                    "EndpointSlice refresh timed out"
                );
            }
        }
        directory.expire_before(cycle_started.checked_sub(config.stale_after));
    }
}

fn endpoints_from_slices(slices: &[EndpointSlice], fallback_port: u16) -> BTreeSet<BrokerEndpoint> {
    let mut result = BTreeSet::new();
    for slice in slices {
        let port = slice
            .ports
            .as_ref()
            .and_then(|ports| {
                ports
                    .iter()
                    .find(|port| port.name.as_deref() == Some("http"))
                    .or_else(|| {
                        ports
                            .iter()
                            .find(|port| port.port == Some(i32::from(fallback_port)))
                    })
                    .and_then(|port| port.port)
            })
            .and_then(|port| u16::try_from(port).ok())
            .filter(|&port| port != 0)
            .unwrap_or(fallback_port);
        if port == 0 {
            continue;
        }
        for endpoint in &slice.endpoints {
            if endpoint
                .conditions
                .as_ref()
                .and_then(|conditions| conditions.terminating)
                == Some(true)
            {
                continue;
            }
            result.extend(
                endpoint
                    .addresses
                    .iter()
                    .filter_map(|address| address.parse::<IpAddr>().ok())
                    .map(|address| BrokerEndpoint {
                        address,
                        http_port: port,
                    }),
            );
        }
    }
    result
}

async fn poll_registries(
    directory: &Directory,
    http: &reqwest::Client,
    config: &RefreshConfig,
    token: Option<&str>,
) -> usize {
    let permits = Arc::new(Semaphore::new(
        config.max_parallel_polls.min(Semaphore::MAX_PERMITS),
    ));
    let mut polls = FuturesUnordered::new();
    for endpoint in directory.endpoints() {
        let http = http.clone();
        let token = token.map(str::to_owned);
        let permits = Arc::clone(&permits);
        let metrics = directory.metrics().clone();
        let directory = directory.clone();
        polls.push(async move {
            let _permit = permits.acquire_owned().await.ok()?;
            let _timer = metrics.registry_poll.timer();
            let mut request = http.get(endpoint.registry_head_url());
            if let Some(token) = token.as_deref() {
                request = request.bearer_auth(token);
            }
            let response = request.send().await.ok()?;
            let needs_registry = if response.status() == reqwest::StatusCode::NOT_FOUND {
                true
            } else {
                let head = read_json_bounded::<BrokerRegistryHead>(
                    response.error_for_status().ok()?,
                    MAX_HEAD_BYTES,
                )
                .await?;
                directory.observe_head(&endpoint, &head)
            };
            if !needs_registry {
                return Some((endpoint, None));
            }
            let mut request = http.get(endpoint.registry_url());
            if let Some(token) = token.as_deref() {
                request = request.bearer_auth(token);
            }
            let registry = read_json_bounded::<BrokerRegistry>(
                request.send().await.ok()?.error_for_status().ok()?,
                MAX_REGISTRY_BYTES,
            )
            .await?;
            Some((endpoint, Some(registry)))
        });
    }
    let mut successful = 0;
    while let Some(observation) = polls.next().await {
        if let Some((endpoint, registry)) = observation {
            match registry {
                Some(registry) => {
                    if directory.observe(endpoint, registry) {
                        successful += 1;
                    }
                }
                None => {
                    successful += 1;
                }
            }
        }
    }
    successful
}

async fn load_registry_token(path: Option<&Path>) -> anyhow::Result<Option<String>> {
    let Some(path) = path else {
        return Ok(None);
    };
    let token = tokio::fs::read_to_string(path)
        .await
        .with_context(|| format!("read registry token file {}", path.display()))?;
    let token = token.trim();
    anyhow::ensure!(!token.is_empty(), "registry token file is empty");
    Ok(Some(token.to_owned()))
}

async fn read_json_bounded<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
    maximum: usize,
) -> Option<T> {
    rustqueue_telemetry::read_json_bounded(response, maximum)
        .await
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use k8s_openapi::api::discovery::v1::{Endpoint, EndpointConditions, EndpointPort};

    #[test]
    fn extracts_not_ready_brokers_for_drain_aware_registry_polling() {
        let slice = EndpointSlice {
            endpoints: vec![
                Endpoint {
                    addresses: vec!["10.0.0.1".into()],
                    conditions: Some(EndpointConditions {
                        ready: Some(true),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                Endpoint {
                    addresses: vec!["10.0.0.2".into()],
                    conditions: Some(EndpointConditions {
                        ready: Some(false),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
            ports: Some(vec![EndpointPort {
                name: Some("http".into()),
                port: Some(4151),
                ..Default::default()
            }]),
            ..Default::default()
        };
        let endpoints = endpoints_from_slices(&[slice], 9999);
        assert_eq!(endpoints.len(), 2);
        assert_eq!(endpoints.iter().next().unwrap().http_port, 4151);
    }

    #[test]
    fn endpoints_from_slices_ignores_non_http_first_port_and_zero_port() {
        let tcp_only = EndpointSlice {
            endpoints: vec![Endpoint {
                addresses: vec!["10.0.0.1".into()],
                ..Default::default()
            }],
            ports: Some(vec![EndpointPort {
                name: Some("tcp".into()),
                port: Some(4150),
                ..Default::default()
            }]),
            ..Default::default()
        };
        let endpoints = endpoints_from_slices(&[tcp_only], 4151);
        assert_eq!(endpoints.iter().next().unwrap().http_port, 4151);

        let zero_port = EndpointSlice {
            endpoints: vec![Endpoint {
                addresses: vec!["10.0.0.2".into()],
                ..Default::default()
            }],
            ports: Some(vec![EndpointPort {
                name: Some("http".into()),
                port: Some(0),
                ..Default::default()
            }]),
            ..Default::default()
        };
        let endpoints = endpoints_from_slices(&[zero_port], 4151);
        assert_eq!(endpoints.iter().next().unwrap().http_port, 4151);
    }

    #[tokio::test]
    async fn registry_token_file_is_reloaded_and_empty_values_fail_closed() {
        let path =
            std::env::temp_dir().join(format!("rustqueue-discovery-token-{}", std::process::id()));
        tokio::fs::write(&path, "first\n").await.unwrap();
        assert_eq!(
            load_registry_token(Some(&path)).await.unwrap().as_deref(),
            Some("first")
        );
        tokio::fs::write(&path, "second").await.unwrap();
        assert_eq!(
            load_registry_token(Some(&path)).await.unwrap().as_deref(),
            Some("second")
        );
        tokio::fs::write(&path, " \n").await.unwrap();
        assert!(load_registry_token(Some(&path)).await.is_err());
        tokio::fs::remove_file(path).await.unwrap();
    }
}
