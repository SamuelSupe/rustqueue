use crate::backend::{Backend, BackendPool};
use crate::metrics::ProxyMetrics;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;

const MAX_HEAD_BYTES: usize = 64 * 1024;
const MAX_NODES_BYTES: usize = 4 * 1024 * 1024;
const FULL_REFRESH_INTERVAL: Duration = Duration::from_secs(3);
const ROUTING_STALE_AFTER: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
struct NodesResponse {
    #[serde(default)]
    revision: u64,
    producers: Vec<Backend>,
}

#[derive(Deserialize)]
struct HeadResponse {
    revision: u64,
}

#[derive(Clone)]
struct Source {
    revision: u64,
    producers: Vec<Backend>,
    brokers: Vec<Backend>,
    seen_at: Instant,
    full_at: Instant,
}

enum RefreshOutcome {
    Updated(Source),
    Failed,
}

pub async fn run(
    publish_pool: BackendPool,
    broker_pool: BackendPool,
    addresses: Vec<String>,
    metrics: ProxyMetrics,
) -> anyhow::Result<()> {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_millis(500))
        .timeout(Duration::from_millis(1500))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut sources = BTreeMap::<String, Source>::new();
    let mut last_coherent_at = None;
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let _poll_timer = metrics.discovery_poll.timer();
        refresh_all_sources(&client, &addresses, &mut sources).await;
        sources.retain(|_, source| source.seen_at.elapsed() <= ROUTING_STALE_AFTER);
        match coherent_sources(&sources) {
            Some((producers, brokers, observed_at)) => {
                publish_pool.replace(producers);
                broker_pool.replace(brokers);
                last_coherent_at = Some(observed_at);
            }
            None if last_coherent_is_fresh(last_coherent_at, Instant::now()) => {
                tracing::debug!(
                    "retaining the last coherent routing snapshot during Discovery revision skew"
                );
            }
            None => {
                if let Some((producers, brokers, observed_at)) = quorum_or_common_sources(&sources)
                {
                    tracing::warn!(
                        replicas = sources.len(),
                        producers = producers.len(),
                        brokers = brokers.len(),
                        "discovery replicas diverged; routing via quorum/common backend intersection"
                    );
                    publish_pool.replace(producers);
                    broker_pool.replace(brokers);
                    last_coherent_at = Some(observed_at);
                } else {
                    if !sources.is_empty() {
                        tracing::debug!(
                            "active discovery replicas returned incompatible routing snapshots"
                        );
                    }
                    publish_pool.replace(Vec::new());
                    broker_pool.replace(Vec::new());
                }
            }
        }
    }
}

async fn refresh_all_sources(
    client: &reqwest::Client,
    addresses: &[String],
    sources: &mut BTreeMap<String, Source>,
) {
    let mut polls = JoinSet::new();
    for address in addresses {
        let normalized = address.trim_end_matches('/').to_owned();
        let existing = sources.get(&normalized).cloned();
        let client = client.clone();
        polls.spawn(async move {
            let outcome = refresh_source(&client, &normalized, existing).await;
            (normalized, outcome)
        });
    }
    while let Some(joined) = polls.join_next().await {
        if let Ok((address, outcome)) = joined {
            match outcome {
                RefreshOutcome::Updated(source) => {
                    sources.insert(address, source);
                }
                RefreshOutcome::Failed => {
                    // Demote immediately so an unreachable/failing replica does
                    // not linger with a stale revision and block healthy peers.
                    sources.remove(&address);
                }
            }
        }
    }
}

fn coherent_sources(
    sources: &BTreeMap<String, Source>,
) -> Option<(Vec<Backend>, Vec<Backend>, Instant)> {
    let revision = sources.values().next()?.revision;
    if sources.values().any(|source| source.revision != revision) {
        return None;
    }
    let observed_at = sources.values().map(|source| source.seen_at).min()?;
    Some((
        sources
            .values()
            .flat_map(|source| source.producers.iter().cloned())
            .collect(),
        sources
            .values()
            .flat_map(|source| source.brokers.iter().cloned())
            .collect(),
        observed_at,
    ))
}

fn quorum_or_common_sources(
    sources: &BTreeMap<String, Source>,
) -> Option<(Vec<Backend>, Vec<Backend>, Instant)> {
    if sources.is_empty() {
        return None;
    }
    // 1. Prefer a strict majority revision quorum if one exists.
    let mut counts: BTreeMap<u64, Vec<&Source>> = BTreeMap::new();
    for source in sources.values() {
        counts.entry(source.revision).or_default().push(source);
    }
    if let Some((_, group)) = counts
        .into_iter()
        .find(|(_, group)| group.len() * 2 > sources.len())
    {
        let observed_at = group.iter().map(|source| source.seen_at).min()?;
        return Some((
            group
                .iter()
                .flat_map(|source| source.producers.iter().cloned())
                .collect(),
            group
                .iter()
                .flat_map(|source| source.brokers.iter().cloned())
                .collect(),
            observed_at,
        ));
    }
    // 2. Otherwise intersect backends identically agreed upon by every active replica.
    let producers = intersect_backends(sources.values().map(|source| source.producers.as_slice()));
    let brokers = intersect_backends(sources.values().map(|source| source.brokers.as_slice()));
    if producers.is_empty() && brokers.is_empty() {
        return None;
    }
    let observed_at = sources.values().map(|source| source.seen_at).min()?;
    Some((producers, brokers, observed_at))
}

fn intersect_backends<'a>(mut sets: impl Iterator<Item = &'a [Backend]>) -> Vec<Backend> {
    let Some(first) = sets.next() else {
        return Vec::new();
    };
    let mut common: BTreeMap<u64, Backend> = first
        .iter()
        .filter(|backend| backend.is_valid())
        .map(|backend| (backend.node_id, backend.clone()))
        .collect();
    for next in sets {
        let next_map: BTreeMap<u64, &Backend> = next
            .iter()
            .filter(|backend| backend.is_valid())
            .map(|backend| (backend.node_id, backend))
            .collect();
        common.retain(|node_id, backend| next_map.get(node_id).copied() == Some(backend));
    }
    common.into_values().collect()
}

fn last_coherent_is_fresh(last_coherent_at: Option<Instant>, now: Instant) -> bool {
    last_coherent_at.is_some_and(|observed_at| {
        now.saturating_duration_since(observed_at) <= ROUTING_STALE_AFTER
    })
}

async fn refresh_source(
    client: &reqwest::Client,
    address: &str,
    existing: Option<Source>,
) -> RefreshOutcome {
    let head_url = format!("{address}/v1/publishers/head");
    let head = match client.get(head_url).send().await {
        Ok(response) if response.status() == reqwest::StatusCode::NOT_FOUND => None,
        Ok(response) => match response.error_for_status() {
            Ok(response) => match read_json_bounded::<HeadResponse>(response, MAX_HEAD_BYTES).await
            {
                Ok(head) => Some(head),
                Err(error) => {
                    tracing::debug!(%error, "discovery head response was invalid");
                    return RefreshOutcome::Failed;
                }
            },
            Err(error) => {
                tracing::debug!(%error, "discovery head returned an error");
                return RefreshOutcome::Failed;
            }
        },
        Err(error) => {
            tracing::debug!(%error, "discovery head request failed");
            return RefreshOutcome::Failed;
        }
    };
    let now = Instant::now();
    if let (Some(head), Some(mut source)) = (&head, existing) {
        if source_is_current(&source, head.revision, now) {
            source.seen_at = now;
            return RefreshOutcome::Updated(source);
        }
    }
    let nodes = match fetch_nodes(client, &format!("{address}/v1/publishers")).await {
        Ok(nodes) => nodes,
        Err(error) => {
            tracing::debug!(%error, "discovery publishers response was invalid");
            return RefreshOutcome::Failed;
        }
    };
    let broker_nodes = match fetch_optional_nodes(client, &format!("{address}/v1/brokers")).await {
        Ok(nodes) => nodes,
        Err(error) => {
            tracing::debug!(%error, "discovery brokers response was invalid");
            return RefreshOutcome::Failed;
        }
    };
    if nodes.producers.iter().any(|backend| !backend.is_valid())
        || broker_nodes
            .as_ref()
            .is_some_and(|nodes| nodes.producers.iter().any(|backend| !backend.is_valid()))
    {
        tracing::warn!(%address, "rejecting discovery snapshot containing invalid backend");
        return RefreshOutcome::Failed;
    }
    let Some(revision) = coherent_revision(head.as_ref(), &nodes, broker_nodes.as_ref()) else {
        tracing::debug!("discovery routing snapshot revisions did not match");
        return RefreshOutcome::Failed;
    };
    let brokers = broker_nodes
        .map(|nodes| nodes.producers)
        .unwrap_or_else(|| nodes.producers.clone());
    RefreshOutcome::Updated(Source {
        revision,
        producers: nodes.producers,
        brokers,
        seen_at: now,
        full_at: now,
    })
}

async fn fetch_nodes(client: &reqwest::Client, url: &str) -> anyhow::Result<NodesResponse> {
    let response = client.get(url).send().await?.error_for_status()?;
    read_json_bounded(response, MAX_NODES_BYTES).await
}

async fn fetch_optional_nodes(
    client: &reqwest::Client,
    url: &str,
) -> anyhow::Result<Option<NodesResponse>> {
    let response = client.get(url).send().await?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    Ok(Some(
        read_json_bounded(response.error_for_status()?, MAX_NODES_BYTES).await?,
    ))
}

fn source_is_current(source: &Source, revision: u64, now: Instant) -> bool {
    source.revision == revision
        && now.saturating_duration_since(source.full_at) < FULL_REFRESH_INTERVAL
}

fn coherent_revision(
    head: Option<&HeadResponse>,
    publishers: &NodesResponse,
    brokers: Option<&NodesResponse>,
) -> Option<u64> {
    let revision = head.map_or(publishers.revision, |head| head.revision);
    (publishers.revision == revision && brokers.is_none_or(|brokers| brokers.revision == revision))
        .then_some(revision)
}

use rustqueue_telemetry::read_json_bounded;

#[cfg(test)]
mod tests {
    use super::*;

    fn backend(node_id: u64) -> Backend {
        Backend {
            broadcast_address: format!("broker-{node_id}"),
            tcp_port: 4150,
            http_port: 4151,
            node_id,
        }
    }

    fn source(now: Instant) -> Source {
        Source {
            revision: 7,
            producers: Vec::new(),
            brokers: Vec::new(),
            seen_at: now,
            full_at: now,
        }
    }

    #[test]
    fn matching_revision_is_periodically_refreshed_in_full() {
        let now = Instant::now();
        let source = source(now);

        assert!(source_is_current(
            &source,
            7,
            now + FULL_REFRESH_INTERVAL - Duration::from_millis(1)
        ));
        assert!(!source_is_current(&source, 7, now + FULL_REFRESH_INTERVAL));
        assert!(!source_is_current(&source, 8, now));
    }

    #[test]
    fn mixed_discovery_revisions_are_rejected() {
        let publishers = NodesResponse {
            revision: 7,
            producers: Vec::new(),
        };
        let brokers = NodesResponse {
            revision: 8,
            producers: Vec::new(),
        };
        assert_eq!(
            coherent_revision(
                Some(&HeadResponse { revision: 7 }),
                &publishers,
                Some(&brokers)
            ),
            None
        );
        assert_eq!(
            coherent_revision(Some(&HeadResponse { revision: 7 }), &publishers, None),
            Some(7)
        );
    }

    #[test]
    fn active_discovery_replicas_must_agree_before_routing() {
        let now = Instant::now();
        let mut sources = BTreeMap::from([
            ("first".into(), source(now)),
            ("second".into(), source(now)),
        ]);
        assert!(coherent_sources(&sources).is_some());

        sources.get_mut("second").unwrap().revision = 8;
        assert!(coherent_sources(&sources).is_none());

        sources.remove("second");
        assert!(coherent_sources(&sources).is_some());
    }

    #[test]
    fn diverged_discovery_replicas_fall_back_to_quorum_or_common_backends() {
        let now = Instant::now();
        let b1 = backend(1);
        let b2 = backend(2);
        let b3 = backend(3);
        let sources = BTreeMap::from([
            (
                "d1".into(),
                Source {
                    revision: 10,
                    producers: vec![b1.clone(), b2.clone(), b3.clone()],
                    brokers: vec![b1.clone(), b2.clone(), b3.clone()],
                    seen_at: now,
                    full_at: now,
                },
            ),
            (
                "d2".into(),
                Source {
                    revision: 11,
                    producers: vec![b1.clone(), b2.clone()],
                    brokers: vec![b1.clone(), b2.clone()],
                    seen_at: now,
                    full_at: now,
                },
            ),
        ]);
        assert!(coherent_sources(&sources).is_none());
        let (producers, brokers, _) = quorum_or_common_sources(&sources).unwrap();
        assert_eq!(producers, vec![b1.clone(), b2.clone()]);
        assert_eq!(brokers, vec![b1.clone(), b2.clone()]);

        // With 3 replicas and 2 agreeing on revision 10, strict quorum wins.
        let mut three = sources;
        three.insert(
            "d3".into(),
            Source {
                revision: 10,
                producers: vec![b1.clone(), b2.clone(), b3.clone()],
                brokers: vec![b1.clone(), b2.clone(), b3.clone()],
                seen_at: now,
                full_at: now,
            },
        );
        let (producers, _, _) = quorum_or_common_sources(&three).unwrap();
        let ids: std::collections::BTreeSet<u64> = producers.iter().map(|b| b.node_id).collect();
        assert_eq!(ids, [1, 2, 3].into_iter().collect());
    }

    #[tokio::test]
    async fn concurrent_discovery_polling_keeps_healthy_replica_fresh_when_peer_is_slow() {
        use axum::routing::get;
        use axum::{Json, Router};
        use serde_json::json;

        let healthy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let healthy_addr = healthy_listener.local_addr().unwrap();
        let healthy = tokio::spawn(async move {
            axum::serve(
                healthy_listener,
                Router::new()
                    .route("/v1/publishers/head", get(|| async { Json(json!({"revision": 1})) }))
                    .route(
                        "/v1/publishers",
                        get(|| async {
                            Json(json!({
                                "revision": 1,
                                "producers": [{"broadcast_address": "broker-1", "tcp_port": 4150, "http_port": 4151, "node_id": 1}]
                            }))
                        }),
                    )
                    .route(
                        "/v1/brokers",
                        get(|| async {
                            Json(json!({
                                "revision": 1,
                                "producers": [{"broadcast_address": "broker-1", "tcp_port": 4150, "http_port": 4151, "node_id": 1}]
                            }))
                        }),
                    ),
            )
            .await
            .unwrap();
        });

        let slow_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_addr = slow_listener.local_addr().unwrap();
        let slow = tokio::spawn(async move {
            axum::serve(
                slow_listener,
                Router::new().route(
                    "/v1/publishers/head",
                    get(|| async {
                        tokio::time::sleep(Duration::from_millis(600)).await;
                        axum::http::StatusCode::SERVICE_UNAVAILABLE
                    }),
                ),
            )
            .await
            .unwrap();
        });

        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(250))
            .build()
            .unwrap();
        let mut sources = BTreeMap::new();
        let urls = vec![
            format!("http://{healthy_addr}"),
            format!("http://{slow_addr}"),
        ];
        let started = Instant::now();
        refresh_all_sources(&client, &urls, &mut sources).await;
        assert!(started.elapsed() < Duration::from_millis(500));
        assert_eq!(sources.len(), 1);
        assert!(sources.contains_key(&format!("http://{healthy_addr}")));

        healthy.abort();
        slow.abort();
    }

    #[test]
    fn last_coherent_routing_only_bridges_bounded_revision_skew() {
        let now = Instant::now();
        assert!(last_coherent_is_fresh(Some(now), now + ROUTING_STALE_AFTER));
        assert!(!last_coherent_is_fresh(
            Some(now),
            now + ROUTING_STALE_AFTER + Duration::from_millis(1)
        ));
        assert!(!last_coherent_is_fresh(None, now));
    }
}
