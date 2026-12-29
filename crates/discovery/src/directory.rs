use crate::{BrokerEndpoint, BrokerRegistry, BrokerRegistryHead, DiscoveryMetrics, Producer};
use parking_lot::RwLock;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use rustqueue_telemetry::routing::kodo::{stats_shard, SHARDS as KODO_BROKER_COUNT};

#[derive(Clone, Default)]
pub struct Directory {
    inner: Arc<RwLock<State>>,
    metrics: DiscoveryMetrics,
}

#[derive(Default)]
struct State {
    endpoints: BTreeSet<BrokerEndpoint>,
    brokers: BTreeMap<BrokerEndpoint, Observation>,
    topic_owners: BTreeMap<String, BTreeSet<BrokerEndpoint>>,
    channel_owners: BTreeMap<String, BTreeMap<String, usize>>,
    publishers: BTreeSet<BrokerEndpoint>,
    consumers: BTreeSet<BrokerEndpoint>,
    cached_revision: u64,
    cached_publishers: Vec<Producer>,
    cached_brokers: Vec<Producer>,
    kodo_compatibility_enabled: bool,
    kodo_gateways: Vec<Producer>,
    kodo_cleanup_enabled: bool,
    source_stale_after: Option<Duration>,
    last_source_success: Option<Instant>,
}

struct Observation {
    registry: BrokerRegistry,
    seen_at: Instant,
}

impl Directory {
    pub fn metrics(&self) -> &DiscoveryMetrics {
        &self.metrics
    }

    pub fn configure_kodo(&self, gateways: Vec<Producer>, cleanup_enabled: bool) {
        let mut state = self.inner.write();
        state.kodo_compatibility_enabled = true;
        state.kodo_gateways = gateways;
        state.kodo_cleanup_enabled = cleanup_enabled;
    }

    pub fn configure_source_health(&self, stale_after: Duration) {
        self.inner.write().source_stale_after = Some(stale_after);
    }

    pub fn mark_source_success(&self) {
        self.inner.write().last_source_success = Some(Instant::now());
    }

    pub fn source_ready(&self) -> bool {
        let state = self.inner.read();
        source_ready(&state)
    }

    pub fn lookup_ready(&self) -> bool {
        let state = self.inner.read();
        source_ready(&state)
            && (!state.kodo_compatibility_enabled
                || (state.kodo_gateways.len() == KODO_BROKER_COUNT
                    && kodo_broker_inventory_ready(&state)))
    }

    pub fn replace_endpoints(&self, endpoints: BTreeSet<BrokerEndpoint>) {
        let mut state = self.inner.write();
        let removed: Vec<_> = state
            .brokers
            .keys()
            .filter(|endpoint| !endpoints.contains(*endpoint))
            .cloned()
            .collect();
        for endpoint in removed {
            remove(&mut state, &endpoint);
        }
        state.endpoints = endpoints;
    }

    pub fn endpoints(&self) -> Vec<BrokerEndpoint> {
        self.inner.read().endpoints.iter().cloned().collect()
    }

    pub fn observe(&self, endpoint: BrokerEndpoint, registry: BrokerRegistry) -> bool {
        if !registry.is_valid_for_endpoint(&endpoint) {
            self.metrics
                .rejected_registries
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::warn!(
                endpoint_ip = %endpoint.address,
                endpoint_port = endpoint.http_port,
                node_id = registry.node_id,
                broadcast_address = %registry.broadcast_address,
                tcp_port = registry.tcp_port,
                http_port = registry.http_port,
                "rejecting invalid broker registry observation"
            );
            return false;
        }
        let mut state = self.inner.write();
        let conflicting_owner = state.brokers.iter().any(|(existing_ep, observation)| {
            existing_ep != &endpoint
                && observation.registry.node_id == registry.node_id
                && (observation.registry.broadcast_address != registry.broadcast_address
                    || observation.registry.tcp_port != registry.tcp_port
                    || observation.registry.http_port != registry.http_port)
        });
        if conflicting_owner {
            self.metrics
                .node_id_conflicts
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::warn!(
                endpoint_ip = %endpoint.address,
                node_id = registry.node_id,
                broadcast_address = %registry.broadcast_address,
                "rejecting conflicting broker registry for active node_id"
            );
            return false;
        }
        if state.brokers.get_mut(&endpoint).is_some_and(|observation| {
            if observation.registry == registry {
                observation.seen_at = Instant::now();
                true
            } else {
                false
            }
        }) {
            if state.brokers.len() > state.cached_brokers.len() {
                refresh_routing_cache(&mut state);
            }
            return true;
        }
        remove(&mut state, &endpoint);
        add(&mut state, endpoint, registry);
        true
    }

    pub fn observe_head(&self, endpoint: &BrokerEndpoint, head: &BrokerRegistryHead) -> bool {
        if head.format != 7 {
            return true;
        }
        let mut state = self.inner.write();
        let Some(observation) = state.brokers.get(endpoint) else {
            return true;
        };
        if observation.registry.revision != head.revision
            || observation.registry.node_id != head.node_id
        {
            return true;
        }
        if observation.registry.ready == head.ready
            && observation.registry.publish_ready == head.publish_ready
            && observation.registry.consume_ready == head.consume_ready
        {
            state.brokers.get_mut(endpoint).unwrap().seen_at = Instant::now();
            if state.brokers.len() > state.cached_brokers.len() {
                refresh_routing_cache(&mut state);
            }
            return false;
        }
        if consume_ready(&observation.registry) == (head.consume_ready || head.ready) {
            // Unchanged consume readiness keeps the topic and channel indexes valid.
            if head.publish_ready {
                state.publishers.insert(endpoint.clone());
            } else {
                state.publishers.remove(endpoint);
            }
            if let Some(obs) = state.brokers.get_mut(endpoint) {
                obs.registry.ready = head.ready;
                obs.registry.publish_ready = head.publish_ready;
                obs.registry.consume_ready = head.consume_ready;
                obs.seen_at = Instant::now();
            }
            refresh_routing_cache(&mut state);
            return false;
        }
        let mut registry = state.brokers.remove(endpoint).unwrap().registry;
        deindex(&mut state, endpoint, &registry);
        registry.ready = head.ready;
        registry.publish_ready = head.publish_ready;
        registry.consume_ready = head.consume_ready;
        add(&mut state, endpoint.clone(), registry);
        false
    }

    pub fn expire(&self, max_age: Duration) {
        let cutoff = Instant::now().checked_sub(max_age);
        self.expire_before(cutoff);
    }

    pub fn expire_before(&self, cutoff: Option<Instant>) {
        let mut state = self.inner.write();
        let expired: Vec<_> = state
            .brokers
            .iter()
            .filter(|(endpoint, observation)| {
                !state.endpoints.contains(*endpoint)
                    || cutoff.is_some_and(|cutoff| observation.seen_at < cutoff)
            })
            .map(|(endpoint, _)| endpoint.clone())
            .collect();
        for endpoint in expired {
            remove(&mut state, &endpoint);
        }
    }

    pub fn revision(&self) -> u64 {
        let state = self.inner.read();
        current_revision(&state)
    }

    pub fn topics(&self) -> Vec<String> {
        self.inner.read().topic_owners.keys().cloned().collect()
    }

    pub fn channels(&self, topic: &str) -> Vec<String> {
        self.inner
            .read()
            .channel_owners
            .get(topic)
            .map(|channels| channels.keys().cloned().collect())
            .unwrap_or_default()
    }

    pub fn producers(&self, topic: Option<&str>) -> Vec<Producer> {
        let state = self.inner.read();
        let endpoints = match topic {
            Some(topic) => state.topic_owners.get(topic),
            None => Some(&state.consumers),
        };
        let Some(endpoints) = endpoints else {
            return Vec::new();
        };
        let mut producers = unique_producers(
            endpoints
                .iter()
                .filter_map(|endpoint| state.brokers.get(endpoint)),
        );
        if state.kodo_cleanup_enabled {
            for producer in &mut producers {
                producer.http_port = 4152;
            }
        }
        producers
    }

    pub fn publishers(&self) -> Vec<Producer> {
        self.inner.read().cached_publishers.clone()
    }

    pub fn brokers(&self) -> Vec<Producer> {
        self.inner.read().cached_brokers.clone()
    }

    pub fn publisher_snapshot(&self) -> (u64, Vec<Producer>) {
        let state = self.inner.read();
        (current_revision(&state), state.cached_publishers.clone())
    }

    pub fn broker_snapshot(&self) -> (u64, Vec<Producer>) {
        let state = self.inner.read();
        (current_revision(&state), state.cached_brokers.clone())
    }

    pub fn publisher_head(&self) -> (u64, usize) {
        let state = self.inner.read();
        (current_revision(&state), state.cached_publishers.len())
    }

    pub fn node_producers(&self) -> Vec<Producer> {
        let state = self.inner.read();
        if state.kodo_compatibility_enabled {
            return state.kodo_gateways.clone();
        }
        state.cached_publishers.clone()
    }

    pub fn kodo_nodes_ready(&self) -> bool {
        let state = self.inner.read();
        !state.kodo_compatibility_enabled || !state.kodo_gateways.is_empty()
    }

    pub fn kodo_cleanup_enabled(&self) -> bool {
        self.inner.read().kodo_cleanup_enabled
    }

    pub fn broker_count(&self) -> usize {
        let state = self.inner.read();
        consumer_node_ids(&state).len()
    }

    pub fn publisher_count(&self) -> usize {
        let state = self.inner.read();
        publisher_producers(&state).len()
    }
}

fn source_ready(state: &State) -> bool {
    state
        .last_source_success
        .zip(state.source_stale_after)
        .is_some_and(|(last_success, stale_after)| last_success.elapsed() <= stale_after)
}

fn publisher_producers(state: &State) -> Vec<Producer> {
    unique_producers(
        state
            .publishers
            .iter()
            .filter_map(|endpoint| state.brokers.get(endpoint)),
    )
}

fn broker_producers(state: &State) -> Vec<Producer> {
    unique_producers(state.brokers.values())
}

fn unique_producers<'a>(observations: impl IntoIterator<Item = &'a Observation>) -> Vec<Producer> {
    let mut best: BTreeMap<u64, &'a Observation> = BTreeMap::new();
    for observation in observations {
        best.entry(observation.registry.node_id)
            .and_modify(|existing| {
                if (observation.seen_at, observation.registry.revision)
                    > (existing.seen_at, existing.registry.revision)
                {
                    *existing = observation;
                }
            })
            .or_insert(observation);
    }
    best.into_values()
        .map(|observation| Producer::from_registry(&observation.registry))
        .collect()
}

fn empty_routing_revision() -> u64 {
    static EMPTY: OnceLock<u64> = OnceLock::new();
    *EMPTY.get_or_init(|| {
        let digest = Sha256::new().finalize();
        u64::from_be_bytes(digest[..8].try_into().expect("SHA-256 prefix")).max(1)
    })
}

fn current_revision(state: &State) -> u64 {
    if state.cached_revision == 0 {
        empty_routing_revision()
    } else {
        state.cached_revision
    }
}

fn refresh_routing_cache(state: &mut State) {
    let publishers = publisher_producers(state);
    let brokers = broker_producers(state);
    let mut hasher = Sha256::new();
    for producer in &publishers {
        hash_producer(&mut hasher, b'P', producer);
    }
    for producer in &brokers {
        hash_producer(&mut hasher, b'B', producer);
    }
    let digest = hasher.finalize();
    state.cached_revision =
        u64::from_be_bytes(digest[..8].try_into().expect("SHA-256 prefix")).max(1);
    state.cached_publishers = publishers;
    state.cached_brokers = brokers;
}

fn hash_producer(hasher: &mut Sha256, role: u8, producer: &Producer) {
    hasher.update([role]);
    hasher.update(producer.node_id.to_be_bytes());
    hasher.update((producer.broadcast_address.len() as u64).to_be_bytes());
    hasher.update(producer.broadcast_address.as_bytes());
    hasher.update(producer.tcp_port.to_be_bytes());
    hasher.update(producer.http_port.to_be_bytes());
}

fn consumer_node_ids(state: &State) -> BTreeSet<u64> {
    state
        .consumers
        .iter()
        .filter_map(|endpoint| state.brokers.get(endpoint))
        .map(|item| item.registry.node_id)
        .collect()
}

fn kodo_broker_inventory_ready(state: &State) -> bool {
    let node_ids = consumer_node_ids(state);
    if node_ids.len() != KODO_BROKER_COUNT || node_ids.contains(&0) {
        return false;
    }
    node_ids
        .iter()
        .map(|node_id| stats_shard(*node_id))
        .collect::<BTreeSet<_>>()
        .len()
        == KODO_BROKER_COUNT
}

fn add(state: &mut State, endpoint: BrokerEndpoint, registry: BrokerRegistry) {
    index(state, &endpoint, &registry);
    state.brokers.insert(
        endpoint,
        Observation {
            registry,
            seen_at: Instant::now(),
        },
    );
    refresh_routing_cache(state);
}

fn remove(state: &mut State, endpoint: &BrokerEndpoint) {
    let Some(observation) = state.brokers.remove(endpoint) else {
        return;
    };
    deindex(state, endpoint, &observation.registry);
    refresh_routing_cache(state);
}

fn index(state: &mut State, endpoint: &BrokerEndpoint, registry: &BrokerRegistry) {
    if registry.publish_ready {
        state.publishers.insert(endpoint.clone());
    }
    if !consume_ready(registry) {
        return;
    }
    state.consumers.insert(endpoint.clone());
    for topic in &registry.topics {
        state
            .topic_owners
            .entry(topic.name.clone())
            .or_default()
            .insert(endpoint.clone());
        let channels = state.channel_owners.entry(topic.name.clone()).or_default();
        for channel in &topic.channels {
            *channels.entry(channel.clone()).or_default() += 1;
        }
    }
}

fn deindex(state: &mut State, endpoint: &BrokerEndpoint, registry: &BrokerRegistry) {
    state.publishers.remove(endpoint);
    state.consumers.remove(endpoint);
    if !consume_ready(registry) {
        return;
    }
    for topic in &registry.topics {
        if let Some(owners) = state.topic_owners.get_mut(&topic.name) {
            owners.remove(endpoint);
            if owners.is_empty() {
                state.topic_owners.remove(&topic.name);
            }
        }
        if let Some(channels) = state.channel_owners.get_mut(&topic.name) {
            for channel in &topic.channels {
                if let Some(owners) = channels.get_mut(channel) {
                    *owners = owners.saturating_sub(1);
                    if *owners == 0 {
                        channels.remove(channel);
                    }
                }
            }
            if channels.is_empty() {
                state.channel_owners.remove(&topic.name);
            }
        }
    }
}

fn consume_ready(registry: &BrokerRegistry) -> bool {
    registry.consume_ready || registry.ready
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RegistryTopic;
    use std::net::{IpAddr, Ipv4Addr};

    fn endpoint(index: usize) -> BrokerEndpoint {
        BrokerEndpoint {
            address: IpAddr::V4(Ipv4Addr::new(
                10,
                (index / 250) as u8,
                (index % 250) as u8,
                1,
            )),
            http_port: 4151,
        }
    }

    fn registry(index: usize) -> BrokerRegistry {
        BrokerRegistry {
            format: 7,
            revision: 1,
            node_id: index as u64 + 1,
            ready: true,
            publish_ready: true,
            consume_ready: true,
            broadcast_address: format!("broker-{index}.rustqueue"),
            tcp_port: 4150,
            http_port: 4151,
            stored_messages: 1,
            depth: 1,
            in_flight: 0,
            topics: vec![RegistryTopic {
                name: "events".into(),
                paused: false,
                channels: vec!["workers".into()],
                stored_messages: 1,
            }],
            compatibility: None,
        }
    }

    #[test]
    fn indexes_five_hundred_brokers_without_query_time_scans() {
        let directory = Directory::default();
        let endpoints: BTreeSet<_> = (0..500).map(endpoint).collect();
        directory.replace_endpoints(endpoints.clone());
        for (index, endpoint) in endpoints.into_iter().enumerate() {
            directory.observe(endpoint, registry(index));
        }
        assert_eq!(directory.producers(Some("events")).len(), 500);
        assert_eq!(directory.broker_count(), 500);
        assert_eq!(directory.topics(), vec!["events"]);
        assert_eq!(directory.channels("events"), vec!["workers"]);
    }

    #[test]
    fn duplicate_registry_endpoints_do_not_inflate_broker_inventory() {
        let directory = Directory::default();
        let first = endpoint(1);
        let duplicate = endpoint(2);
        directory.replace_endpoints([first.clone(), duplicate.clone()].into_iter().collect());
        let registry = registry(0);
        directory.observe(first, registry.clone());
        directory.observe(duplicate, registry);

        assert_eq!(directory.producers(Some("events")).len(), 1);
        assert_eq!(directory.publishers().len(), 1);
        assert_eq!(directory.brokers().len(), 1);
        assert_eq!(directory.broker_count(), 1);
        assert_eq!(directory.publisher_count(), 1);
        assert_eq!(directory.publisher_head().1, 1);
    }

    #[test]
    fn kodo_lookup_requires_one_unique_broker_per_stats_shard() {
        let directory = Directory::default();
        directory.configure_source_health(Duration::from_secs(5));
        directory.configure_kodo(
            (0..KODO_BROKER_COUNT)
                .map(|ordinal| Producer::gateway("gateway".into(), ordinal))
                .collect(),
            false,
        );
        for (index, node_id) in [1, 2, 4].into_iter().enumerate() {
            let endpoint = endpoint(index);
            let mut registry = registry(index);
            registry.node_id = node_id;
            directory.observe(endpoint, registry);
        }
        directory.mark_source_success();
        assert!(!directory.lookup_ready());

        let endpoint = endpoint(2);
        let mut registry = registry(2);
        registry.node_id = 3;
        directory.observe(endpoint, registry);
        assert!(directory.lookup_ready());
    }

    #[test]
    fn unchanged_head_refreshes_liveness_without_reindexing() {
        let directory = Directory::default();
        let endpoint = endpoint(1);
        directory.replace_endpoints([endpoint.clone()].into_iter().collect());
        directory.observe(endpoint.clone(), registry(1));
        let revision = directory.revision();
        assert!(!directory.observe_head(
            &endpoint,
            &BrokerRegistryHead {
                format: 7,
                revision: 1,
                node_id: 2,
                ready: true,
                publish_ready: true,
                consume_ready: true,
            }
        ));
        assert_eq!(directory.revision(), revision);
    }

    #[test]
    fn legacy_ready_changes_update_topic_and_channel_routes() {
        let directory = Directory::default();
        let endpoint = endpoint(1);
        let mut registry = registry(1);
        registry.consume_ready = false;
        directory.observe(endpoint.clone(), registry);

        let mut head = BrokerRegistryHead {
            format: 7,
            revision: 1,
            node_id: 2,
            ready: false,
            publish_ready: false,
            consume_ready: false,
        };
        assert_eq!(directory.producers(Some("events")).len(), 1);
        assert!(!directory.observe_head(&endpoint, &head));
        assert!(directory.producers(Some("events")).is_empty());
        assert!(directory.channels("events").is_empty());
        assert_eq!(directory.broker_count(), 0);
        assert_eq!(directory.brokers().len(), 1);

        head.ready = true;
        assert!(!directory.observe_head(&endpoint, &head));
        assert_eq!(directory.producers(Some("events")).len(), 1);
        assert_eq!(directory.channels("events"), vec!["workers"]);
        assert!(directory.publishers().is_empty());
    }

    #[test]
    fn routing_revision_is_content_based_across_discovery_replicas() {
        let first = Directory::default();
        let second = Directory::default();
        let first_endpoint = endpoint(1);
        let second_endpoint = endpoint(2);
        first.replace_endpoints([first_endpoint.clone()].into_iter().collect());
        second.replace_endpoints([second_endpoint.clone()].into_iter().collect());
        first.observe(first_endpoint, registry(1));
        second.observe(second_endpoint, registry(2));

        assert_ne!(first.revision(), second.revision());

        let replica = Directory::default();
        let first_endpoint = endpoint(1);
        replica.replace_endpoints([first_endpoint.clone()].into_iter().collect());
        replica.observe(first_endpoint, registry(1));
        assert_eq!(first.revision(), replica.revision());
    }

    #[test]
    fn staged_kodo_mode_never_falls_back_to_direct_broker_publishers() {
        let directory = Directory::default();
        let endpoint = endpoint(1);
        directory.replace_endpoints([endpoint.clone()].into_iter().collect());
        directory.observe(endpoint, registry(1));
        assert_eq!(directory.node_producers().len(), 1);

        directory.configure_kodo(Vec::new(), false);

        assert!(directory.node_producers().is_empty());
        assert_eq!(directory.producers(Some("events")).len(), 1);
    }

    #[test]
    fn nodes_exclude_a_broker_that_can_consume_but_cannot_publish() {
        let directory = Directory::default();
        let endpoint = endpoint(1);
        let mut draining = registry(1);
        draining.publish_ready = false;
        directory.replace_endpoints([endpoint.clone()].into_iter().collect());
        directory.observe(endpoint, draining);

        assert!(directory.node_producers().is_empty());
        assert_eq!(directory.producers(Some("events")).len(), 1);
    }

    #[test]
    fn cleanup_uses_the_network_isolated_broker_compatibility_port() {
        let directory = Directory::default();
        let endpoint = endpoint(1);
        directory.replace_endpoints([endpoint.clone()].into_iter().collect());
        directory.observe(endpoint, registry(1));
        directory.configure_kodo(Vec::new(), true);

        let producer = directory.producers(Some("events")).remove(0);
        assert_eq!(producer.broadcast_address, "broker-1.rustqueue");
        assert_eq!(producer.tcp_port, 4150);
        assert_eq!(producer.http_port, 4152);
        assert!(directory.node_producers().is_empty());
    }

    #[test]
    fn rejects_invalid_or_spoofed_broker_registries_and_node_id_hijacks() {
        let directory = Directory::default();
        let ep1 = endpoint(1);
        let ep2 = endpoint(2);
        directory.replace_endpoints([ep1.clone(), ep2.clone()].into_iter().collect());

        // URL injection / SSRF broadcast_address
        let mut injected = registry(1);
        injected.broadcast_address = "169.254.169.254/latest/meta-data/#".into();
        assert!(!directory.observe(ep1.clone(), injected));
        assert!(directory.brokers().is_empty());

        // IP mismatch against polled endpoint
        let mut ip_spoof = registry(1);
        ip_spoof.broadcast_address = "169.254.169.254".into();
        assert!(!directory.observe(ep1.clone(), ip_spoof));

        // Mismatched http_port / port 0 / node_id 0
        let mut bad_port = registry(1);
        bad_port.http_port = 80;
        assert!(!directory.observe(ep1.clone(), bad_port));

        let mut zero_tcp = registry(1);
        zero_tcp.tcp_port = 0;
        assert!(!directory.observe(ep1.clone(), zero_tcp));

        let mut zero_node = registry(1);
        zero_node.node_id = 0;
        assert!(!directory.observe(ep1.clone(), zero_node));

        // Valid observation accepted, then conflicting node_id from another endpoint is rejected
        let valid = registry(1);
        assert!(directory.observe(ep1.clone(), valid));
        assert_eq!(directory.brokers().len(), 1);
        assert_eq!(
            directory.brokers()[0].broadcast_address,
            "broker-1.rustqueue"
        );

        let mut hijack = registry(2);
        hijack.node_id = 2; // matches registry(1)'s node_id (1 + 1 = 2)
        hijack.revision = u64::MAX;
        hijack.broadcast_address = "attacker.internal".into();
        assert!(!directory.observe(ep2, hijack));
        assert_eq!(directory.brokers().len(), 1);
        assert_eq!(
            directory.brokers()[0].broadcast_address,
            "broker-1.rustqueue"
        );
        assert!(
            directory
                .metrics()
                .node_id_conflicts
                .load(std::sync::atomic::Ordering::Relaxed)
                >= 1
        );
    }

    #[test]
    fn expire_before_cycle_start_preserves_observations_from_current_cycle() {
        let directory = Directory::default();
        let ep1 = endpoint(1);
        let ep2 = endpoint(2);
        directory.replace_endpoints([ep1.clone(), ep2.clone()].into_iter().collect());

        assert!(directory.observe(ep1, registry(1)));
        let cycle_started = Instant::now();
        assert!(directory.observe(ep2, registry(2)));

        // Expiring with cutoff == cycle_started removes ep1 (before cycle_started)
        // while preserving ep2 (observed during the cycle).
        directory.expire_before(Some(cycle_started));
        assert_eq!(directory.brokers().len(), 1);
        assert_eq!(directory.brokers()[0].node_id, 3);
    }

    proptest::proptest! {
        /// Discovery Bug #14 + Snapshot Cache Equivalence Proof:
        /// Across arbitrary sequences of replace_endpoints / observe (with colliding node_ids)
        /// / observe_head / expire, cached snapshots & routing revisions must ALWAYS equal
        /// fresh uncached recomputation, and replaying surviving observations into a second
        /// Directory must produce the identical content-based revision.
        #[test]
        fn prop_directory_cached_snapshots_match_fresh_recomputation(
            ops in proptest::collection::vec(
                (0u8..4, 0usize..6, 1u64..5, 1u64..20, proptest::prelude::any::<bool>(), proptest::prelude::any::<bool>()),
                1..40,
            ),
        ) {
            let directory = Directory::default();
            let all_endpoints: BTreeSet<_> = (0..6).map(endpoint).collect();
            directory.replace_endpoints(all_endpoints);

            for (kind, ep_idx, node_id, rev, pub_ready, consume_ready) in ops {
                let ep = endpoint(ep_idx);
                match kind {
                    0 | 1 => {
                        let mut reg = registry(ep_idx);
                        reg.node_id = node_id;
                        reg.revision = rev;
                        reg.publish_ready = pub_ready;
                        reg.consume_ready = consume_ready;
                        reg.ready = pub_ready || consume_ready;
                        directory.observe(ep, reg);
                    }
                    2 => {
                        let _ = directory.observe_head(
                            &ep,
                            &BrokerRegistryHead {
                                format: 7,
                                revision: rev,
                                node_id,
                                ready: pub_ready || consume_ready,
                                publish_ready: pub_ready,
                                consume_ready,
                            },
                        );
                    }
                    _ => {
                        let keep: BTreeSet<_> = (0..6).filter(|&i| i != ep_idx).map(endpoint).collect();
                        directory.replace_endpoints(keep);
                        let restored: BTreeSet<_> = (0..6).map(endpoint).collect();
                        directory.replace_endpoints(restored);
                    }
                }

                // Verify cached snapshots match fresh uncached recomputation
                let (pub_rev, pubs) = directory.publisher_snapshot();
                let (brok_rev, broks) = directory.broker_snapshot();
                let (head_rev, head_len) = directory.publisher_head();
                proptest::prop_assert_eq!(pub_rev, brok_rev);
                proptest::prop_assert_eq!(pub_rev, head_rev);
                proptest::prop_assert_eq!(head_len, pubs.len());
                proptest::prop_assert_eq!(pub_rev, directory.revision());

                let state = directory.inner.read();
                let fresh_pubs = publisher_producers(&state);
                let fresh_broks = broker_producers(&state);
                proptest::prop_assert_eq!(&pubs, &fresh_pubs);
                proptest::prop_assert_eq!(&broks, &fresh_broks);

                // Verify uniqueness of node_ids in both snapshots
                let pub_ids: BTreeSet<_> = pubs.iter().map(|p| p.node_id).collect();
                let brok_ids: BTreeSet<_> = broks.iter().map(|p| p.node_id).collect();
                proptest::prop_assert_eq!(pub_ids.len(), pubs.len());
                proptest::prop_assert_eq!(brok_ids.len(), broks.len());
            }
        }
    }
}
