use parking_lot::RwLock;
use rand::seq::SliceRandom;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::ops::Deref;
use std::sync::Arc;
use tokio::sync::watch;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Backend {
    pub broadcast_address: String,
    pub tcp_port: u16,
    pub http_port: u16,
    pub node_id: u64,
}

impl Backend {
    pub fn is_valid(&self) -> bool {
        self.node_id != 0
            && self.tcp_port != 0
            && self.http_port != 0
            && is_valid_broadcast_address(&self.broadcast_address)
    }

    pub fn tcp_address(&self) -> String {
        rustqueue_telemetry::format_host_port(&self.broadcast_address, self.tcp_port)
    }
    pub fn http_origin(&self) -> String {
        rustqueue_telemetry::http_origin(&self.broadcast_address, self.http_port)
    }
}

pub fn is_valid_broadcast_address(address: &str) -> bool {
    if address.is_empty()
        || address.len() > 253
        || !address.is_ascii()
        || address.bytes().any(|byte| {
            byte.is_ascii_control()
                || byte.is_ascii_whitespace()
                || matches!(
                    byte,
                    b'/' | b'?' | b'#' | b'@' | b'*' | b'\\' | b',' | b'[' | b']'
                )
        })
    {
        return false;
    }
    if address.parse::<IpAddr>().is_ok() {
        return true;
    }
    if address.contains(':')
        || address.starts_with('.')
        || address.ends_with('.')
        || address.eq_ignore_ascii_case("metadata.google.internal")
        || address.eq_ignore_ascii_case("instance-data")
    {
        return false;
    }
    let labels: Vec<&str> = address.split('.').collect();
    if labels.iter().any(|label| {
        label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    }) {
        return false;
    }
    if labels
        .iter()
        .all(|label| label.bytes().all(|byte| byte.is_ascii_digit()))
    {
        return address.parse::<Ipv4Addr>().is_ok();
    }
    true
}

#[derive(Clone, Default)]
pub struct BackendPool {
    inner: Arc<RwLock<PoolState>>,
}

#[derive(Default)]
struct PoolState {
    backends: Vec<Backend>,
    active_connections: BTreeMap<u64, usize>,
    invalidation: BTreeMap<u64, watch::Sender<u64>>,
    next_tie: usize,
}

pub struct BackendLease {
    backend: Backend,
    pool: BackendPool,
    invalidation: watch::Receiver<u64>,
}

impl Deref for BackendLease {
    type Target = Backend;

    fn deref(&self) -> &Self::Target {
        &self.backend
    }
}

impl Drop for BackendLease {
    fn drop(&mut self) {
        let mut state = self.pool.inner.write();
        if let Some(active) = state.active_connections.get_mut(&self.backend.node_id) {
            *active = active.saturating_sub(1);
            if *active == 0
                && !state
                    .backends
                    .iter()
                    .any(|backend| backend.node_id == self.backend.node_id)
            {
                state.active_connections.remove(&self.backend.node_id);
            }
        }
    }
}

impl BackendPool {
    pub fn replace(&self, backends: Vec<Backend>) {
        let mut unique = BTreeMap::new();
        for backend in backends {
            if !backend.is_valid() {
                tracing::warn!(
                    node_id = backend.node_id,
                    broadcast_address = %backend.broadcast_address,
                    tcp_port = backend.tcp_port,
                    http_port = backend.http_port,
                    "ignoring invalid backend returned by discovery"
                );
                continue;
            }
            unique.insert(backend.node_id, backend);
        }
        let mut state = self.inner.write();
        let next: BTreeMap<_, _> = unique.iter().map(|(id, backend)| (*id, backend)).collect();
        let changed: Vec<_> = state
            .backends
            .iter()
            .filter(|backend| next.get(&backend.node_id).copied() != Some(*backend))
            .map(|backend| backend.node_id)
            .collect();
        for node_id in changed {
            if let Some(sender) = state.invalidation.get(&node_id) {
                sender.send_modify(|generation| *generation = generation.wrapping_add(1));
            }
        }
        state.backends = unique.into_values().collect();
        let node_ids: std::collections::BTreeSet<_> = state
            .backends
            .iter()
            .map(|backend| backend.node_id)
            .collect();
        state
            .active_connections
            .retain(|node_id, active| *active > 0 || node_ids.contains(node_id));
        state
            .invalidation
            .retain(|node_id, _| node_ids.contains(node_id));
        for node_id in node_ids {
            state
                .invalidation
                .entry(node_id)
                .or_insert_with(|| watch::channel(0).0);
        }
    }

    pub fn shuffled(&self, limit: usize) -> Vec<Backend> {
        let state = self.inner.read();
        let len = state.backends.len();
        let take = limit.min(len);
        if take == 0 {
            return Vec::new();
        }
        let mut rng = rand::thread_rng();
        if take == 1 {
            use rand::Rng;
            return vec![state.backends[rng.gen_range(0..len)].clone()];
        }
        if take == 2 {
            use rand::Rng;
            let first = rng.gen_range(0..len);
            let second_raw = rng.gen_range(0..len - 1);
            let second = if second_raw >= first {
                second_raw + 1
            } else {
                second_raw
            };
            return vec![
                state.backends[first].clone(),
                state.backends[second].clone(),
            ];
        }
        let mut indices: Vec<usize> = (0..len).collect();
        indices.shuffle(&mut rng);
        indices
            .into_iter()
            .take(take)
            .map(|idx| state.backends[idx].clone())
            .collect()
    }

    pub fn lease(&self) -> Option<BackendLease> {
        let mut state = self.inner.write();
        let mut minimum = usize::MAX;
        let mut tie_count = 0usize;
        for backend in &state.backends {
            let active = state
                .active_connections
                .get(&backend.node_id)
                .copied()
                .unwrap_or_default();
            if active < minimum {
                minimum = active;
                tie_count = 1;
            } else if active == minimum {
                tie_count += 1;
            }
        }
        if tie_count == 0 {
            return None;
        }
        let target_tie = state.next_tie % tie_count;
        let mut seen = 0usize;
        let backend = state
            .backends
            .iter()
            .find(|backend| {
                let active = state
                    .active_connections
                    .get(&backend.node_id)
                    .copied()
                    .unwrap_or_default();
                if active == minimum {
                    let chosen = seen == target_tie;
                    seen += 1;
                    chosen
                } else {
                    false
                }
            })?
            .clone();
        state.next_tie = state.next_tie.wrapping_add(1);
        *state.active_connections.entry(backend.node_id).or_default() += 1;
        let invalidation = state
            .invalidation
            .entry(backend.node_id)
            .or_insert_with(|| watch::channel(0).0)
            .subscribe();
        Some(BackendLease {
            backend,
            pool: self.clone(),
            invalidation,
        })
    }

    pub fn all(&self) -> Vec<Backend> {
        self.inner.read().backends.clone()
    }

    pub fn matching_bounded(
        &self,
        maximum: usize,
        mut predicate: impl FnMut(&Backend) -> bool,
    ) -> Option<Vec<Backend>> {
        let state = self.inner.read();
        let mut matching = Vec::new();
        for backend in state.backends.iter().filter(|backend| predicate(backend)) {
            if matching.len() == maximum {
                return None;
            }
            matching.push(backend.clone());
        }
        Some(matching)
    }

    pub fn len(&self) -> usize {
        self.inner.read().backends.len()
    }
}

impl BackendLease {
    pub fn invalidation(&self) -> watch::Receiver<u64> {
        self.invalidation.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backend_addresses_bracket_ipv6_literals() {
        let backend = Backend {
            broadcast_address: "2001:db8::1".into(),
            tcp_port: 4150,
            http_port: 4151,
            node_id: 1,
        };
        assert_eq!(backend.tcp_address(), "[2001:db8::1]:4150");
        assert_eq!(backend.http_origin(), "http://[2001:db8::1]:4151");
    }

    #[test]
    fn pool_rejects_invalid_or_url_injecting_backends() {
        let pool = BackendPool::default();
        pool.replace(vec![
            Backend {
                broadcast_address: "169.254.169.254/latest/meta-data/#".into(),
                tcp_port: 4150,
                http_port: 4151,
                node_id: 1,
            },
            Backend {
                broadcast_address: "user@broker-1".into(),
                tcp_port: 4150,
                http_port: 4151,
                node_id: 2,
            },
            Backend {
                broadcast_address: "broker-3".into(),
                tcp_port: 0,
                http_port: 4151,
                node_id: 3,
            },
            Backend {
                broadcast_address: "broker-4".into(),
                tcp_port: 4150,
                http_port: 0,
                node_id: 4,
            },
            Backend {
                broadcast_address: "broker-0".into(),
                tcp_port: 4150,
                http_port: 4151,
                node_id: 0,
            },
            Backend {
                broadcast_address: "metadata.google.internal".into(),
                tcp_port: 4150,
                http_port: 4151,
                node_id: 5,
            },
            Backend {
                broadcast_address: "broker-valid.internal".into(),
                tcp_port: 4150,
                http_port: 4151,
                node_id: 6,
            },
        ]);
        assert_eq!(pool.len(), 1);
        assert_eq!(pool.all()[0].node_id, 6);
    }

    #[test]
    fn pool_deduplicates_five_hundred_discovered_brokers() {
        let pool = BackendPool::default();
        let mut backends = Vec::new();
        for node_id in 1..=500 {
            backends.push(Backend {
                broadcast_address: format!("broker-{node_id}"),
                tcp_port: 4150,
                http_port: 4151,
                node_id,
            });
        }
        backends.push(backends[0].clone());
        pool.replace(backends);
        assert_eq!(pool.len(), 500);
        assert_eq!(pool.shuffled(64).len(), 64);
    }

    #[test]
    fn tcp_leases_spread_before_reusing_a_broker() {
        let pool = BackendPool::default();
        pool.replace(
            (1..=8)
                .map(|node_id| Backend {
                    broadcast_address: format!("broker-{node_id}"),
                    tcp_port: 4150,
                    http_port: 4151,
                    node_id,
                })
                .collect(),
        );
        let leases: Vec<_> = (0..8).map(|_| pool.lease().unwrap()).collect();
        let nodes: std::collections::BTreeSet<_> =
            leases.iter().map(|lease| lease.node_id).collect();
        assert_eq!(nodes.len(), 8);
        assert_eq!(pool.lease().unwrap().node_id, 1);
    }

    #[test]
    fn sequential_reconnections_rotate_equal_backends() {
        let pool = BackendPool::default();
        pool.replace(
            (1..=3)
                .map(|node_id| Backend {
                    broadcast_address: format!("broker-{node_id}"),
                    tcp_port: 4150,
                    http_port: 4151,
                    node_id,
                })
                .collect(),
        );
        let first = pool.lease().unwrap().node_id;
        let second = pool.lease().unwrap().node_id;
        assert_ne!(first, second);
    }

    #[tokio::test]
    async fn removing_a_backend_invalidates_its_active_lease() {
        let pool = BackendPool::default();
        pool.replace(vec![Backend {
            broadcast_address: "broker-1".into(),
            tcp_port: 4150,
            http_port: 4151,
            node_id: 1,
        }]);
        let lease = pool.lease().unwrap();
        let mut invalidation = lease.invalidation();
        pool.replace(Vec::new());
        assert!(invalidation.changed().await.is_ok() || invalidation.has_changed().is_err());
    }

    proptest::proptest! {
        /// Partial-selection shuffle correctness & deduplication invariant:
        /// BackendPool::shuffled(limit) must return min(limit, unique_backends) distinct pool members.
        #[test]
        fn prop_backend_pool_shuffled_distinct_and_bounded(
            node_ids in proptest::collection::vec(1u64..32, 0..30),
            limit in 0usize..36,
        ) {
            let pool = BackendPool::default();
            let backends: Vec<Backend> = node_ids
                .iter()
                .map(|&node_id| Backend {
                    broadcast_address: format!("broker-{node_id}"),
                    tcp_port: 4150,
                    http_port: 4151,
                    node_id,
                })
                .collect();
            let unique: std::collections::BTreeSet<u64> = node_ids.into_iter().collect();
            pool.replace(backends);

            proptest::prop_assert_eq!(pool.len(), unique.len());
            let picked = pool.shuffled(limit);
            proptest::prop_assert_eq!(picked.len(), limit.min(unique.len()));
            let picked_ids: std::collections::BTreeSet<u64> =
                picked.iter().map(|b| b.node_id).collect();
            proptest::prop_assert_eq!(picked_ids.len(), picked.len());
            for id in picked_ids {
                proptest::prop_assert!(unique.contains(&id));
            }
        }
    }
}
