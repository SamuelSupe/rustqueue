//! Routing contracts shared by the managed workloads and the Operator.

pub mod kodo {
    /// The compatibility client caches one TCP and one Stats address per shard.
    pub const SHARDS: usize = 3;
    pub const TCP_PORTS: [u16; SHARDS] = [4150, 4152, 4153];
    pub const STATS_HTTP_PORTS: [u16; SHARDS] = [4151, 4154, 4155];
    pub const METRICS_HTTP_PORT: u16 = 4160;

    pub fn stats_shard(node_id: u64) -> usize {
        (node_id.saturating_sub(1) % SHARDS as u64) as usize
    }
}

pub mod discovery {
    use std::time::Duration;

    pub const POLL_INTERVAL_MS: u64 = 2_000;
    pub const STALE_AFTER_MS: u64 = 5_000;
    pub const ENDPOINT_SLICE_TIMEOUT_MS: u64 = 1_500;
    pub const REGISTRY_CONNECT_TIMEOUT_MS: u64 = 300;
    pub const REGISTRY_TIMEOUT_MS: u64 = 750;
    pub const MAX_PARALLEL_POLLS: usize = 128;

    pub fn validate(
        poll_interval: Duration,
        stale_after: Duration,
        endpoint_slice_timeout: Duration,
        registry_connect_timeout: Duration,
        registry_timeout: Duration,
        max_parallel_polls: usize,
    ) -> Result<(), &'static str> {
        if poll_interval.is_zero() || stale_after <= poll_interval {
            return Err("discovery requires 0 < pollIntervalMs < staleAfterMs");
        }
        if endpoint_slice_timeout.is_zero() {
            return Err("discovery.endpointSliceTimeoutMs must be greater than zero");
        }
        if registry_connect_timeout.is_zero() || registry_timeout < registry_connect_timeout {
            return Err("discovery requires 0 < registryConnectTimeoutMs <= registryTimeoutMs");
        }
        if max_parallel_polls == 0 {
            return Err("discovery.maxParallelPolls must be greater than zero");
        }
        Ok(())
    }
}
