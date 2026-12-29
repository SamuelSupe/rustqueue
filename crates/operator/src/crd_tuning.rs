use crate::RustQueueSpec;
use anyhow::bail;
use rustqueue_telemetry::routing::discovery;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

// Keep the allowlist, validation and Broker environment keys in lockstep.
// An omitted option leaves the running image's own default intact.
macro_rules! broker_tuning {
    ($($field:ident: $range:expr),+ $(,)?) => {
        #[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
        #[serde(rename_all = "camelCase")]
        pub struct BrokerTuning {
            $(
                #[serde(default, skip_serializing_if = "Option::is_none")]
                pub $field: Option<u64>,
            )+
        }

        impl BrokerTuning {
            pub(crate) fn is_empty(&self) -> bool {
                $(self.$field.is_none())&&+
            }

            fn environment(&self) -> anyhow::Result<BTreeMap<String, String>> {
                let mut env = BTreeMap::new();
                $(
                    if let Some(value) = self.$field {
                        let name = stringify!($field);
                        if !($range).contains(&value) {
                            bail!("brokerTuning {name} must be in {:?}", $range);
                        }
                        env.insert(format!("RUSTQUEUE_{}", name.to_ascii_uppercase()), value.to_string());
                    }
                )+
                Ok(env)
            }
        }
    };
}

broker_tuning! {
    max_channels_per_topic: 1..=65_536,
    message_retention_seconds: 0..=i64::MAX as u64,
    publish_group_max_requests: 1..=65_536,
    publish_group_max_bytes: 1..=134_217_728,
    publish_group_delay_micros: 0..=1_000_000,
    channel_group_max_requests: 1..=65_536,
    channel_group_delay_micros: 0..=1_000_000,
    payload_read_workers: 0..=256,
    max_fetch_messages: 1..=65_535,
    fetch_wait_ms: 1..=3_600_000,
    disk_poll_interval_ms: 1..=3_600_000,
    gc_interval_ms: 1..=3_600_000,
    gc_topics_per_tick: 1..=65_536,
    ttl_scan_interval_ms: 1..=3_600_000,
    ttl_topics_per_tick: 1..=65_536,
}

impl RustQueueSpec {
    pub(crate) fn broker_overrides(&self) -> anyhow::Result<BTreeMap<String, String>> {
        let mut env = self.broker_tuning.environment()?;
        if let Some(naming) = &self.dead_letter_naming {
            if !matches!(naming.as_str(), "auto" | "legacy") {
                bail!("deadLetterNaming must be auto or legacy");
            }
            env.insert("RUSTQUEUE_DEAD_LETTER_NAMING".into(), naming.clone());
        }
        Ok(env)
    }

    pub(crate) fn max_body_bytes(&self) -> usize {
        if self.kodo_compatibility.enabled {
            128 * 1024 * 1024
        } else {
            (64 * 1024 * 1024).max(self.max_message_bytes)
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(default, rename_all = "camelCase")]
pub struct DiscoverySpec {
    pub poll_interval_ms: u64,
    pub stale_after_ms: u64,
    pub endpoint_slice_timeout_ms: u64,
    pub registry_connect_timeout_ms: u64,
    pub registry_timeout_ms: u64,
    pub max_parallel_polls: usize,
}

impl Default for DiscoverySpec {
    fn default() -> Self {
        Self {
            poll_interval_ms: discovery::POLL_INTERVAL_MS,
            stale_after_ms: discovery::STALE_AFTER_MS,
            endpoint_slice_timeout_ms: discovery::ENDPOINT_SLICE_TIMEOUT_MS,
            registry_connect_timeout_ms: discovery::REGISTRY_CONNECT_TIMEOUT_MS,
            registry_timeout_ms: discovery::REGISTRY_TIMEOUT_MS,
            max_parallel_polls: discovery::MAX_PARALLEL_POLLS,
        }
    }
}

impl DiscoverySpec {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        discovery::validate(
            Duration::from_millis(self.poll_interval_ms),
            Duration::from_millis(self.stale_after_ms),
            Duration::from_millis(self.endpoint_slice_timeout_ms),
            Duration::from_millis(self.registry_connect_timeout_ms),
            Duration::from_millis(self.registry_timeout_ms),
            self.max_parallel_polls,
        )
        .map_err(anyhow::Error::msg)
    }
}
