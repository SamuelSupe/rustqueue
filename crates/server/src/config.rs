use anyhow::{bail, Context};
mod environment;
mod validation;

use rustqueue_queue::{BrokerConfig, PublishAckMode, RELAXED_SYNC_MIN_BYTES};
use serde::{Deserialize, Serialize};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const MAX_SUPPORTED_MESSAGE_BYTES: usize = rustqueue_protocol::MAX_MESSAGE_BYTES;
pub const MAX_SUPPORTED_BATCH_BYTES: usize = rustqueue_protocol::MAX_BATCH_BYTES;

#[derive(Clone, Debug, Serialize)]
pub struct RuntimeCapabilities {
    #[serde(flatten)]
    storage: rustqueue_storage::BinaryCapabilities,
    pub maximum_message_bytes: usize,
    pub maximum_batch_bytes: usize,
    pub websocket_ttl_live_v1: bool,
}

pub fn runtime_capabilities() -> RuntimeCapabilities {
    RuntimeCapabilities {
        storage: rustqueue_storage::binary_capabilities(),
        maximum_message_bytes: MAX_SUPPORTED_MESSAGE_BYTES,
        maximum_batch_bytes: MAX_SUPPORTED_BATCH_BYTES,
        websocket_ttl_live_v1: true,
    }
}

macro_rules! config_struct {
    (pub struct $name:ident { $(pub $field:ident: $ty:ty = $default:expr,)* }) => {
        #[derive(Clone, Debug, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        pub struct $name {
            $(pub $field: $ty,)*
        }

        impl Default for $name {
            fn default() -> Self {
                Self { $($field: $default,)* }
            }
        }
    };
}

config_struct! {
    pub struct Config {
        pub node: NodeConfig = NodeConfig::default(),
        pub network: NetworkConfig = NetworkConfig::default(),
        pub websocket: WebSocketConfig = WebSocketConfig::default(),
        pub storage: StorageConfig = StorageConfig::default(),
        pub queue: QueueConfig = QueueConfig::default(),
        pub security: SecurityConfig = SecurityConfig::default(),
        pub limits: LimitsConfig = LimitsConfig::default(),
        pub metrics: MetricsConfig = MetricsConfig::default(),
        pub shutdown: ShutdownConfig = ShutdownConfig::default(),
        pub log_format: String = "text".into(),
    }
}

config_struct! {
    pub struct WebSocketConfig {
        pub enabled: bool = false,
        pub max_connections: usize = 1_024,
        pub max_connections_per_topic: usize = 256,
        pub frame_inflight_bytes: usize = 128 * 1024 * 1024,
        pub allowed_origins: Vec<String> = Vec::new(),
    }
}

config_struct! {
    pub struct NodeConfig {
        pub id: u64 = 1,
        pub broadcast_address: String = "127.0.0.1".into(),
    }
}

config_struct! {
    pub struct NetworkConfig {
        pub tcp_address: SocketAddr = "0.0.0.0:4150".parse().unwrap(),
        pub http_address: SocketAddr = "0.0.0.0:4151".parse().unwrap(),
        pub kodo_http_address: Option<SocketAddr> = None,
        pub advertised_tcp_port: u16 = 4150,
        pub advertised_http_port: u16 = 4151,
        pub snappy_enabled: bool = true,
        pub deflate_enabled: bool = true,
        pub max_deflate_level: i32 = 6,
    }
}

config_struct! {
    pub struct StorageConfig {
        pub data_path: PathBuf = "data".into(),
        pub io_uring_enabled: bool = false,
        pub feature_level: u32 = rustqueue_storage::BASE_STORAGE_FEATURE_LEVEL,
        pub max_segment_bytes: u64 = 100 * 1024 * 1024,
        pub scrub_interval_seconds: u64 = 3600,
        pub scrub_bytes_per_second: u64 = 64 * 1024 * 1024,
        pub entry_cache_bytes: usize = 64 * 1024 * 1024,
        pub message_index_cache_bytes: usize = 64 * 1024 * 1024,
        pub payload_read_workers: usize = 0,
        pub payload_read_queue: usize = 4096,
        pub maintenance_startup_delay_seconds: u64 = 30,
        pub disk_high_watermark_percent: u8 = 85,
        pub disk_low_watermark_percent: u8 = 75,
        pub min_free_bytes: u64 = 10 * 1024 * 1024 * 1024,
        pub protective_eviction_enabled: bool = false,
        pub disk_pressure_grace_seconds: u64 = 60,
        pub disk_poll_interval_ms: u64 = 1000,
        pub gc_interval_ms: u64 = 5000,
        pub gc_topics_per_tick: usize = 128,
    }
}

config_struct! {
    pub struct QueueConfig {
        pub max_message_bytes: usize = 20 * 1024 * 1024,
        pub message_timeout_ms: u64 = 60_000,
        pub max_message_timeout_ms: u64 = 15 * 60_000,
        pub max_defer_ms: u64 = 60 * 60_000,
        pub max_ack_gap: usize = 65_536,
        pub max_topics: usize = 10_000,
        pub max_channels_per_topic: usize = 1_024,
        pub publish_group_max_requests: usize = 64,
        pub publish_group_max_bytes: usize = 8 * 1024 * 1024,
        pub publish_group_delay_micros: u64 = 1_000,
        pub channel_group_max_requests: usize = 1_024,
        pub channel_group_delay_micros: u64 = 1_000,
        pub max_fetch_messages: u16 = 64,
        pub fetch_wait_ms: u32 = 100,
        pub ttl_scan_interval_ms: u64 = 250,
        pub ttl_topics_per_tick: usize = 128,
        pub max_publish_workers: usize = 1_024,
        pub publish_worker_idle_seconds: u64 = 60,
        pub publish_ack_mode: PublishAckMode = PublishAckMode::Durable,
        pub relaxed_sync_messages: usize = 2_500,
        pub relaxed_sync_bytes: usize = 8 * 1024 * 1024,
        pub relaxed_sync_interval_ms: u64 = 10,
        pub bootstrap_retention_seconds: u64 = 90,
        pub message_retention_seconds: u64 = 0,
        pub max_delivery_attempts: u16 = 16,
        pub dead_letter_suffix: String = ".DLQ".into(),
        pub dead_letter_naming: String = "auto".into(),
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SecurityConfig {
    pub tls: Option<TlsConfig>,
    pub auth_http_addresses: Vec<String>,
    pub admin_token_file: Option<PathBuf>,
    pub publish_token_file: Option<PathBuf>,
    pub registry_token_file: Option<PathBuf>,
    pub console_token_file: Option<PathBuf>,
    pub kodo_cleanup_token_file: Option<PathBuf>,
    pub console_management_enabled: bool,
    pub kodo_cleanup_enabled: bool,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TlsConfig {
    pub certificate_file: PathBuf,
    pub private_key_file: PathBuf,
    pub client_ca_file: Option<PathBuf>,
    pub require_client_certificate: bool,
    pub required: bool,
}

config_struct! {
    pub struct LimitsConfig {
        pub max_body_bytes: usize = 64 * 1024 * 1024,
        pub node_publish_inflight_bytes: usize = 512 * 1024 * 1024,
        pub connection_publish_inflight_bytes: usize = 80 * 1024 * 1024,
        pub node_delivery_inflight_bytes: usize = 512 * 1024 * 1024,
        pub node_delivery_inflight_messages: usize = 262_144,
        pub connection_delivery_inflight_bytes: usize = 32 * 1024 * 1024,
        pub max_rdy_count: u64 = 2500,
        pub max_connections: usize = 10_000,
        pub client_handshake_timeout_ms: u64 = 5_000,
        pub tcp_command_timeout_ms: u64 = 30_000,
        pub heartbeat_interval_ms: u64 = 30_000,
        pub max_heartbeat_interval_ms: u64 = 60_000,
        pub output_buffer_size: usize = 16 * 1024,
        pub max_output_buffer_size: usize = 64 * 1024,
        pub output_buffer_timeout_ms: u64 = 250,
        pub min_output_buffer_timeout_ms: u64 = 25,
        pub max_output_buffer_timeout_ms: u64 = 30_000,
        pub auth_response_bytes: usize = 1024 * 1024,
        pub auth_timeout_ms: u64 = 5_000,
        pub auth_max_ttl_seconds: u64 = 3600,
        pub auth_cache_max_entries: usize = 10_000,
        pub auth_memory_bytes: usize = 256 * 1024 * 1024,
        pub http_body_timeout_ms: u64 = 30_000,
        pub disconnect_on_retriable_publish_error: bool = false,
    }
}

config_struct! {
    pub struct MetricsConfig {
        pub detailed_queue_metrics: bool = false,
        pub max_detailed_series: usize = 1_000,
    }
}

config_struct! {
    pub struct ShutdownConfig {
        pub grace_seconds: u64 = 30,
    }
}

impl Config {
    pub fn load(path: Option<&Path>) -> anyhow::Result<Self> {
        let mut config = match path {
            Some(path) => toml::from_str(
                &fs::read_to_string(path)
                    .with_context(|| format!("read config {}", path.display()))?,
            )
            .with_context(|| format!("parse config {}", path.display()))?,
            None => Self::default(),
        };
        config.apply_environment()?;
        Ok(config)
    }

    pub fn broker_config(&self) -> BrokerConfig {
        BrokerConfig {
            data_path: self.storage.data_path.clone(),
            node_id: self.node.id,
            max_segment_bytes: self.storage.max_segment_bytes,
            max_message_bytes: self.queue.max_message_bytes,
            message_timeout: self.message_timeout(),
            bootstrap_retention: Duration::from_secs(self.queue.bootstrap_retention_seconds),
            max_ack_gap: self.queue.max_ack_gap,
            max_topics: self.queue.max_topics,
            max_channels_per_topic: self.queue.max_channels_per_topic,
            max_fetch_messages: usize::from(self.queue.max_fetch_messages),
            fetch_wait_limit: Duration::from_millis(u64::from(self.queue.fetch_wait_ms))
                .max(Duration::from_secs(1)),
            publish_group_max_requests: self.queue.publish_group_max_requests,
            publish_group_max_bytes: self.queue.publish_group_max_bytes,
            publish_group_delay: Duration::from_micros(self.queue.publish_group_delay_micros),
            channel_group_max_requests: self.queue.channel_group_max_requests,
            channel_group_delay: Duration::from_micros(self.queue.channel_group_delay_micros),
            max_publish_workers: self.queue.max_publish_workers,
            publish_worker_idle: Duration::from_secs(self.queue.publish_worker_idle_seconds),
            publish_ack_mode: self.queue.publish_ack_mode,
            relaxed_sync_messages: self.queue.relaxed_sync_messages,
            relaxed_sync_bytes: self.queue.relaxed_sync_bytes,
            relaxed_sync_interval: Duration::from_millis(self.queue.relaxed_sync_interval_ms),
            entry_cache_bytes: self.storage.entry_cache_bytes,
            message_index_cache_bytes: self.storage.message_index_cache_bytes,
            payload_read_workers: self.storage.payload_read_workers,
            payload_read_queue: self.storage.payload_read_queue,
            io_uring_enabled: self.storage.io_uring_enabled,
            delivery_inflight_bytes: self.limits.node_delivery_inflight_bytes,
            delivery_inflight_messages: self.limits.node_delivery_inflight_messages,
            scrub_bytes_per_second: self.storage.scrub_bytes_per_second,
            storage_feature_level: self.storage.feature_level,
            require_management_fence_sync: self.security.console_management_enabled,
        }
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        self.broker_config().validate_tuning()?;
        if !matches!(self.queue.dead_letter_naming.as_str(), "auto" | "legacy") {
            bail!("queue.dead_letter_naming must be auto or legacy");
        }
        for (name, value) in [
            ("queue.fetch_wait_ms", u64::from(self.queue.fetch_wait_ms)),
            (
                "queue.ttl_scan_interval_ms",
                self.queue.ttl_scan_interval_ms,
            ),
            (
                "storage.disk_poll_interval_ms",
                self.storage.disk_poll_interval_ms,
            ),
            ("storage.gc_interval_ms", self.storage.gc_interval_ms),
        ] {
            if !(1..=3_600_000).contains(&value) {
                bail!("{name} must be in 1..=3600000");
            }
        }
        for (name, value) in [
            ("queue.ttl_topics_per_tick", self.queue.ttl_topics_per_tick),
            (
                "storage.gc_topics_per_tick",
                self.storage.gc_topics_per_tick,
            ),
        ] {
            if !(1..=65_536).contains(&value) {
                bail!("{name} must be in 1..=65536");
            }
        }
        if self.storage.io_uring_enabled && !cfg!(target_os = "linux") {
            bail!("storage.io_uring_enabled requires Linux");
        }
        if self.node.id == 0 || self.node.id > u16::MAX as u64 {
            bail!("node.id must be in 1..=65535");
        }
        if self.node.broadcast_address.trim().is_empty() {
            bail!("node.broadcast_address cannot be empty");
        }
        if self.queue.max_message_bytes == 0
            || self.queue.max_message_bytes > MAX_SUPPORTED_MESSAGE_BYTES
            || self.queue.max_message_bytes > self.limits.max_body_bytes
        {
            bail!("queue.max_message_bytes exceeds the stable wire contract");
        }
        if self.queue.bootstrap_retention_seconds == 0 {
            bail!("queue.bootstrap_retention_seconds must be greater than zero");
        }
        if self.queue.message_timeout_ms == 0
            || self.queue.max_message_timeout_ms < 1_000
            || self.queue.message_timeout_ms > self.queue.max_message_timeout_ms
            || self.queue.max_message_timeout_ms > i64::MAX as u64
            || self.queue.max_defer_ms > i64::MAX as u64
        {
            bail!("queue message timeouts must satisfy 0 < default <= max, max >= 1000ms, and fit signed wire fields");
        }
        if self.queue.max_ack_gap == 0
            || self.queue.max_topics == 0
            || self.queue.max_publish_workers == 0
            || self.queue.publish_worker_idle_seconds == 0
            || (self.queue.publish_ack_mode.is_relaxed()
                && (self.queue.relaxed_sync_messages == 0
                    || self.queue.relaxed_sync_bytes < RELAXED_SYNC_MIN_BYTES
                    || self.queue.relaxed_sync_interval_ms == 0))
        {
            bail!("queue limits must be greater than zero; relaxed sync requires at least one message, 4096 bytes, and a non-zero interval");
        }
        if self.storage.entry_cache_bytes == 0 || self.storage.message_index_cache_bytes == 0 {
            bail!("storage caches must be greater than zero");
        }
        if self.queue.max_delivery_attempts == 0 {
            bail!("queue.max_delivery_attempts must be greater than zero");
        }
        if self.queue.dead_letter_suffix.is_empty()
            || self.queue.dead_letter_suffix.len() > 16
            || !self
                .queue
                .dead_letter_suffix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            bail!("queue.dead_letter_suffix must contain 1..=16 NSQ-safe characters");
        }
        if self.storage.max_segment_bytes < self.limits.max_body_bytes as u64 + 64 {
            bail!("storage.max_segment_bytes must fit one maximum command body");
        }
        if self.storage.feature_level < rustqueue_storage::BASE_STORAGE_FEATURE_LEVEL
            || self.storage.feature_level > rustqueue_storage::MAX_WRITER_FEATURE_LEVEL
        {
            bail!(
                "storage.feature_level must fit this binary's writer range {}..={}",
                rustqueue_storage::BASE_STORAGE_FEATURE_LEVEL,
                rustqueue_storage::MAX_WRITER_FEATURE_LEVEL
            );
        }
        if self.storage.scrub_interval_seconds == 0
            || self.storage.scrub_bytes_per_second == 0
            || self.storage.entry_cache_bytes == 0
            || self.storage.payload_read_queue == 0
        {
            bail!("storage limits must be greater than zero");
        }
        if self.storage.disk_low_watermark_percent >= self.storage.disk_high_watermark_percent
            || self.storage.disk_high_watermark_percent > 100
        {
            bail!("storage disk watermarks must satisfy low < high <= 100");
        }
        if !(1..=9).contains(&self.network.max_deflate_level) {
            bail!("network.max_deflate_level must be in 1..=9");
        }
        if self.websocket.max_connections == 0
            || self.websocket.max_connections > tokio::sync::Semaphore::MAX_PERMITS
            || self.websocket.max_connections_per_topic == 0
            || self.websocket.max_connections_per_topic > self.websocket.max_connections
            || self.websocket.frame_inflight_bytes < self.queue.max_message_bytes.saturating_add(24)
            || self.websocket.frame_inflight_bytes > u32::MAX as usize
        {
            bail!("websocket connection limits must be non-zero and frame_inflight_bytes must fit at least one maximum message and u32");
        }
        if rustqueue_telemetry::has_invalid_allowed_origin(&self.websocket.allowed_origins) {
            bail!("websocket.allowed_origins must contain exact HTTP origins without paths or wildcards");
        }
        if self.security.kodo_cleanup_enabled {
            bail!(
                "Kodo automatic cleanup is disabled until cluster-wide atomic deletion is available"
            );
        }
        if self.network.kodo_http_address.is_some() {
            bail!("network.kodo_http_address is required exactly when Kodo cleanup is enabled");
        }
        if self.shutdown.grace_seconds == 0 {
            bail!("shutdown.grace_seconds must be greater than zero");
        }
        if self.metrics.max_detailed_series == 0 {
            bail!("metrics.max_detailed_series must be greater than zero");
        }
        self.validate_protocol_limits()?;
        self.validate_runtime_limits()?;
        if !matches!(self.log_format.as_str(), "text" | "json") {
            bail!("log_format must be text or json");
        }
        if let Some(tls) = &self.security.tls {
            if !tls.certificate_file.is_file() || !tls.private_key_file.is_file() {
                bail!("TLS certificate and private key must be readable files");
            }
            if tls.require_client_certificate
                && tls.client_ca_file.as_ref().is_none_or(|p| !p.is_file())
            {
                bail!("TLS client CA is required when client certificates are mandatory");
            }
        }
        for path in [
            self.security.admin_token_file.as_ref(),
            self.security.publish_token_file.as_ref(),
            self.security.registry_token_file.as_ref(),
            self.security.console_token_file.as_ref(),
            self.security.kodo_cleanup_token_file.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            if !path.is_file() {
                bail!("secret file {} is not readable", path.display());
            }
        }
        if self.security.console_management_enabled && self.security.console_token_file.is_none() {
            bail!("security.console_token_file is required when console management is enabled");
        }
        Ok(())
    }

    pub fn message_timeout(&self) -> Duration {
        Duration::from_millis(self.queue.message_timeout_ms)
    }
}

#[cfg(test)]
mod tests;
