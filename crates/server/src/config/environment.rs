use super::Config;
use anyhow::Context;
use std::env;

macro_rules! parse_envs {
    ($($name:literal => $target:expr),* $(,)?) => {
        $(set_from_env($name, &mut $target)?;)*
    };
}

macro_rules! string_envs {
    ($($name:literal => $target:expr),* $(,)?) => {
        $(if let Ok(value) = env::var($name) { $target = value; })*
    };
}

impl Config {
    pub(super) fn apply_environment(&mut self) -> anyhow::Result<()> {
        if env::var_os("RUSTQUEUE_NODE_ID").is_some() {
            set_from_env("RUSTQUEUE_NODE_ID", &mut self.node.id)?;
        } else if let Ok(pod_name) = env::var("POD_NAME") {
            let ordinal = pod_name
                .rsplit_once('-')
                .and_then(|(_, value)| value.parse::<u64>().ok())
                .with_context(|| "POD_NAME must end in a StatefulSet ordinal")?;
            self.node.id = ordinal.saturating_add(1);
        }
        string_envs! {
            "RUSTQUEUE_DEAD_LETTER_NAMING" => self.queue.dead_letter_naming,
            "RUSTQUEUE_BROADCAST_ADDRESS" => self.node.broadcast_address,
            "RUSTQUEUE_DEAD_LETTER_SUFFIX" => self.queue.dead_letter_suffix,
            "RUSTQUEUE_LOG_FORMAT" => self.log_format,
        }
        if let Ok(value) = env::var("RUSTQUEUE_WEBSOCKET_ALLOWED_ORIGINS") {
            self.websocket.allowed_origins = value
                .split(',')
                .map(str::trim)
                .filter(|origin| !origin.is_empty())
                .map(str::to_owned)
                .collect();
        }
        if let Ok(value) = env::var("RUSTQUEUE_KODO_HTTP_ADDRESS") {
            self.network.kodo_http_address = Some(
                value
                    .parse()
                    .context("parse environment variable RUSTQUEUE_KODO_HTTP_ADDRESS")?,
            );
        }
        if let Ok(value) = env::var("RUSTQUEUE_DATA_PATH") {
            self.storage.data_path = value.into();
        }
        parse_envs! {
            "RUSTQUEUE_DISK_POLL_INTERVAL_MS" => self.storage.disk_poll_interval_ms,
            "RUSTQUEUE_GC_INTERVAL_MS" => self.storage.gc_interval_ms,
            "RUSTQUEUE_GC_TOPICS_PER_TICK" => self.storage.gc_topics_per_tick,
            "RUSTQUEUE_PAYLOAD_READ_WORKERS" => self.storage.payload_read_workers,
            "RUSTQUEUE_MAX_CHANNELS_PER_TOPIC" => self.queue.max_channels_per_topic,
            "RUSTQUEUE_PUBLISH_GROUP_MAX_REQUESTS" => self.queue.publish_group_max_requests,
            "RUSTQUEUE_PUBLISH_GROUP_MAX_BYTES" => self.queue.publish_group_max_bytes,
            "RUSTQUEUE_PUBLISH_GROUP_DELAY_MICROS" => self.queue.publish_group_delay_micros,
            "RUSTQUEUE_CHANNEL_GROUP_MAX_REQUESTS" => self.queue.channel_group_max_requests,
            "RUSTQUEUE_CHANNEL_GROUP_DELAY_MICROS" => self.queue.channel_group_delay_micros,
            "RUSTQUEUE_MAX_FETCH_MESSAGES" => self.queue.max_fetch_messages,
            "RUSTQUEUE_FETCH_WAIT_MS" => self.queue.fetch_wait_ms,
            "RUSTQUEUE_TTL_SCAN_INTERVAL_MS" => self.queue.ttl_scan_interval_ms,
            "RUSTQUEUE_TTL_TOPICS_PER_TICK" => self.queue.ttl_topics_per_tick,
            "RUSTQUEUE_DETAILED_QUEUE_METRICS" => self.metrics.detailed_queue_metrics,
            "RUSTQUEUE_MAX_DETAILED_METRIC_SERIES" => self.metrics.max_detailed_series,
            "RUSTQUEUE_TCP_ADDRESS" => self.network.tcp_address,
            "RUSTQUEUE_HTTP_ADDRESS" => self.network.http_address,
            "RUSTQUEUE_WEBSOCKET_ENABLED" => self.websocket.enabled,
            "RUSTQUEUE_WEBSOCKET_MAX_CONNECTIONS" => self.websocket.max_connections,
            "RUSTQUEUE_WEBSOCKET_MAX_CONNECTIONS_PER_TOPIC" => self.websocket.max_connections_per_topic,
            "RUSTQUEUE_WEBSOCKET_FRAME_INFLIGHT_BYTES" => self.websocket.frame_inflight_bytes,
            "RUSTQUEUE_STORAGE_FEATURE_LEVEL" => self.storage.feature_level,
            "RUSTQUEUE_IO_URING_ENABLED" => self.storage.io_uring_enabled,
            "RUSTQUEUE_SCRUB_BYTES_PER_SECOND" => self.storage.scrub_bytes_per_second,
            "RUSTQUEUE_MESSAGE_INDEX_CACHE_BYTES" => self.storage.message_index_cache_bytes,
            "RUSTQUEUE_MAINTENANCE_STARTUP_DELAY_SECONDS" => self.storage.maintenance_startup_delay_seconds,
            "RUSTQUEUE_PROTECTIVE_EVICTION_ENABLED" => self.storage.protective_eviction_enabled,
            "RUSTQUEUE_DISK_PRESSURE_GRACE_SECONDS" => self.storage.disk_pressure_grace_seconds,
            "RUSTQUEUE_MAX_MESSAGE_BYTES" => self.queue.max_message_bytes,
            "RUSTQUEUE_BOOTSTRAP_RETENTION_SECONDS" => self.queue.bootstrap_retention_seconds,
            "RUSTQUEUE_MAX_TOPICS" => self.queue.max_topics,
            "RUSTQUEUE_MAX_PUBLISH_WORKERS" => self.queue.max_publish_workers,
            "RUSTQUEUE_PUBLISH_WORKER_IDLE_SECONDS" => self.queue.publish_worker_idle_seconds,
            "RUSTQUEUE_PUBLISH_ACK_MODE" => self.queue.publish_ack_mode,
            "RUSTQUEUE_RELAXED_SYNC_MESSAGES" => self.queue.relaxed_sync_messages,
            "RUSTQUEUE_RELAXED_SYNC_BYTES" => self.queue.relaxed_sync_bytes,
            "RUSTQUEUE_RELAXED_SYNC_INTERVAL_MS" => self.queue.relaxed_sync_interval_ms,
            "RUSTQUEUE_MESSAGE_RETENTION_SECONDS" => self.queue.message_retention_seconds,
            "RUSTQUEUE_MAX_DELIVERY_ATTEMPTS" => self.queue.max_delivery_attempts,
            "RUSTQUEUE_MAX_BODY_BYTES" => self.limits.max_body_bytes,
            "RUSTQUEUE_HTTP_BODY_TIMEOUT_MS" => self.limits.http_body_timeout_ms,
            "RUSTQUEUE_DISCONNECT_ON_RETRIABLE_PUBLISH_ERROR" => self.limits.disconnect_on_retriable_publish_error,
            "RUSTQUEUE_TCP_COMMAND_TIMEOUT_MS" => self.limits.tcp_command_timeout_ms,
            "RUSTQUEUE_NODE_PUBLISH_INFLIGHT_BYTES" => self.limits.node_publish_inflight_bytes,
            "RUSTQUEUE_CONNECTION_PUBLISH_INFLIGHT_BYTES" => self.limits.connection_publish_inflight_bytes,
            "RUSTQUEUE_NODE_DELIVERY_INFLIGHT_BYTES" => self.limits.node_delivery_inflight_bytes,
            "RUSTQUEUE_NODE_DELIVERY_INFLIGHT_MESSAGES" => self.limits.node_delivery_inflight_messages,
            "RUSTQUEUE_CONNECTION_DELIVERY_INFLIGHT_BYTES" => self.limits.connection_delivery_inflight_bytes,
        }
        Ok(())
    }
}

fn set_from_env<T>(name: &str, target: &mut T) -> anyhow::Result<()>
where
    T: std::str::FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    if let Ok(value) = env::var(name) {
        *target = value
            .parse()
            .with_context(|| format!("parse environment variable {name}"))?;
    }
    Ok(())
}
