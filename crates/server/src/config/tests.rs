use super::*;

#[test]
fn example_configuration_is_valid() {
    let config: Config =
        toml::from_str(include_str!("../../../../rustqueue.example.toml")).unwrap();
    config.validate().unwrap();
    assert!(!config.storage.io_uring_enabled);
}

#[test]
fn broker_tuning_reaches_the_queue_and_rejects_invalid_limits() {
    let config: Config = toml::from_str(
        r#"
        [queue]
        max_channels_per_topic = 2048
        max_fetch_messages = 128
        fetch_wait_ms = 1750
        publish_group_max_requests = 23
        publish_group_max_bytes = 65536
        publish_group_delay_micros = 0
        channel_group_max_requests = 77
        channel_group_delay_micros = 345
        dead_letter_naming = "legacy"
        [storage]
        payload_read_workers = 24
    "#,
    )
    .unwrap();
    config.validate().unwrap();
    let broker = config.broker_config();
    assert_eq!(broker.max_channels_per_topic, 2048);
    assert_eq!(broker.max_fetch_messages, 128);
    assert_eq!(broker.fetch_wait_limit, Duration::from_millis(1750));
    assert_eq!(broker.publish_group_max_requests, 23);
    assert_eq!(broker.publish_group_max_bytes, 65536);
    assert_eq!(broker.publish_group_delay, Duration::ZERO);
    assert_eq!(broker.channel_group_max_requests, 77);
    assert_eq!(broker.channel_group_delay, Duration::from_micros(345));
    assert_eq!(broker.payload_read_workers, 24);

    for invalid in [
        "queue.max_channels_per_topic = 0",
        "queue.max_fetch_messages = 0",
        "queue.fetch_wait_ms = 3600001",
        "queue.channel_group_delay_micros = 1000001",
        "queue.ttl_scan_interval_ms = 0",
        "queue.ttl_topics_per_tick = 0",
        "storage.disk_poll_interval_ms = 0",
        "storage.gc_interval_ms = 0",
        "storage.gc_topics_per_tick = 65537",
        "storage.payload_read_workers = 257",
        "queue.dead_letter_naming = 'unknown'",
    ] {
        let config: Config = toml::from_str(invalid).unwrap();
        assert!(config.validate().is_err(), "accepted {invalid}");
    }
}

#[test]
fn io_uring_configuration_is_opt_in_and_linux_only() {
    let config: Config = toml::from_str("[storage]\nio_uring_enabled = true").unwrap();
    assert!(config.storage.io_uring_enabled);
    assert_eq!(config.validate().is_ok(), cfg!(target_os = "linux"));
}

#[test]
fn default_bootstrap_window_covers_official_lookup_poll_jitter() {
    assert_eq!(Config::default().queue.bootstrap_retention_seconds, 90);
    assert!(Config::default().queue.bootstrap_retention_seconds >= 78);
}

#[test]
fn relaxed_acknowledgement_requires_bounded_sync_thresholds() {
    let mut config = Config::default();
    assert_eq!(config.queue.publish_ack_mode, PublishAckMode::Durable);

    config.queue.publish_ack_mode = PublishAckMode::WriteAck;
    config.queue.relaxed_sync_bytes = RELAXED_SYNC_MIN_BYTES - 1;
    assert!(config.validate().is_err());

    config.queue.relaxed_sync_bytes = RELAXED_SYNC_MIN_BYTES;
    config.queue.relaxed_sync_messages = 0;
    assert!(config.validate().is_err());

    config.queue.relaxed_sync_messages = 1;
    config.queue.relaxed_sync_interval_ms = 0;
    assert!(config.validate().is_err());
}

#[test]
fn maintenance_has_a_startup_quiet_period() {
    assert_eq!(
        Config::default().storage.maintenance_startup_delay_seconds,
        30
    );
}

#[test]
fn accepts_the_documented_large_message_limits() {
    let mut config = Config::default();
    config.storage.feature_level = 2;
    config.storage.max_segment_bytes = 256 * 1024 * 1024;
    config.queue.max_message_bytes = MAX_SUPPORTED_MESSAGE_BYTES;
    config.limits.max_body_bytes = MAX_SUPPORTED_BATCH_BYTES;
    config.limits.connection_publish_inflight_bytes = 160 * 1024 * 1024;
    config.limits.node_publish_inflight_bytes = 1024 * 1024 * 1024;
    config.limits.connection_delivery_inflight_bytes = 128 * 1024 * 1024;
    config.limits.node_delivery_inflight_bytes = 1024 * 1024 * 1024;
    config.validate().unwrap();
}

#[test]
fn binary_capabilities_advertise_protocol_limits() {
    let capabilities = serde_json::to_value(runtime_capabilities()).unwrap();
    assert_eq!(
        capabilities["maximum_message_bytes"],
        MAX_SUPPORTED_MESSAGE_BYTES
    );
    assert_eq!(
        capabilities["maximum_batch_bytes"],
        MAX_SUPPORTED_BATCH_BYTES
    );
}

#[test]
fn websocket_defaults_are_opt_in_and_capability_is_advertised() {
    let config = Config::default();
    assert!(!config.websocket.enabled);
    assert_eq!(config.websocket.max_connections, 1_024);
    assert_eq!(config.websocket.max_connections_per_topic, 256);
    assert_eq!(config.websocket.frame_inflight_bytes, 128 * 1024 * 1024);
    assert!(config.websocket.allowed_origins.is_empty());

    let capabilities = serde_json::to_value(runtime_capabilities()).unwrap();
    assert_eq!(capabilities["websocket_ttl_live_v1"], true);
}

#[test]
fn kodo_cleanup_is_disabled_until_cluster_wide_deletion_is_atomic() {
    let root = tempfile::tempdir().unwrap();
    let cleanup = root.path().join("cleanup-token");
    let admin = root.path().join("admin-token");
    std::fs::write(&cleanup, "cleanup-secret").unwrap();
    std::fs::write(&admin, "cleanup-secret").unwrap();
    let mut config = Config::default();
    config.security.kodo_cleanup_enabled = true;
    assert!(config.validate().is_err());
    config.network.kodo_http_address = Some("0.0.0.0:4152".parse().unwrap());
    config.security.kodo_cleanup_token_file = Some(cleanup);
    config.security.admin_token_file = Some(admin.clone());
    assert!(config.validate().is_err());
    std::fs::write(admin, "admin-secret").unwrap();
    let error = config.validate().unwrap_err();
    assert!(error.to_string().contains("cluster-wide atomic deletion"));
}

#[test]
fn large_record_contract_requires_storage_feature_level_two() {
    let mut config = Config::default();
    config.storage.max_segment_bytes = 256 * 1024 * 1024;
    config.queue.max_message_bytes = MAX_SUPPORTED_MESSAGE_BYTES;
    config.limits.max_body_bytes = MAX_SUPPORTED_BATCH_BYTES;
    config.limits.connection_publish_inflight_bytes = 160 * 1024 * 1024;
    config.limits.node_publish_inflight_bytes = 1024 * 1024 * 1024;
    config.limits.connection_delivery_inflight_bytes = 128 * 1024 * 1024;
    config.limits.node_delivery_inflight_bytes = 1024 * 1024 * 1024;
    assert!(config.validate().is_err());

    config.storage.feature_level = 2;
    config.validate().unwrap();
}

#[test]
fn feature_level_two_keeps_enough_budget_to_read_retained_large_messages() {
    let mut config = Config::default();
    config.storage.feature_level = 2;
    assert!(config.validate().is_err());
    config.limits.connection_delivery_inflight_bytes = MAX_SUPPORTED_MESSAGE_BYTES;
    config.limits.node_delivery_inflight_bytes = 2 * MAX_SUPPORTED_MESSAGE_BYTES;
    config.validate().unwrap();
}

#[test]
fn large_publish_body_requires_matching_inflight_budget() {
    let mut config = Config::default();
    config.storage.feature_level = 2;
    config.storage.max_segment_bytes = 256 * 1024 * 1024;
    config.queue.max_message_bytes = MAX_SUPPORTED_MESSAGE_BYTES;
    config.limits.max_body_bytes = MAX_SUPPORTED_MESSAGE_BYTES;
    config.limits.connection_delivery_inflight_bytes = MAX_SUPPORTED_MESSAGE_BYTES;
    config.limits.node_delivery_inflight_bytes = 2 * MAX_SUPPORTED_MESSAGE_BYTES;
    assert!(config.validate().is_err());

    config.limits.connection_publish_inflight_bytes = 160 * 1024 * 1024;
    config.limits.node_publish_inflight_bytes = 512 * 1024 * 1024;
    config.validate().unwrap();
}

#[test]
fn rejects_limits_above_the_stable_wire_contract() {
    let mut config = Config::default();
    config.queue.max_message_bytes = MAX_SUPPORTED_MESSAGE_BYTES + 1;
    config.limits.max_body_bytes = MAX_SUPPORTED_BATCH_BYTES;
    assert!(config.validate().is_err());

    config.queue.max_message_bytes = MAX_SUPPORTED_MESSAGE_BYTES;
    config.limits.max_body_bytes = MAX_SUPPORTED_BATCH_BYTES + 1;
    config.limits.connection_publish_inflight_bytes = config.limits.max_body_bytes;
    assert!(config.validate().is_err());
}

#[test]
fn rejects_unbounded_topic_worker_configuration() {
    let mut config = Config::default();
    config.queue.max_publish_workers = 0;
    assert!(config.validate().is_err());
    config.queue.max_publish_workers = 1;
    config.queue.max_topics = 0;
    assert!(config.validate().is_err());
}

#[test]
fn rejects_zero_protocol_capacity_and_timeouts() {
    let mut config = Config::default();
    config.limits.max_connections = 0;
    assert!(config.validate().is_err());

    let mut config = Config::default();
    config.limits.max_connections = 1;
    config.limits.max_rdy_count = 0;
    assert!(config.validate().is_err());

    let mut config = Config::default();
    config.limits.max_rdy_count = 1;
    config.limits.tcp_command_timeout_ms = 0;
    assert!(config.validate().is_err());

    let mut config = Config::default();
    config.limits.http_body_timeout_ms = 0;
    assert!(config.validate().is_err());

    let mut config = Config::default();
    config.limits.auth_max_ttl_seconds = 0;
    assert!(config.validate().is_err());

    let mut config = Config::default();
    config.limits.auth_memory_bytes = 0;
    assert!(config.validate().is_err());

    let mut config = Config::default();
    config.limits.http_body_timeout_ms = 1;
    config.queue.message_timeout_ms = config.queue.max_message_timeout_ms + 1;
    assert!(config.validate().is_err());

    let mut config = Config::default();
    config.limits.max_heartbeat_interval_ms = i64::MAX as u64 + 1;
    assert!(config.validate().is_err());

    let mut config = Config::default();
    config.limits.max_output_buffer_timeout_ms = i64::MAX as u64 + 1;
    assert!(config.validate().is_err());
}

#[test]
fn auth_memory_budget_must_cover_response_working_set() {
    let mut config = Config::default();
    config.limits.auth_memory_bytes = config.limits.auth_response_bytes * 4 - 1;
    assert!(config.validate().is_err());

    config.limits.auth_memory_bytes = config.limits.auth_response_bytes * 4;
    config.validate().unwrap();
}

#[test]
fn rejects_limits_that_would_panic_runtime_primitives() {
    let mut config = Config::default();
    config.limits.max_connections = tokio::sync::Semaphore::MAX_PERMITS + 1;
    assert!(config.validate().is_err());

    let mut config = Config::default();
    config.shutdown.grace_seconds = u64::MAX;
    assert!(config.validate().is_err());

    let mut config = Config::default();
    config.limits.auth_max_ttl_seconds = u64::MAX;
    assert!(config.validate().is_err());

    let mut config = Config::default();
    config.limits.connection_publish_inflight_bytes = usize::MAX;
    config.limits.node_publish_inflight_bytes = usize::MAX;
    let error = config.validate().unwrap_err();
    assert!(error.to_string().contains("publish inflight limits"));
}

#[test]
fn rejects_an_unbounded_detailed_metric_configuration() {
    let mut config = Config::default();
    config.metrics.max_detailed_series = 0;
    assert!(config.validate().is_err());
}

#[test]
fn delivery_budget_must_fit_a_message_and_the_node_budget() {
    let mut config = Config::default();
    config.limits.connection_delivery_inflight_bytes = config.queue.max_message_bytes - 1;
    assert!(config.validate().is_err());

    config.limits.connection_delivery_inflight_bytes = config.queue.max_message_bytes;
    config.limits.node_delivery_inflight_bytes = config.queue.max_message_bytes - 1;
    assert!(config.validate().is_err());
}
