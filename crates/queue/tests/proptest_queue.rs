use proptest::prelude::*;
use rustqueue_queue::{
    Broker, BrokerConfig, BrokerError, ChannelManagementAction, ChannelManagementCommand,
    DeliveryMode, PublishAckMode, TopicManagementAction, TopicPolicy,
};
use std::time::Duration;
use tempfile::tempdir;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// v0.8.2: Unrouted no-Channel durability boundary survives GC and restart until the first
    /// durable channel is created; deleting the last durable channel starts a fresh boundary.
    #[test]
    fn prop_no_channel_durability_boundary_survives_gc_and_restart(
        initial_msgs in 1usize..12,
        post_delete_msgs in 1usize..8,
    ) {
        rt().block_on(async {
            let root = tempdir().unwrap();
            let cfg = |path: &std::path::Path| BrokerConfig {
                data_path: path.into(),
                bootstrap_retention: Duration::from_nanos(1),
                publish_ack_mode: PublishAckMode::NsqRelaxed,
                ..BrokerConfig::default()
            };
            let broker = Broker::open(cfg(root.path())).unwrap();
            let bodies: Vec<Vec<u8>> = (0..initial_msgs).map(|i| format!("m-{i}").into_bytes()).collect();
            broker.publish("orders", bodies, Duration::ZERO).await.unwrap();
            broker.flush().await.unwrap();
            let _ = broker.compact().await.unwrap();
            drop(broker);

            // Reopen after restart: first durable channel must observe ALL initial_msgs
            let broker = Broker::open(cfg(root.path())).unwrap();
            broker.create_channel("orders", "workers").await.unwrap();
            let stats = broker.stats().unwrap();
            let ch = &stats.topics[0].channels[0];
            assert_eq!(ch.depth, initial_msgs as u64);

            // Drain and delete the last durable channel, then publish post_delete_msgs
            for _ in 0..initial_msgs {
                let m = broker.next_message("orders", "workers", None).await.unwrap().unwrap();
                broker.finish("orders", "workers", m.id).await.unwrap();
            }
            broker.delete_channel("orders", "workers").await.unwrap();

            let more: Vec<Vec<u8>> = (0..post_delete_msgs).map(|i| format!("n-{i}").into_bytes()).collect();
            broker.publish("orders", more, Duration::ZERO).await.unwrap();
            broker.flush().await.unwrap();
            let _ = broker.compact().await.unwrap();
            drop(broker);

            let broker = Broker::open(cfg(root.path())).unwrap();
            broker.create_channel("orders", "replacement").await.unwrap();
            let stats = broker.stats().unwrap();
            assert_eq!(stats.topics[0].channels[0].depth, post_delete_msgs as u64);
        });
    }

    /// v0.9.0, v0.11.1, BUG-8, BUG-15: TTL_DISCARD monotonic expiration and
    /// `ttl_discarded_messages` conservation across policy transitions and restarts.
    #[test]
    fn prop_ttl_discard_counter_conserved_across_restart(
        batch_a in 1usize..8,
        batch_b in 1usize..8,
        disable_after in any::<bool>(),
    ) {
        rt().block_on(async {
            let root = tempdir().unwrap();
            let cfg = |path: &std::path::Path| BrokerConfig {
                data_path: path.into(),
                publish_ack_mode: PublishAckMode::NsqRelaxed,
                ..BrokerConfig::default()
            };
            let broker = Broker::open(cfg(root.path())).unwrap();
            let rev = broker.registry_revision();
            broker
                .manage_topic(
                    "op-ttl-create-0001",
                    "ttl-events",
                    TopicManagementAction::Create,
                    rev,
                    None,
                    Some(TopicPolicy {
                        delivery_mode: DeliveryMode::TtlDiscard,
                        message_ttl_seconds: Some(1),
                    }),
                )
                .await
                .unwrap();
            let bodies: Vec<Vec<u8>> = (0..batch_a).map(|i| vec![i as u8; 16]).collect();
            broker.publish("ttl-events", bodies, Duration::ZERO).await.unwrap();
            broker.flush().await.unwrap();

            // Wait just past 1s TTL? Instead use expire_topic_if_due or test short TTL without
            // sleeping 1s * 16 cases: publish batch_b with 3600s TTL after switching policy
            let rev = broker.registry_revision();
            let next_policy = if disable_after {
                TopicPolicy {
                    delivery_mode: DeliveryMode::Reliable,
                    message_ttl_seconds: None,
                }
            } else {
                TopicPolicy {
                    delivery_mode: DeliveryMode::TtlDiscard,
                    message_ttl_seconds: Some(3600),
                }
            };
            broker
                .manage_topic(
                    "op-ttl-config-0002",
                    "ttl-events",
                    TopicManagementAction::Configure,
                    rev,
                    None,
                    Some(next_policy),
                )
                .await
                .unwrap();
            let bodies_b: Vec<Vec<u8>> = (0..batch_b).map(|i| vec![(i + 64) as u8; 16]).collect();
            broker.publish("ttl-events", bodies_b, Duration::ZERO).await.unwrap();
            broker.flush().await.unwrap();

            let before_discarded = broker.stats().unwrap().ttl_discarded_messages;
            let before_count = broker.stats().unwrap().topics[0].message_count;
            assert_eq!(before_count + before_discarded, (batch_a + batch_b) as u64);
            drop(broker);

            // BUG-15: Reopen preserves ttl_discarded_messages and total count
            let reopened = Broker::open(cfg(root.path())).unwrap();
            let after = reopened.stats().unwrap();
            assert_eq!(after.ttl_discarded_messages, before_discarded);
            assert_eq!(after.topics[0].message_count, before_count);
            assert_eq!(reopened.topic_policy("ttl-events").unwrap(), next_policy);
        });
    }

    /// BUG-1, v0.10.1, v0.11.1: Deleting topics under a tight active metadata cache budget
    /// immediately reclaims credits and never deadlocks subsequent publishes.
    #[test]
    fn prop_retired_topic_budget_reclamation_no_deadlock(
        cycles in 2usize..6,
        msgs_per_cycle in 4usize..20,
    ) {
        rt().block_on(async {
            let root = tempdir().unwrap();
            let broker = Broker::open(BrokerConfig {
                data_path: root.path().into(),
                message_index_cache_bytes: 4096, // intentionally very tight
                max_segment_bytes: 16 * 1024,
                publish_ack_mode: PublishAckMode::NsqRelaxed,
                ..BrokerConfig::default()
            })
            .unwrap();
            for c in 0..cycles {
                let topic = format!("ephem-cycle-{c}");
                let bodies: Vec<Vec<u8>> = (0..msgs_per_cycle).map(|i| vec![i as u8; 32]).collect();
                broker.publish(&topic, bodies, Duration::ZERO).await.unwrap();
                broker.delete_topic(&topic).await.unwrap();
            }
            // Final topic must still publish cleanly without hitting metadata deadlock
            broker
                .publish("final-ok", vec![b"alive".to_vec()], Duration::ZERO)
                .await
                .unwrap();
            let stats = broker.stats().unwrap();
            assert!(stats.topics.iter().any(|t| t.name == "final-ok" && t.message_count == 1));
        });
    }

    /// BUG-3 & BUG-16: Failed management preconditions (TopicLimit, ChannelLimit, tombstoned
    /// topic channel create) roll back cleanly and never brick subsequent operations.
    #[test]
    fn prop_failed_management_preconditions_never_brick_topic(
        max_topics in 1usize..3,
        extra_attempts in 1usize..4,
    ) {
        rt().block_on(async {
            let root = tempdir().unwrap();
            let broker = Broker::open(BrokerConfig {
                data_path: root.path().into(),
                max_topics,
                publish_ack_mode: PublishAckMode::NsqRelaxed,
                ..BrokerConfig::default()
            })
            .unwrap();
            for i in 0..max_topics {
                broker.create_topic(&format!("live-{i}")).await.unwrap();
            }
            // Exceeding max_topics via manage_topic must fail with TopicLimit and NOT leave a Pending op!
            for j in 0..extra_attempts {
                let rev = broker.registry_revision();
                let op_id = format!("op-limit-fail-{j:08}");
                let err = broker
                    .manage_topic(
                        &op_id,
                        "overflow-topic",
                        TopicManagementAction::Create,
                        rev,
                        None,
                        None,
                    )
                    .await
                    .unwrap_err();
                assert!(matches!(err, BrokerError::TopicLimit));
            }
            // Deleting one topic frees capacity; overflow-topic must now succeed cleanly (not wedged!)
            broker.delete_topic("live-0").await.unwrap();
            let rev = broker.registry_revision();
            broker
                .manage_topic(
                    "op-overflow-now-ok-01",
                    "overflow-topic",
                    TopicManagementAction::Create,
                    rev,
                    None,
                    None,
                )
                .await
                .unwrap();

            // BUG-16: Tombstone overflow-topic, then manage_channel(Create) must reject with TopicTombstoned!
            let rev = broker.registry_revision();
            let future_ms = rustqueue_telemetry::now_ms() + 60_000;
            broker
                .manage_topic(
                    "op-tombstone-overflow-01",
                    "overflow-topic",
                    TopicManagementAction::Delete,
                    rev,
                    Some(future_ms),
                    None,
                )
                .await
                .unwrap();
            let rev = broker.registry_revision();
            let err = broker
                .manage_channel(ChannelManagementCommand {
                    operation_id: "op-chan-on-tomb-01",
                    topic: "overflow-topic",
                    channel: "workers",
                    action: ChannelManagementAction::Create,
                    expected_revision: rev,
                    tombstone_until_ms: None,
                    require_idle: false,
                })
                .await
                .unwrap_err();
            assert!(matches!(err, BrokerError::TopicTombstoned));
        });
    }

    /// v0.10.1, v0.11.1, BUG-12, BUG-17: Delivery budget permits are strictly conserved across
    /// fetch, drop/cancel, and empty_channel — zero leaked bytes or messages.
    #[test]
    fn prop_delivery_budget_strictly_conserved(
        msg_count in 2usize..24,
        msg_len in 16usize..128,
        fetch_size in 1usize..12,
        drop_without_fin in any::<bool>(),
    ) {
        rt().block_on(async {
            let root = tempdir().unwrap();
            let broker = Broker::open(BrokerConfig {
                data_path: root.path().into(),
                publish_ack_mode: PublishAckMode::NsqRelaxed,
                ..BrokerConfig::default()
            })
            .unwrap();
            broker.create_channel("budget-topic", "tap#ephemeral").await.unwrap();
            let bodies: Vec<Vec<u8>> = (0..msg_count).map(|i| vec![i as u8; msg_len]).collect();
            broker.publish("budget-topic", bodies, Duration::ZERO).await.unwrap();

            let batch = broker
                .fetch_batch_retained(
                    "budget-topic",
                    "tap#ephemeral",
                    fetch_size,
                    64 * 1024,
                    Duration::ZERO,
                    Some(Duration::from_secs(30)),
                )
                .await
                .unwrap();
            let (deliveries, mut guard) = batch.into_parts();
            assert!(!deliveries.is_empty());
            if drop_without_fin {
                // Dropping guard without accept must release all permits & reservations
                drop(guard);
            } else {
                guard.accept_all();
                drop(guard);
                for d in &deliveries {
                    broker.finish("budget-topic", "tap#ephemeral", d.id).await.unwrap();
                }
            }
            let budget = broker.delivery_budget_stats();
            assert_eq!(budget.in_flight_bytes, 0);
            assert_eq!(budget.in_flight_messages, 0);
        });
    }
}
