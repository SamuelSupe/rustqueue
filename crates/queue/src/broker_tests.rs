use super::io::SEQUENCE_RESERVATION;
use super::*;
use crate::outbox::OutboxEntry;
use crate::{
    ChannelManagementAction, ChannelManagementCommand, DeliveryMode, ManagementFenceSnapshot,
    TopicManagementAction, TopicPolicy,
};
use futures::future::join_all;
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tempfile::tempdir;

fn open_broker(path: &std::path::Path) -> Broker {
    Broker::open(BrokerConfig {
        data_path: path.into(),
        ..BrokerConfig::default()
    })
    .unwrap()
}

struct DropProbe(Arc<AtomicBool>);

impl Drop for DropProbe {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_publish_keeps_admission_guard_until_commit_finishes() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_topic("events").await.unwrap();

    let topic = broker.topic("events").unwrap();
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let lock_thread = std::thread::spawn(move || {
        let _lock = topic.state.lock();
        locked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    locked_rx.recv().unwrap();

    let dropped = Arc::new(AtomicBool::new(false));
    let publish = {
        let broker = broker.clone();
        let dropped = Arc::clone(&dropped);
        tokio::spawn(async move {
            broker
                .publish_guarded(
                    "events",
                    vec![bytes::Bytes::from_static(b"body")],
                    Duration::ZERO,
                    DropProbe(dropped),
                )
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(1), async {
        while broker.inner.publish_groups.stats().active_workers == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    publish.abort();
    assert!(publish.await.unwrap_err().is_cancelled());
    assert!(!dropped.load(Ordering::Acquire));

    release_tx.send(()).unwrap();
    lock_thread.join().unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !dropped.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relaxed_publish_waits_for_append_before_acknowledging() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        publish_ack_mode: PublishAckMode::WriteAck,
        relaxed_sync_interval: Duration::from_secs(60),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_topic("events").await.unwrap();

    let handle = broker.topic("events").unwrap();
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let lock_thread = std::thread::spawn(move || {
        let _lock = handle.commit_gate.lock();
        locked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    locked_rx.recv().unwrap();

    let mut publish = tokio::spawn({
        let broker = broker.clone();
        async move {
            broker
                .publish(
                    "events",
                    vec![bytes::Bytes::from_static(b"write-ack")],
                    Duration::ZERO,
                )
                .await
        }
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut publish)
            .await
            .is_err(),
        "write_ack must not acknowledge queue admission before append"
    );

    release_tx.send(()).unwrap();
    lock_thread.join().unwrap();
    assert_eq!(publish.await.unwrap().unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_publish_rechecks_storage_health_before_append() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        publish_ack_mode: PublishAckMode::WriteAck,
        relaxed_sync_interval: Duration::from_secs(60),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_topic("events").await.unwrap();

    let handle = broker.topic("events").unwrap();
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let lock_thread = std::thread::spawn(move || {
        let _lock = handle.commit_gate.lock();
        locked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    locked_rx.recv().unwrap();

    let mut publish = tokio::spawn({
        let broker = broker.clone();
        async move {
            broker
                .publish(
                    "events",
                    vec![bytes::Bytes::from_static(b"must-not-append")],
                    Duration::ZERO,
                )
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while broker.inner.publish_groups.stats().active_workers == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut publish)
            .await
            .is_err(),
        "the publish must be waiting at the Topic commit boundary"
    );
    broker
        .observe_storage_result::<()>(Err(BrokerError::StorageUnavailable))
        .unwrap_err();

    release_tx.send(()).unwrap();
    lock_thread.join().unwrap();
    assert!(matches!(
        publish.await.unwrap(),
        Err(BrokerError::StorageUnavailable)
    ));
    assert_eq!(
        broker.filtered_stats(Some("events"), None).unwrap().topics[0].message_count,
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_fin_respects_storage_isolation_at_the_wal_gate() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish("events", vec![vec![1]], Duration::ZERO)
        .await
        .unwrap();
    let id = broker
        .next_message("events", "workers", None)
        .await
        .unwrap()
        .unwrap()
        .id;
    let finish = tokio::task::block_in_place(|| {
        let handle = broker.topic("events").unwrap();
        let _gate = handle.channel_commit_gate.lock();
        let deadline = Instant::now() + Duration::from_secs(3);
        while Arc::strong_count(&handle) != 2 {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        let finish = tokio::spawn({
            let broker = broker.clone();
            async move { broker.finish("events", "workers", id).await }
        });
        // The map and this test own two handles. The worker owns the third
        // after its initial health check and before acquiring the WAL gate.
        while Arc::strong_count(&handle) < 3 {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        broker.inner.storage_healthy.store(false, Ordering::Release);
        finish
    });
    assert!(matches!(
        finish.await.unwrap(),
        Err(BrokerError::StorageUnavailable)
    ));
    drop(broker);
    let reopened = Broker::open(config).unwrap();
    assert_eq!(
        reopened
            .next_message("events", "workers", None)
            .await
            .unwrap()
            .unwrap()
            .id,
        id
    );
}

#[tokio::test]
async fn write_ack_hides_the_unsynced_tail_until_flush() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        publish_ack_mode: PublishAckMode::WriteAck,
        relaxed_sync_messages: usize::MAX,
        relaxed_sync_bytes: usize::MAX,
        relaxed_sync_interval: Duration::from_secs(60),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("events", "workers").await.unwrap();

    let ids = broker
        .publish(
            "events",
            vec![bytes::Bytes::from_static(b"pending")],
            Duration::ZERO,
        )
        .await
        .unwrap();
    let stats = broker.filtered_stats(Some("events"), None).unwrap();
    assert_eq!(stats.topics[0].last_durable_position, 0);
    assert_eq!(stats.topics[0].unsynced_messages, 1);
    assert!(stats.topics[0].unsynced_bytes > 0);
    assert!(broker
        .next_message("events", "workers", Some(Duration::ZERO))
        .await
        .unwrap()
        .is_none());

    broker.flush().await.unwrap();
    let delivery = broker
        .next_message("events", "workers", Some(Duration::ZERO))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivery.id, ids[0]);
    assert_eq!(&*delivery.body, b"pending");
    let stats = broker.filtered_stats(Some("events"), None).unwrap();
    assert_eq!(stats.topics[0].last_durable_position, 1);
    assert_eq!(stats.topics[0].unsynced_messages, 0);
    assert_eq!(stats.topics[0].unsynced_bytes, 0);
}

#[tokio::test]
async fn nsq_relaxed_exposes_the_unsynced_tail_immediately() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        publish_ack_mode: PublishAckMode::NsqRelaxed,
        relaxed_sync_messages: usize::MAX,
        relaxed_sync_bytes: usize::MAX,
        relaxed_sync_interval: Duration::from_secs(60),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("events", "workers").await.unwrap();

    let ids = broker
        .publish(
            "events",
            vec![bytes::Bytes::from_static(b"visible")],
            Duration::ZERO,
        )
        .await
        .unwrap();
    let stats = broker.filtered_stats(Some("events"), None).unwrap();
    assert_eq!(stats.topics[0].last_durable_position, 0);
    assert_eq!(stats.topics[0].unsynced_messages, 1);
    let delivery = broker
        .next_message("events", "workers", Some(Duration::ZERO))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivery.id, ids[0]);
    assert_eq!(&*delivery.body, b"visible");
}

#[tokio::test]
async fn write_ack_timer_makes_the_tail_durable_and_visible() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        publish_ack_mode: PublishAckMode::WriteAck,
        relaxed_sync_messages: usize::MAX,
        relaxed_sync_bytes: usize::MAX,
        relaxed_sync_interval: Duration::from_millis(10),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish(
            "events",
            vec![bytes::Bytes::from_static(b"timer")],
            Duration::ZERO,
        )
        .await
        .unwrap();

    let delivery = broker
        .fetch_batch(
            "events",
            "workers",
            1,
            usize::MAX,
            Duration::from_secs(1),
            None,
        )
        .await
        .expect("the relaxed sync interval must flush an idle Topic")
        .pop()
        .unwrap();
    assert_eq!(&*delivery.body, b"timer");
    assert_eq!(
        broker.filtered_stats(Some("events"), None).unwrap().topics[0].unsynced_messages,
        0
    );
}

#[tokio::test]
async fn relaxed_sync_failure_stops_new_writes() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        publish_ack_mode: PublishAckMode::WriteAck,
        relaxed_sync_messages: usize::MAX,
        relaxed_sync_bytes: usize::MAX,
        relaxed_sync_interval: Duration::from_millis(100),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker
        .publish(
            "events",
            vec![bytes::Bytes::from_static(b"pending")],
            Duration::ZERO,
        )
        .await
        .unwrap();
    broker
        .topic("events")
        .unwrap()
        .state
        .lock()
        .mark_log_sync_failed();

    tokio::time::timeout(Duration::from_secs(1), async {
        while broker.storage_healthy() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a failed background sync must isolate the broker");
    assert!(matches!(
        broker
            .publish(
                "events",
                vec![bytes::Bytes::from_static(b"rejected")],
                Duration::ZERO,
            )
            .await,
        Err(BrokerError::StorageUnavailable)
    ));
}

#[tokio::test]
async fn pending_publish_is_not_reservable_before_its_fsync_completes() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();

    let handle = broker.topic("events").unwrap();
    let mut metadata = broker.reserve_message_metadata(1).unwrap();
    let (sync_file, durable_through) = {
        let _commit_gate = handle.commit_gate.lock();
        let mut state = handle.state.lock();
        broker
            .append_publish_to_topic(
                &mut state,
                &[bytes::Bytes::from_static(b"pending")],
                Duration::ZERO,
                false,
                &mut metadata,
            )
            .unwrap();
        let durable_through = state.last_position();
        let sync_file = state.clone_log_for_sync().unwrap();
        (sync_file, durable_through)
    };

    assert!(broker
        .next_message("events", "workers", None)
        .await
        .unwrap()
        .is_none());

    sync_file.sync_data().unwrap();
    handle.state.lock().mark_durable_through(durable_through);
    handle.signal();

    let message = broker
        .next_message("events", "workers", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&*message.body, b"pending");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivery_reservation_does_not_wait_for_the_publish_commit_gate() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish(
            "events",
            vec![bytes::Bytes::from_static(b"already-durable")],
            Duration::ZERO,
        )
        .await
        .unwrap();

    let handle = broker.topic("events").unwrap();
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let lock_thread = std::thread::spawn(move || {
        // This is the interval after append where a publisher is syncing its
        // file outside the Topic state lock.
        let _commit_gate = handle.commit_gate.lock();
        locked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    locked_rx.recv().unwrap();

    let delivery = tokio::time::timeout(
        Duration::from_secs(1),
        broker.next_message("events", "workers", None),
    )
    .await;
    release_tx.send(()).unwrap();
    lock_thread.join().unwrap();

    let message = delivery.unwrap().unwrap().unwrap();
    assert_eq!(&*message.body, b"already-durable");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivery_reservation_does_not_wait_for_channel_wal_sync() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish(
            "events",
            vec![bytes::Bytes::from_static(b"already-durable")],
            Duration::ZERO,
        )
        .await
        .unwrap();

    let handle = broker.topic("events").unwrap();
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let lock_thread = std::thread::spawn(move || {
        // Channel commits retain this gate while their WAL is syncing, but
        // must release the Topic state lock so delivery can continue.
        let _channel_commit_gate = handle.channel_commit_gate.lock();
        locked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    locked_rx.recv().unwrap();

    let delivery = tokio::time::timeout(
        Duration::from_secs(1),
        broker.next_message("events", "workers", None),
    )
    .await;
    release_tx.send(()).unwrap();
    lock_thread.join().unwrap();

    let message = delivery.unwrap().unwrap().unwrap();
    assert_eq!(&*message.body, b"already-durable");
}

#[tokio::test]
async fn startup_replays_dlq_outbox_before_finishing_the_source() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        bootstrap_retention: Duration::from_secs(60),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    let id = broker
        .publish("events", vec![b"poison".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];
    broker
        .next_message("events", "workers", None)
        .await
        .unwrap()
        .unwrap();
    let entry = OutboxEntry {
        source_topic: "events".into(),
        source_channel: "workers".into(),
        message_id: id,
        target_topic: "events.workers.DLQ".into(),
        body: bytes::Bytes::from_static(b"poison"),
    };
    crate::outbox::store(&root.path().join("dlq-outbox"), &entry).unwrap();
    drop(broker);

    let broker = Broker::open(config).unwrap();
    assert_eq!(
        std::fs::read_dir(root.path().join("dlq-outbox"))
            .unwrap()
            .count(),
        0
    );
    assert!(broker
        .next_message("events", "workers", None)
        .await
        .unwrap()
        .is_none());
    broker
        .create_channel("events.workers.DLQ", "inspect")
        .await
        .unwrap();
    let dlq = broker
        .next_message("events.workers.DLQ", "inspect", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&*dlq.body, b"poison");
}

#[tokio::test]
async fn blocked_dlq_target_does_not_prevent_broker_restart() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    let id = broker
        .publish("events", vec![b"poison".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];
    let target = "events.workers.DLQ";
    crate::outbox::store(
        &root.path().join("dlq-outbox"),
        &OutboxEntry {
            source_topic: "events".into(),
            source_channel: "workers".into(),
            message_id: id,
            target_topic: target.into(),
            body: bytes::Bytes::from_static(b"poison"),
        },
    )
    .unwrap();
    broker
        .sync_management_fences(ManagementFenceSnapshot {
            revision: "blocked-dlq-target".into(),
            topics: BTreeMap::from([(target.into(), now_ms() + 60_000)]),
            channels: Vec::new(),
        })
        .await
        .unwrap();
    drop(broker);

    let broker = Broker::open(config).unwrap();
    assert_eq!(
        std::fs::read_dir(root.path().join("dlq-outbox"))
            .unwrap()
            .count(),
        1
    );
    let stats = broker.stats().unwrap();
    let source = stats
        .topics
        .iter()
        .find(|topic| topic.name == "events")
        .unwrap();
    assert_eq!(source.channels[0].depth, 1);
    assert!(!stats.topics.iter().any(|topic| topic.name == target));
}

#[tokio::test]
async fn startup_does_not_replay_outbox_before_required_fence_sync() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        require_management_fence_sync: true,
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker
        .sync_management_fences(ManagementFenceSnapshot::default())
        .await
        .unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    let id = broker
        .publish("events", vec![b"poison".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];
    let target = "events.workers.DLQ";
    crate::outbox::store(
        &root.path().join("dlq-outbox"),
        &OutboxEntry {
            source_topic: "events".into(),
            source_channel: "workers".into(),
            message_id: id,
            target_topic: target.into(),
            body: bytes::Bytes::from_static(b"poison"),
        },
    )
    .unwrap();
    drop(broker);

    let broker = Broker::open(config).unwrap();
    assert!(!broker.management_fences_ready());
    assert_eq!(
        std::fs::read_dir(root.path().join("dlq-outbox"))
            .unwrap()
            .count(),
        1
    );
    let stats = broker.stats().unwrap();
    let source = stats
        .topics
        .iter()
        .find(|topic| topic.name == "events")
        .unwrap();
    assert_eq!(source.channels[0].depth, 1);
    assert!(!stats.topics.iter().any(|topic| topic.name == target));
}

#[tokio::test]
async fn concurrent_dlq_moves_publish_only_one_copy() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();
    let id = broker
        .publish("events", vec![b"poison".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];

    let first = broker.move_to_dead_letter(
        "events",
        "workers",
        id,
        "events.workers.DLQ",
        bytes::Bytes::from_static(b"poison"),
    );
    let second = broker.move_to_dead_letter(
        "events",
        "workers",
        id,
        "events.workers.DLQ",
        bytes::Bytes::from_static(b"poison"),
    );
    let (first, second) = tokio::join!(first, second);
    assert_eq!(
        [first.unwrap(), second.unwrap()]
            .into_iter()
            .filter(|moved| *moved)
            .count(),
        1
    );

    let stats = broker.stats().unwrap();
    let source = stats
        .topics
        .iter()
        .find(|topic| topic.name == "events")
        .unwrap();
    assert_eq!(source.channels[0].depth, 0);
    let target = stats
        .topics
        .iter()
        .find(|topic| topic.name == "events.workers.DLQ")
        .unwrap();
    assert_eq!(target.message_count, 1);
}

#[tokio::test]
async fn cancelled_dlq_move_keeps_the_transaction_serialized_until_completion() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();
    let id = broker
        .publish("events", vec![b"poison".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];

    let blocker = broker.inner.outbox_moves.lock().await;
    let mut moving = Box::pin(broker.move_to_dead_letter(
        "events",
        "workers",
        id,
        "events.workers.DLQ",
        bytes::Bytes::from_static(b"poison"),
    ));
    std::future::poll_fn(|context| {
        assert!(
            std::future::Future::poll(moving.as_mut(), context).is_pending(),
            "the blocked move must not complete"
        );
        std::task::Poll::Ready(())
    })
    .await;
    drop(moving);
    drop(blocker);

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let stats = broker.stats().unwrap();
            let source_depth = stats
                .topics
                .iter()
                .find(|topic| topic.name == "events")
                .map(|topic| topic.channels[0].depth);
            let target_count = stats
                .topics
                .iter()
                .find(|topic| topic.name == "events.workers.DLQ")
                .map(|topic| topic.message_count);
            let outbox_empty = std::fs::read_dir(root.path().join("dlq-outbox"))
                .is_ok_and(|entries| entries.count() == 0);
            if source_depth == Some(0) && target_count == Some(1) && outbox_empty {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    assert!(!broker
        .move_to_dead_letter(
            "events",
            "workers",
            id,
            "events.workers.DLQ",
            bytes::Bytes::from_static(b"poison"),
        )
        .await
        .unwrap());
    assert_eq!(
        broker
            .stats()
            .unwrap()
            .topics
            .iter()
            .find(|topic| topic.name == "events.workers.DLQ")
            .unwrap()
            .message_count,
        1
    );
}

#[tokio::test]
async fn completed_dlq_outbox_is_not_published_again_after_restart() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    let id = broker
        .publish("events", vec![b"poison".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];
    let target = "events.workers.DLQ";
    let outbox_path = crate::outbox::store(
        &root.path().join("dlq-outbox"),
        &OutboxEntry {
            source_topic: "events".into(),
            source_channel: "workers".into(),
            message_id: id,
            target_topic: target.into(),
            body: bytes::Bytes::from_static(b"poison"),
        },
    )
    .unwrap();
    broker
        .publish(target, vec![b"poison".to_vec()], Duration::ZERO)
        .await
        .unwrap();
    let delivery = broker
        .next_message("events", "workers", None)
        .await
        .unwrap()
        .unwrap();
    broker
        .finish("events", "workers", delivery.id)
        .await
        .unwrap();
    assert!(outbox_path.exists());
    drop(broker);

    let broker = Broker::open(config).unwrap();
    assert!(!outbox_path.exists());
    let target = broker
        .stats()
        .unwrap()
        .topics
        .into_iter()
        .find(|topic| topic.name == target)
        .unwrap();
    assert_eq!(target.message_count, 1);
}

#[tokio::test]
async fn dlq_outbox_recovers_when_the_source_was_removed() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    let id = broker
        .publish("events", vec![b"poison".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];
    let target = "events.workers.DLQ";
    crate::outbox::store(
        &root.path().join("dlq-outbox"),
        &OutboxEntry {
            source_topic: "events".into(),
            source_channel: "workers".into(),
            message_id: id,
            target_topic: target.into(),
            body: bytes::Bytes::from_static(b"poison"),
        },
    )
    .unwrap();
    broker.delete_topic("events").await.unwrap();
    drop(broker);

    let broker = Broker::open(config).unwrap();
    assert_eq!(
        std::fs::read_dir(root.path().join("dlq-outbox"))
            .unwrap()
            .count(),
        0
    );
    let target = broker
        .stats()
        .unwrap()
        .topics
        .into_iter()
        .find(|topic| topic.name == target)
        .unwrap();
    assert_eq!(target.message_count, 1);
}

#[tokio::test]
async fn stats_settle_expired_in_flight_messages_without_another_fetch() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish("events", vec![b"body".to_vec()], Duration::ZERO)
        .await
        .unwrap();
    assert!(broker
        .next_message("events", "workers", Some(Duration::ZERO))
        .await
        .unwrap()
        .is_some());

    broker.expire_in_flight().await.unwrap();
    let stats = broker.stats().unwrap();
    let channel = &stats.topics[0].channels[0];
    assert_eq!(channel.in_flight_count, 0);
    assert_eq!(channel.timeout_count, 1);
    assert_eq!(channel.depth, 1);
}

#[tokio::test]
async fn stale_delivery_token_cannot_mutate_a_redelivery() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish("events", vec![b"body".to_vec()], Duration::ZERO)
        .await
        .unwrap();

    let first = broker
        .fetch_batch_retained(
            "events",
            "workers",
            1,
            usize::MAX,
            Duration::ZERO,
            Some(Duration::ZERO),
        )
        .await
        .unwrap();
    let (first, mut first_guard) = first.into_parts();
    let id = first[0].id;
    let stale_token = first_guard.accept_with_token(id).unwrap();
    broker
        .expire_channel_in_flight("events", "workers")
        .await
        .unwrap();

    let redelivery = broker
        .fetch_batch_retained("events", "workers", 1, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    let (redelivery, mut redelivery_guard) = redelivery.into_parts();
    assert_eq!(redelivery[0].id, id);
    let current_token = redelivery_guard.accept_with_token(id).unwrap();
    assert_ne!(stale_token, current_token);

    assert!(matches!(
        broker
            .finish_delivery("events", "workers", id, stale_token)
            .await,
        Err(BrokerError::MessageNotInFlight)
    ));
    assert!(matches!(
        broker.touch_delivery("events", "workers", id, stale_token, None),
        Err(BrokerError::MessageNotInFlight)
    ));
    assert!(matches!(
        broker
            .requeue_delivery("events", "workers", id, stale_token, Duration::ZERO)
            .await,
        Err(BrokerError::MessageNotInFlight)
    ));
    broker.release_deliveries("events", "workers", &[(id, stale_token)]);
    assert_eq!(
        broker.stats().unwrap().topics[0].channels[0].in_flight_count,
        1
    );

    broker
        .finish_delivery("events", "workers", id, current_token)
        .await
        .unwrap();
    assert_eq!(broker.stats().unwrap().topics[0].channels[0].depth, 0);
}

#[tokio::test]
async fn channel_recreation_rejects_old_tokens_and_guard_cancellation() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        bootstrap_retention: Duration::from_secs(90),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("events", "anchor").await.unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish("events", vec![b"body".to_vec()], Duration::ZERO)
        .await
        .unwrap();

    let old_batch = broker
        .fetch_batch_retained("events", "workers", 1, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    let (old_messages, old_guard) = old_batch.into_parts();
    let id = old_messages[0].id;
    let old_token = old_guard.token(id).unwrap();
    drop(old_messages);

    broker.delete_channel("events", "workers").await.unwrap();
    broker.create_channel("events", "workers").await.unwrap();

    let new_batch = broker
        .fetch_batch_retained("events", "workers", 1, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    let (new_messages, new_guard) = new_batch.into_parts();
    assert_eq!(new_messages[0].id, id);
    let new_token = new_guard.token(id).unwrap();
    assert_ne!(old_token, new_token);

    assert!(matches!(
        broker
            .finish_delivery("events", "workers", id, old_token)
            .await,
        Err(BrokerError::MessageNotInFlight)
    ));

    drop(old_guard);
    let stats = broker
        .filtered_stats(Some("events"), Some("workers"))
        .unwrap();
    let workers = &stats.topics[0].channels[0];
    assert_eq!(workers.in_flight_count, 1);
    assert_eq!(broker.delivery_budget_stats().in_flight_messages, 1);

    broker
        .finish_delivery("events", "workers", id, new_token)
        .await
        .unwrap();
    let stats = broker
        .filtered_stats(Some("events"), Some("workers"))
        .unwrap();
    let workers = &stats.topics[0].channels[0];
    assert_eq!((workers.depth, workers.in_flight_count), (0, 0));

    drop(new_messages);
    drop(new_guard);
    assert_eq!(broker.delivery_budget_stats().in_flight_messages, 0);
}

#[tokio::test]
async fn batch_touch_extends_delivery_deadlines_before_redelivery() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish(
            "events",
            vec![b"first".to_vec(), b"second".to_vec()],
            Duration::ZERO,
        )
        .await
        .unwrap();

    let batch = broker
        .fetch_batch_retained(
            "events",
            "workers",
            2,
            usize::MAX,
            Duration::ZERO,
            Some(Duration::from_millis(100)),
        )
        .await
        .unwrap();
    let (deliveries, mut guard) = batch.into_parts();
    let tokens: Vec<_> = deliveries
        .iter()
        .map(|delivery| (delivery.id, guard.token(delivery.id).unwrap()))
        .collect();
    broker
        .touch_deliveries("events", "workers", &tokens, Some(Duration::from_secs(2)))
        .unwrap();
    for (id, token) in &tokens {
        assert_eq!(guard.accept_with_token(*id), Some(*token));
    }

    tokio::time::sleep(Duration::from_millis(200)).await;
    let before_new_deadline = broker
        .fetch_batch("events", "workers", 2, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    assert!(before_new_deadline.is_empty());
    assert_eq!(
        broker.stats().unwrap().topics[0].channels[0].in_flight_count,
        2
    );

    tokio::time::sleep(Duration::from_secs(2)).await;
    let redeliveries = broker
        .fetch_batch("events", "workers", 2, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    assert_eq!(redeliveries.len(), 2);
    assert_eq!(
        redeliveries
            .iter()
            .map(|delivery| delivery.id)
            .collect::<HashSet<_>>(),
        tokens.iter().map(|(id, _)| *id).collect::<HashSet<_>>()
    );
    for delivery in redeliveries {
        broker
            .finish("events", "workers", delivery.id)
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivery_message_budget_is_shared_and_released_after_fetch_lifecycle() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        max_message_bytes: 32,
        delivery_inflight_bytes: 64,
        delivery_inflight_messages: 2,
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("events", "alpha").await.unwrap();
    broker.create_channel("other", "beta").await.unwrap();
    broker
        .publish("events", vec![vec![0x5a; 32]], Duration::ZERO)
        .await
        .unwrap();

    // The public publish contract rejects an empty body, but a zero-length
    // persisted payload is still a valid storage shape. Keep this path in the
    // broker-level lease regression because it has no byte-budget hold.
    let empty_id = {
        let id = broker.reserve_ids(1).unwrap();
        let mut metadata = broker.reserve_message_metadata(1).unwrap();
        let handle = broker.topic("events").unwrap();
        let _commit_gate = handle.commit_gate.lock();
        let mut state = handle.state.lock();
        let bodies = [bytes::Bytes::new()];
        let batch = crate::batch::encode(state.next_position(), id, &bodies).unwrap();
        state
            .append_batch(id, now_ns(), now_ms(), batch, true, &mut metadata)
            .unwrap()[0]
    };
    broker
        .publish(
            "other",
            vec![vec![0x6b; 16], vec![0x6c; 16]],
            Duration::ZERO,
        )
        .await
        .unwrap();

    let first = broker
        .fetch_batch_retained("events", "alpha", 1, 32, Duration::ZERO, None)
        .await
        .unwrap();
    let (first_messages, first_guard) = first.into_parts();
    assert_eq!(first_messages.len(), 1);
    assert_eq!(broker.delivery_budget_stats().in_flight_messages, 1);
    assert_eq!(broker.delivery_budget_stats().in_flight_bytes, 64);

    let pending_fetch = tokio::spawn({
        let broker = broker.clone();
        async move {
            broker
                .fetch_batch_retained("other", "beta", 1, 32, Duration::ZERO, None)
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while {
            let stats = broker.delivery_budget_stats();
            stats.waiters == 0 || stats.in_flight_messages != 2
        } {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the second topic must reserve a message before waiting on bytes");
    pending_fetch.abort();
    let join_error = pending_fetch
        .await
        .err()
        .expect("the pending fetch must be cancelled");
    assert!(join_error.is_cancelled());
    tokio::time::timeout(Duration::from_secs(1), async {
        while broker.delivery_budget_stats().in_flight_messages != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelling a fetch must release its message reservation");
    assert_eq!(broker.delivery_budget_stats().in_flight_bytes, 64);

    drop(first_messages);
    drop(first_guard);
    assert_eq!(broker.delivery_budget_stats().in_flight_messages, 0);
    assert_eq!(broker.delivery_budget_stats().in_flight_bytes, 0);

    let second = broker
        .fetch_batch_retained("events", "alpha", 2, 32, Duration::ZERO, None)
        .await
        .unwrap();
    let (second_messages, mut second_guard) = second.into_parts();
    assert_eq!(second_messages.len(), 2);
    assert!(second_messages
        .iter()
        .any(|delivery| delivery.id == empty_id && delivery.body.is_empty()));
    assert_eq!(broker.delivery_budget_stats().in_flight_messages, 2);

    let (empty_token, empty_lease) = second_guard
        .accept_with_lease(empty_id)
        .expect("the zero-length delivery must carry a consumer lease");
    drop(second_messages);
    broker
        .finish_delivery("events", "alpha", empty_id, empty_token)
        .await
        .unwrap();
    assert_eq!(
        broker.delivery_budget_stats().in_flight_messages,
        2,
        "FIN cannot release the consumer-owned lease"
    );
    drop(second_guard);
    assert_eq!(broker.delivery_budget_stats().in_flight_messages, 1);
    assert_eq!(broker.delivery_budget_stats().in_flight_bytes, 0);

    let other = broker
        .fetch_batch_retained("other", "beta", 2, 32, Duration::ZERO, None)
        .await
        .unwrap();
    let (other_messages, mut other_guard) = other.into_parts();
    assert_eq!(
        other_messages.len(),
        1,
        "the node-wide message budget leaves one slot while FIN's lease is held"
    );
    let other_id = other_messages[0].id;
    let (other_token, other_lease) = other_guard.accept_with_lease(other_id).unwrap();
    drop(other_messages);
    drop(other_guard);
    broker
        .requeue_delivery("other", "beta", other_id, other_token, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        broker.delivery_budget_stats().in_flight_messages,
        2,
        "REQ cannot release the consumer-owned lease"
    );
    drop(other_lease);
    assert_eq!(broker.delivery_budget_stats().in_flight_messages, 1);

    drop(empty_lease);
    assert_eq!(broker.delivery_budget_stats().in_flight_messages, 0);
    let recovered = broker
        .fetch_batch("other", "beta", 2, 32, Duration::ZERO, None)
        .await
        .unwrap();
    assert_eq!(recovered.len(), 2);
    for delivery in recovered {
        broker.finish("other", "beta", delivery.id).await.unwrap();
    }
    assert_eq!(broker.delivery_budget_stats().in_flight_messages, 0);
}

#[tokio::test]
async fn kodo_channel_counters_are_monotonic_across_empty_and_restart() {
    if rustqueue_storage::MAX_WRITER_FEATURE_LEVEL < 2 {
        return;
    }
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        storage_feature_level: 2,
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish(
            "events",
            vec![b"one".to_vec(), b"two".to_vec()],
            Duration::ZERO,
        )
        .await
        .unwrap();
    let delivery = broker
        .next_message("events", "workers", None)
        .await
        .unwrap()
        .unwrap();
    broker
        .requeue("events", "workers", delivery.id, Duration::ZERO)
        .await
        .unwrap();
    assert!(broker
        .next_message("events", "workers", Some(Duration::ZERO))
        .await
        .unwrap()
        .is_some());
    broker.expire_in_flight().await.unwrap();
    broker.empty_channel("events", "workers").await.unwrap();
    broker
        .publish("events", vec![b"three".to_vec()], Duration::ZERO)
        .await
        .unwrap();

    let channel = &broker.stats().unwrap().topics[0].channels[0];
    assert_eq!(channel.message_count, 3);
    assert_eq!(channel.requeue_count, 1);
    assert_eq!(channel.timeout_count, 1);
    drop(broker);

    let reopened = Broker::open(config).unwrap();
    let channel = &reopened.stats().unwrap().topics[0].channels[0];
    assert_eq!(channel.message_count, 3);
    assert_eq!(channel.requeue_count, 1);
    assert_eq!(channel.timeout_count, 1);
}

#[tokio::test]
async fn durable_batch_accepts_the_full_protocol_message_count() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    let messages = vec![vec![b'x']; rustqueue_protocol::MAX_MPUB_MESSAGES];
    let ids = broker
        .publish("events", messages, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(ids.len(), rustqueue_protocol::MAX_MPUB_MESSAGES);
    assert_eq!(
        broker.stats().unwrap().topics[0].published_count,
        rustqueue_protocol::MAX_MPUB_MESSAGES as u64
    );
}

#[tokio::test]
async fn startup_replays_a_large_dlq_outbox_after_lowering_the_publish_limit() {
    if rustqueue_storage::MAX_WRITER_FEATURE_LEVEL < 2 {
        return;
    }
    let root = tempdir().unwrap();
    let original = BrokerConfig {
        data_path: root.path().into(),
        max_segment_bytes: 256 * 1024 * 1024,
        max_message_bytes: 100 * 1024 * 1024,
        storage_feature_level: 2,
        ..BrokerConfig::default()
    };
    let broker = Broker::open(original.clone()).unwrap();
    let body = bytes::Bytes::from(vec![0x6b; 100 * 1024 * 1024]);
    let entry = OutboxEntry {
        source_topic: "missing-source".into(),
        source_channel: "missing-channel".into(),
        message_id: 1,
        target_topic: "events.DLQ".into(),
        body: body.clone(),
    };
    crate::outbox::store(&root.path().join("dlq-outbox"), &entry).unwrap();
    drop(broker);

    let broker = Broker::open(BrokerConfig {
        max_message_bytes: 20 * 1024 * 1024,
        ..original
    })
    .unwrap();
    broker
        .create_channel("events.DLQ", "inspect")
        .await
        .unwrap();
    let delivery = broker
        .next_message("events.DLQ", "inspect", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivery.body.as_ref(), body.as_ref());
    assert_eq!(
        std::fs::read_dir(root.path().join("dlq-outbox"))
            .unwrap()
            .count(),
        0
    );
}

#[tokio::test]
async fn legacy_reopen_checks_the_delivery_budget_against_retained_messages_and_pending_dlq() {
    for source in ["active", "sealed", "outbox"] {
        let root = tempdir().unwrap();
        let config = BrokerConfig {
            data_path: root.path().into(),
            max_message_bytes: 64,
            delivery_inflight_bytes: 128,
            ..BrokerConfig::default()
        };
        let body = vec![1; 64];
        let broker = Broker::open(config.clone()).unwrap();
        broker.create_channel("events", "workers").await.unwrap();
        if source == "outbox" {
            let entry = OutboxEntry {
                source_topic: "retired".into(),
                source_channel: "workers".into(),
                message_id: 1,
                target_topic: "events".into(),
                body: body.clone().into(),
            };
            crate::outbox::store(&root.path().join("dlq-outbox"), &entry).unwrap();
        } else {
            broker
                .publish("events", vec![body.clone()], Duration::ZERO)
                .await
                .unwrap();
            if source == "sealed" {
                broker
                    .topic("events")
                    .unwrap()
                    .state
                    .lock()
                    .spill_message_metadata()
                    .unwrap();
            }
        }
        drop(broker);
        let lower = BrokerConfig {
            max_message_bytes: 16,
            ..config
        };
        let error = Broker::open(BrokerConfig {
            delivery_inflight_bytes: 64,
            ..lower.clone()
        })
        .err()
        .expect("undersized delivery budget must be rejected at reopen");
        assert!(
            matches!(error, BrokerError::InvalidRecord(_)),
            "{source}: {error}"
        );
        let reopened = Broker::open(lower).unwrap();
        let delivery = reopened
            .next_message("events", "workers", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(delivery.body.as_ref(), body.as_slice(), "{source}");
        reopened
            .finish("events", "workers", delivery.id)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn durably_expired_bodies_do_not_block_a_smaller_delivery_budget() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        max_message_bytes: 64,
        delivery_inflight_bytes: 128,
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    for topic in ["active", "sealed"] {
        broker.create_topic(topic).await.unwrap();
        broker
            .configure_topic_policy(
                topic,
                TopicPolicy {
                    delivery_mode: DeliveryMode::TtlDiscard,
                    message_ttl_seconds: Some(1),
                },
            )
            .await
            .unwrap();
        broker
            .publish(topic, vec![vec![0; 64]], Duration::ZERO)
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(broker.expire_due_topics(2).await.unwrap().len(), 2);
    for topic in ["active", "sealed"] {
        broker
            .configure_topic_policy(topic, TopicPolicy::default())
            .await
            .unwrap();
        broker
            .publish(topic, vec![vec![1]], Duration::ZERO)
            .await
            .unwrap();
    }
    broker
        .topic("sealed")
        .unwrap()
        .state
        .lock()
        .spill_message_metadata()
        .unwrap();
    drop(broker);
    let reopened = Broker::open(BrokerConfig {
        max_message_bytes: 16,
        delivery_inflight_bytes: 32,
        ..config
    })
    .unwrap();
    for topic in ["active", "sealed"] {
        reopened.create_channel(topic, "workers").await.unwrap();
        let message = reopened
            .next_message(topic, "workers", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(message.body.as_ref(), &[1]);
    }
}

#[test]
fn feature_level_two_rejects_a_delivery_budget_that_cannot_read_retained_messages() {
    let root = tempdir().unwrap();
    let error = match Broker::open(BrokerConfig {
        data_path: root.path().into(),
        max_message_bytes: 20 * 1024 * 1024,
        delivery_inflight_bytes: 40 * 1024 * 1024,
        storage_feature_level: 2,
        ..BrokerConfig::default()
    }) {
        Ok(_) => panic!("undersized delivery budget was accepted"),
        Err(error) => error,
    };
    assert!(error
        .to_string()
        .contains("every message readable at the active storage feature level"));
}

#[test]
fn broker_rejects_timeouts_that_would_overflow_instant() {
    let root = tempdir().unwrap();
    let error = match Broker::open(BrokerConfig {
        data_path: root.path().into(),
        message_timeout: Duration::MAX,
        ..BrokerConfig::default()
    }) {
        Ok(_) => panic!("unrepresentable broker timeout was accepted"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("platform timer range"));
}

#[tokio::test]
async fn restart_never_reuses_ids_from_a_reserved_sequence_block() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    let first = broker
        .publish("events", vec![b"one".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];
    drop(broker);

    let broker = Broker::open(config).unwrap();
    let second = broker
        .publish("events", vec![b"two".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];
    assert!(second > first);
    assert_eq!(second & ((1u64 << 48) - 1), SEQUENCE_RESERVATION + 1);
}

#[tokio::test]
async fn topic_reopens_from_sealed_segment_recovery_metadata() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        max_segment_bytes: 100,
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish("events", vec![vec![1; 20]], Duration::ZERO)
        .await
        .unwrap();
    broker
        .publish("events", vec![vec![2; 20]], Duration::ZERO)
        .await
        .unwrap();
    drop(broker);
    let segment_directory = root
        .path()
        .join("topics")
        .join(hex::encode("events"))
        .join("segments");
    assert_eq!(
        std::fs::read_dir(&segment_directory)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "rqidx"))
            .count(),
        1
    );

    let broker = Broker::open(config).unwrap();
    let deliveries = broker
        .fetch_batch("events", "workers", 2, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    assert_eq!(deliveries.len(), 2);
    assert_eq!(&*deliveries[0].body, &[1; 20]);
    assert_eq!(&*deliveries[1].body, &[2; 20]);
}

#[tokio::test]
async fn rate_limited_scrub_does_not_hold_the_topic_lock() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        max_segment_bytes: 80 * 1024,
        max_message_bytes: 70 * 1024,
        scrub_bytes_per_second: 64 * 1024,
        ..BrokerConfig::default()
    })
    .unwrap();
    broker
        .publish("events", vec![vec![1; 64 * 1024]], Duration::ZERO)
        .await
        .unwrap();
    broker
        .publish("events", vec![vec![2; 32 * 1024]], Duration::ZERO)
        .await
        .unwrap();

    let scrub = {
        let broker = broker.clone();
        tokio::spawn(async move { broker.scrub().await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    tokio::time::timeout(
        Duration::from_millis(300),
        broker.publish("events", vec![b"not-blocked".to_vec()], Duration::ZERO),
    )
    .await
    .expect("publish must not wait for the scrub I/O")
    .unwrap();
    assert!(scrub.await.unwrap().unwrap() > 0);
}

#[tokio::test]
async fn concurrent_publishes_share_a_durable_group_commit() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        publish_group_max_requests: 7,
        publish_group_delay: Duration::ZERO,
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    let publishes = (0..32).map(|ordinal| {
        let broker = broker.clone();
        async move {
            broker
                .publish(
                    "events",
                    vec![format!("message-{ordinal}").into_bytes()],
                    Duration::ZERO,
                )
                .await
        }
    });
    let results = join_all(publishes).await;
    let ids: HashSet<_> = results
        .into_iter()
        .map(|result| result.unwrap()[0])
        .collect();
    assert_eq!(ids.len(), 32);

    let commit = broker.stats().unwrap().publish_group_commit;
    assert_eq!(commit.requests, 32);
    assert!(commit.commits < commit.requests);
    assert!((2..=7).contains(&commit.max_batch_requests));
    drop(broker);

    let broker = Broker::open(config).unwrap();
    assert_eq!(broker.stats().unwrap().topics[0].message_count, 32);
}

#[tokio::test]
async fn concurrent_fin_and_req_share_a_durable_group_commit() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        channel_group_max_requests: 5,
        channel_group_delay: Duration::ZERO,
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    let bodies: Vec<_> = (0..16)
        .map(|ordinal| format!("message-{ordinal}").into_bytes())
        .collect();
    broker
        .publish("events", bodies, Duration::ZERO)
        .await
        .unwrap();
    let deliveries = broker
        .fetch_batch("events", "workers", 16, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    assert_eq!(deliveries.len(), 16);
    let requeued: HashSet<_> = deliveries
        .iter()
        .enumerate()
        .filter_map(|(ordinal, delivery)| (ordinal % 2 == 1).then_some(delivery.id))
        .collect();
    let commands = deliveries
        .into_iter()
        .enumerate()
        .map(|(ordinal, delivery)| {
            let broker = broker.clone();
            async move {
                if ordinal % 2 == 0 {
                    broker.finish("events", "workers", delivery.id).await
                } else {
                    broker
                        .requeue("events", "workers", delivery.id, Duration::ZERO)
                        .await
                }
            }
        });
    for result in join_all(commands).await {
        result.unwrap();
    }
    let commit = broker.stats().unwrap().channel_group_commit;
    assert_eq!(commit.requests, 16);
    assert!(commit.commits < commit.requests);
    assert!((2..=5).contains(&commit.max_batch_requests));
    drop(broker);

    let broker = Broker::open(config).unwrap();
    let recovered = broker
        .fetch_batch("events", "workers", 16, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    assert_eq!(recovered.len(), 8);
    assert_eq!(
        recovered
            .into_iter()
            .map(|delivery| delivery.id)
            .collect::<HashSet<_>>(),
        requeued
    );
}

#[tokio::test]
async fn idle_publish_workers_retire_and_capacity_is_reusable() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        max_publish_workers: 1,
        publish_worker_idle: Duration::from_millis(20),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker
        .publish("first", vec![b"one".to_vec()], Duration::ZERO)
        .await
        .unwrap();
    assert!(matches!(
        broker
            .publish("second", vec![b"two".to_vec()], Duration::ZERO)
            .await,
        Err(BrokerError::PublishWorkerLimit)
    ));
    tokio::time::sleep(Duration::from_millis(100)).await;
    broker
        .publish("second", vec![b"two".to_vec()], Duration::ZERO)
        .await
        .unwrap();
    let stats = broker.stats().unwrap().publish_group_commit;
    assert!(stats.retired_workers >= 1);
    assert_eq!(stats.rejected_workers, 1);
    assert!(stats.active_workers <= 1);
}

#[tokio::test]
async fn broker_rejects_unbounded_durable_topic_creation() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        max_topics: 1,
        max_publish_workers: 2,
        ..BrokerConfig::default()
    })
    .unwrap();
    broker
        .publish("first", vec![b"one".to_vec()], Duration::ZERO)
        .await
        .unwrap();
    assert!(matches!(
        broker
            .publish("second", vec![b"two".to_vec()], Duration::ZERO)
            .await,
        Err(BrokerError::TopicLimit)
    ));
    assert_eq!(broker.topic_names(), vec!["first"]);
}

#[tokio::test]
async fn reducing_channel_capacity_preserves_existing_deliveries_until_a_slot_opens() {
    let root = tempdir().unwrap();
    let mut config = BrokerConfig {
        data_path: root.path().into(),
        max_channels_per_topic: 2,
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "alpha").await.unwrap();
    broker.create_channel("events", "beta").await.unwrap();
    assert!(matches!(
        broker
            .create_channel_existing("events", "live#ephemeral")
            .await,
        Err(BrokerError::ChannelLimit)
    ));
    let id = broker
        .publish("events", vec![vec![1]], Duration::ZERO)
        .await
        .unwrap()[0];
    drop(broker);

    config.max_channels_per_topic = 1;
    let broker = Broker::open(config).unwrap();
    for name in ["alpha", "beta"] {
        broker
            .create_channel_existing("events", name)
            .await
            .unwrap();
        assert_eq!(
            broker
                .next_message("events", name, None)
                .await
                .unwrap()
                .unwrap()
                .id,
            id
        );
        broker.finish("events", name, id).await.unwrap();
    }
    broker.delete_channel("events", "alpha").await.unwrap();
    assert!(matches!(
        broker.create_channel("events", "live#ephemeral").await,
        Err(BrokerError::ChannelLimit)
    ));
    broker.delete_channel("events", "beta").await.unwrap();
    broker
        .create_channel("events", "live#ephemeral")
        .await
        .unwrap();
    assert!(matches!(
        broker.create_channel("events", "new").await,
        Err(BrokerError::ChannelLimit)
    ));
}

#[tokio::test]
async fn create_channel_existing_rejects_missing_topic_without_creating_it() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());

    let error = broker
        .create_channel_existing("events", "workers")
        .await
        .unwrap_err();

    assert!(matches!(error, BrokerError::TopicNotFound));
    assert!(broker.topic_names().is_empty());
}

#[tokio::test]
async fn sealed_backlog_uses_bounded_metadata_residency() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        max_segment_bytes: 512,
        message_index_cache_bytes: 2 * 1024 * 60,
        bootstrap_retention: Duration::from_nanos(1),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    for _ in 0..100 {
        broker
            .publish("events", vec![vec![0x5a; 64]; 32], Duration::ZERO)
            .await
            .unwrap();
    }
    broker.create_channel("events", "tail").await.unwrap();
    broker
        .publish("events", vec![vec![0x6b; 64]; 64], Duration::ZERO)
        .await
        .unwrap();
    broker.compact().await.unwrap();
    let handle = broker.topic("events").unwrap();
    let (active, sealed) = handle.state.lock().index_residency();
    assert_eq!(broker.stats().unwrap().topics[0].message_count, 3_264);
    assert!(sealed >= 100);
    assert!(
        active <= 64,
        "only the current publish batch remains in active metadata"
    );
    drop(broker);

    let broker = Broker::open(config).unwrap();
    let handle = broker.topic("events").unwrap();
    let (active, sealed) = handle.state.lock().index_residency();
    assert_eq!(broker.stats().unwrap().topics[0].message_count, 3_264);
    assert!(sealed >= 100);
    assert!(active <= 64);
    let deliveries = broker
        .fetch_batch("events", "workers", 64, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    assert_eq!(deliveries.len(), 64);
    let tail = broker
        .fetch_batch("events", "tail", 64, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    assert_eq!(tail.len(), 64);
    assert!(tail
        .iter()
        .all(|message| message.body.as_ref() == [0x6b; 64]));
    assert!(broker.inner.message_index_cache.resident_bytes() <= 2 * 1024 * 60);
}

#[tokio::test]
async fn idle_gc_does_not_seal_a_channel_blocked_active_segment() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        bootstrap_retention: Duration::from_nanos(1),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("events", "blocked").await.unwrap();
    broker
        .publish("events", vec![b"retained".to_vec()], Duration::ZERO)
        .await
        .unwrap();

    for _ in 0..4 {
        assert_eq!(broker.compact().await.unwrap(), 0);
    }
    let stats = broker.stats().unwrap();
    assert_eq!(stats.topics[0].segment_count, 1);
    assert_eq!(stats.topics[0].message_count, 1);
}

#[tokio::test]
async fn deferred_stats_are_exact_without_a_consumer_and_after_restart() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        max_ack_gap: 2,
        bootstrap_retention: Duration::from_nanos(1),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish(
            "events",
            vec![b"one".to_vec(), b"two".to_vec(), b"three".to_vec()],
            Duration::ZERO,
        )
        .await
        .unwrap();
    broker
        .publish(
            "events",
            vec![b"deferred".to_vec()],
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    let channel = &broker.stats().unwrap().topics[0].channels[0];
    assert_eq!((channel.depth, channel.deferred_count), (4, 1));
    broker
        .topic("events")
        .unwrap()
        .state
        .lock()
        .spill_message_metadata()
        .unwrap();
    broker.create_channel("events", "tail").await.unwrap();
    broker
        .publish(
            "events",
            vec![b"tail-deferred".to_vec()],
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    let ready = broker
        .publish("events", vec![b"tail-ready".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];
    broker
        .topic("events")
        .unwrap()
        .state
        .lock()
        .spill_message_metadata()
        .unwrap();
    let stats = broker
        .filtered_stats(Some("events"), Some("workers"))
        .unwrap();
    assert_eq!(
        (
            stats.topics[0].channels[0].depth,
            stats.topics[0].channels[0].deferred_count
        ),
        (6, 2)
    );
    let deliveries = broker
        .fetch_batch("events", "workers", 8, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    assert_eq!(deliveries.len(), 2);
    broker
        .finish("events", "workers", deliveries[1].id)
        .await
        .unwrap();
    let tail = broker
        .fetch_batch("events", "tail", 8, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].id, ready);
    let stats = broker.filtered_stats(Some("events"), Some("tail")).unwrap();
    assert_eq!(
        (
            stats.topics[0].channels[0].in_flight_count,
            stats.topics[0].channels[0].deferred_count
        ),
        (1, 1)
    );
    broker
        .requeue("events", "tail", ready, Duration::from_secs(60))
        .await
        .unwrap();
    drop(broker);

    let reopened = Broker::open(config).unwrap();
    let workers = reopened
        .filtered_stats(Some("events"), Some("workers"))
        .unwrap();
    assert_eq!(
        (
            workers.topics[0].channels[0].depth,
            workers.topics[0].channels[0].deferred_count
        ),
        (5, 2)
    );
    let tail = reopened
        .filtered_stats(Some("events"), Some("tail"))
        .unwrap();
    assert_eq!(
        (
            tail.topics[0].channels[0].depth,
            tail.topics[0].channels[0].deferred_count
        ),
        (2, 2)
    );
}

#[tokio::test]
async fn deferred_stats_integrity_failure_is_reported_and_isolates_storage() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish("events", vec![b"ready".to_vec()], Duration::ZERO)
        .await
        .unwrap();
    broker
        .publish("events", vec![b"delayed".to_vec()], Duration::from_secs(60))
        .await
        .unwrap();
    let handle = broker.topic("events").unwrap();
    handle.state.lock().spill_message_metadata().unwrap();
    let index = std::fs::read_dir(
        root.path()
            .join("topics")
            .join(hex::encode("events"))
            .join("segments"),
    )
    .unwrap()
    .map(|entry| entry.unwrap().path())
    .find(|path| {
        path.extension()
            .is_some_and(|extension| extension == "rqidx")
    })
    .unwrap();
    let mut bytes = std::fs::read(&index).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&index, bytes).unwrap();
    assert!(matches!(broker.stats(), Err(BrokerError::InvalidRecord(_))));
    assert!(!broker.storage_healthy());
}

#[tokio::test]
async fn deferred_stats_promote_messages_when_the_deadline_passes() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish(
            "events",
            vec![b"deferred".to_vec()],
            Duration::from_millis(20),
        )
        .await
        .unwrap();
    assert_eq!(
        broker.stats().unwrap().topics[0].channels[0].deferred_count,
        1
    );
    tokio::time::sleep(Duration::from_millis(40)).await;
    let channel = &broker.stats().unwrap().topics[0].channels[0];
    assert_eq!((channel.depth, channel.deferred_count), (1, 0));
}

#[tokio::test]
async fn bounded_gc_rotates_across_topics() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        bootstrap_retention: Duration::from_nanos(1),
        ..BrokerConfig::default()
    })
    .unwrap();
    for topic in ["alpha", "beta", "gamma"] {
        broker.create_channel(topic, "workers").await.unwrap();
        let id = broker
            .publish(topic, vec![b"expired".to_vec()], Duration::ZERO)
            .await
            .unwrap()[0];
        assert_eq!(
            broker
                .next_message(topic, "workers", None)
                .await
                .unwrap()
                .unwrap()
                .id,
            id
        );
        broker.finish(topic, "workers", id).await.unwrap();
    }

    assert_eq!(broker.compact_some(1).await.unwrap(), 1);
    assert_eq!(
        broker
            .stats()
            .unwrap()
            .topics
            .iter()
            .map(|topic| topic.message_count)
            .sum::<u64>(),
        2
    );
    assert_eq!(broker.compact_some(1).await.unwrap(), 1);
    assert_eq!(
        broker
            .stats()
            .unwrap()
            .topics
            .iter()
            .map(|topic| topic.message_count)
            .sum::<u64>(),
        1
    );
}

#[tokio::test]
async fn fetch_respects_the_byte_limit_across_reservations_and_index_pages() {
    for seal_each in [false, true] {
        let root = tempdir().unwrap();
        let broker = Broker::open(BrokerConfig {
            data_path: root.path().into(),
            max_message_bytes: 32,
            delivery_inflight_bytes: 64,
            ..BrokerConfig::default()
        })
        .unwrap();
        broker.create_channel("events", "workers").await.unwrap();
        for size in [12, 24, 32] {
            broker
                .publish("events", vec![vec![0; size]], Duration::ZERO)
                .await
                .unwrap();
            if seal_each {
                broker
                    .topic("events")
                    .unwrap()
                    .state
                    .lock()
                    .spill_message_metadata()
                    .unwrap();
            }
        }
        for size in [12, 24, 32] {
            // A single body larger than the requested batch size still makes progress.
            let batch = broker
                .fetch_batch("events", "workers", 8, 25, Duration::ZERO, None)
                .await
                .unwrap();
            assert_eq!(batch.len(), 1);
            assert_eq!((batch[0].body.len(), batch[0].attempts), (size, 1));
            broker
                .finish("events", "workers", batch[0].id)
                .await
                .unwrap();
        }
        assert_eq!(broker.delivery_budget_stats().in_flight_messages, 0);
    }
}

#[tokio::test]
async fn long_poll_wakes_for_delayed_publish_and_requeue_without_other_traffic() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        fetch_wait_limit: Duration::from_secs(10),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    let delay = Duration::from_millis(50);
    let id = broker
        .publish("events", vec![vec![1]], delay)
        .await
        .unwrap()[0];
    for attempt in 1..=2 {
        let batch = tokio::time::timeout(
            Duration::from_secs(2),
            broker.fetch_batch(
                "events",
                "workers",
                1,
                usize::MAX,
                Duration::from_secs(10),
                None,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!((batch[0].id, batch[0].attempts), (id, attempt));
        if attempt == 1 {
            broker
                .requeue("events", "workers", id, delay)
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn long_fetch_uses_the_configured_batch_cap_and_releases_only_unclaimed_items() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        max_fetch_messages: 129,
        fetch_wait_limit: Duration::from_secs(10),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    let fetch = broker.fetch_batch_retained(
        "events",
        "workers",
        256,
        usize::MAX,
        Duration::from_secs(10),
        None,
    );
    tokio::pin!(fetch);
    tokio::select! {
        biased;
        _ = &mut fetch => panic!("fetch returned before the configured wait limit"),
        _ = tokio::time::sleep(Duration::from_millis(1_100)) => {}
    }
    let ids = broker
        .publish("events", vec![vec![0]; 130], Duration::ZERO)
        .await
        .unwrap();
    let (deliveries, mut guard) = tokio::time::timeout(Duration::from_secs(2), fetch)
        .await
        .unwrap()
        .unwrap()
        .into_parts();
    assert_eq!(deliveries.len(), 129);
    for (index, delivery) in deliveries.iter().enumerate() {
        assert_eq!(delivery.id, ids[index]);
        let token = guard.token(delivery.id).unwrap();
        if index % 2 == 0 {
            assert_eq!(guard.accept_with_token(delivery.id), Some(token));
            assert_eq!(guard.token(delivery.id), None);
        }
    }
    drop(guard);
    assert_eq!(broker.delivery_budget_stats().in_flight_messages, 65);
    let next = broker
        .fetch_batch("events", "workers", 256, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    assert_eq!(
        next.iter().map(|delivery| delivery.id).collect::<Vec<_>>(),
        ids.into_iter().skip(1).step_by(2).collect::<Vec<_>>()
    );
    assert!(next.iter().all(|delivery| delivery.attempts == 1));
}

#[tokio::test]
async fn sealed_reads_make_progress_while_a_publish_reserves_the_index_cache() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        message_index_cache_bytes: 64 * 1024,
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish("events", vec![vec![1], vec![2]], Duration::ZERO)
        .await
        .unwrap();
    broker
        .topic("events")
        .unwrap()
        .state
        .lock()
        .spill_message_metadata()
        .unwrap();
    let _concurrent_publish = broker.inner.message_index_cache.try_reserve(4096).unwrap();

    let messages = broker
        .fetch_batch("events", "workers", 8, 16, Duration::ZERO, None)
        .await
        .unwrap();
    assert_eq!(
        messages
            .iter()
            .map(|message| message.body[0])
            .collect::<Vec<_>>(),
        [1, 2]
    );
    broker
        .configure_topic_policy(
            "events",
            TopicPolicy {
                delivery_mode: DeliveryMode::TtlDiscard,
                message_ttl_seconds: Some(60),
            },
        )
        .await
        .unwrap();
    assert!(broker.storage_healthy());
}

#[tokio::test]
async fn delivery_budget_bounds_slow_consumers_and_cancellation_releases_reservations() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        max_message_bytes: 32,
        delivery_inflight_bytes: 64,
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("events", "alpha").await.unwrap();
    broker.create_channel("events", "beta").await.unwrap();
    broker
        .publish("events", vec![vec![0x5a; 32]], Duration::ZERO)
        .await
        .unwrap();

    let alpha = broker
        .fetch_batch_retained("events", "alpha", 1, 32, Duration::ZERO, None)
        .await
        .unwrap();
    let (alpha_messages, alpha_hold) = alpha.into_parts();
    assert_eq!(alpha_messages.len(), 1);
    assert_eq!(broker.stats().unwrap().delivery_budget.in_flight_bytes, 64);

    let blocked = tokio::time::timeout(
        Duration::from_millis(20),
        broker.fetch_batch_retained("events", "beta", 1, 32, Duration::ZERO, None),
    )
    .await;
    assert!(blocked.is_err());
    assert_eq!(broker.stats().unwrap().delivery_budget.waiters, 0);
    assert!(broker.stats().unwrap().delivery_budget.waits_total >= 1);

    drop(alpha_messages);
    drop(alpha_hold);
    let beta = broker
        .fetch_batch_retained("events", "beta", 1, 32, Duration::ZERO, None)
        .await
        .unwrap();
    let (beta_messages, beta_hold) = beta.into_parts();
    assert_eq!(beta_messages.len(), 1);
    drop(beta_messages);
    drop(beta_hold);
    assert_eq!(broker.stats().unwrap().delivery_budget.in_flight_bytes, 0);
}

#[tokio::test]
async fn dropping_an_unhanded_delivery_batch_does_not_consume_an_attempt() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish("events", vec![b"payload".to_vec()], Duration::ZERO)
        .await
        .unwrap();

    let batch = broker
        .fetch_batch_retained("events", "workers", 1, 1024, Duration::ZERO, None)
        .await
        .unwrap();
    let (messages, guard) = batch.into_parts();
    assert_eq!(messages[0].attempts, 1);
    drop(messages);
    drop(guard);

    let messages = broker
        .fetch_batch("events", "workers", 1, 1024, Duration::ZERO, None)
        .await
        .unwrap();
    assert_eq!(messages[0].attempts, 1);
}

#[tokio::test]
async fn maintenance_reclaims_retired_topics_after_readers_drain() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_topic("events").await.unwrap();
    let handle = broker.topic("events").unwrap();
    let directory = crate::metadata::topic_directory(root.path(), "events");

    broker.delete_topic("events").await.unwrap();
    assert!(directory.exists());
    assert!(broker.inner.retired_topics.lock().contains_key("events"));

    drop(handle);
    broker.compact().await.unwrap();

    assert!(!directory.exists());
    assert!(!broker.inner.retired_topics.lock().contains_key("events"));
}

#[tokio::test]
async fn tiny_index_budget_keeps_an_active_tail_and_reads_across_smaller_pages() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        message_index_cache_bytes: 4096,
        payload_read_workers: 17,
        publish_group_delay: Duration::ZERO,
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    assert_eq!(broker.effective_payload_read_workers(), 17);
    assert_eq!(
        broker.effective_message_index_cache_bytes(),
        1024 * std::mem::size_of::<crate::model::MessageMeta>()
    );
    broker.create_channel("events", "workers").await.unwrap();
    for n in 0..8u8 {
        broker
            .publish("events", vec![vec![n]], Duration::ZERO)
            .await
            .unwrap();
    }
    assert_eq!(
        broker
            .topic("events")
            .unwrap()
            .state
            .lock()
            .index_residency(),
        (8, 0)
    );
    let bodies: Vec<_> = (8..1_032u16).map(|n| vec![n as u8]).collect();
    broker
        .publish("events", bodies, Duration::ZERO)
        .await
        .unwrap();
    drop(broker);
    let broker = Broker::open(config).unwrap();
    let mut received = Vec::new();
    while received.len() < 1_032 {
        let batch = broker
            .fetch_batch("events", "workers", 64, usize::MAX, Duration::ZERO, None)
            .await
            .unwrap();
        assert!(!batch.is_empty());
        received.extend(batch.into_iter().map(|message| message.body[0]));
        assert!(
            broker.inner.message_index_cache.resident_bytes()
                <= broker.effective_message_index_cache_bytes()
        );
    }
    assert_eq!(received, (0..1_032u16).map(|n| n as u8).collect::<Vec<_>>());
}

#[tokio::test]
async fn broker_metadata_budget_spills_active_tails_across_topics() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        message_index_cache_bytes: 64 * 1024,
        max_publish_workers: 128,
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("topic-0", "workers").await.unwrap();
    for ordinal in 0..100 {
        broker
            .publish(
                &format!("topic-{ordinal}"),
                vec![vec![ordinal as u8; 8]; 32],
                Duration::ZERO,
            )
            .await
            .unwrap();
        if ordinal == 1 {
            let deliveries = broker
                .fetch_batch("topic-0", "workers", 32, usize::MAX, Duration::ZERO, None)
                .await
                .unwrap();
            assert_eq!(deliveries.len(), 32);
        }
    }
    assert_eq!(
        broker
            .stats()
            .unwrap()
            .topics
            .iter()
            .map(|topic| topic.message_count)
            .sum::<u64>(),
        3_200
    );
    assert!(broker.inner.message_index_cache.resident_bytes() <= 64 * 1024);
    let active_metadata_allocations: usize = broker
        .inner
        .topics
        .read()
        .values()
        .map(|topic| topic.state.lock().active_metadata_allocated_bytes())
        .sum();
    assert!(
        active_metadata_allocations <= config.message_index_cache_bytes,
        "active metadata buffers retain {active_metadata_allocations} bytes with a {} byte budget",
        config.message_index_cache_bytes,
    );
    drop(broker);

    let broker = Broker::open(config).unwrap();
    assert_eq!(
        broker
            .stats()
            .unwrap()
            .topics
            .iter()
            .map(|topic| topic.message_count)
            .sum::<u64>(),
        3_200
    );
    assert!(broker.inner.message_index_cache.resident_bytes() <= 64 * 1024);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_spill_wakes_a_write_ack_consumer() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        message_index_cache_bytes: 128 * 1024,
        publish_ack_mode: PublishAckMode::WriteAck,
        relaxed_sync_messages: usize::MAX,
        relaxed_sync_bytes: usize::MAX,
        relaxed_sync_interval: Duration::from_secs(60),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish("events", vec![vec![1u8]; 64], Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        broker.filtered_stats(Some("events"), None).unwrap().topics[0].unsynced_messages,
        64
    );

    let waiting = tokio::spawn({
        let broker = broker.clone();
        async move {
            broker
                .fetch_batch(
                    "events",
                    "workers",
                    1,
                    usize::MAX,
                    Duration::from_secs(1),
                    None,
                )
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    broker
        .publish("other", vec![vec![2u8]; 1_024], Duration::ZERO)
        .await
        .unwrap();
    let stats = broker
        .filtered_stats(Some("events"), Some("workers"))
        .unwrap();
    assert_eq!(stats.topics[0].unsynced_messages, 0);
    assert_eq!(stats.topics[0].last_durable_position, 64);
    assert_eq!(stats.topics[0].channels[0].depth, 64);

    let delivery = waiting
        .await
        .unwrap()
        .unwrap()
        .pop()
        .expect("metadata spill must wake consumers after making the tail durable");
    assert_eq!(&*delivery.body, &[1]);
}

#[tokio::test]
async fn concurrent_publishes_wait_for_metadata_spill_instead_of_rejecting() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        message_index_cache_bytes: 64 * 1024,
        max_publish_workers: 64,
        ..BrokerConfig::default()
    })
    .unwrap();
    let mut publishes = tokio::task::JoinSet::new();
    for ordinal in 0..32 {
        let broker = broker.clone();
        publishes.spawn(async move {
            broker
                .publish(
                    &format!("concurrent-{ordinal}"),
                    vec![vec![ordinal as u8; 8]; 1_024],
                    Duration::ZERO,
                )
                .await
        });
    }
    while let Some(result) = publishes.join_next().await {
        assert_eq!(result.unwrap().unwrap().len(), 1_024);
    }
    assert_eq!(
        broker
            .stats()
            .unwrap()
            .topics
            .iter()
            .map(|topic| topic.message_count)
            .sum::<u64>(),
        32 * 1_024
    );
    assert!(broker.inner.message_index_cache.resident_bytes() <= 64 * 1024);
}

#[tokio::test]
async fn channel_creation_rechecks_fences_after_waiting_for_management() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_topic("events").await.unwrap();

    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let lock_holder = {
        let broker = broker.clone();
        std::thread::spawn(move || {
            let _lifecycle = broker.inner.topic_lifecycle.lock();
            locked_tx.send(()).unwrap();
            let _ = release_rx.recv();
        })
    };
    locked_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    let mut creation = Box::pin(broker.create_channel("events", "workers"));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), creation.as_mut())
            .await
            .is_err(),
        "ordinary channel creation bypassed the management lifecycle barrier"
    );
    {
        let mut fences = broker.inner.fences.lock();
        fences.set_channel("events", "workers", now_ms() + 60_000);
        fences.store(&broker.inner.fences_path).unwrap();
    }
    release_tx.send(()).unwrap();
    lock_holder.join().unwrap();

    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), creation)
            .await
            .unwrap(),
        Err(BrokerError::ChannelTombstoned)
    ));
    assert!(broker.channel_names("events").unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_fetch_rechecks_channel_fence_before_reserving() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();

    let topic = broker.topic("events").unwrap();
    let baseline_receivers = topic.wake.receiver_count();
    let fetch_broker = broker.clone();
    let fetch = tokio::spawn(async move {
        fetch_broker
            .fetch_batch_retained("events", "workers", 1, 1024, Duration::from_secs(1), None)
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while topic.wake.receiver_count() <= baseline_receivers {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let topic_state = topic.state.lock();
    {
        let mut fences = broker.inner.fences.lock();
        fences.set_channel("events", "workers", now_ms() + 60_000);
        fences.store(&broker.inner.fences_path).unwrap();
    }
    drop(topic_state);
    broker
        .publish("events", vec![b"body".to_vec()], Duration::ZERO)
        .await
        .unwrap();

    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), fetch)
            .await
            .unwrap()
            .unwrap(),
        Err(BrokerError::ChannelTombstoned)
    ));
    let channel = &broker.stats().unwrap().topics[0].channels[0];
    assert_eq!(channel.depth, 1);
    assert_eq!(channel.in_flight_count, 0);
}

#[tokio::test]
async fn touch_and_ephemeral_finish_recheck_channel_fence_after_waiting_for_topic() {
    for channel in ["workers", "workers#ephemeral"] {
        let root = tempdir().unwrap();
        let broker = open_broker(root.path());
        broker.create_channel("events", channel).await.unwrap();
        broker
            .publish("events", vec![b"body".to_vec()], Duration::ZERO)
            .await
            .unwrap();
        let batch = broker
            .fetch_batch_retained("events", channel, 1, 1024, Duration::ZERO, None)
            .await
            .unwrap();
        let (deliveries, mut guard) = batch.into_parts();
        let id = deliveries[0].id;
        let token = guard.accept_with_token(id).unwrap();

        let topic = broker.topic("events").unwrap();
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let lock_holder = {
            let topic = Arc::clone(&topic);
            std::thread::spawn(move || {
                let _topic_state = topic.state.lock();
                locked_tx.send(()).unwrap();
                let _ = release_rx.recv();
            })
        };
        locked_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        let baseline_references = Arc::strong_count(&topic);
        let settlement = {
            let broker = broker.clone();
            let runtime = tokio::runtime::Handle::current();
            std::thread::spawn(move || {
                if channel.ends_with("#ephemeral") {
                    runtime.block_on(broker.finish_delivery("events", channel, id, token))
                } else {
                    broker.touch_delivery(
                        "events",
                        channel,
                        id,
                        token,
                        Some(Duration::from_secs(30)),
                    )
                }
            })
        };
        tokio::time::timeout(Duration::from_secs(1), async {
            while Arc::strong_count(&topic) <= baseline_references {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        {
            let mut fences = broker.inner.fences.lock();
            fences.set_channel("events", channel, now_ms() + 60_000);
            fences.store(&broker.inner.fences_path).unwrap();
        }
        release_tx.send(()).unwrap();
        lock_holder.join().unwrap();

        assert!(matches!(
            settlement.join().unwrap(),
            Err(BrokerError::ChannelTombstoned)
        ));
    }
}

#[tokio::test]
async fn fence_sync_waits_for_active_management_mutation() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    let deadline = now_ms() + 60_000;

    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let lock_holder = {
        let broker = broker.clone();
        std::thread::spawn(move || {
            let _lifecycle = broker.inner.topic_lifecycle.lock();
            locked_tx.send(()).unwrap();
            let _ = release_rx.recv();
        })
    };
    locked_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    let mut sync = Box::pin(broker.sync_management_fences(ManagementFenceSnapshot {
        revision: "resource-version-1".into(),
        topics: BTreeMap::from([("events".into(), deadline)]),
        channels: Vec::new(),
    }));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), sync.as_mut())
            .await
            .is_err(),
        "fence replacement bypassed the management lifecycle barrier"
    );
    release_tx.send(()).unwrap();
    lock_holder.join().unwrap();
    tokio::time::timeout(Duration::from_secs(1), sync)
        .await
        .unwrap()
        .unwrap();

    assert!(matches!(
        broker.create_topic("events").await,
        Err(BrokerError::TopicTombstoned)
    ));
}

#[tokio::test]
async fn failed_management_preconditions_do_not_leave_durable_blockers() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());

    assert!(matches!(
        broker
            .manage_topic(
                "pause-missing-0001",
                "missing",
                TopicManagementAction::Pause,
                broker.registry_revision(),
                None,
                None,
            )
            .await,
        Err(BrokerError::TopicNotFound)
    ));
    broker.create_topic("missing").await.unwrap();

    broker.create_topic("events").await.unwrap();
    assert!(matches!(
        broker
            .manage_channel(ChannelManagementCommand {
                operation_id: "pause-channel-0001",
                topic: "events",
                channel: "workers",
                action: ChannelManagementAction::Pause,
                expected_revision: broker.registry_revision(),
                tombstone_until_ms: None,
                require_idle: false,
            })
            .await,
        Err(BrokerError::ChannelNotFound)
    ));
    broker.create_channel("events", "workers").await.unwrap();

    assert!(matches!(
        broker
            .manage_topic(
                "delete-no-deadline-0001",
                "missing",
                TopicManagementAction::Delete,
                broker.registry_revision(),
                None,
                None,
            )
            .await,
        Err(BrokerError::InvalidTombstone)
    ));
    broker
        .publish("missing", vec![b"still-open".to_vec()], Duration::ZERO)
        .await
        .unwrap();

    assert!(matches!(
        broker
            .manage_channel(ChannelManagementCommand {
                operation_id: "delete-expired-0001",
                topic: "events",
                channel: "workers",
                action: ChannelManagementAction::Delete,
                expected_revision: broker.registry_revision(),
                tombstone_until_ms: Some(now_ms().saturating_sub(1)),
                require_idle: false,
            })
            .await,
        Err(BrokerError::InvalidTombstone)
    ));
    broker
        .publish("events", vec![b"still-open".to_vec()], Duration::ZERO)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_different_management_action_cannot_cross_a_pending_operation() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_topic("events").await.unwrap();
    let fingerprint = serde_json::to_string(&(
        "topic",
        "events",
        TopicManagementAction::Pause,
        None::<TopicPolicy>,
    ))
    .unwrap();
    broker
        .inner
        .management_ops
        .lock()
        .prepare(
            &broker.inner.management_ops_path,
            "pending-pause-0001",
            fingerprint,
            "events".into(),
        )
        .unwrap();

    assert!(matches!(
        broker
            .manage_topic(
                "delete-events-0002",
                "events",
                TopicManagementAction::Delete,
                broker.registry_revision(),
                Some(now_ms() + 60_000),
                None,
            )
            .await,
        Err(BrokerError::OperationConflict)
    ));
    assert!(broker.topic_names().iter().any(|topic| topic == "events"));
}

#[tokio::test]
async fn management_fences_fail_closed_and_survive_restart() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        require_management_fence_sync: true,
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    assert!(matches!(
        broker
            .publish("events", vec![b"blocked".to_vec()], Duration::ZERO)
            .await,
        Err(BrokerError::ManagementUnavailable)
    ));

    broker
        .sync_management_fences(ManagementFenceSnapshot::default())
        .await
        .unwrap();
    broker
        .publish("events", vec![b"accepted".to_vec()], Duration::ZERO)
        .await
        .unwrap();
    let deadline = now_ms() + 60_000;
    broker
        .manage_topic(
            "delete-events-0001",
            "events",
            TopicManagementAction::Delete,
            broker.registry_revision(),
            Some(deadline),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        broker
            .publish("events", vec![b"blocked".to_vec()], Duration::ZERO)
            .await,
        Err(BrokerError::TopicTombstoned)
    ));
    drop(broker);

    let broker = Broker::open(config).unwrap();
    assert!(matches!(
        broker
            .publish("events", vec![b"blocked".to_vec()], Duration::ZERO)
            .await,
        Err(BrokerError::ManagementUnavailable)
    ));
    broker
        .sync_management_fences(ManagementFenceSnapshot {
            revision: "resource-version-2".into(),
            topics: BTreeMap::from([("events".into(), deadline)]),
            channels: Vec::new(),
        })
        .await
        .unwrap();
    assert!(matches!(
        broker
            .publish("events", vec![b"blocked".to_vec()], Duration::ZERO)
            .await,
        Err(BrokerError::TopicTombstoned)
    ));
    broker
        .manage_topic(
            "recreate-events-0001",
            "events",
            TopicManagementAction::Create,
            broker.registry_revision(),
            None,
            None,
        )
        .await
        .unwrap();
    broker
        .publish("events", vec![b"recreated".to_vec()], Duration::ZERO)
        .await
        .unwrap();
}

#[tokio::test]
async fn management_rejects_stale_registry_revisions() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    let stale = broker.registry_revision();
    let created = broker
        .manage_topic(
            "create-events-0001",
            "events",
            TopicManagementAction::Create,
            stale,
            None,
            None,
        )
        .await
        .unwrap();
    assert!(created.revision > stale);
    let error = broker
        .manage_topic(
            "pause-events-00001",
            "events",
            TopicManagementAction::Pause,
            stale,
            None,
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        BrokerError::RevisionConflict {
            expected,
            actual
        } if expected == stale && actual == created.revision
    ));
    assert!(!broker.stats().unwrap().topics[0].paused);
}

#[tokio::test]
async fn delete_if_idle_rejects_backlog_without_leaving_a_management_block() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();
    broker
        .publish("events", vec![b"one".to_vec()], Duration::ZERO)
        .await
        .unwrap();
    let revision = broker.registry_revision();
    let deadline = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .min(i64::MAX as u128) as i64
        + 60_000;
    let error = broker
        .manage_channel(ChannelManagementCommand {
            operation_id: "delete-idle-test-0001",
            topic: "events",
            channel: "workers",
            action: ChannelManagementAction::Delete,
            expected_revision: revision,
            tombstone_until_ms: Some(deadline),
            require_idle: true,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        BrokerError::ChannelNotIdle {
            depth: 1,
            in_flight: 0,
            deferred: 0
        }
    ));

    broker
        .publish("events", vec![b"two".to_vec()], Duration::ZERO)
        .await
        .unwrap();
    broker.empty_channel("events", "workers").await.unwrap();
    broker
        .manage_channel(ChannelManagementCommand {
            operation_id: "delete-idle-test-0002",
            topic: "events",
            channel: "workers",
            action: ChannelManagementAction::Delete,
            expected_revision: broker.registry_revision(),
            tombstone_until_ms: Some(deadline),
            require_idle: true,
        })
        .await
        .unwrap();
    assert!(broker.channel_names("events").unwrap().is_empty());
}

#[tokio::test]
async fn delete_if_idle_reports_missing_topics_and_channels() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    let deadline = now_ms() + 60_000;

    let missing_topic = broker
        .manage_channel(ChannelManagementCommand {
            operation_id: "delete-missing-topic-0001",
            topic: "events",
            channel: "workers",
            action: ChannelManagementAction::Delete,
            expected_revision: broker.registry_revision(),
            tombstone_until_ms: Some(deadline),
            require_idle: true,
        })
        .await
        .unwrap_err();
    assert!(matches!(missing_topic, BrokerError::TopicNotFound));

    broker.create_channel("events", "workers").await.unwrap();
    broker.empty_channel("events", "workers").await.unwrap();
    broker
        .manage_channel(ChannelManagementCommand {
            operation_id: "delete-existing-channel-0001",
            topic: "events",
            channel: "workers",
            action: ChannelManagementAction::Delete,
            expected_revision: broker.registry_revision(),
            tombstone_until_ms: Some(deadline),
            require_idle: true,
        })
        .await
        .unwrap();

    let missing_channel = broker
        .manage_channel(ChannelManagementCommand {
            operation_id: "delete-missing-channel-0001",
            topic: "events",
            channel: "workers",
            action: ChannelManagementAction::Delete,
            expected_revision: broker.registry_revision(),
            tombstone_until_ms: Some(deadline),
            require_idle: true,
        })
        .await
        .unwrap_err();
    assert!(matches!(missing_channel, BrokerError::ChannelNotFound));
}

#[tokio::test]
async fn management_operation_results_are_idempotent_across_restart() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    let expected = broker.registry_revision();
    let first = broker
        .manage_topic(
            "create-orders-0001",
            "orders",
            TopicManagementAction::Create,
            expected,
            None,
            None,
        )
        .await
        .unwrap();
    let duplicate = broker
        .manage_topic(
            "create-orders-0001",
            "orders",
            TopicManagementAction::Create,
            expected,
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(duplicate, first);
    drop(broker);

    let broker = Broker::open(config).unwrap();
    let replay = broker
        .manage_topic(
            "create-orders-0001",
            "orders",
            TopicManagementAction::Create,
            0,
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(replay, first);
    assert!(matches!(
        broker
            .manage_topic(
                "create-orders-0001",
                "orders",
                TopicManagementAction::Pause,
                broker.registry_revision(),
                None,
                None,
            )
            .await,
        Err(BrokerError::OperationConflict)
    ));
    assert!(broker.storage_healthy());
}

#[tokio::test]
async fn management_topic_policy_is_validated_and_bound_to_operation_identity() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    let ttl_policy = TopicPolicy {
        delivery_mode: DeliveryMode::TtlDiscard,
        message_ttl_seconds: Some(30),
    };
    broker
        .manage_topic(
            "create-ttl-orders-0001",
            "ttl-orders",
            TopicManagementAction::Create,
            broker.registry_revision(),
            None,
            Some(ttl_policy),
        )
        .await
        .unwrap();
    assert_eq!(broker.topic_policy("ttl-orders").unwrap(), ttl_policy);

    assert!(matches!(
        broker
            .manage_topic(
                "create-ttl-orders-0001",
                "ttl-orders",
                TopicManagementAction::Create,
                broker.registry_revision(),
                None,
                Some(TopicPolicy::default()),
            )
            .await,
        Err(BrokerError::OperationConflict)
    ));
    assert!(matches!(
        broker
            .manage_topic(
                "configure-ttl-orders-0001",
                "ttl-orders",
                TopicManagementAction::Configure,
                broker.registry_revision(),
                None,
                Some(TopicPolicy {
                    delivery_mode: DeliveryMode::Reliable,
                    message_ttl_seconds: Some(30),
                }),
            )
            .await,
        Err(BrokerError::InvalidTopicPolicy(_))
    ));
}

#[tokio::test]
async fn expired_pending_tombstone_can_finish_and_unblock_the_topic() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_topic("orders").await.unwrap();
    let operation_id = "tombstone-orders-0001";
    let fingerprint = serde_json::to_string(&(
        "topic",
        "orders",
        TopicManagementAction::Tombstone,
        None::<TopicPolicy>,
    ))
    .unwrap();
    broker
        .inner
        .management_ops
        .lock()
        .prepare(
            &broker.inner.management_ops_path,
            operation_id,
            fingerprint,
            "orders".into(),
        )
        .unwrap();

    broker
        .manage_topic(
            operation_id,
            "orders",
            TopicManagementAction::Tombstone,
            0,
            Some(now_ms().saturating_sub(1)),
            None,
        )
        .await
        .unwrap();

    broker
        .publish("orders", vec![b"accepted".to_vec()], Duration::ZERO)
        .await
        .unwrap();
}

#[tokio::test]
async fn changed_cleanup_operation_id_adopts_a_pending_delete_after_restart() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    let fingerprint = serde_json::to_string(&(
        "channel",
        "events",
        "workers",
        ChannelManagementAction::Delete,
        true,
    ))
    .unwrap();
    broker
        .inner
        .management_ops
        .lock()
        .prepare(
            &broker.inner.management_ops_path,
            "kodo-delete-old-0001",
            fingerprint,
            "events".into(),
        )
        .unwrap();
    drop(broker);

    let broker = Broker::open(config).unwrap();
    let result = broker
        .manage_channel(ChannelManagementCommand {
            operation_id: "kodo-delete-new-0001",
            topic: "events",
            channel: "workers",
            action: ChannelManagementAction::Delete,
            expected_revision: 0,
            tombstone_until_ms: Some(now_ms() + 60_000),
            require_idle: true,
        })
        .await
        .unwrap();
    assert!(broker.channel_names("events").unwrap().is_empty());
    assert!(!broker.inner.management_ops.lock().blocks_topic("events"));
    for id in ["kodo-delete-old-0001", "kodo-delete-new-0001"] {
        let replay = broker
            .manage_channel(ChannelManagementCommand {
                operation_id: id,
                topic: "events",
                channel: "workers",
                action: ChannelManagementAction::Delete,
                expected_revision: 0,
                tombstone_until_ms: None,
                require_idle: true,
            })
            .await
            .unwrap();
        assert_eq!(replay, result);
    }
}

#[tokio::test]
async fn pending_idle_delete_completes_when_the_channel_was_already_removed() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    let fingerprint = serde_json::to_string(&(
        "channel",
        "events",
        "workers",
        ChannelManagementAction::Delete,
        true,
    ))
    .unwrap();
    broker
        .inner
        .management_ops
        .lock()
        .prepare(
            &broker.inner.management_ops_path,
            "kodo-delete-old-0002",
            fingerprint,
            "events".into(),
        )
        .unwrap();
    broker
        .topic("events")
        .unwrap()
        .state
        .lock()
        .delete_channel("workers")
        .unwrap();
    drop(broker);

    let broker = Broker::open(config).unwrap();
    broker
        .manage_channel(ChannelManagementCommand {
            operation_id: "kodo-delete-new-0002",
            topic: "events",
            channel: "workers",
            action: ChannelManagementAction::Delete,
            expected_revision: 0,
            tombstone_until_ms: Some(now_ms() + 60_000),
            require_idle: true,
        })
        .await
        .unwrap();
    assert!(!broker.inner.management_ops.lock().blocks_topic("events"));
    broker
        .publish("events", vec![b"accepted".to_vec()], Duration::ZERO)
        .await
        .unwrap();
}

#[tokio::test]
async fn concurrent_registry_updates_persist_the_latest_revision() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    let mut tasks = Vec::new();
    for ordinal in 0..64 {
        let broker = broker.clone();
        tasks.push(tokio::spawn(async move {
            broker
                .create_channel(&format!("topic-{ordinal}"), "workers")
                .await
                .unwrap();
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let expected = broker.registry_revision();
    drop(broker);

    let reopened = Broker::open(config).unwrap();
    assert!(reopened.registry_revision() > expected);
}

#[tokio::test]
async fn panicked_storage_tasks_fail_the_broker_closed() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    let error = broker
        .storage_task::<()>(|| panic!("injected storage task panic"))
        .await
        .unwrap_err();
    assert!(matches!(error, BrokerError::StorageUnavailable));
    assert!(!broker.storage_healthy());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_storage_task_still_records_its_failure() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let task = {
        let broker = broker.clone();
        tokio::spawn(async move {
            broker
                .storage_task(move || {
                    started_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Err::<(), _>(BrokerError::InvalidRecord(
                        "injected cancelled storage failure".into(),
                    ))
                })
                .await
        })
    };
    started_rx.recv().unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    release_tx.send(()).unwrap();

    tokio::time::timeout(Duration::from_secs(1), async {
        while broker.storage_healthy() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[test]
fn runtime_integrity_errors_isolate_the_broker() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());

    let error = broker
        .observe_storage_result::<()>(Err(BrokerError::InvalidRecord(
            "corrupt recovery index".into(),
        )))
        .unwrap_err();

    assert!(matches!(error, BrokerError::InvalidRecord(_)));
    assert!(!broker.storage_healthy());
    assert!(matches!(
        broker.ensure_storage_healthy(),
        Err(BrokerError::StorageUnavailable)
    ));
}

#[tokio::test]
async fn earlier_ttl_cutoff_preserves_messages_after_an_expired_prefix() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_topic("events").await.unwrap();
    broker
        .configure_topic_policy(
            "events",
            TopicPolicy {
                delivery_mode: DeliveryMode::TtlDiscard,
                message_ttl_seconds: Some(3600),
            },
        )
        .await
        .unwrap();
    broker
        .publish("events", vec![vec![1], vec![2]], Duration::ZERO)
        .await
        .unwrap();
    let handle = broker.topic("events").unwrap();
    let mut state = handle.state.lock();
    let first_deadline = state.next_expiration_ns().unwrap().unwrap();
    let expired = state
        .prepare_ttl_discard(first_deadline, 1)
        .unwrap()
        .unwrap();
    state
        .commit_ttl_discard(expired.through_position, expired.messages)
        .unwrap();
    assert!(state
        .prepare_ttl_discard(first_deadline - 1, 1)
        .unwrap()
        .is_none());
    assert_eq!(state.stats().unwrap().message_count, 1);
}

#[tokio::test]
async fn cancelling_a_ttl_sweep_keeps_unprocessed_topics_scheduled() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    for name in ["first", "second"] {
        broker.create_topic(name).await.unwrap();
        broker
            .configure_topic_policy(
                name,
                TopicPolicy {
                    delivery_mode: DeliveryMode::TtlDiscard,
                    message_ttl_seconds: Some(1),
                },
            )
            .await
            .unwrap();
        broker
            .publish(name, vec![vec![1]], Duration::ZERO)
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let mut sweep = Box::pin(broker.expire_due_topics(2));
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(sweep.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(sweep);
    broker.expire_due_topics(2).await.unwrap();
    let second = broker.filtered_stats(Some("second"), None).unwrap();
    assert_eq!(second.topics[0].ttl_discarded_messages, 1);
}

#[tokio::test]
async fn ttl_discard_removes_unrouted_backlog_across_restart() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_topic("ttl-events").await.unwrap();
    broker
        .configure_topic_policy(
            "ttl-events",
            TopicPolicy {
                delivery_mode: DeliveryMode::TtlDiscard,
                message_ttl_seconds: Some(1),
            },
        )
        .await
        .unwrap();
    broker
        .publish(
            "ttl-events",
            vec![b"expires-without-a-channel".to_vec()],
            Duration::ZERO,
        )
        .await
        .unwrap();
    drop(broker);

    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let broker = Broker::open(config).unwrap();
    while !broker.expire_due_topics(128).await.unwrap().is_empty() {}
    broker
        .create_channel("ttl-events", "late-workers")
        .await
        .unwrap();

    assert!(broker
        .fetch_batch(
            "ttl-events",
            "late-workers",
            1,
            usize::MAX,
            Duration::ZERO,
            None,
        )
        .await
        .unwrap()
        .is_empty());
    let topic = &broker.stats().unwrap().topics[0];
    assert_eq!(topic.message_count, 0);
    assert_eq!(topic.ttl_discarded_messages, 1);
}

#[tokio::test]
async fn ttl_policy_changes_apply_to_backlog_without_reviving_expired_messages() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("policy", "workers").await.unwrap();
    broker
        .publish("policy", vec![b"old".to_vec()], Duration::ZERO)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1_100)).await;

    broker
        .configure_topic_policy(
            "policy",
            TopicPolicy {
                delivery_mode: DeliveryMode::TtlDiscard,
                message_ttl_seconds: Some(100),
            },
        )
        .await
        .unwrap();
    assert_eq!(broker.stats().unwrap().topics[0].message_count, 1);

    broker
        .configure_topic_policy(
            "policy",
            TopicPolicy {
                delivery_mode: DeliveryMode::TtlDiscard,
                message_ttl_seconds: Some(1),
            },
        )
        .await
        .unwrap();
    assert!(broker
        .fetch_batch("policy", "workers", 1, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap()
        .is_empty());

    broker
        .publish("policy", vec![b"survivor".to_vec()], Duration::ZERO)
        .await
        .unwrap();
    broker
        .configure_topic_policy(
            "policy",
            TopicPolicy {
                delivery_mode: DeliveryMode::TtlDiscard,
                message_ttl_seconds: Some(100),
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    broker
        .configure_topic_policy("policy", TopicPolicy::default())
        .await
        .unwrap();

    let message = broker
        .next_message("policy", "workers", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.body.as_ref(), b"survivor");
    broker
        .finish("policy", "workers", message.id)
        .await
        .unwrap();
    assert!(broker
        .next_message("policy", "workers", None)
        .await
        .unwrap()
        .is_none());
    assert_eq!(broker.stats().unwrap().topics[0].ttl_discarded_messages, 1);
}

#[tokio::test]
async fn ttl_policy_watch_keeps_reliable_epoch_across_coalesced_changes() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_topic("policy-watch").await.unwrap();
    broker
        .configure_topic_policy(
            "policy-watch",
            TopicPolicy {
                delivery_mode: DeliveryMode::TtlDiscard,
                message_ttl_seconds: Some(30),
            },
        )
        .await
        .unwrap();

    let mut policy_changes = broker.subscribe_topic_policy("policy-watch").unwrap();
    let initial_epoch = broker.topic_reliable_policy_epoch("policy-watch").unwrap();

    broker
        .configure_topic_policy(
            "policy-watch",
            TopicPolicy {
                delivery_mode: DeliveryMode::TtlDiscard,
                message_ttl_seconds: Some(60),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        broker.topic_reliable_policy_epoch("policy-watch").unwrap(),
        initial_epoch
    );
    policy_changes.changed().await.unwrap();
    assert_eq!(
        *policy_changes.borrow_and_update(),
        TopicPolicy {
            delivery_mode: DeliveryMode::TtlDiscard,
            message_ttl_seconds: Some(60),
        }
    );

    broker
        .configure_topic_policy("policy-watch", TopicPolicy::default())
        .await
        .unwrap();
    broker
        .configure_topic_policy(
            "policy-watch",
            TopicPolicy {
                delivery_mode: DeliveryMode::TtlDiscard,
                message_ttl_seconds: Some(90),
            },
        )
        .await
        .unwrap();

    policy_changes.changed().await.unwrap();
    assert_eq!(
        *policy_changes.borrow_and_update(),
        TopicPolicy {
            delivery_mode: DeliveryMode::TtlDiscard,
            message_ttl_seconds: Some(90),
        }
    );
    assert_eq!(
        broker.topic_reliable_policy_epoch("policy-watch").unwrap(),
        initial_epoch + 1
    );
}

#[tokio::test]
async fn ttl_discard_evicts_durable_ephemeral_deferred_requeued_and_in_flight_state() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_topic("ttl-state").await.unwrap();
    broker
        .configure_topic_policy(
            "ttl-state",
            TopicPolicy {
                delivery_mode: DeliveryMode::TtlDiscard,
                message_ttl_seconds: Some(1),
            },
        )
        .await
        .unwrap();
    for channel in ["alpha", "beta", "tail#ephemeral"] {
        broker.create_channel("ttl-state", channel).await.unwrap();
    }
    broker
        .publish(
            "ttl-state",
            vec![b"in-flight".to_vec(), b"retry".to_vec()],
            Duration::ZERO,
        )
        .await
        .unwrap();
    broker
        .publish(
            "ttl-state",
            vec![b"deferred".to_vec()],
            Duration::from_secs(60),
        )
        .await
        .unwrap();

    let alpha = broker
        .fetch_batch("ttl-state", "alpha", 1, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap()
        .remove(0);
    let beta = broker
        .fetch_batch("ttl-state", "beta", 1, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap()
        .remove(0);
    broker
        .requeue("ttl-state", "beta", beta.id, Duration::from_secs(60))
        .await
        .unwrap();
    let ephemeral = broker
        .fetch_batch(
            "ttl-state",
            "tail#ephemeral",
            1,
            usize::MAX,
            Duration::ZERO,
            None,
        )
        .await
        .unwrap()
        .remove(0);
    assert!(broker.stats().unwrap().topics[0]
        .channels
        .iter()
        .any(|channel| channel.deferred_count > 0));

    tokio::time::sleep(Duration::from_millis(1_100)).await;
    while !broker.expire_due_topics(128).await.unwrap().is_empty() {}

    let topic = &broker.stats().unwrap().topics[0];
    assert_eq!(topic.message_count, 0);
    assert_eq!(topic.ttl_discarded_messages, 3);
    assert!(topic.channels.iter().all(|channel| {
        channel.depth == 0 && channel.in_flight_count == 0 && channel.deferred_count == 0
    }));
    broker.create_channel("ttl-state", "gamma").await.unwrap();
    assert!(broker
        .fetch_batch("ttl-state", "gamma", 1, usize::MAX, Duration::ZERO, None,)
        .await
        .unwrap()
        .is_empty());
    assert!(matches!(
        broker.finish("ttl-state", "alpha", alpha.id).await,
        Err(BrokerError::MessageNotInFlight)
    ));
    assert!(matches!(
        broker
            .requeue("ttl-state", "beta", beta.id, Duration::ZERO)
            .await,
        Err(BrokerError::MessageNotInFlight)
    ));
    assert!(matches!(
        broker.touch(
            "ttl-state",
            "tail#ephemeral",
            ephemeral.id,
            Some(Duration::from_secs(30)),
        ),
        Err(BrokerError::MessageNotInFlight)
    ));
}

#[tokio::test]
async fn partial_ttl_eviction_does_not_strand_later_deferred_messages() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        max_ack_gap: 4,
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("ttl-dpub", "workers").await.unwrap();
    broker
        .configure_topic_policy(
            "ttl-dpub",
            TopicPolicy {
                delivery_mode: DeliveryMode::TtlDiscard,
                message_ttl_seconds: Some(4),
            },
        )
        .await
        .unwrap();

    // Message 1 expires first while long-deferred (60s).
    broker
        .publish(
            "ttl-dpub",
            vec![b"expired-dpub".to_vec()],
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    let first_expires_ns = broker
        .topic("ttl-dpub")
        .unwrap()
        .state
        .lock()
        .next_expiration_ns()
        .unwrap()
        .unwrap();
    let after_first = Instant::now();
    tokio::time::sleep_until(tokio::time::Instant::from_std(
        after_first + Duration::from_secs(2),
    ))
    .await;

    // Message 2 is published >= 2s after message 1 so it has ~2s of TTL headroom when msg 1
    // expires, and is deferred by 2.2s so immediate publish+fetch+finish has >2s margin even
    // under heavy CI fsync contention.
    let surviving_id = broker
        .publish(
            "ttl-dpub",
            vec![b"surviving-dpub".to_vec()],
            Duration::from_millis(2_200),
        )
        .await
        .unwrap()[0];
    let after_second = Instant::now();
    let immediate_id = broker
        .publish("ttl-dpub", vec![b"immediate".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];

    // Fetch msg 3 first so next_position advances past both skipped DPUBs (1 and 2).
    let immediate = broker
        .next_message("ttl-dpub", "workers", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(immediate.id, immediate_id);
    broker
        .finish("ttl-dpub", "workers", immediate.id)
        .await
        .unwrap();

    // Wait until msg 1's exact TTL deadline has passed while msg 2 still has ~1.9s of TTL left.
    while now_ns() <= first_expires_ns {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let reports = broker.expire_due_topics(128).await.unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].through_position, 1);

    // Wait until msg 2's 2.2s defer timer has definitely matured (still ~1.7s inside its 4s TTL).
    tokio::time::sleep_until(tokio::time::Instant::from_std(
        after_second + Duration::from_millis(2_300),
    ))
    .await;
    let surviving = broker
        .next_message("ttl-dpub", "workers", None)
        .await
        .unwrap()
        .expect("surviving deferred message must not be stranded after partial Evict");
    assert_eq!(surviving.id, surviving_id);
    broker
        .finish("ttl-dpub", "workers", surviving.id)
        .await
        .unwrap();

    // Verify channel continues delivering more than max_ack_gap subsequent messages.
    for index in 0..8u8 {
        let id = broker
            .publish("ttl-dpub", vec![vec![index]], Duration::ZERO)
            .await
            .unwrap()[0];
        let delivered = broker
            .next_message("ttl-dpub", "workers", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(delivered.id, id);
        broker
            .finish("ttl-dpub", "workers", delivered.id)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn level_one_oversized_mpub_rejects_without_isolating_storage() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("events", "workers").await.unwrap();

    // Four 19 MiB bodies pass individual max_message_bytes (20 MiB) and MAX_RECORD_BYTES (160 MiB),
    // but exceed LEGACY_MAX_RECORD_BYTES (72 MiB) for storage_feature_level == 1.
    let body = bytes::Bytes::from(vec![0x42; 19 * 1024 * 1024]);
    let error = broker
        .publish(
            "events",
            vec![body.clone(), body.clone(), body.clone(), body],
            Duration::ZERO,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, BrokerError::BatchTooLarge));
    assert!(broker.storage_healthy());

    let id = broker
        .publish("events", vec![b"still-healthy".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];
    let delivered = broker
        .next_message("events", "workers", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivered.id, id);
}

#[test]
fn invalid_tuning_fails_before_allocating_a_pool_or_touching_storage() {
    let root = tempdir().unwrap();
    let data_path = root.path().join("not-opened");
    let base = BrokerConfig {
        data_path: data_path.clone(),
        ..BrokerConfig::default()
    };
    for config in [
        BrokerConfig {
            max_channels_per_topic: 0,
            ..base.clone()
        },
        BrokerConfig {
            publish_group_max_requests: 0,
            ..base.clone()
        },
        BrokerConfig {
            publish_group_max_bytes: usize::MAX,
            ..base.clone()
        },
        BrokerConfig {
            channel_group_max_requests: usize::MAX,
            ..base.clone()
        },
        BrokerConfig {
            publish_group_delay: Duration::MAX,
            ..base.clone()
        },
        BrokerConfig {
            channel_group_delay: Duration::MAX,
            ..base.clone()
        },
        BrokerConfig {
            max_fetch_messages: 65_536,
            ..base.clone()
        },
        BrokerConfig {
            fetch_wait_limit: Duration::ZERO,
            ..base.clone()
        },
        BrokerConfig {
            payload_read_workers: usize::MAX,
            ..base.clone()
        },
        BrokerConfig {
            payload_read_queue: usize::MAX,
            ..base
        },
    ] {
        assert!(Broker::open(config).is_err());
        assert!(!data_path.exists());
    }
}

#[test]
fn broker_validates_max_message_bytes_and_level_two_delivery_budget() {
    let root = tempdir().unwrap();
    assert!(Broker::open(BrokerConfig {
        data_path: root.path().join("zero"),
        max_message_bytes: 0,
        ..BrokerConfig::default()
    })
    .is_err());

    assert!(Broker::open(BrokerConfig {
        data_path: root.path().join("level1-oversized"),
        max_message_bytes: rustqueue_storage::LEGACY_MAX_RECORD_BYTES,
        delivery_inflight_bytes: rustqueue_storage::LEGACY_MAX_RECORD_BYTES * 2,
        storage_feature_level: 1,
        ..BrokerConfig::default()
    })
    .is_err());

    assert!(Broker::open(BrokerConfig {
        data_path: root.path().join("level2-budget"),
        max_message_bytes: 120 * 1024 * 1024,
        delivery_inflight_bytes: 200 * 1024 * 1024,
        storage_feature_level: 2,
        ..BrokerConfig::default()
    })
    .is_err());
}

#[tokio::test]
async fn rejected_publishes_and_channel_ops_do_not_exhaust_worker_pools() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        max_topics: 1,
        max_publish_workers: 1,
        publish_worker_idle: Duration::from_secs(60),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("live", "workers").await.unwrap();

    // Missing/invalid topics must fail before spawning channel commit workers.
    assert!(matches!(
        broker.finish("missing-a", "workers", 1).await,
        Err(BrokerError::TopicNotFound)
    ));
    assert!(matches!(
        broker
            .requeue("bad/topic", "workers", 1, Duration::ZERO)
            .await,
        Err(BrokerError::InvalidTopic)
    ));
    assert_eq!(
        broker.stats().unwrap().channel_group_commit.active_workers,
        0
    );

    // Over-limit publish attempts must fail before spawning publish workers.
    assert!(matches!(
        broker
            .publish("over-limit-1", vec![b"x".to_vec()], Duration::ZERO)
            .await,
        Err(BrokerError::TopicLimit)
    ));
    assert!(matches!(
        broker
            .publish("over-limit-2", vec![b"x".to_vec()], Duration::ZERO)
            .await,
        Err(BrokerError::TopicLimit)
    ));
    assert_eq!(
        broker.stats().unwrap().publish_group_commit.active_workers,
        0
    );

    // Legitimate topic still gets its publish & channel workers.
    let id = broker
        .publish("live", vec![b"ok".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];
    let delivered = broker
        .next_message("live", "workers", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivered.id, id);
    broker.finish("live", "workers", id).await.unwrap();

    // Deleting the topic immediately retires its workers so a replacement topic can run.
    broker.delete_topic("live").await.unwrap();
    broker.create_channel("fresh", "workers").await.unwrap();
    let fresh_id = broker
        .publish("fresh", vec![b"new".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];
    let fresh = broker
        .next_message("fresh", "workers", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.id, fresh_id);
    broker.finish("fresh", "workers", fresh.id).await.unwrap();
}

#[tokio::test]
async fn delete_if_idle_rejects_unsynced_write_ack_backlog() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        publish_ack_mode: PublishAckMode::WriteAck,
        relaxed_sync_messages: usize::MAX,
        relaxed_sync_bytes: usize::MAX,
        relaxed_sync_interval: Duration::from_secs(60),
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    let ids = broker
        .publish(
            "events",
            vec![b"one".to_vec(), b"two".to_vec()],
            Duration::ZERO,
        )
        .await
        .unwrap();
    assert_eq!(ids.len(), 2);

    let revision = broker.registry_revision();
    let error = broker
        .manage_channel(ChannelManagementCommand {
            operation_id: "idle-write-ack-0001",
            topic: "events",
            channel: "workers",
            action: ChannelManagementAction::Delete,
            expected_revision: revision,
            tombstone_until_ms: Some(now_ms() + 60_000),
            require_idle: true,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        BrokerError::ChannelNotIdle {
            depth: 2,
            in_flight: 0,
            deferred: 0,
        }
    ));

    broker.flush().await.unwrap();
    for delivery in broker
        .fetch_batch("events", "workers", 8, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap()
    {
        broker
            .finish("events", "workers", delivery.id)
            .await
            .unwrap();
    }
    let result = broker
        .manage_channel(ChannelManagementCommand {
            operation_id: "idle-write-ack-0002",
            topic: "events",
            channel: "workers",
            action: ChannelManagementAction::Delete,
            expected_revision: broker.registry_revision(),
            tombstone_until_ms: Some(now_ms() + 60_000),
            require_idle: true,
        })
        .await
        .unwrap();
    assert!(result.changed);
}

#[tokio::test]
async fn invalid_dlq_moves_do_not_leave_poison_outbox_or_bypass_source_fences() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    let id = broker
        .publish("events", vec![b"poison".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];

    assert!(matches!(
        broker
            .move_to_dead_letter(
                "events",
                "workers",
                id,
                "invalid/target",
                bytes::Bytes::from_static(b"poison"),
            )
            .await,
        Err(BrokerError::InvalidTopic)
    ));
    assert!(matches!(
        broker
            .move_to_dead_letter("events", "workers", id, "events.DLQ", bytes::Bytes::new())
            .await,
        Err(BrokerError::MessageTooLarge)
    ));
    assert_eq!(
        std::fs::read_dir(root.path().join("dlq-outbox"))
            .unwrap()
            .count(),
        0
    );

    // Tombstoned source channel must be rejected before writing any outbox intent.
    broker
        .manage_channel(ChannelManagementCommand {
            operation_id: "tombstone-source-01",
            topic: "events",
            channel: "workers",
            action: ChannelManagementAction::Tombstone,
            expected_revision: broker.registry_revision(),
            tombstone_until_ms: Some(now_ms() + 60_000),
            require_idle: false,
        })
        .await
        .unwrap();
    assert!(matches!(
        broker
            .move_to_dead_letter(
                "events",
                "workers",
                id,
                "events.DLQ",
                bytes::Bytes::from_static(b"poison"),
            )
            .await,
        Err(BrokerError::ChannelTombstoned)
    ));
    assert_eq!(
        std::fs::read_dir(root.path().join("dlq-outbox"))
            .unwrap()
            .count(),
        0
    );

    // Broker restarts cleanly without any poison outbox entry.
    drop(broker);
    let reopened = Broker::open(config).unwrap();
    assert!(reopened.storage_healthy());
}

#[tokio::test]
async fn saturated_delivery_count_survives_guard_cancellation_and_checkpoint() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();
    let id = broker
        .publish("events", vec![vec![1]], Duration::ZERO)
        .await
        .unwrap()[0];
    drop(broker);

    // Seed the final retry through the existing v7 WAL instead of issuing 65k fsyncs.
    let directory = crate::metadata::topic_directory(root.path(), "events").join("channels");
    let path = crate::channel_store::checkpoint_paths(&directory)
        .unwrap()
        .remove(0);
    let (_, mut store) = crate::channel_store::ChannelStore::open(&path, 16).unwrap();
    store
        .append(&crate::channel::ChannelCommand::Requeue {
            position: 1,
            message_id: id,
            available_at_ms: 0,
            attempts: u16::MAX - 1,
            cumulative_count: None,
        })
        .unwrap();
    drop(store);

    let broker = open_broker(root.path());
    let (deliveries, mut guard) = broker
        .fetch_batch_retained("events", "workers", 1, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap()
        .into_parts();
    assert_eq!(deliveries[0].attempts, u16::MAX);
    assert!(!guard.attempts_exhausted(id));
    guard.accept(id);
    drop(guard);
    broker
        .requeue("events", "workers", id, Duration::ZERO)
        .await
        .unwrap();
    for _ in 0..2 {
        let (_, guard) = broker
            .fetch_batch_retained("events", "workers", 1, usize::MAX, Duration::ZERO, None)
            .await
            .unwrap()
            .into_parts();
        assert!(guard.attempts_exhausted(id));
        broker.flush().await.unwrap();
        drop(guard);
    }
    drop(broker);
    let broker = open_broker(root.path());
    let (_, guard) = broker
        .fetch_batch_retained("events", "workers", 1, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap()
        .into_parts();
    assert!(guard.attempts_exhausted(id));
}

#[tokio::test]
async fn checkpoint_and_flush_while_in_flight_do_not_burn_delivery_attempts() {
    let root = tempdir().unwrap();
    let config = BrokerConfig {
        data_path: root.path().into(),
        ..BrokerConfig::default()
    };
    let broker = Broker::open(config.clone()).unwrap();
    broker.create_channel("events", "workers").await.unwrap();
    let id = broker
        .publish("events", vec![b"payload".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];

    let batch = broker
        .fetch_batch_retained("events", "workers", 1, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    // Checkpoint and flush while the delivery is still reserved/in-flight.
    broker.checkpoint().await.unwrap();
    broker.flush().await.unwrap();
    drop(batch);
    drop(broker);

    let reopened = Broker::open(config).unwrap();
    let delivered = reopened
        .next_message("events", "workers", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivered.id, id);
    assert_eq!(delivered.attempts, 1);
}

#[tokio::test]
async fn extreme_runtime_delivery_and_touch_timeouts_do_not_panic() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_channel("events", "workers").await.unwrap();
    let id = broker
        .publish("events", vec![b"timeout-safe".to_vec()], Duration::ZERO)
        .await
        .unwrap()[0];

    let batch = broker
        .fetch_batch_retained(
            "events",
            "workers",
            1,
            usize::MAX,
            Duration::ZERO,
            Some(Duration::MAX),
        )
        .await
        .unwrap();
    let (deliveries, mut guard) = batch.into_parts();
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0].id, id);
    let token = guard.accept_with_token(id).unwrap();

    broker
        .touch("events", "workers", id, Some(Duration::MAX))
        .unwrap();
    broker
        .touch_delivery("events", "workers", id, token, Some(Duration::MAX))
        .unwrap();
    broker
        .touch_deliveries("events", "workers", &[(id, token)], Some(Duration::MAX))
        .unwrap();
    broker
        .finish_delivery("events", "workers", id, token)
        .await
        .unwrap();
}

#[tokio::test]
async fn expired_management_fences_prune_and_restore_fast_path() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    broker.create_topic("orders").await.unwrap();

    let until_ms = now_ms() + 1_000;
    broker
        .manage_topic(
            "short-tombstone-0001",
            "orders",
            TopicManagementAction::Tombstone,
            broker.registry_revision(),
            Some(until_ms),
            None,
        )
        .await
        .unwrap();
    assert!(broker.inner.active_fences.load(Ordering::Acquire));

    while now_ms() <= until_ms {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    broker
        .publish("orders", vec![b"after-expiry".to_vec()], Duration::ZERO)
        .await
        .unwrap();
    assert!(!broker.inner.active_fences.load(Ordering::Acquire));
}

#[tokio::test]
async fn deleted_topic_rejects_in_flight_channel_ops_eviction_and_policy_changes() {
    let root = tempdir().unwrap();
    let broker = Broker::open(BrokerConfig {
        data_path: root.path().into(),
        max_segment_bytes: 256,
        ..BrokerConfig::default()
    })
    .unwrap();
    broker.create_channel("doomed", "workers").await.unwrap();
    broker.create_channel("survivor", "workers").await.unwrap();
    let doomed_id = broker
        .publish("doomed", vec![vec![1; 120]], Duration::ZERO)
        .await
        .unwrap()[0];
    broker
        .publish("doomed", vec![vec![2; 120]], Duration::ZERO)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    broker
        .publish("survivor", vec![vec![3; 120]], Duration::ZERO)
        .await
        .unwrap();
    broker
        .publish("survivor", vec![vec![4; 120]], Duration::ZERO)
        .await
        .unwrap();

    // Hold a delivery so doomed becomes retired rather than immediately unlinked.
    let batch = broker
        .fetch_batch_retained("doomed", "workers", 1, usize::MAX, Duration::ZERO, None)
        .await
        .unwrap();
    let (_, mut guard) = batch.into_parts();
    let token = guard.accept_with_token(doomed_id).unwrap();
    let doomed_handle = broker.topic("doomed").unwrap();

    // Tombstone check + registry bump on configure_topic_policy.
    let rev_before = broker.registry_revision();
    assert!(broker
        .configure_topic_policy(
            "survivor",
            TopicPolicy {
                delivery_mode: DeliveryMode::TtlDiscard,
                message_ttl_seconds: Some(60),
            },
        )
        .await
        .unwrap());
    assert!(broker.registry_revision() > rev_before);

    broker.delete_topic("doomed").await.unwrap();

    // Direct operations against the retired handle must reject with TopicNotFound and skip eviction.
    {
        let mut state = doomed_handle.state.lock();
        assert!(matches!(
            state.finish_buffered("workers", doomed_id, true, Some(token)),
            Err(BrokerError::TopicNotFound)
        ));
        assert!(matches!(
            state.requeue_buffered("workers", doomed_id, now_ms(), Some(token)),
            Err(BrokerError::TopicNotFound)
        ));
        assert!(matches!(
            state.touch_with_token("workers", doomed_id, Some(token), Duration::from_secs(10)),
            Err(BrokerError::TopicNotFound)
        ));
        assert!(matches!(
            state.set_policy(TopicPolicy::default()),
            Err(BrokerError::TopicNotFound)
        ));
        assert!(state
            .protective_evict_oldest(&root.path().join("audit"), &BTreeSet::new())
            .unwrap()
            .is_none());
    }
    assert_eq!(
        std::fs::read_dir(root.path().join("audit"))
            .unwrap()
            .count(),
        0
    );

    // Tombstoned topic must also reject configure_topic_policy.
    broker
        .manage_topic(
            "tombstone-survivor-1",
            "survivor",
            TopicManagementAction::Tombstone,
            broker.registry_revision(),
            Some(now_ms() + 60_000),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        broker
            .configure_topic_policy("survivor", TopicPolicy::default())
            .await,
        Err(BrokerError::TopicTombstoned)
    ));
}

#[tokio::test]
async fn idempotent_manage_topic_create_without_policy_preserves_ttl_discard() {
    let root = tempdir().unwrap();
    let broker = open_broker(root.path());
    let ttl_policy = TopicPolicy {
        delivery_mode: DeliveryMode::TtlDiscard,
        message_ttl_seconds: Some(30),
    };
    broker
        .manage_topic(
            "create-ttl-preserve-1",
            "ttl-orders",
            TopicManagementAction::Create,
            broker.registry_revision(),
            None,
            Some(ttl_policy),
        )
        .await
        .unwrap();
    assert_eq!(broker.topic_policy("ttl-orders").unwrap(), ttl_policy);

    let result = broker
        .manage_topic(
            "create-ttl-preserve-2",
            "ttl-orders",
            TopicManagementAction::Create,
            broker.registry_revision(),
            None,
            None,
        )
        .await
        .unwrap();
    assert!(!result.changed);
    assert_eq!(broker.topic_policy("ttl-orders").unwrap(), ttl_policy);
}
