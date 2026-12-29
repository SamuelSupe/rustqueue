use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeadLetterReason {
    Attempts,
    Retention,
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn dead_letter_if_needed(
    config: &Config,
    broker: &Broker,
    metrics: &Metrics,
    topic: &str,
    channel: &str,
    delivery: &RemoteDelivery,
) -> Result<bool, BrokerError> {
    let Some(reason) = reason(config, delivery) else {
        return Ok(false);
    };
    let suffix = &config.queue.dead_letter_suffix;
    let legacy = config.queue.dead_letter_naming == "legacy";
    if (legacy && topic.ends_with(suffix)) || broker.is_dead_letter_topic(topic, suffix)? {
        return Ok(false);
    }
    let candidate =
        dead_letter_topic(topic, channel, suffix).map_err(BrokerError::InvalidRecord)?;
    let isolated = (!legacy).then(|| isolated_dead_letter_topic(topic, channel, suffix));
    let Some(target) = broker
        .route_dead_letter(
            topic,
            channel,
            delivery.id,
            &candidate,
            isolated.as_deref(),
            delivery.body.clone(),
        )
        .await?
    else {
        return Ok(true);
    };
    metrics.dead_letter_messages.fetch_add(1, Ordering::Relaxed);
    if reason == DeadLetterReason::Retention {
        metrics
            .retention_expired_messages
            .fetch_add(1, Ordering::Relaxed);
    }
    tracing::info!(
        source_topic = topic,
        source_channel = channel,
        target_topic = target,
        message_id = delivery.id,
        ?reason,
        "message moved to dead-letter topic"
    );
    Ok(true)
}

fn reason(config: &Config, delivery: &RemoteDelivery) -> Option<DeadLetterReason> {
    if delivery.ttl_discard {
        return None;
    }
    // Reservation already counted the delivery that we are about to write.
    if delivery.attempts_exhausted || delivery.attempts > config.queue.max_delivery_attempts {
        return Some(DeadLetterReason::Attempts);
    }
    let retention = config.queue.message_retention_seconds;
    if retention == 0 {
        return None;
    }
    let age_ns = now_ns().saturating_sub(delivery.timestamp_ns).max(0) as u64;
    (age_ns >= retention.saturating_mul(1_000_000_000)).then_some(DeadLetterReason::Retention)
}

fn isolated_dead_letter_topic(topic: &str, channel: &str, suffix: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::new()
        .chain_update(topic)
        .chain_update([0])
        .chain_update(channel)
        .finalize();
    // A single component cannot equal a short legacy "topic.channel" stem.
    let hex = format!("{digest:x}");
    format!("rqdlq-{}{suffix}", &hex[..32])
}

fn dead_letter_topic(topic: &str, channel: &str, suffix: &str) -> Result<String, String> {
    if suffix.is_empty()
        || suffix.len() > 16
        || !suffix
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err("dead-letter suffix is invalid".into());
    }
    let base_topic = topic.strip_suffix("#ephemeral").unwrap_or(topic);
    let base_channel = channel.strip_suffix("#ephemeral").unwrap_or(channel);
    let candidate = format!("{base_topic}.{base_channel}{suffix}");
    if rustqueue_protocol::validate_name(&candidate).is_ok() {
        return Ok(candidate);
    }
    let hash = crc32c::crc32c(format!("{topic}\0{channel}").as_bytes());
    let tail = format!(".{hash:08x}{suffix}");
    let keep = 64usize.saturating_sub(tail.len()).min(base_topic.len());
    let candidate = format!("{}{}", &base_topic[..keep], tail);
    rustqueue_protocol::validate_name(&candidate)
        .map_err(|_| "cannot derive a valid dead-letter topic name".to_owned())?;
    Ok(candidate)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use tempfile::tempdir;

    fn delivery(attempts: u16, timestamp_ns: i64) -> RemoteDelivery {
        RemoteDelivery {
            id: 1,
            timestamp_ns,
            attempts,
            attempts_exhausted: false,
            body: Bytes::from_static(b"body"),
            ttl_discard: false,
        }
    }

    #[test]
    fn policy_counts_only_previous_delivery_attempts_and_skips_ttl_discard() {
        let mut config = Config::default();
        config.queue.max_delivery_attempts = 3;
        assert_eq!(reason(&config, &delivery(3, now_ns())), None);
        assert_eq!(
            reason(&config, &delivery(4, now_ns())),
            Some(DeadLetterReason::Attempts)
        );
        config.queue.message_retention_seconds = 1;
        assert_eq!(
            reason(
                &config,
                &delivery(1, now_ns().saturating_sub(2_000_000_000))
            ),
            Some(DeadLetterReason::Retention)
        );
        let mut last = delivery(u16::MAX, now_ns());
        config.queue.max_delivery_attempts = u16::MAX;
        assert_eq!(reason(&config, &last), None);
        last.attempts_exhausted = true;
        assert_eq!(reason(&config, &last), Some(DeadLetterReason::Attempts));
        last.ttl_discard = true;
        assert_eq!(reason(&config, &last), None);
    }

    #[test]
    fn long_names_get_a_stable_nsq_safe_dlq_name() {
        let topic = "a".repeat(64);
        let channel = "b".repeat(64);
        let name = dead_letter_topic(&topic, &channel, ".DLQ").unwrap();
        assert!(name.len() <= 64);
        assert!(rustqueue_protocol::validate_name(&name).is_ok());
        assert_eq!(name, dead_letter_topic(&topic, &channel, ".DLQ").unwrap());
    }

    async fn fail_once(
        broker: &Broker,
        config: &Config,
        topic: &str,
        channel: &str,
    ) -> Result<bool, BrokerError> {
        broker.create_channel(topic, channel).await?;
        broker
            .publish(topic, vec![topic.as_bytes().to_vec()], Duration::ZERO)
            .await?;
        let message = broker.next_message(topic, channel, None).await?.unwrap();
        let metrics = Metrics::default();
        let mut pending = RemoteDelivery {
            id: message.id,
            timestamp_ns: message.timestamp_ns,
            attempts: message.attempts,
            attempts_exhausted: false,
            body: Bytes::from_owner(message.body),
            ttl_discard: false,
        };
        assert!(!dead_letter_if_needed(config, broker, &metrics, topic, channel, &pending).await?);
        broker
            .requeue(topic, channel, pending.id, Duration::ZERO)
            .await?;
        let next = broker.next_message(topic, channel, None).await?.unwrap();
        assert_eq!(next.id, pending.id);
        pending.attempts = next.attempts;
        dead_letter_if_needed(config, broker, &metrics, topic, channel, &pending).await
    }

    #[tokio::test]
    async fn ambiguous_routes_and_business_suffix_stay_distinct_after_restart() {
        let root = tempdir().unwrap();
        let settings = rustqueue_queue::BrokerConfig {
            data_path: root.path().into(),
            ..Default::default()
        };
        let mut config = Config::default();
        config.queue.max_delivery_attempts = 1;
        let routes = [
            ("order.eu", "worker"),
            ("order", "eu.worker"),
            ("normal.DLQ", "worker"),
        ];
        let broker = Broker::open(settings.clone()).unwrap();
        for (topic, channel) in routes {
            assert!(fail_once(&broker, &config, topic, channel).await.unwrap());
        }
        drop(broker);
        let broker = Broker::open(settings).unwrap();
        assert!(!broker.is_dead_letter_topic("normal.DLQ", ".DLQ").unwrap());
        for (topic, channel) in routes {
            let target = isolated_dead_letter_topic(topic, channel, ".DLQ");
            assert!(broker.is_dead_letter_topic(&target, ".changed").unwrap());
            broker.create_channel(&target, "inspect").await.unwrap();
            let message = broker
                .next_message(&target, "inspect", None)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(&*message.body, topic.as_bytes());
            assert!(!dead_letter_if_needed(
                &config,
                &broker,
                &Metrics::default(),
                &target,
                "inspect",
                &delivery(2, now_ns())
            )
            .await
            .unwrap());
        }
    }

    #[tokio::test]
    async fn legacy_mode_preserves_dot_join_and_suffix_exemption() {
        let root = tempdir().unwrap();
        let broker = Broker::open(rustqueue_queue::BrokerConfig {
            data_path: root.path().into(),
            ..Default::default()
        })
        .unwrap();
        let mut config = Config::default();
        config.queue.max_delivery_attempts = 1;
        config.queue.dead_letter_naming = "legacy".into();
        assert!(fail_once(&broker, &config, "order.eu", "worker")
            .await
            .unwrap());
        assert!(broker
            .is_dead_letter_topic("order.eu.worker.DLQ", ".DLQ")
            .unwrap());
        assert!(!fail_once(&broker, &config, "manual.DLQ", "worker")
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn occupied_isolated_name_does_not_consume_the_source_or_mix_payloads() {
        let root = tempdir().unwrap();
        let broker = Broker::open(rustqueue_queue::BrokerConfig {
            data_path: root.path().into(),
            ..Default::default()
        })
        .unwrap();
        let mut config = Config::default();
        config.queue.max_delivery_attempts = 1;
        let target = isolated_dead_letter_topic("order.eu", "worker", ".DLQ");
        broker
            .publish(&target, vec![b"business".to_vec()], Duration::ZERO)
            .await
            .unwrap();
        assert!(matches!(
            fail_once(&broker, &config, "order.eu", "worker").await,
            Err(BrokerError::InvalidTopic)
        ));
        assert!(!broker.is_dead_letter_topic(&target, ".DLQ").unwrap());
        let stats = broker.stats().unwrap();
        assert_eq!(
            stats
                .topics
                .iter()
                .find(|t| t.name == target)
                .unwrap()
                .message_count,
            1
        );
        let source = stats.topics.iter().find(|t| t.name == "order.eu").unwrap();
        assert_eq!(source.channels[0].in_flight_count, 1);
    }

    #[tokio::test]
    async fn publishes_dlq_before_finishing_the_source_message() {
        let root = tempdir().unwrap();
        let broker = Broker::open(rustqueue_queue::BrokerConfig {
            data_path: root.path().to_path_buf(),
            ..rustqueue_queue::BrokerConfig::default()
        })
        .unwrap();
        broker.create_channel("events", "workers").await.unwrap();
        broker
            .publish("events", vec![b"poison".to_vec()], Duration::ZERO)
            .await
            .unwrap();
        let first = broker
            .next_message("events", "workers", None)
            .await
            .unwrap()
            .unwrap();
        broker
            .requeue("events", "workers", first.id, Duration::ZERO)
            .await
            .unwrap();
        let second = broker
            .next_message("events", "workers", None)
            .await
            .unwrap()
            .unwrap();
        let mut config = Config::default();
        config.queue.max_delivery_attempts = 1;
        let metrics = Metrics::default();
        assert!(dead_letter_if_needed(
            &config,
            &broker,
            &metrics,
            "events",
            "workers",
            &RemoteDelivery {
                id: second.id,
                timestamp_ns: second.timestamp_ns,
                attempts: second.attempts,
                attempts_exhausted: false,
                body: bytes::Bytes::from_owner(second.body),
                ttl_discard: false,
            },
        )
        .await
        .unwrap());

        let stats = broker.stats().unwrap();
        let source = stats
            .topics
            .iter()
            .find(|topic| topic.name == "events")
            .unwrap();
        assert_eq!(source.channels[0].depth, 0);
        let dlq = stats
            .topics
            .iter()
            .find(|topic| topic.name == "events.workers.DLQ")
            .unwrap();
        assert_eq!(dlq.message_count, 1);
        assert_eq!(metrics.dead_letter_messages.load(Ordering::Relaxed), 1);
    }

    proptest::proptest! {
        /// Server Bug #5: For any valid NSQ topic/channel (including #ephemeral and 64-byte names)
        /// and any valid DLQ suffix, dead_letter_topic always yields a valid <=64-byte NSQ name
        /// with no embedded #ephemeral marker.
        #[test]
        fn prop_dead_letter_topic_always_valid_nsq_name(
            topic_base in "[a-zA-Z0-9_][a-zA-Z0-9._-]{0,53}",
            topic_ephemeral in proptest::prelude::any::<bool>(),
            chan_base in "[a-zA-Z0-9_][a-zA-Z0-9._-]{0,53}",
            chan_ephemeral in proptest::prelude::any::<bool>(),
            suffix in "[._-][a-zA-Z0-9._-]{0,15}",
        ) {
            let topic = if topic_ephemeral {
                format!("{topic_base}#ephemeral")
            } else {
                topic_base
            };
            let channel = if chan_ephemeral {
                format!("{chan_base}#ephemeral")
            } else {
                chan_base
            };
            if rustqueue_protocol::validate_name(&topic).is_ok()
                && rustqueue_protocol::validate_name(&channel).is_ok()
            {
                let dlq = dead_letter_topic(&topic, &channel, &suffix).unwrap();
                proptest::prop_assert!(rustqueue_protocol::validate_name(&dlq).is_ok());
                proptest::prop_assert!(dlq.len() <= 64);
                proptest::prop_assert!(!dlq.contains("#ephemeral"));
                proptest::prop_assert!(dlq.ends_with(&suffix));
                proptest::prop_assert_eq!(
                    dead_letter_topic(&topic, &channel, &suffix).unwrap(),
                    dlq
                );
            }
        }
    }
}
