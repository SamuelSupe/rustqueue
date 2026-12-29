use super::*;
use crate::batch;
use crate::metadata::store_atomic;
use crate::outbox::OutboxEntry;
use crate::topic::Topic;
use bytes::Bytes;
use rustqueue_storage::MAX_RECORD_BYTES;

const MAX_SEQUENCE: u64 = (1u64 << 48) - 1;
pub(super) const SEQUENCE_RESERVATION: u64 = 1 << 20;

impl Broker {
    pub async fn finish(&self, topic: &str, channel: &str, id: u64) -> Result<(), BrokerError> {
        self.finish_with_token(topic, Arc::from(channel), id, None)
            .await
    }

    pub async fn finish_delivery(
        &self,
        topic: &str,
        channel: &str,
        id: u64,
        token: u64,
    ) -> Result<(), BrokerError> {
        self.finish_with_token(topic, Arc::from(channel), id, Some(token))
            .await
    }

    /// Finishes a delivery while reusing a caller-owned shared Channel name.
    pub async fn finish_delivery_shared(
        &self,
        topic: &str,
        channel: Arc<str>,
        id: u64,
        token: u64,
    ) -> Result<(), BrokerError> {
        self.finish_with_token(topic, channel, id, Some(token))
            .await
    }

    async fn finish_with_token(
        &self,
        topic: &str,
        channel: Arc<str>,
        id: u64,
        token: Option<u64>,
    ) -> Result<(), BrokerError> {
        self.submit_channel_op(
            topic,
            channel,
            super::channel_commit::ChannelOperation::Finish {
                id,
                require_in_flight: true,
                token,
            },
        )
        .await
    }

    async fn finish_outbox_source(
        &self,
        topic: &str,
        channel: &str,
        id: u64,
    ) -> Result<(), BrokerError> {
        let broker = self.clone();
        let topic = topic.to_owned();
        let channel = channel.to_owned();
        let result = self
            .storage_task(move || {
                let handle = broker.topic(&topic)?;
                let _channel_commit_gate = handle.channel_commit_gate.lock();
                let result = handle.state.lock().finish(&channel, id, false);
                result
            })
            .await;
        match result {
            Ok(())
            | Err(
                BrokerError::TopicNotFound
                | BrokerError::ChannelNotFound
                | BrokerError::MessageNotFound,
            ) => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn source_message_is_unacknowledged(
        &self,
        topic: &str,
        channel: &str,
        id: u64,
    ) -> Result<Option<bool>, BrokerError> {
        match self.topic(topic) {
            Ok(topic) => topic.state.lock().message_is_unacknowledged(channel, id),
            Err(BrokerError::TopicNotFound) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub async fn requeue(
        &self,
        topic: &str,
        channel: &str,
        id: u64,
        delay: Duration,
    ) -> Result<(), BrokerError> {
        self.requeue_with_token(topic, Arc::from(channel), id, None, delay)
            .await
    }

    pub async fn requeue_delivery(
        &self,
        topic: &str,
        channel: &str,
        id: u64,
        token: u64,
        delay: Duration,
    ) -> Result<(), BrokerError> {
        self.requeue_with_token(topic, Arc::from(channel), id, Some(token), delay)
            .await
    }

    /// Requeues a delivery while reusing a caller-owned shared Channel name.
    pub async fn requeue_delivery_shared(
        &self,
        topic: &str,
        channel: Arc<str>,
        id: u64,
        token: u64,
        delay: Duration,
    ) -> Result<(), BrokerError> {
        self.requeue_with_token(topic, channel, id, Some(token), delay)
            .await
    }

    async fn requeue_with_token(
        &self,
        topic: &str,
        channel: Arc<str>,
        id: u64,
        token: Option<u64>,
        delay: Duration,
    ) -> Result<(), BrokerError> {
        let available = now_ms().saturating_add(delay.as_millis().min(i64::MAX as u128) as i64);
        self.submit_channel_op(
            topic,
            channel,
            super::channel_commit::ChannelOperation::Requeue {
                id,
                available_at_ms: available,
                token,
            },
        )
        .await
    }

    async fn submit_channel_op(
        &self,
        topic: &str,
        channel: Arc<str>,
        operation: super::channel_commit::ChannelOperation,
    ) -> Result<(), BrokerError> {
        let _timer = self.inner.metrics.channel_ack.timer();
        self.ensure_storage_healthy()?;
        self.ensure_management_access(topic, Some(channel.as_ref()))?;
        let handle = self.topic(topic)?;
        if channel.ends_with("#ephemeral") {
            let mut state = handle.state.lock();
            if state.is_channel_ephemeral(channel.as_ref())? {
                self.ensure_storage_healthy()?;
                self.ensure_management_access(topic, Some(channel.as_ref()))?;
                match operation {
                    super::channel_commit::ChannelOperation::Finish {
                        id,
                        require_in_flight,
                        token,
                    } => state.finish_buffered(channel.as_ref(), id, require_in_flight, token)?,
                    super::channel_commit::ChannelOperation::Requeue {
                        id,
                        available_at_ms,
                        token,
                    } => state.requeue_buffered(channel.as_ref(), id, available_at_ms, token)?,
                }
                drop(state);
                handle.signal();
                return Ok(());
            }
        }
        drop(handle);
        self.inner
            .channel_groups
            .submit(self, topic, channel, operation)
            .await
    }

    fn with_channel_touch(
        &self,
        topic: &str,
        channel: &str,
        timeout: Option<Duration>,
        apply: impl FnOnce(&mut Topic, Duration) -> Result<(), BrokerError>,
    ) -> Result<(), BrokerError> {
        self.ensure_storage_healthy()?;
        self.ensure_management_access(topic, Some(channel))?;
        let handle = self.topic(topic)?;
        let mut topic_state = handle.state.lock();
        self.ensure_management_access(topic, Some(channel))?;
        apply(
            &mut topic_state,
            timeout.unwrap_or(self.inner.config.message_timeout),
        )
    }

    pub fn touch(
        &self,
        topic: &str,
        channel: &str,
        id: u64,
        timeout: Option<Duration>,
    ) -> Result<(), BrokerError> {
        self.with_channel_touch(topic, channel, timeout, |state, timeout| {
            state.touch(channel, id, timeout)
        })
    }

    pub fn touch_delivery(
        &self,
        topic: &str,
        channel: &str,
        id: u64,
        token: u64,
        timeout: Option<Duration>,
    ) -> Result<(), BrokerError> {
        self.with_channel_touch(topic, channel, timeout, |state, timeout| {
            state.touch_with_token(channel, id, Some(token), timeout)
        })
    }

    pub fn touch_deliveries(
        &self,
        topic: &str,
        channel: &str,
        deliveries: &[(u64, u64)],
        timeout: Option<Duration>,
    ) -> Result<(), BrokerError> {
        self.with_channel_touch(topic, channel, timeout, |state, timeout| {
            state.touch_deliveries_with_tokens(channel, deliveries, timeout)
        })
    }

    pub fn release(&self, topic: &str, channel: &str, ids: &[u64]) {
        if let Ok(handle) = self.topic(topic) {
            handle.state.lock().release(channel, ids);
            handle.signal();
        }
    }

    pub fn release_deliveries(&self, topic: &str, channel: &str, deliveries: &[(u64, u64)]) {
        if let Ok(handle) = self.topic(topic) {
            handle.state.lock().release_with_tokens(channel, deliveries);
            handle.signal();
        }
    }

    pub async fn move_to_dead_letter(
        &self,
        source_topic: &str,
        source_channel: &str,
        message_id: u64,
        target_topic: &str,
        body: Bytes,
    ) -> Result<bool, BrokerError> {
        Ok(self
            .route_dead_letter(
                source_topic,
                source_channel,
                message_id,
                target_topic,
                None,
                body,
            )
            .await?
            .is_some())
    }

    /// Moves one delivery durably and returns its actual destination. Supplying
    /// an isolated name enables ownership checks for legacy, potentially shared names.
    pub async fn route_dead_letter(
        &self,
        source_topic: &str,
        source_channel: &str,
        message_id: u64,
        target_topic: &str,
        isolated: Option<&str>,
        body: Bytes,
    ) -> Result<Option<String>, BrokerError> {
        self.ensure_storage_healthy()?;
        let broker = self.clone();
        let entry = OutboxEntry {
            source_topic: source_topic.into(),
            source_channel: source_channel.into(),
            message_id,
            target_topic: target_topic.into(),
            body,
        };
        let isolated = isolated.map(str::to_owned);
        let task = tokio::spawn(async move {
            let _guard = broker.inner.outbox_moves.lock().await;
            broker
                .move_to_dead_letter_transaction(entry, isolated)
                .await
        });
        match task.await {
            Ok(result) => result,
            Err(_) => self.observe_storage_result(Err(BrokerError::StorageUnavailable)),
        }
    }

    /// Pre-upgrade Topics have no persisted role. Keep the old suffix rule for
    /// them until a transfer records their origin.
    pub fn is_dead_letter_topic(&self, topic: &str, suffix: &str) -> Result<bool, BrokerError> {
        use crate::metadata::DeadLetterRole;
        Ok(match self.topic(topic)?.state.lock().dead_letter_role() {
            Some(DeadLetterRole::Target { .. }) => true,
            Some(DeadLetterRole::Regular) => false,
            None => topic.ends_with(suffix),
        })
    }

    fn prefer_legacy_target(&self, entry: &OutboxEntry) -> Result<bool, BrokerError> {
        use crate::metadata::DeadLetterRole;
        let simple = [&entry.source_topic, &entry.source_channel]
            .iter()
            .all(|name| !name.contains('.') && !name.ends_with("#ephemeral"))
            && entry
                .target_topic
                .starts_with(&format!("{}.{}", entry.source_topic, entry.source_channel));
        let handle = match self.topic(&entry.target_topic) {
            Ok(handle) => handle,
            Err(BrokerError::TopicNotFound) => return Ok(simple),
            Err(error) => return Err(error),
        };
        let state = handle.state.lock();
        Ok(match state.dead_letter_role() {
            None => true,
            Some(DeadLetterRole::Target { topic, channel }) => {
                topic == &entry.source_topic && channel == &entry.source_channel
            }
            Some(DeadLetterRole::Regular) => simple && state.last_position() == 0,
        })
    }

    // Claim the selected name before writing the outbox. Recovery can then use
    // its recorded destination even if the server's naming policy changes.
    fn claim_dead_letter_target(&self, entry: &OutboxEntry) -> Result<(), BrokerError> {
        use crate::metadata::DeadLetterRole;
        let handle = self.get_or_create_topic(&entry.target_topic)?;
        let _gate = handle.commit_gate.lock();
        let mut state = handle.state.lock();
        self.ensure_management_access(&entry.target_topic, None)?;
        match state.dead_letter_role() {
            Some(DeadLetterRole::Target { topic, channel })
                if topic != &entry.source_topic || channel != &entry.source_channel =>
            {
                return Err(BrokerError::InvalidTopic)
            }
            Some(DeadLetterRole::Regular) if state.last_position() != 0 => {
                return Err(BrokerError::InvalidTopic)
            }
            _ => {}
        }
        state.mark_dead_letter(&entry.source_topic, &entry.source_channel)
    }

    async fn move_to_dead_letter_transaction(
        &self,
        mut entry: OutboxEntry,
        isolated: Option<String>,
    ) -> Result<Option<String>, BrokerError> {
        let source_topic = &entry.source_topic;
        let source_channel = &entry.source_channel;
        let message_id = entry.message_id;
        self.ensure_management_access(source_topic, Some(source_channel))?;
        if self.topic_policy(source_topic)?.delivery_mode == crate::model::DeliveryMode::TtlDiscard
        {
            return Ok(None);
        }
        if !self
            .source_message_is_unacknowledged(source_topic, source_channel, message_id)?
            .unwrap_or(false)
        {
            return Ok(None);
        }
        let claim_target = isolated.is_some();
        if let Some(isolated) = isolated {
            if !self.prefer_legacy_target(&entry)? {
                entry.target_topic = isolated;
            }
        }
        let target_topic = &entry.target_topic;
        let body = &entry.body;
        self.validate_publish_request_with_limit(
            target_topic,
            std::slice::from_ref(body),
            self.durable_message_read_limit(),
        )?;
        self.inner
            .delivery_budget
            .check_retained_payload(target_topic, body.len())?;
        let _outbox_lease = ActiveOutboxLease::acquire(
            Arc::clone(&self.inner),
            source_topic.to_owned(),
            message_id,
        );
        let directory = self.inner.config.data_path.join("dlq-outbox");
        let entry_for_write = entry.clone();
        let broker = self.clone();
        let path = self
            .storage_task(move || {
                if claim_target {
                    broker.claim_dead_letter_target(&entry_for_write)?;
                }
                crate::outbox::store(&directory, &entry_for_write)
            })
            .await?;
        let broker = self.clone();
        let target_topic = entry.target_topic.clone();
        let source_topic = source_topic.clone();
        let source_channel = source_channel.clone();
        let publish_result = self
            .storage_task(move || broker.publish_outbox_entry(&entry))
            .await;
        if let Err(error) = publish_result {
            if matches!(
                error,
                BrokerError::InvalidTopic
                    | BrokerError::MessageTooLarge
                    | BrokerError::BatchTooLarge
            ) {
                let remove_path = path.clone();
                let _ = self
                    .storage_task(move || crate::outbox::remove(&remove_path))
                    .await;
            }
            return Err(error);
        }
        self.finish_outbox_source(&source_topic, &source_channel, message_id)
            .await?;
        self.storage_task(move || crate::outbox::remove(&path))
            .await?;
        drop(_outbox_lease);
        Ok(Some(target_topic))
    }

    fn publish_outbox_entry(&self, entry: &OutboxEntry) -> Result<Vec<u64>, BrokerError> {
        self.publish_durable_body_sync(
            &entry.target_topic,
            std::slice::from_ref(&entry.body),
            Some((&entry.source_topic, &entry.source_channel)),
        )
    }

    fn publish_durable_body_sync(
        &self,
        topic: &str,
        bodies: &[Bytes],
        source: Option<(&str, &str)>,
    ) -> Result<Vec<u64>, BrokerError> {
        self.validate_publish_request_with_limit(topic, bodies, self.durable_message_read_limit())?;
        let mut metadata = self.reserve_message_metadata(bodies.len())?;
        let handle = self.get_or_create_topic(topic)?;
        let _commit_gate = handle.commit_gate.lock();
        self.ensure_storage_healthy()?;
        let mut state = handle.state.lock();
        self.ensure_management_access(topic, None)?;
        if let Some((topic, channel)) = source {
            state.mark_dead_letter(topic, channel)?;
        }
        let ids =
            self.append_publish_to_topic(&mut state, bodies, Duration::ZERO, true, &mut metadata)?;
        self.refresh_expiration_schedule_locked(topic, &state)?;
        if self.inner.message_index_cache.over_budget() {
            state.spill_message_metadata()?;
        }
        drop(state);
        handle.signal();
        Ok(ids)
    }

    pub(super) fn validate_publish_request(
        &self,
        topic: &str,
        bodies: &[Bytes],
    ) -> Result<usize, BrokerError> {
        self.validate_publish_request_with_limit(topic, bodies, self.inner.config.max_message_bytes)
    }

    fn validate_publish_request_with_limit(
        &self,
        topic: &str,
        bodies: &[Bytes],
        max_message_bytes: usize,
    ) -> Result<usize, BrokerError> {
        validate_name(topic).map_err(|_| BrokerError::InvalidTopic)?;
        self.ensure_management_access(topic, None)?;
        if bodies.is_empty() || bodies.len() > batch::MAX_MESSAGES {
            return Err(BrokerError::BatchTooLarge);
        }
        if bodies
            .iter()
            .any(|body| body.is_empty() || body.len() > max_message_bytes)
        {
            return Err(BrokerError::MessageTooLarge);
        }
        let encoded_bytes = bodies.iter().try_fold(4usize, |total, body| {
            total.checked_add(20)?.checked_add(body.len())
        });
        let record_limit = self.active_record_limit();
        if encoded_bytes.is_none_or(|bytes| bytes > record_limit) {
            return Err(BrokerError::BatchTooLarge);
        }
        Ok(encoded_bytes.expect("validated encoded length"))
    }

    fn active_record_limit(&self) -> usize {
        if self.inner.compatibility.active_writer_feature_level >= 2 {
            MAX_RECORD_BYTES
        } else {
            rustqueue_storage::LEGACY_MAX_RECORD_BYTES
        }
    }

    fn durable_message_read_limit(&self) -> usize {
        if self.inner.compatibility.minimum_reader_feature_level >= 2 {
            self.inner
                .config
                .max_message_bytes
                .max(FEATURE_LEVEL_2_MAX_MESSAGE_BYTES)
        } else {
            rustqueue_storage::LEGACY_MAX_RECORD_BYTES.saturating_sub(24)
        }
    }

    pub(super) fn append_publish_to_topic(
        &self,
        state: &mut Topic,
        bodies: &[Bytes],
        delay: Duration,
        durable: bool,
        metadata: &mut crate::topic::index::MetadataReservation,
    ) -> Result<Vec<u64>, BrokerError> {
        let first_id = self.reserve_ids(bodies.len())?;
        self.append_reserved_publish_to_topic(state, first_id, bodies, delay, durable, metadata)
    }

    pub(super) fn append_reserved_publish_to_topic(
        &self,
        state: &mut Topic,
        first_id: u64,
        bodies: &[Bytes],
        delay: Duration,
        durable: bool,
        metadata: &mut crate::topic::index::MetadataReservation,
    ) -> Result<Vec<u64>, BrokerError> {
        let first_position = state.next_position();
        let batch = batch::encode(first_position, first_id, bodies)?;
        let timestamp = now_ns();
        let available = now_ms().saturating_add(delay.as_millis().min(i64::MAX as u128) as i64);
        state.append_batch(first_id, timestamp, available, batch, durable, metadata)
    }

    pub(super) fn reserve_ids(&self, count: usize) -> Result<u64, BrokerError> {
        let mut sequence = self.inner.sequence.lock();
        let first = sequence.next;
        let required_exclusive = first
            .checked_add(count as u64)
            .filter(|value| *value <= MAX_SEQUENCE.saturating_add(1))
            .ok_or(BrokerError::SequenceExhausted)?;
        if required_exclusive > sequence.reserved_exclusive {
            let reserved_exclusive = first
                .saturating_add(SEQUENCE_RESERVATION.max(count as u64))
                .min(MAX_SEQUENCE.saturating_add(1));
            let mut meta = self.inner.meta.lock();
            let mut durable = meta.clone();
            durable.next_sequence = reserved_exclusive;
            store_atomic(&self.inner.meta_path, &durable)?;
            *meta = durable;
            sequence.reserved_exclusive = reserved_exclusive;
        }
        sequence.next = required_exclusive;
        Ok((self.inner.config.node_id << 48) | first)
    }

    pub(super) fn recover_outbox(&self) -> Result<(), BrokerError> {
        for path in crate::outbox::paths(&self.inner.config.data_path.join("dlq-outbox"))? {
            let entry = crate::outbox::load(&path)?;
            match self.topic_policy(&entry.source_topic) {
                Ok(policy) if policy.delivery_mode == crate::model::DeliveryMode::TtlDiscard => {
                    crate::outbox::remove(&path)?;
                    continue;
                }
                Ok(_) | Err(BrokerError::TopicNotFound) => {}
                Err(error) => return Err(error),
            }
            if self.source_message_is_unacknowledged(
                &entry.source_topic,
                &entry.source_channel,
                entry.message_id,
            )? == Some(false)
            {
                crate::outbox::remove(&path)?;
                continue;
            }
            self.inner
                .delivery_budget
                .check_retained_payload(&entry.target_topic, entry.body.len())?;
            if let Err(error) = self.publish_outbox_entry(&entry) {
                if matches!(
                    error,
                    BrokerError::ManagementUnavailable
                        | BrokerError::TopicRetiring
                        | BrokerError::TopicTombstoned
                        | BrokerError::TopicLimit
                ) {
                    // Keep both the durable intent and its source payload. A
                    // consumer retry can complete the move after the
                    // management fence or capacity constraint is cleared.
                    continue;
                }
                return Err(error);
            }
            let finish = self.topic(&entry.source_topic).and_then(|topic| {
                let _channel_commit_gate = topic.channel_commit_gate.lock();
                topic
                    .state
                    .lock()
                    .finish(&entry.source_channel, entry.message_id, false)
            });
            match finish {
                Ok(())
                | Err(
                    BrokerError::TopicNotFound
                    | BrokerError::ChannelNotFound
                    | BrokerError::MessageNotFound,
                ) => {}
                Err(error) => return Err(error),
            }
            crate::outbox::remove(&path)?;
        }
        Ok(())
    }
}

struct ActiveOutboxLease {
    inner: Arc<BrokerInner>,
    topic: String,
    message_id: u64,
}

impl ActiveOutboxLease {
    fn acquire(inner: Arc<BrokerInner>, topic: String, message_id: u64) -> Self {
        {
            let mut active = inner.active_outbox.lock();
            *active
                .entry(topic.clone())
                .or_default()
                .entry(message_id)
                .or_default() += 1;
        }
        Self {
            inner,
            topic,
            message_id,
        }
    }
}

impl Drop for ActiveOutboxLease {
    fn drop(&mut self) {
        let mut active = self.inner.active_outbox.lock();
        if let Some(ids) = active.get_mut(&self.topic) {
            if let Some(count) = ids.get_mut(&self.message_id) {
                *count -= 1;
                if *count == 0 {
                    ids.remove(&self.message_id);
                }
            }
            if ids.is_empty() {
                active.remove(&self.topic);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn old_v7_dead_letter_name_is_adopted_once_and_keeps_its_owner() {
        let root = tempdir().unwrap();
        let config = BrokerConfig {
            data_path: root.path().into(),
            ..Default::default()
        };
        let candidate = "order.eu.worker.DLQ";
        let broker = Broker::open(config.clone()).unwrap();
        broker.create_channel(candidate, "monitor").await.unwrap();
        drop(broker);
        // Simulate a pre-upgrade manifest that has no source attribution.
        let path = crate::metadata::topic_directory(root.path(), candidate).join("manifest");
        let mut manifest = crate::metadata::load_topic_manifest(&path)
            .unwrap()
            .unwrap();
        manifest.dead_letter_role = None;
        store_atomic(&path, &manifest).unwrap();
        for (topic, channel, expected) in [
            ("order.eu", "worker", candidate),
            ("order", "eu.worker", "isolated.DLQ"),
            ("order.eu", "worker", candidate),
        ] {
            let broker = Broker::open(config.clone()).unwrap();
            assert!(broker.is_dead_letter_topic(candidate, ".DLQ").unwrap());
            broker.create_channel(topic, channel).await.unwrap();
            broker
                .publish(topic, vec![b"body".to_vec()], Duration::ZERO)
                .await
                .unwrap();
            let item = broker
                .next_message(topic, channel, None)
                .await
                .unwrap()
                .unwrap();
            let actual = broker
                .route_dead_letter(
                    topic,
                    channel,
                    item.id,
                    candidate,
                    Some("isolated.DLQ"),
                    Bytes::from_owner(item.body),
                )
                .await
                .unwrap();
            assert_eq!(actual.as_deref(), Some(expected));
        }
    }

    #[tokio::test]
    async fn durable_internal_publish_rechecks_fences_after_acquiring_topic() {
        let root = tempdir().unwrap();
        let broker = Broker::open(BrokerConfig {
            data_path: root.path().into(),
            ..BrokerConfig::default()
        })
        .unwrap();
        broker.create_topic("dead-letter").await.unwrap();

        let topic = broker.topic("dead-letter").unwrap();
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
        let publisher = {
            let broker = broker.clone();
            std::thread::spawn(move || {
                broker.publish_durable_body_sync(
                    "dead-letter",
                    &[Bytes::from_static(b"poison")],
                    None,
                )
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
            fences.set_topic("dead-letter", now_ms() + 60_000);
            fences.store(&broker.inner.fences_path).unwrap();
        }
        release_tx.send(()).unwrap();
        lock_holder.join().unwrap();

        assert!(matches!(
            publisher.join().unwrap(),
            Err(BrokerError::TopicTombstoned)
        ));
        assert_eq!(broker.stats().unwrap().topics[0].message_count, 0);
    }

    #[tokio::test]
    async fn internal_publish_remains_durable_in_nsq_relaxed_mode() {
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

        broker
            .publish(
                "events",
                vec![Bytes::from_static(b"relaxed")],
                Duration::ZERO,
            )
            .await
            .unwrap();
        assert_eq!(broker.stats().unwrap().topics[0].unsynced_messages, 1);
        broker
            .publish_durable_body_sync("events", &[Bytes::from_static(b"durable")], None)
            .unwrap();
        let stats = broker.stats().unwrap();
        assert_eq!(stats.topics[0].last_durable_position, 2);
        assert_eq!(stats.topics[0].unsynced_messages, 0);
    }

    #[test]
    fn level_two_durable_read_limit_tracks_configured_max_message_bytes() {
        if rustqueue_storage::MAX_WRITER_FEATURE_LEVEL < 2 {
            return;
        }
        let root = tempdir().unwrap();
        let configured = 120 * 1024 * 1024;
        let broker = Broker::open(BrokerConfig {
            data_path: root.path().into(),
            max_message_bytes: configured,
            delivery_inflight_bytes: configured * 2,
            storage_feature_level: 2,
            ..BrokerConfig::default()
        })
        .unwrap();
        assert_eq!(broker.durable_message_read_limit(), configured);
        drop(broker);

        // Lowering max_message_bytes below 100 MiB still preserves the level-2 100 MiB floor.
        let lowered = Broker::open(BrokerConfig {
            data_path: root.path().into(),
            max_message_bytes: 20 * 1024 * 1024,
            delivery_inflight_bytes: 200 * 1024 * 1024,
            storage_feature_level: 2,
            ..BrokerConfig::default()
        })
        .unwrap();
        assert_eq!(
            lowered.durable_message_read_limit(),
            FEATURE_LEVEL_2_MAX_MESSAGE_BYTES
        );
    }
}
