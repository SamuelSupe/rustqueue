#[path = "topic/delivery.rs"]
pub(crate) mod delivery;
#[path = "topic/index.rs"]
pub(crate) mod index;
#[path = "topic/index_cache.rs"]
pub(crate) mod index_cache;
#[path = "topic/maintenance.rs"]
mod maintenance;
#[path = "topic/recovery.rs"]
mod recovery;

use crate::batch::{self, EncodedBatch};
use crate::channel::{ChannelCommand, ChannelRuntime, ChannelState};
use crate::channel_store::{checkpoint_paths, ChannelStore};
use crate::metadata::{load_topic_manifest, store_atomic, DeadLetterRole, TopicManifest};
use crate::model::{DeliveryMode, TopicPolicy};
use crate::BrokerError;
use index::{MessageIndex, MessageIndexCache, MetadataReservation};
use parking_lot::Mutex;
use rustqueue_protocol::validate_name;
use rustqueue_storage::{RecordHeader, RecordKind, SegmentLog};
use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug)]
pub(crate) struct PendingSync {
    pub messages: u64,
    pub bytes: u64,
    pub since: Instant,
}

pub(crate) struct TopicHandle {
    pub commit_gate: Mutex<()>,
    // Durable Channel mutations must hold this while the Topic state lock is
    // released for WAL fsync, so checkpoints cannot include an uncommitted ACK.
    pub channel_commit_gate: Mutex<()>,
    pub state: Mutex<Topic>,
    pub wake: tokio::sync::watch::Sender<u64>,
    policy_changes: tokio::sync::watch::Sender<TopicPolicy>,
    reliable_policy_epoch: AtomicU64,
}

pub(crate) struct Topic {
    pub name: String,
    directory: PathBuf,
    manifest_path: PathBuf,
    manifest: TopicManifest,
    log: SegmentLog,
    messages: MessageIndex,
    position_gaps: Arc<[(u64, u64)]>,
    deliverable_position: u64,
    durable_position: u64,
    unsynced_messages: u64,
    unsynced_bytes: u64,
    unsynced_since: Option<Instant>,
    channels: HashMap<String, ChannelRuntime>,
    max_ack_gap: usize,
    max_channels: usize,
    durable_channel_counters: bool,
    published_count: u64,
}

impl TopicHandle {
    pub fn open(
        directory: &Path,
        config: &crate::BrokerConfig,
        storage_feature_level: u32,
        index_cache: Arc<MessageIndexCache>,
        delivery_budget: &crate::delivery_budget::DeliveryBudget,
    ) -> Result<Arc<Self>, BrokerError> {
        let (mut topic, max_retained_body) =
            Topic::open(directory, config, storage_feature_level, index_cache)?;
        delivery_budget.check_retained_payload(&topic.name, max_retained_body as usize)?;
        topic.recover_channels()?;
        topic.reconcile_expired_boundary()?;
        topic.reconcile_unrouted_boundary()?;
        let policy = topic.policy();
        let (wake, _) = tokio::sync::watch::channel(0);
        let (policy_changes, _) = tokio::sync::watch::channel(policy);
        Ok(Arc::new(Self {
            commit_gate: Mutex::new(()),
            channel_commit_gate: Mutex::new(()),
            state: Mutex::new(topic),
            wake,
            policy_changes,
            reliable_policy_epoch: AtomicU64::new(0),
        }))
    }

    pub fn create(
        directory: &Path,
        name: &str,
        config: &crate::BrokerConfig,
        storage_feature_level: u32,
        index_cache: Arc<MessageIndexCache>,
    ) -> Result<Arc<Self>, BrokerError> {
        std::fs::create_dir_all(directory.join("segments"))?;
        std::fs::create_dir_all(directory.join("channels"))?;
        let manifest = TopicManifest {
            format: 7,
            name: name.into(),
            paused: false,
            deleted: false,
            next_position: 1,
            dead_letter_role: Some(DeadLetterRole::Regular),
            unrouted_from_position: Some(1),
            delivery_mode: DeliveryMode::Reliable,
            message_ttl_seconds: None,
            expired_through_position: 0,
            ttl_discarded_messages: 0,
        };
        store_atomic(&directory.join("manifest"), &manifest)?;
        let log = SegmentLog::open_with_feature_level(
            directory.join("segments"),
            config.max_segment_bytes,
            1,
            storage_feature_level,
        )?;
        let (wake, _) = tokio::sync::watch::channel(0);
        let (policy_changes, _) = tokio::sync::watch::channel(TopicPolicy::default());
        Ok(Arc::new(Self {
            commit_gate: Mutex::new(()),
            channel_commit_gate: Mutex::new(()),
            state: Mutex::new(Topic {
                name: name.into(),
                directory: directory.into(),
                manifest_path: directory.join("manifest"),
                manifest,
                log,
                messages: MessageIndex::new(index_cache),
                position_gaps: Arc::from(Vec::new()),
                deliverable_position: 0,
                durable_position: 0,
                unsynced_messages: 0,
                unsynced_bytes: 0,
                unsynced_since: None,
                channels: HashMap::new(),
                max_ack_gap: config.max_ack_gap,
                max_channels: config.max_channels_per_topic,
                durable_channel_counters: storage_feature_level >= 2,
                published_count: 0,
            }),
            wake,
            policy_changes,
            reliable_policy_epoch: AtomicU64::new(0),
        }))
    }

    pub fn signal(&self) {
        self.wake
            .send_modify(|value| *value = value.wrapping_add(1));
    }

    pub fn set_policy(&self, topic: &mut Topic, policy: TopicPolicy) -> Result<bool, BrokerError> {
        let changed = topic.set_policy(policy)?;
        if changed {
            if policy.delivery_mode == DeliveryMode::Reliable {
                self.reliable_policy_epoch.fetch_add(1, Ordering::AcqRel);
            }
            self.policy_changes.send_replace(policy);
            self.signal();
        }
        Ok(changed)
    }

    pub fn subscribe_policy(&self) -> tokio::sync::watch::Receiver<TopicPolicy> {
        self.policy_changes.subscribe()
    }

    pub fn reliable_policy_epoch(&self) -> u64 {
        self.reliable_policy_epoch.load(Ordering::Acquire)
    }
}

impl Topic {
    fn open(
        directory: &Path,
        config: &crate::BrokerConfig,
        storage_feature_level: u32,
        index_cache: Arc<MessageIndexCache>,
    ) -> Result<(Self, u32), BrokerError> {
        let manifest_path = directory.join("manifest");
        let mut manifest: TopicManifest = load_topic_manifest(&manifest_path)?
            .ok_or_else(|| BrokerError::InvalidRecord("topic manifest is missing".into()))?;
        if manifest.format != 7 || manifest.deleted {
            return Err(BrokerError::InvalidRecord(
                "topic manifest is not an active v7 topic".into(),
            ));
        }
        TopicPolicy {
            delivery_mode: manifest.delivery_mode,
            message_ttl_seconds: manifest.message_ttl_seconds,
        }
        .validate()
        .map_err(|error| BrokerError::InvalidRecord(error.into()))?;
        if manifest.expired_through_position >= manifest.next_position {
            return Err(BrokerError::InvalidRecord(
                "topic manifest has an invalid TTL discard boundary".into(),
            ));
        }
        if manifest
            .unrouted_from_position
            .is_some_and(|position| position == 0 || position > manifest.next_position)
        {
            return Err(BrokerError::InvalidRecord(
                "topic manifest has an invalid unrouted position".into(),
            ));
        }
        let expected_directory = hex::encode(manifest.name.as_bytes());
        if validate_name(&manifest.name).is_err()
            || directory.file_name().and_then(|name| name.to_str())
                != Some(expected_directory.as_str())
        {
            return Err(BrokerError::InvalidRecord(
                "topic manifest name does not match its directory".into(),
            ));
        }
        let mut log = SegmentLog::open_with_feature_level(
            directory.join("segments"),
            config.max_segment_bytes,
            1,
            storage_feature_level,
        )?;
        let mut messages = MessageIndex::new(index_cache);
        let expired_through = manifest.expired_through_position;
        let mut max_retained_body = 0;
        for path in log.segment_paths()? {
            let immutable = log.immutable_file(&path).is_some();
            if immutable {
                if let Some(metadata) = log.recovery_metadata_ref(&path) {
                    if let Ok(max_body) = messages.recover_sealed(metadata, expired_through) {
                        max_retained_body = max_retained_body.max(max_body);
                        continue;
                    }
                }
            }
            let mut path_messages = Vec::new();
            for batch_messages in
                log.visit_segment_records(&path, |location, header, payload_len, reader| {
                    match header.kind {
                        RecordKind::PublishBatch => {
                            batch::metas_from_reader(header, payload_len, reader, location)
                        }
                        _ => Ok(Vec::new()),
                    }
                })?
            {
                path_messages.extend(batch_messages);
            }
            if immutable {
                log.persist_recovery_index(&path, recovery::encode(path_messages.iter()))?;
                let metadata = log.recovery_metadata_ref(&path).ok_or_else(|| {
                    BrokerError::InvalidRecord("sealed topic index was not persisted".into())
                })?;
                max_retained_body =
                    max_retained_body.max(messages.recover_sealed(metadata, expired_through)?);
            } else {
                let max_body = path_messages
                    .iter()
                    .filter(|message| message.position > expired_through)
                    .map(|message| message.payload.len)
                    .max()
                    .unwrap_or(0);
                max_retained_body = max_retained_body.max(max_body);
                messages.recover_active(path_messages)?;
            }
        }
        let recovered_next = messages
            .last_position()
            .map_or(1, |position| position.saturating_add(1));
        let deliverable_position = messages.last_position().unwrap_or(0);
        if manifest.next_position < recovered_next {
            manifest.next_position = recovered_next;
            store_atomic(&manifest_path, &manifest)?;
        }
        let published_count = manifest.next_position.saturating_sub(1);
        let topic = Self {
            name: manifest.name.clone(),
            directory: directory.into(),
            manifest_path,
            manifest,
            log,
            messages,
            position_gaps: Arc::from(Vec::new()),
            deliverable_position,
            durable_position: deliverable_position,
            unsynced_messages: 0,
            unsynced_bytes: 0,
            unsynced_since: None,
            channels: HashMap::new(),
            max_ack_gap: config.max_ack_gap,
            max_channels: config.max_channels_per_topic,
            durable_channel_counters: storage_feature_level >= 2,
            published_count,
        };
        Ok((topic, max_retained_body))
    }

    fn recover_channels(&mut self) -> Result<(), BrokerError> {
        let mut channel_next = 1u64;
        for path in checkpoint_paths(&self.directory.join("channels"))? {
            let (mut state, store) = ChannelStore::open(&path, self.max_ack_gap)?;
            if state.ephemeral {
                store.remove()?;
                continue;
            }
            // Fence recorded positions before removing lost relaxed entries.
            let recorded_last = state.recovered_position_high_watermark();
            channel_next = channel_next.max(recorded_last.checked_add(1).ok_or_else(|| {
                BrokerError::InvalidRecord("channel position range is exhausted".into())
            })?);
            let last = recorded_last.max(self.manifest.next_position.saturating_sub(1));
            state.set_absent_ranges(Arc::from(self.messages.position_gaps(last)));
            let mut page_key = None;
            let mut metadata_page = Vec::new();
            state.compact_recovered_dpubs(|position| match self.messages.lookup(position) {
                index::Lookup::Found(message) => Ok(Some(message.available_at_ms)),
                index::Lookup::Absent => Ok(None),
                index::Lookup::Load(request) => {
                    if page_key.as_ref() != Some(&request.key) {
                        metadata_page = recovery::read_page(
                            &request.metadata,
                            request.first_ordinal,
                            request.count,
                        )?;
                        page_key = Some(request.key);
                    }
                    let ordinal = metadata_page
                        .binary_search_by_key(&position, |message| message.position)
                        .map_err(|_| {
                            BrokerError::InvalidRecord(
                                "recovered channel metadata position is missing".into(),
                            )
                        })?;
                    Ok(Some(metadata_page[ordinal].available_at_ms))
                }
            })?;
            let name = state.name.clone();
            if self.channels.contains_key(&name) {
                return Err(BrokerError::InvalidRecord(format!(
                    "duplicate stored channel identity {name}"
                )));
            }
            self.channels.insert(
                name,
                ChannelRuntime {
                    state,
                    store: Some(store),
                    durable_counters: self.durable_channel_counters,
                },
            );
        }
        let recovered_next = self
            .messages
            .last_position()
            .map_or(1, |position| position.saturating_add(1));
        if self.manifest.next_position < channel_next {
            self.manifest.next_position = channel_next;
            store_atomic(&self.manifest_path, &self.manifest)?;
            self.published_count = self.manifest.next_position.saturating_sub(1);
        }
        self.position_gaps = Arc::from(
            self.messages
                .position_gaps(self.manifest.next_position.saturating_sub(1)),
        );
        for channel in self.channels.values_mut() {
            channel
                .state
                .set_absent_ranges(Arc::clone(&self.position_gaps));
        }
        if self.manifest.next_position > recovered_next && self.active_metadata_count() > 0 {
            // A relaxed tail can disappear after its position was recorded by
            // Topic metadata or a durable Channel command. Put the surviving
            // prefix in its own segment so later appends preserve that gap.
            self.spill_message_metadata()?;
        }
        Ok(())
    }

    pub fn append_batch(
        &mut self,
        first_id: u64,
        timestamp_ns: i64,
        available_at_ms: i64,
        batch: EncodedBatch<'_>,
        durable: bool,
        reservation: &mut MetadataReservation,
    ) -> Result<Vec<u64>, BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        if !self.has_durable_channels() && self.manifest.unrouted_from_position.is_none() {
            return Err(BrokerError::InvalidRecord(
                "topic without a durable channel is missing its retention boundary".into(),
            ));
        }
        let timestamp_ns = self
            .messages
            .last_timestamp_ns()
            .map_or(timestamp_ns, |previous| timestamp_ns.max(previous));
        let record = RecordHeader {
            kind: RecordKind::PublishBatch,
            flags: 0,
            index: self.log.next_index(),
            timestamp_ns,
            message_id: first_id,
            available_at_ms,
        };
        let previous_last_position = self.last_position();
        let previous_segment = self.log.current_segment_path().to_path_buf();
        let parts = batch.parts();
        let payload_crc = batch.payload_crc32c();
        let location = self
            .log
            .append_parts_with_crc(record, &parts, payload_crc, durable)?;
        let metas = batch::metas_after_append(timestamp_ns, available_at_ms, &location, &batch);
        let ids = metas.iter().map(|message| message.id).collect();
        self.messages.append(metas, reservation)?;
        self.published_count = self
            .published_count
            .saturating_add(batch.entries.len() as u64);
        if previous_segment != self.log.current_segment_path() {
            self.persist_segment_index(&previous_segment)?;
            self.durable_position = self.durable_position.max(previous_last_position);
            self.deliverable_position = self.deliverable_position.max(previous_last_position);
            self.unsynced_messages = 0;
            self.unsynced_bytes = 0;
            self.unsynced_since = None;
        }
        self.manifest.next_position = self
            .manifest
            .next_position
            .saturating_add(batch.entries.len() as u64);
        if durable {
            self.mark_durable_through(self.last_position());
        }
        Ok(ids)
    }

    pub fn clone_log_for_sync(&self) -> Result<File, BrokerError> {
        Ok(self.log.clone_current_for_sync()?)
    }

    pub fn mark_log_sync_failed(&self) {
        self.log.mark_sync_failed();
    }

    pub fn mark_deliverable_through(&mut self, position: u64) {
        debug_assert!(position <= self.last_position());
        self.deliverable_position = self.deliverable_position.max(position);
    }

    pub fn record_unsynced(&mut self, messages: usize, bytes: usize) {
        if messages == 0 || self.durable_position >= self.written_position() {
            return;
        }
        self.unsynced_messages = self.unsynced_messages.saturating_add(messages as u64);
        self.unsynced_bytes = self.unsynced_bytes.saturating_add(bytes as u64);
        self.unsynced_since.get_or_insert_with(Instant::now);
    }

    pub fn pending_sync(&self) -> Option<PendingSync> {
        (self.unsynced_messages > 0).then(|| PendingSync {
            messages: self.unsynced_messages,
            bytes: self.unsynced_bytes,
            since: self.unsynced_since.unwrap_or_else(Instant::now),
        })
    }

    pub fn mark_durable_through(&mut self, position: u64) {
        debug_assert!(position <= self.last_position());
        self.durable_position = self.durable_position.max(position);
        self.deliverable_position = self.deliverable_position.max(position);
        if self.durable_position >= self.written_position() {
            self.unsynced_messages = 0;
            self.unsynced_bytes = 0;
            self.unsynced_since = None;
        }
    }

    fn seal_log(&mut self) -> Result<(), BrokerError> {
        let previous_segment = self.log.current_segment_path().to_path_buf();
        self.log.seal()?;
        self.mark_durable_through(self.last_position());
        if previous_segment != self.log.current_segment_path() {
            self.persist_segment_index(&previous_segment)?;
        }
        Ok(())
    }

    pub(crate) fn spill_message_metadata(&mut self) -> Result<usize, BrokerError> {
        let count = self.messages.active_count();
        if count > 0 {
            self.seal_log()?;
        }
        Ok(count)
    }

    pub(crate) fn release_active_metadata(&mut self) -> usize {
        self.messages.clear_active()
    }

    pub(crate) fn active_metadata_count(&self) -> usize {
        self.messages.active_count()
    }

    #[cfg(test)]
    pub(crate) fn active_metadata_allocated_bytes(&self) -> usize {
        self.messages.active_metadata_allocated_bytes()
    }

    fn persist_segment_index(&mut self, path: &Path) -> Result<(), BrokerError> {
        let (_first_index, _last_index) = self
            .log
            .record_index_range(path)
            .ok_or_else(|| BrokerError::InvalidRecord("sealed segment has no records".into()))?;
        let metadata = recovery::encode(self.messages.active_for_path(path));
        self.log.persist_recovery_index(path, metadata)?;
        let reference = self.log.recovery_metadata_ref(path).ok_or_else(|| {
            BrokerError::InvalidRecord("sealed topic index was not persisted".into())
        })?;
        self.messages.seal_path(path, reference)?;
        Ok(())
    }

    pub fn next_position(&self) -> u64 {
        self.manifest.next_position
    }
    pub fn last_position(&self) -> u64 {
        self.manifest.next_position.saturating_sub(1)
    }
    fn written_position(&self) -> u64 {
        self.messages.last_position().unwrap_or(0)
    }
    pub fn deliverable_position(&self) -> u64 {
        self.deliverable_position
    }
    pub fn durable_position(&self) -> u64 {
        self.durable_position
    }

    fn has_durable_channels(&self) -> bool {
        self.channels
            .values()
            .any(|channel| !channel.state.ephemeral)
    }

    fn earliest_retained_position(&self) -> u64 {
        self.messages
            .first_position()
            .unwrap_or(self.manifest.next_position)
    }

    fn unrouted_start_position(&self) -> Result<u64, BrokerError> {
        self.manifest.unrouted_from_position.ok_or_else(|| {
            BrokerError::InvalidRecord(
                "topic without a durable channel is missing its retention boundary".into(),
            )
        })
    }

    fn set_unrouted_from_position(&mut self, position: Option<u64>) -> Result<(), BrokerError> {
        if self.manifest.unrouted_from_position == position {
            return Ok(());
        }
        let mut manifest = self.manifest.clone();
        manifest.unrouted_from_position = position;
        store_atomic(&self.manifest_path, &manifest)?;
        self.manifest = manifest;
        Ok(())
    }

    fn reconcile_unrouted_boundary(&mut self) -> Result<(), BrokerError> {
        let position = if self.has_durable_channels() {
            None
        } else {
            let earliest = self.earliest_retained_position();
            Some(
                self.manifest
                    .unrouted_from_position
                    .unwrap_or(earliest)
                    .max(earliest)
                    .max(self.manifest.expired_through_position.saturating_add(1))
                    .min(self.manifest.next_position),
            )
        };
        self.set_unrouted_from_position(position)
    }

    fn reconcile_expired_boundary(&mut self) -> Result<(), BrokerError> {
        let through_position = self.manifest.expired_through_position;
        if through_position == 0 {
            return Ok(());
        }
        let channels: Vec<_> = self.channels.keys().cloned().collect();
        for channel in channels {
            if self
                .channels
                .get(&channel)
                .is_some_and(|runtime| runtime.state.ack_floor_position < through_position)
            {
                self.persist_channel(&channel, ChannelCommand::Evict { through_position })?;
            }
        }
        Ok(())
    }

    pub fn ttl_discarded_messages(&self) -> u64 {
        self.manifest.ttl_discarded_messages
    }

    pub fn dead_letter_role(&self) -> Option<&DeadLetterRole> {
        self.manifest.dead_letter_role.as_ref()
    }

    pub fn mark_dead_letter(&mut self, topic: &str, channel: &str) -> Result<(), BrokerError> {
        if !matches!(self.dead_letter_role(), Some(DeadLetterRole::Target { .. })) {
            let mut manifest = self.manifest.clone();
            manifest.dead_letter_role = Some(DeadLetterRole::Target {
                topic: topic.to_owned(),
                channel: channel.to_owned(),
            });
            store_atomic(&self.manifest_path, &manifest)?;
            self.manifest = manifest;
        }
        Ok(())
    }

    pub fn policy(&self) -> TopicPolicy {
        TopicPolicy {
            delivery_mode: self.manifest.delivery_mode,
            message_ttl_seconds: self.manifest.message_ttl_seconds,
        }
    }

    pub fn is_deleted(&self) -> bool {
        self.manifest.deleted
    }

    pub fn set_policy(&mut self, policy: TopicPolicy) -> Result<bool, BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        let policy = policy
            .validate()
            .map_err(|error| BrokerError::InvalidTopicPolicy(error.into()))?;
        if self.policy() == policy {
            return Ok(false);
        }
        let mut manifest = self.manifest.clone();
        manifest.delivery_mode = policy.delivery_mode;
        manifest.message_ttl_seconds = policy.message_ttl_seconds;
        store_atomic(&self.manifest_path, &manifest)?;
        self.manifest = manifest;
        Ok(true)
    }

    pub fn expiration_ns_for_timestamp(&self, timestamp_ns: i64) -> Option<i64> {
        let ttl_ns = self
            .policy()
            .ttl_seconds()?
            .saturating_mul(1_000_000_000)
            .min(i64::MAX as u64) as i64;
        Some(timestamp_ns.saturating_add(ttl_ns))
    }

    pub fn next_expiration_ns(&self) -> Result<Option<i64>, BrokerError> {
        if self.manifest.deleted {
            return Ok(None);
        }
        let Some(ttl_seconds) = self.policy().ttl_seconds() else {
            return Ok(None);
        };
        let Some((_, timestamp_ns)) = self
            .messages
            .first_message_after(self.manifest.expired_through_position)?
        else {
            return Ok(None);
        };
        let ttl_ns = ttl_seconds
            .saturating_mul(1_000_000_000)
            .min(i64::MAX as u64) as i64;
        Ok(Some(timestamp_ns.saturating_add(ttl_ns)))
    }

    pub fn set_paused(&mut self, paused: bool) -> Result<(), BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        self.manifest.paused = paused;
        store_atomic(&self.manifest_path, &self.manifest)?;
        Ok(())
    }

    pub fn create_channel(
        &mut self,
        name: &str,
        bootstrap_retention: Duration,
    ) -> Result<bool, BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        if self.channels.contains_key(name) {
            return Ok(false);
        }
        if self.channels.len() >= self.max_channels {
            return Err(BrokerError::ChannelLimit);
        }
        let ephemeral = name.ends_with("#ephemeral");
        let first_durable = !ephemeral && !self.has_durable_channels();
        let barrier = if ephemeral {
            // NSQ ephemeral channels only observe messages published while at
            // least one consumer keeps the channel alive. Re-creating an
            // ephemeral channel must therefore start at the current tail.
            self.last_position()
        } else if first_durable {
            self.unrouted_start_position()?.saturating_sub(1)
        } else {
            let cutoff = now_ns()
                .saturating_sub(bootstrap_retention.as_nanos().min(i64::MAX as u128) as i64);
            self.messages
                .retain_from_timestamp(cutoff, self.manifest.next_position)
                .saturating_sub(1)
        }
        .max(self.manifest.expired_through_position);
        let mut state = ChannelState::new(name.into(), barrier, ephemeral, self.max_ack_gap);
        state.set_absent_ranges(Arc::clone(&self.position_gaps));
        let store = if ephemeral {
            None
        } else {
            Some(ChannelStore::create(
                &self.directory.join("channels"),
                &state,
            )?)
        };
        if first_durable {
            // The checkpoint reaches disk before the Topic releases this
            // boundary, so recovery always has either the Channel or the hold.
            self.set_unrouted_from_position(None)?;
        }
        self.channels.insert(
            name.into(),
            ChannelRuntime {
                state,
                store,
                durable_counters: self.durable_channel_counters,
            },
        );
        Ok(true)
    }

    pub fn delete_channel(&mut self, name: &str) -> Result<(), BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        let state = &self
            .channels
            .get(name)
            .ok_or(BrokerError::ChannelNotFound)?
            .state;
        let deleting_last_durable = !state.ephemeral
            && self
                .channels
                .values()
                .filter(|channel| !channel.state.ephemeral)
                .count()
                == 1;
        if deleting_last_durable {
            // Establish the new hold before removing the final checkpoint.
            // After a crash, either the Channel recovers or this boundary does.
            self.set_unrouted_from_position(Some(self.manifest.next_position))?;
        }
        let channel = self
            .channels
            .remove(name)
            .ok_or(BrokerError::ChannelNotFound)?;
        if let Some(store) = channel.store {
            store.remove()?;
        }
        Ok(())
    }

    pub fn channel_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self.channels.keys().cloned().collect();
        names.sort();
        names
    }

    pub fn channel_counts(&self, channel: &str) -> Result<(u64, u64, u64), BrokerError> {
        let now_ms = now_ms();
        let last_position = self.last_position();
        let channel = self
            .channels
            .get(channel)
            .ok_or(BrokerError::ChannelNotFound)?;
        let mut scheduled = 0u64;
        self.messages
            .for_each_deferred_range(now_ms, last_position, |first, last| {
                scheduled = scheduled
                    .saturating_add(channel.state.scheduled_count_in_range(first, last, now_ms));
            })?;
        let (depth, in_flight, deferred, _) =
            channel
                .state
                .metric_counts(last_position, scheduled, now_ms);
        Ok((depth, in_flight, deferred))
    }

    #[cfg(test)]
    pub(crate) fn index_residency(&self) -> (usize, usize) {
        (self.messages.active_count(), self.messages.sealed_count())
    }

    fn persist_channel(
        &mut self,
        channel: &str,
        command: ChannelCommand,
    ) -> Result<(), BrokerError> {
        let runtime = self
            .channels
            .get_mut(channel)
            .ok_or(BrokerError::ChannelNotFound)?;
        if let Some(store) = runtime.store.as_mut() {
            store.append(&command)?;
        }
        runtime.state.apply(&command);
        if let Some(store) = runtime.store.as_mut() {
            store.checkpoint_if_needed(&runtime.state)?;
        }
        Ok(())
    }

    fn persist_channel_buffered(
        &mut self,
        channel: &str,
        command: ChannelCommand,
    ) -> Result<(), BrokerError> {
        let runtime = self
            .channels
            .get_mut(channel)
            .ok_or(BrokerError::ChannelNotFound)?;
        if let Some(store) = runtime.store.as_mut() {
            store.append_buffered(&command)?;
        }
        runtime.state.apply(&command);
        Ok(())
    }

    pub fn prepare_channel_wal_syncs<'a>(
        &mut self,
        channels: impl Iterator<Item = &'a Arc<str>>,
    ) -> Result<Vec<File>, BrokerError> {
        let mut syncs = Vec::new();
        for name in channels {
            let runtime = self
                .channels
                .get_mut(name.as_ref())
                .ok_or(BrokerError::ChannelNotFound)?;
            if let Some(store) = runtime.store.as_mut() {
                syncs.push(store.prepare_sync()?);
            }
        }
        Ok(syncs)
    }

    pub fn mark_channel_wal_sync_failed<'a>(
        &mut self,
        channels: impl Iterator<Item = &'a Arc<str>>,
    ) {
        for name in channels {
            if let Some(store) = self
                .channels
                .get_mut(name.as_ref())
                .and_then(|runtime| runtime.store.as_mut())
            {
                store.mark_sync_failed();
            }
        }
    }

    pub fn prepare_channel_checkpoints<'a>(
        &self,
        channels: impl Iterator<Item = &'a Arc<str>>,
    ) -> Result<Vec<(Arc<str>, PathBuf, crate::channel::ChannelCheckpoint)>, BrokerError> {
        let mut snapshots = Vec::new();
        for name in channels {
            let runtime = self
                .channels
                .get(name.as_ref())
                .ok_or(BrokerError::ChannelNotFound)?;
            if let Some(store) = runtime.store.as_ref() {
                if store.needs_checkpoint() {
                    snapshots.push((
                        Arc::clone(name),
                        store.checkpoint_path().to_path_buf(),
                        runtime.state.checkpoint(),
                    ));
                }
            }
        }
        Ok(snapshots)
    }

    pub fn reset_channel_wals_after_checkpoint<'a>(
        &mut self,
        channels: impl Iterator<Item = &'a Arc<str>>,
    ) -> Result<(), BrokerError> {
        for name in channels {
            let runtime = self
                .channels
                .get_mut(name.as_ref())
                .ok_or(BrokerError::ChannelNotFound)?;
            if let Some(store) = runtime.store.as_mut() {
                store.reset_wal_after_checkpoint()?;
            }
        }
        Ok(())
    }

    pub fn checkpoint_channels_if_needed<'a>(
        &mut self,
        channels: impl Iterator<Item = &'a Arc<str>>,
    ) -> Result<(), BrokerError> {
        for name in channels {
            let runtime = self
                .channels
                .get_mut(name.as_ref())
                .ok_or(BrokerError::ChannelNotFound)?;
            if let Some(store) = runtime.store.as_mut() {
                store.checkpoint_if_needed(&runtime.state)?;
            }
        }
        Ok(())
    }
}

use rustqueue_telemetry::{now_ms, now_ns};
