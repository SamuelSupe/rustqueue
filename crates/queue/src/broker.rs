#[path = "broker/channel_commit.rs"]
mod channel_commit;
#[path = "broker/delivery.rs"]
mod delivery;
#[path = "broker/expiration.rs"]
mod expiration;
#[path = "broker/group_commit.rs"]
mod group_commit;
#[path = "broker/io.rs"]
mod io;
#[path = "broker/maintenance.rs"]
mod maintenance;
#[path = "broker/management.rs"]
mod management;
#[path = "broker/metadata_budget.rs"]
mod metadata_budget;
#[path = "broker/stats.rs"]
mod stats;
#[path = "broker/topics.rs"]
mod topics;

use crate::delivery_budget::DeliveryBudget;
use crate::io_backend::SyncBackend;
use crate::management::FenceCatalog;
use crate::management_ops::OperationCatalog;
use crate::metadata::{load_optional, load_topic_manifest, store_atomic, BrokerMeta};
use crate::payload_reader::PayloadReader;
use crate::telemetry::QueueMetrics;
use crate::topic::index::MessageIndexCache;
use crate::topic::TopicHandle;
use parking_lot::{Mutex, RwLock};
use rustqueue_protocol::validate_name;
use rustqueue_storage::{
    binary_capabilities, ensure_data_format, prepare_compatibility, BinaryCapabilities,
    CompatibilityState, StorageError, BASE_STORAGE_FEATURE_LEVEL,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;

const FEATURE_LEVEL_2_MAX_MESSAGE_BYTES: usize = 100 * 1024 * 1024;
pub(crate) const DEFAULT_FETCH_MESSAGES: usize = 64;
pub const RELAXED_SYNC_MIN_BYTES: usize = 4096;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PublishAckMode {
    #[default]
    Durable,
    /// Acknowledge after append, but do not expose the message to consumers
    /// until a background fsync makes it durable.
    WriteAck,
    /// Acknowledge and expose the message after append, before background fsync.
    NsqRelaxed,
}

impl PublishAckMode {
    pub const fn is_relaxed(self) -> bool {
        matches!(self, Self::WriteAck | Self::NsqRelaxed)
    }

    pub const fn exposes_unsynced(self) -> bool {
        matches!(self, Self::NsqRelaxed)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Durable => "durable",
            Self::WriteAck => "write_ack",
            Self::NsqRelaxed => "nsq_relaxed",
        }
    }
}

#[derive(Clone, Copy, Debug, Error)]
#[error("publish acknowledgement mode must be durable, write_ack, or nsq_relaxed")]
pub struct InvalidPublishAckMode;

impl FromStr for PublishAckMode {
    type Err = InvalidPublishAckMode;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "durable" => Ok(Self::Durable),
            "write_ack" => Ok(Self::WriteAck),
            "nsq_relaxed" => Ok(Self::NsqRelaxed),
            _ => Err(InvalidPublishAckMode),
        }
    }
}

#[derive(Clone, Debug)]
pub struct BrokerConfig {
    pub data_path: PathBuf,
    pub node_id: u64,
    pub max_segment_bytes: u64,
    pub max_message_bytes: usize,
    pub message_timeout: Duration,
    pub bootstrap_retention: Duration,
    pub max_ack_gap: usize,
    pub max_topics: usize,
    /// Total Channel limit checked only when admitting a new Channel.
    pub max_channels_per_topic: usize,
    pub max_publish_workers: usize,
    pub publish_worker_idle: Duration,
    pub publish_group_max_requests: usize,
    /// A larger individual publish may still be committed on its own.
    pub publish_group_max_bytes: usize,
    pub publish_group_delay: Duration,
    pub channel_group_max_requests: usize,
    pub channel_group_delay: Duration,
    pub max_fetch_messages: usize,
    /// Upper bound on waiting for a Topic signal when a fetch is empty.
    pub fetch_wait_limit: Duration,
    pub publish_ack_mode: PublishAckMode,
    pub relaxed_sync_messages: usize,
    pub relaxed_sync_bytes: usize,
    pub relaxed_sync_interval: Duration,
    pub entry_cache_bytes: usize,
    pub message_index_cache_bytes: usize,
    /// Thread count per pool (payload and index). Zero selects automatic sizing.
    pub payload_read_workers: usize,
    pub payload_read_queue: usize,
    /// Opt into Linux io_uring reads and group syncs. Opening fails if requested
    /// support is unavailable; false retains portable I/O and the same disk format.
    pub io_uring_enabled: bool,
    pub delivery_inflight_bytes: usize,
    pub delivery_inflight_messages: usize,
    pub scrub_bytes_per_second: u64,
    pub storage_feature_level: u32,
    pub require_management_fence_sync: bool,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            data_path: "data".into(),
            node_id: 1,
            max_segment_bytes: 100 * 1024 * 1024,
            max_message_bytes: 20 * 1024 * 1024,
            message_timeout: Duration::from_secs(60),
            bootstrap_retention: Duration::from_secs(90),
            max_ack_gap: 65_536,
            max_topics: 10_000,
            max_channels_per_topic: 1_024,
            max_publish_workers: 1_024,
            publish_worker_idle: Duration::from_secs(60),
            publish_group_max_requests: 64,
            publish_group_max_bytes: 8 * 1024 * 1024,
            publish_group_delay: Duration::from_millis(1),
            channel_group_max_requests: 1_024,
            channel_group_delay: Duration::from_millis(1),
            max_fetch_messages: DEFAULT_FETCH_MESSAGES,
            fetch_wait_limit: Duration::from_secs(1),
            publish_ack_mode: PublishAckMode::Durable,
            relaxed_sync_messages: 2_500,
            relaxed_sync_bytes: 8 * 1024 * 1024,
            relaxed_sync_interval: Duration::from_millis(10),
            entry_cache_bytes: 64 * 1024 * 1024,
            message_index_cache_bytes: 64 * 1024 * 1024,
            payload_read_workers: 0,
            payload_read_queue: 4096,
            io_uring_enabled: false,
            delivery_inflight_bytes: 512 * 1024 * 1024,
            delivery_inflight_messages: 262_144,
            scrub_bytes_per_second: 64 * 1024 * 1024,
            storage_feature_level: BASE_STORAGE_FEATURE_LEVEL,
            require_management_fence_sync: false,
        }
    }
}

impl BrokerConfig {
    /// Validate resource and coalescing limits before opening any files or spawning workers.
    pub fn validate_tuning(&self) -> Result<(), BrokerError> {
        for (name, value, range) in [
            (
                "max_channels_per_topic",
                self.max_channels_per_topic,
                1..=65_536,
            ),
            (
                "publish_group_max_requests",
                self.publish_group_max_requests,
                1..=65_536,
            ),
            (
                "publish_group_max_bytes",
                self.publish_group_max_bytes,
                1..=128 * 1024 * 1024,
            ),
            (
                "channel_group_max_requests",
                self.channel_group_max_requests,
                1..=65_536,
            ),
            ("payload_read_workers", self.payload_read_workers, 0..=256),
            ("payload_read_queue", self.payload_read_queue, 1..=1_048_576),
            (
                "max_fetch_messages",
                self.max_fetch_messages,
                1..=u16::MAX as usize,
            ),
        ] {
            if !range.contains(&value) {
                return Err(BrokerError::InvalidRecord(format!(
                    "{name} must be in {range:?}"
                )));
            }
        }
        if self.publish_group_delay > Duration::from_secs(1)
            || self.channel_group_delay > Duration::from_secs(1)
        {
            return Err(BrokerError::InvalidRecord(
                "publish and channel group delays must not exceed one second".into(),
            ));
        }
        if self.fetch_wait_limit.is_zero() || self.fetch_wait_limit > Duration::from_secs(3_600) {
            return Err(BrokerError::InvalidRecord(
                "fetch_wait_limit must be positive and no more than one hour".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum BrokerError {
    #[error("topic is invalid")]
    InvalidTopic,
    #[error("channel is invalid")]
    InvalidChannel,
    #[error("topic does not exist")]
    TopicNotFound,
    #[error("topic deletion is still draining in-process readers")]
    TopicRetiring,
    #[error("topic is protected by an active deletion tombstone")]
    TopicTombstoned,
    #[error("channel does not exist")]
    ChannelNotFound,
    #[error("channel is protected by an active deletion tombstone")]
    ChannelTombstoned,
    #[error("channel is not idle: depth={depth}, in_flight={in_flight}, deferred={deferred}")]
    ChannelNotIdle {
        depth: u64,
        in_flight: u64,
        deferred: u64,
    },
    #[error("management fence catalog has not been synchronized")]
    ManagementUnavailable,
    #[error("registry revision conflict: expected {expected}, actual {actual}")]
    RevisionConflict { expected: u64, actual: u64 },
    #[error("management operation conflicts with an existing operation ID")]
    OperationConflict,
    #[error("active tombstone deadline is required")]
    InvalidTombstone,
    #[error("invalid topic delivery policy: {0}")]
    InvalidTopicPolicy(String),
    #[error("message does not exist")]
    MessageNotFound,
    #[error("message is not in flight")]
    MessageNotInFlight,
    #[error("message exceeds configured limit")]
    MessageTooLarge,
    #[error("publish batch is invalid or too large")]
    BatchTooLarge,
    #[error("broker topic limit reached")]
    TopicLimit,
    #[error("active topic publish worker limit reached")]
    PublishWorkerLimit,
    #[error("active topic channel commit worker limit reached")]
    ChannelWorkerLimit,
    #[error("topic channel limit reached")]
    ChannelLimit,
    #[error("message ID sequence exhausted")]
    SequenceExhausted,
    #[error("local storage is isolated after an earlier failure; restart is required")]
    StorageUnavailable,
    #[error("invalid durable record: {0}")]
    InvalidRecord(String),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

#[derive(Clone)]
pub struct Broker {
    inner: Arc<BrokerInner>,
}

struct BrokerInner {
    config: BrokerConfig,
    topics_root: PathBuf,
    meta_path: PathBuf,
    meta: Mutex<BrokerMeta>,
    sequence: Mutex<SequenceState>,
    topic_lifecycle: Mutex<()>,
    topics: RwLock<HashMap<String, Arc<TopicHandle>>>,
    retired_topics: Mutex<HashMap<String, Arc<TopicHandle>>>,
    payload_reader: Arc<PayloadReader>,
    sync_backend: SyncBackend,
    delivery_budget: DeliveryBudget,
    message_index_cache: Arc<MessageIndexCache>,
    metadata_spill: Mutex<()>,
    fences_path: PathBuf,
    fences: Mutex<FenceCatalog>,
    active_fences: Arc<AtomicBool>,
    management_ops_path: PathBuf,
    management_ops: Mutex<OperationCatalog>,
    pending_management_ops: AtomicUsize,
    active_outbox: Mutex<HashMap<String, HashMap<u64, usize>>>,
    outbox_moves: tokio::sync::Mutex<()>,
    management_fences_ready: AtomicBool,
    registry_revision: AtomicU64,
    storage_healthy: Arc<AtomicBool>,
    gc_cursor: AtomicUsize,
    expiration_schedule: Mutex<ExpirationSchedule>,
    publish_groups: group_commit::PublishGroups,
    channel_groups: channel_commit::ChannelGroups,
    metrics: QueueMetrics,
    compatibility: CompatibilityState,
}

struct SequenceState {
    next: u64,
    reserved_exclusive: u64,
}

#[derive(Default)]
struct ExpirationSchedule {
    by_deadline: BTreeMap<i64, BTreeSet<String>>,
    by_topic: HashMap<String, i64>,
}

impl Broker {
    pub fn open(mut config: BrokerConfig) -> Result<Self, BrokerError> {
        config.validate_tuning()?;
        if config.payload_read_workers == 0 {
            config.payload_read_workers = std::thread::available_parallelism()
                .map_or(1, usize::from)
                .min(16);
        }
        if config.node_id == 0 || config.node_id > u16::MAX as u64 {
            return Err(BrokerError::InvalidRecord(
                "node ID must fit 16 bits".into(),
            ));
        }
        if config.max_topics == 0
            || config.max_publish_workers == 0
            || config.publish_worker_idle.is_zero()
            || (config.publish_ack_mode.is_relaxed()
                && (config.relaxed_sync_messages == 0
                    || config.relaxed_sync_bytes < RELAXED_SYNC_MIN_BYTES
                    || config.relaxed_sync_interval.is_zero()))
        {
            return Err(BrokerError::InvalidRecord(
                "topic and publish worker limits must be greater than zero; relaxed sync requires at least one message, 4096 bytes, and a non-zero interval"
                    .into(),
            ));
        }
        let now = Instant::now();
        if config.delivery_inflight_messages == 0
            || config.delivery_inflight_messages > tokio::sync::Semaphore::MAX_PERMITS
        {
            return Err(BrokerError::InvalidRecord(
                "delivery message budget must be positive and fit the runtime semaphore".into(),
            ));
        }
        if now.checked_add(config.message_timeout).is_none()
            || now.checked_add(config.publish_worker_idle).is_none()
            || now.checked_add(config.relaxed_sync_interval).is_none()
        {
            return Err(BrokerError::InvalidRecord(
                "broker timeouts exceed the platform timer range".into(),
            ));
        }
        let active_record_bytes = if config.storage_feature_level >= 2 {
            rustqueue_storage::MAX_RECORD_BYTES
        } else {
            rustqueue_storage::LEGACY_MAX_RECORD_BYTES
        };
        let max_single_message_bytes = active_record_bytes.saturating_sub(24);
        if config.max_message_bytes == 0 || config.max_message_bytes > max_single_message_bytes {
            return Err(BrokerError::InvalidRecord(format!(
                "max_message_bytes must fit 1..={max_single_message_bytes} at storage feature level {}",
                config.storage_feature_level
            )));
        }
        let readable_message_bytes = if config.storage_feature_level >= 2 {
            config
                .max_message_bytes
                .max(FEATURE_LEVEL_2_MAX_MESSAGE_BYTES)
        } else {
            config.max_message_bytes
        };
        if readable_message_bytes
            .checked_mul(2)
            .is_none_or(|minimum| config.delivery_inflight_bytes < minimum)
            || config.delivery_inflight_bytes > u32::MAX as usize
        {
            return Err(BrokerError::InvalidRecord(
                "delivery byte budget must fit u32 and every message readable at the active storage feature level".into(),
            ));
        }
        let sync_backend = SyncBackend::new(config.io_uring_enabled)?;
        ensure_data_format(&config.data_path)
            .map_err(|error| BrokerError::InvalidRecord(error.to_string()))?;
        let compatibility = prepare_compatibility(&config.data_path, config.storage_feature_level)
            .map_err(|error| BrokerError::InvalidRecord(error.to_string()))?;
        let topics_root = config.data_path.join("topics");
        std::fs::create_dir_all(&topics_root)?;
        let outbox_path = config.data_path.join("dlq-outbox");
        std::fs::create_dir_all(&outbox_path)?;
        crate::outbox::cleanup_temporary(&outbox_path)?;
        std::fs::create_dir_all(config.data_path.join("audit"))?;
        let meta_path = config.data_path.join("broker.meta");
        let meta = match load_optional::<BrokerMeta>(&meta_path)? {
            Some(meta) if meta.format == 7 && meta.node_id == config.node_id => meta,
            Some(_) => {
                return Err(BrokerError::InvalidRecord(
                    "broker.meta identity or format mismatch".into(),
                ))
            }
            None => {
                let meta = BrokerMeta {
                    format: 7,
                    node_id: config.node_id,
                    next_sequence: 1,
                    registry_revision: 1,
                };
                store_atomic(&meta_path, &meta)?;
                meta
            }
        };
        let metrics = QueueMetrics::default();
        let storage_healthy = Arc::new(AtomicBool::new(true));
        let (fences_path, fences) = FenceCatalog::load(&config.data_path)?;
        let (management_ops_path, management_ops) = OperationCatalog::load(&config.data_path)?;
        let active_fences = fences.active_flag();
        let pending_management_ops = management_ops.pending_count();
        let require_fence_sync = config.require_management_fence_sync;
        let payload_reader = PayloadReader::new(
            config.entry_cache_bytes,
            config.payload_read_workers,
            config.payload_read_queue,
            Arc::clone(&metrics.payload_read),
            Arc::clone(&storage_healthy),
            config.io_uring_enabled,
        )?;
        let message_index_cache = MessageIndexCache::new(
            config.message_index_cache_bytes,
            config.payload_read_workers,
            config.payload_read_queue,
            Arc::clone(&storage_healthy),
        )?;
        let delivery_budget = DeliveryBudget::new(
            config.delivery_inflight_bytes,
            config.delivery_inflight_messages,
        );
        let mut topics = HashMap::new();
        for entry in std::fs::read_dir(&topics_root)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() || !entry.path().join("manifest").exists() {
                continue;
            }
            let manifest = load_topic_manifest(&entry.path().join("manifest"))?
                .ok_or_else(|| BrokerError::InvalidRecord("topic manifest disappeared".into()))?;
            if manifest.deleted {
                std::fs::remove_dir_all(entry.path())?;
                continue;
            }
            let handle = TopicHandle::open(
                &entry.path(),
                &config,
                compatibility.active_writer_feature_level,
                Arc::clone(&message_index_cache),
                &delivery_budget,
            )?;
            let name = handle.state.lock().name.clone();
            let discarded = handle.state.lock().ttl_discarded_messages();
            metrics
                .ttl_discarded_messages
                .fetch_add(discarded, Ordering::Relaxed);
            if topics.insert(name.clone(), handle).is_some() {
                return Err(BrokerError::InvalidRecord(format!(
                    "duplicate stored topic identity {name}"
                )));
            }
        }
        if topics.len() > config.max_topics {
            return Err(BrokerError::InvalidRecord(format!(
                "stored topic count {} exceeds configured maximum {}",
                topics.len(),
                config.max_topics
            )));
        }
        // A process may have stopped between creating a Topic and syncing its
        // parent. Make the recovered directory entries durable before serving.
        std::fs::File::open(&topics_root)?.sync_all()?;
        // A topic/channel mutation is persisted before its registry revision.
        // If the final revision write failed, the durable catalog can be newer
        // than the revision observed by discovery (including an empty catalog
        // after deleting the last topic). Bump once on every restart so the
        // first registry read always refreshes its cache.
        let mut meta = meta;
        meta.registry_revision = meta.registry_revision.saturating_add(1);
        store_atomic(&meta_path, &meta)?;
        let revision = meta.registry_revision;
        let next_sequence = meta.next_sequence;
        let publish_groups = group_commit::PublishGroups::new(
            config.max_publish_workers,
            config.publish_worker_idle,
        );
        let channel_groups = channel_commit::ChannelGroups::new(
            config.max_publish_workers,
            config.publish_worker_idle,
        );
        let broker = Self {
            inner: Arc::new(BrokerInner {
                config,
                topics_root,
                meta_path,
                meta: Mutex::new(meta),
                sequence: Mutex::new(SequenceState {
                    next: next_sequence,
                    reserved_exclusive: next_sequence,
                }),
                topic_lifecycle: Mutex::new(()),
                topics: RwLock::new(topics),
                retired_topics: Mutex::new(HashMap::new()),
                payload_reader,
                sync_backend,
                delivery_budget,
                message_index_cache,
                metadata_spill: Mutex::new(()),
                fences_path,
                fences: Mutex::new(fences),
                active_fences,
                management_ops_path,
                management_ops: Mutex::new(management_ops),
                pending_management_ops: AtomicUsize::new(pending_management_ops),
                active_outbox: Mutex::new(HashMap::new()),
                outbox_moves: tokio::sync::Mutex::new(()),
                management_fences_ready: AtomicBool::new(!require_fence_sync),
                registry_revision: AtomicU64::new(revision),
                storage_healthy,
                gc_cursor: AtomicUsize::new(0),
                expiration_schedule: Mutex::new(ExpirationSchedule::default()),
                publish_groups,
                channel_groups,
                metrics,
                compatibility,
            }),
        };
        broker.reserve_message_metadata(0)?;
        broker.recover_outbox()?;
        broker.rebuild_expiration_schedule()?;
        Ok(broker)
    }

    /// Number of workers started for each of the two independent read pools.
    pub fn effective_payload_read_workers(&self) -> usize {
        self.inner.config.payload_read_workers
    }

    /// Effective node-wide metadata budget, including any minimum page allowance.
    pub fn effective_message_index_cache_bytes(&self) -> usize {
        self.inner.message_index_cache.capacity()
    }

    pub fn capabilities(&self) -> (BinaryCapabilities, CompatibilityState) {
        (binary_capabilities(), self.inner.compatibility.clone())
    }

    pub async fn create_topic(&self, name: &str) -> Result<(), BrokerError> {
        validate_name(name).map_err(|_| BrokerError::InvalidTopic)?;
        let broker = self.clone();
        let name = name.to_owned();
        self.storage_task(move || {
            let _lifecycle = broker.inner.topic_lifecycle.lock();
            broker.ensure_management_access(&name, None)?;
            broker.get_or_create_topic_locked(&name).map(|_| ())
        })
        .await
    }

    pub async fn delete_topic(&self, name: &str) -> Result<(), BrokerError> {
        validate_name(name).map_err(|_| BrokerError::InvalidTopic)?;
        self.ensure_management_access(name, None)?;
        let broker = self.clone();
        let name = name.to_owned();
        self.storage_task(move || {
            let _lifecycle = broker.inner.topic_lifecycle.lock();
            broker.ensure_management_access(&name, None)?;
            if broker.delete_topic_locked(&name)? {
                broker.bump_registry()?;
            }
            Ok(())
        })
        .await
    }

    pub async fn create_channel(&self, topic: &str, channel: &str) -> Result<(), BrokerError> {
        self.create_channel_inner(topic, channel, true).await
    }

    pub async fn create_channel_existing(
        &self,
        topic: &str,
        channel: &str,
    ) -> Result<(), BrokerError> {
        self.create_channel_inner(topic, channel, false).await
    }

    async fn create_channel_inner(
        &self,
        topic: &str,
        channel: &str,
        create_topic: bool,
    ) -> Result<(), BrokerError> {
        validate_name(topic).map_err(|_| BrokerError::InvalidTopic)?;
        validate_channel(channel)?;
        self.ensure_management_access(topic, Some(channel))?;
        let broker = self.clone();
        let topic = topic.to_owned();
        let channel = channel.to_owned();
        self.storage_task(move || {
            let _lifecycle = broker.inner.topic_lifecycle.lock();
            broker.ensure_management_access(&topic, Some(&channel))?;
            let handle = if create_topic {
                broker.get_or_create_topic_locked(&topic)?
            } else {
                broker.topic(&topic)?
            };
            let _commit_gate = handle.commit_gate.lock();
            let _channel_commit_gate = handle.channel_commit_gate.lock();
            if handle
                .state
                .lock()
                .create_channel(&channel, broker.inner.config.bootstrap_retention)?
            {
                broker.bump_registry()?;
            }
            handle.signal();
            Ok(())
        })
        .await
    }

    pub async fn delete_channel(&self, topic: &str, channel: &str) -> Result<(), BrokerError> {
        self.ensure_management_access(topic, Some(channel))?;
        let broker = self.clone();
        let topic = topic.to_owned();
        let channel = channel.to_owned();
        self.storage_task(move || {
            let _lifecycle = broker.inner.topic_lifecycle.lock();
            broker.ensure_management_access(&topic, Some(&channel))?;
            let handle = broker.topic(&topic)?;
            let _commit_gate = handle.commit_gate.lock();
            let _channel_commit_gate = handle.channel_commit_gate.lock();
            handle.state.lock().delete_channel(&channel)?;
            broker.bump_registry()?;
            Ok(())
        })
        .await
    }

    pub async fn set_topic_paused(&self, topic: &str, paused: bool) -> Result<(), BrokerError> {
        self.ensure_management_access(topic, None)?;
        let broker = self.clone();
        let topic = topic.to_owned();
        self.storage_task(move || {
            let _lifecycle = broker.inner.topic_lifecycle.lock();
            broker.ensure_management_access(&topic, None)?;
            let handle = broker.topic(&topic)?;
            let _commit_gate = handle.commit_gate.lock();
            let result = handle.state.lock().set_paused(paused);
            if result.is_ok() && !paused {
                handle.signal();
            }
            result
        })
        .await
    }

    pub async fn set_channel_paused(
        &self,
        topic: &str,
        channel: &str,
        paused: bool,
    ) -> Result<(), BrokerError> {
        self.ensure_management_access(topic, Some(channel))?;
        let broker = self.clone();
        let topic = topic.to_owned();
        let channel = channel.to_owned();
        self.storage_task(move || {
            let _lifecycle = broker.inner.topic_lifecycle.lock();
            broker.ensure_management_access(&topic, Some(&channel))?;
            let handle = broker.topic(&topic)?;
            let _commit_gate = handle.commit_gate.lock();
            let _channel_commit_gate = handle.channel_commit_gate.lock();
            let result = handle.state.lock().set_channel_paused(&channel, paused);
            if result.is_ok() && !paused {
                handle.signal();
            }
            result
        })
        .await
    }

    pub async fn empty_topic(&self, topic: &str) -> Result<(), BrokerError> {
        self.ensure_management_access(topic, None)?;
        let broker = self.clone();
        let topic = topic.to_owned();
        self.storage_task(move || {
            let _lifecycle = broker.inner.topic_lifecycle.lock();
            broker.ensure_management_access(&topic, None)?;
            let handle = broker.topic(&topic)?;
            let _commit_gate = handle.commit_gate.lock();
            let _channel_commit_gate = handle.channel_commit_gate.lock();
            let result = handle.state.lock().empty_topic();
            result
        })
        .await
    }

    pub async fn empty_channel(&self, topic: &str, channel: &str) -> Result<(), BrokerError> {
        self.ensure_management_access(topic, Some(channel))?;
        let broker = self.clone();
        let topic = topic.to_owned();
        let channel = channel.to_owned();
        self.storage_task(move || {
            let _lifecycle = broker.inner.topic_lifecycle.lock();
            broker.ensure_management_access(&topic, Some(&channel))?;
            let handle = broker.topic(&topic)?;
            let _commit_gate = handle.commit_gate.lock();
            let _channel_commit_gate = handle.channel_commit_gate.lock();
            let result = handle.state.lock().empty_channel(&channel);
            result
        })
        .await
    }

    pub fn topic_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self.inner.topics.read().keys().cloned().collect();
        names.sort();
        names
    }

    pub fn channel_names(&self, topic: &str) -> Result<Vec<String>, BrokerError> {
        Ok(self.topic(topic)?.state.lock().channel_names())
    }

    pub fn registry_revision(&self) -> u64 {
        self.inner.registry_revision.load(Ordering::Acquire)
    }

    pub fn delivery_budget_stats(&self) -> crate::model::DeliveryBudgetStats {
        self.inner.delivery_budget.snapshot()
    }

    pub fn storage_healthy(&self) -> bool {
        self.inner.storage_healthy.load(Ordering::Acquire)
    }

    pub(crate) fn ensure_storage_healthy(&self) -> Result<(), BrokerError> {
        if self.storage_healthy() {
            Ok(())
        } else {
            Err(BrokerError::StorageUnavailable)
        }
    }

    pub(crate) fn observe_storage_result<T>(
        &self,
        result: Result<T, BrokerError>,
    ) -> Result<T, BrokerError> {
        if result.as_ref().is_err_and(|error| {
            matches!(
                error,
                BrokerError::StorageUnavailable
                    | BrokerError::Storage(_)
                    | BrokerError::Io(_)
                    | BrokerError::InvalidRecord(_)
            )
        }) {
            self.inner.storage_healthy.store(false, Ordering::Release);
        }
        result
    }

    async fn storage_task<T: Send + 'static>(
        &self,
        task: impl FnOnce() -> Result<T, BrokerError> + Send + 'static,
    ) -> Result<T, BrokerError> {
        self.ensure_storage_healthy()?;
        let observer = self.clone();
        let result = blocking(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(task))
                .unwrap_or(Err(BrokerError::StorageUnavailable));
            observer.observe_storage_result(result)
        })
        .await;
        self.observe_storage_result(result)
    }

    fn bump_registry(&self) -> Result<(), BrokerError> {
        let mut meta = self.inner.meta.lock();
        let revision = meta
            .registry_revision
            .max(self.inner.registry_revision.load(Ordering::Acquire))
            .saturating_add(1);
        let mut durable = meta.clone();
        durable.registry_revision = revision;
        store_atomic(&self.inner.meta_path, &durable)?;
        *meta = durable;
        self.inner
            .registry_revision
            .store(revision, Ordering::Release);
        Ok(())
    }
}

fn validate_channel(channel: &str) -> Result<(), BrokerError> {
    validate_name(channel).map_err(|_| BrokerError::InvalidChannel)
}

async fn blocking<T: Send + 'static>(
    task: impl FnOnce() -> Result<T, BrokerError> + Send + 'static,
) -> Result<T, BrokerError> {
    tokio::task::spawn_blocking(task)
        .await
        .map_err(|_| BrokerError::StorageUnavailable)?
}

use rustqueue_telemetry::{now_ms, now_ns};

#[cfg(test)]
#[path = "broker_tests.rs"]
mod tests;
