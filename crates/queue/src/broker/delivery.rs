use super::*;
use crate::delivery_guard::DeliveryGuard;
use crate::model::{Delivery, DeliveryBatch, ReservedDelivery};
use crate::payload_reader::PathLease;

impl Broker {
    pub async fn fetch_batch(
        &self,
        topic: &str,
        channel: &str,
        max_messages: usize,
        max_bytes: usize,
        wait: Duration,
        timeout: Option<Duration>,
    ) -> Result<Vec<Delivery>, BrokerError> {
        Ok(self
            .fetch_batch_retained(topic, channel, max_messages, max_bytes, wait, timeout)
            .await?
            .into_deliveries())
    }

    pub async fn fetch_batch_retained(
        &self,
        topic: &str,
        channel: &str,
        max_messages: usize,
        max_bytes: usize,
        wait: Duration,
        timeout: Option<Duration>,
    ) -> Result<DeliveryBatch, BrokerError> {
        self.ensure_storage_healthy()?;
        self.ensure_management_access(topic, Some(channel))?;
        self.expire_topic_if_due(topic).await?;
        self.expire_channel_in_flight(topic, channel).await?;
        let handle = self.topic(topic)?;
        let mut wake = handle.wake.subscribe();
        let timeout = timeout.unwrap_or(self.inner.config.message_timeout);
        let max_bytes = max_bytes
            .max(1)
            .min(self.inner.delivery_budget.max_payload_bytes());
        let mut batch = self
            .reserve_deliveries(
                topic,
                Arc::clone(&handle),
                channel,
                max_messages.clamp(1, 64),
                max_bytes,
                timeout,
            )
            .await?;
        if batch.is_empty() && !wait.is_zero() {
            let _ = tokio::time::timeout(wait.min(Duration::from_secs(1)), wake.changed()).await;
            batch = self
                .reserve_deliveries(
                    topic,
                    Arc::clone(&handle),
                    channel,
                    max_messages.clamp(1, 64),
                    max_bytes,
                    timeout,
                )
                .await?;
        }
        if batch.is_empty() {
            return Ok(DeliveryBatch::new(Vec::new(), DeliveryGuard::empty()));
        }
        let bytes = batch.payload_bytes();
        let hold = self.inner.delivery_budget.acquire(bytes).await?;
        let lease = self.inner.payload_reader.retain(batch.payloads());
        let (bodies, hold) = match self
            .inner
            .payload_reader
            .read_retained(lease, Some(hold))
            .await
        {
            Ok(result) => result,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                return Ok(DeliveryBatch::new(Vec::new(), DeliveryGuard::empty()));
            }
            Err(error) => return self.observe_storage_result(Err(error.into())),
        };
        let hold = hold.expect("delivery payload read returns its byte-budget hold");
        self.expire_topic_if_due(topic).await?;
        let expired = {
            let state = handle.state.lock();
            let now = now_ns();
            batch.items.iter().any(|item| {
                state
                    .expiration_ns_for_timestamp(item.timestamp_ns)
                    .is_some_and(|deadline| deadline <= now)
            })
        };
        if expired {
            return Ok(DeliveryBatch::new(Vec::new(), DeliveryGuard::empty()));
        }
        let handle = Arc::clone(&batch.handle);
        let channel = batch.channel.clone();
        let reservations = batch.disarm();
        let deliveries = reservations
            .iter()
            .zip(bodies)
            .map(|(reservation, body)| Delivery {
                id: reservation.id,
                timestamp_ns: reservation.timestamp_ns,
                attempts: reservation.attempts,
                body,
            })
            .collect();
        let guard = DeliveryGuard::new(handle, channel, reservations, hold);
        Ok(DeliveryBatch::new(deliveries, guard))
    }

    async fn reserve_deliveries(
        &self,
        topic: &str,
        handle: Arc<TopicHandle>,
        channel: &str,
        max_messages: usize,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<ReservedBatch, BrokerError> {
        let mut batch = ReservedBatch::new(handle, channel);
        let mut loaded = None;
        for _ in 0..=max_messages {
            let (request, read_lease) = {
                let topic_lock_started = Instant::now();
                let mut topic_state = batch.handle.state.lock();
                self.inner
                    .metrics
                    .delivery_topic_lock_wait
                    .observe(topic_lock_started.elapsed());
                let _topic_lock_hold = self.inner.metrics.delivery_topic_lock_hold.timer();
                self.ensure_management_access(topic, Some(channel))?;
                let start = batch.items.len();
                let request = topic_state.reserve_batch(
                    channel,
                    &mut batch.items,
                    (max_messages, max_bytes),
                    timeout,
                    &self.inner.delivery_budget,
                    loaded.take().as_ref(),
                )?;
                let mut paths: Vec<_> = batch.items[start..]
                    .iter()
                    .map(|item| item.payload.path.as_ref().clone())
                    .collect();
                if !paths.is_empty() {
                    paths.sort_unstable();
                    paths.dedup();
                    batch
                        .path_leases
                        .push(self.inner.payload_reader.retain_paths(paths));
                }
                let Some(request) = request else { break };
                let lease = self
                    .inner
                    .payload_reader
                    .retain_paths(vec![request.segment_path().to_path_buf()]);
                (request, lease)
            };
            match self
                .inner
                .message_index_cache
                .load(request, read_lease)
                .await
            {
                Ok(page) => loaded = Some(page),
                Err(BrokerError::Io(error)) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    break
                }
                Err(error) => return self.observe_storage_result(Err(error)),
            }
        }
        Ok(batch)
    }

    pub async fn next_message(
        &self,
        topic: &str,
        channel: &str,
        timeout: Option<Duration>,
    ) -> Result<Option<Delivery>, BrokerError> {
        Ok(self
            .fetch_batch(topic, channel, 1, usize::MAX, Duration::ZERO, timeout)
            .await?
            .pop())
    }
}

struct ReservedBatch {
    handle: Arc<TopicHandle>,
    channel: String,
    items: Vec<ReservedDelivery>,
    path_leases: Vec<PathLease>,
    armed: bool,
}

impl ReservedBatch {
    fn new(handle: Arc<TopicHandle>, channel: &str) -> Self {
        Self {
            handle,
            channel: channel.to_owned(),
            items: Vec::new(),
            path_leases: Vec::new(),
            armed: true,
        }
    }

    fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    fn payload_bytes(&self) -> usize {
        self.items
            .iter()
            .map(|item| item.payload.len as usize)
            .sum()
    }

    fn payloads(&self) -> Vec<rustqueue_storage::PayloadRef> {
        self.items.iter().map(|item| item.payload.clone()).collect()
    }

    fn disarm(mut self) -> Vec<ReservedDelivery> {
        self.armed = false;
        std::mem::take(&mut self.items)
    }
}

impl Drop for ReservedBatch {
    fn drop(&mut self) {
        if self.armed && !self.items.is_empty() {
            self.handle.state.lock().cancel(&self.channel, &self.items);
            self.handle.signal();
        }
    }
}
