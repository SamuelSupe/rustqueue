use super::group_commit::{copy_error, is_storage_error, TopicWorkerPool};
use super::{Broker, BrokerError, BrokerInner};
use crate::model::ChannelGroupCommitStats;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

const QUEUE_CAPACITY: usize = 1024;

pub(super) enum ChannelOperation {
    Finish {
        id: u64,
        require_in_flight: bool,
        token: Option<u64>,
    },
    Requeue {
        id: u64,
        available_at_ms: i64,
        token: Option<u64>,
    },
}

pub(super) struct ChannelGroups(TopicWorkerPool<ChannelRequest>);

struct ChannelRequest {
    channel: Arc<str>,
    operation: ChannelOperation,
    enqueued_at: Instant,
    reply: oneshot::Sender<Result<(), BrokerError>>,
}

struct PendingChannel {
    reply: oneshot::Sender<Result<(), BrokerError>>,
}

impl ChannelGroups {
    pub(super) fn new(max_workers: usize, idle_timeout: Duration) -> Self {
        Self(TopicWorkerPool::new(max_workers, idle_timeout))
    }

    pub(super) async fn submit(
        &self,
        broker: &Broker,
        topic: &str,
        channel: Arc<str>,
        operation: ChannelOperation,
    ) -> Result<(), BrokerError> {
        let sender = self.0.sender(
            broker,
            topic,
            QUEUE_CAPACITY.max(broker.inner.config.channel_group_max_requests),
            BrokerError::ChannelWorkerLimit,
            run_worker,
        )?;
        let (reply, result) = oneshot::channel();
        sender
            .send(ChannelRequest {
                channel,
                operation,
                enqueued_at: Instant::now(),
                reply,
            })
            .await
            .map_err(|_| BrokerError::StorageUnavailable)?;
        result.await.map_err(|_| BrokerError::StorageUnavailable)?
    }

    pub(super) fn retire_topic(&self, topic: &str) -> bool {
        self.0.retire_topic(topic)
    }

    fn retire_worker(&self, topic: &str, worker_id: u64) -> bool {
        self.0.retire_worker(topic, worker_id)
    }

    pub(super) fn stats(&self) -> ChannelGroupCommitStats {
        let s = self.0.snapshot();
        ChannelGroupCommitStats {
            commits: s.commits,
            requests: s.requests,
            max_batch_requests: s.max_batch_requests,
            active_workers: s.active_workers,
            retired_workers: s.retired_workers,
            rejected_workers: s.rejected_workers,
        }
    }
}

impl Broker {
    fn commit_channel_group(&self, topic: &str, worker_id: u64, requests: Vec<ChannelRequest>) {
        if let Err(error) = self.ensure_storage_healthy() {
            fail_requests(requests, &error);
            return;
        }
        let handle = match self.topic(topic) {
            Ok(handle) => handle,
            Err(error) => {
                if matches!(
                    error,
                    BrokerError::InvalidTopic | BrokerError::TopicNotFound
                ) {
                    self.inner.channel_groups.retire_worker(topic, worker_id);
                }
                fail_requests(requests, &error);
                return;
            }
        };
        let _channel_commit_gate = handle.channel_commit_gate.lock();
        let mut topic_state = handle.state.lock();
        if let Err(error) = self.ensure_storage_healthy() {
            fail_requests(requests, &error);
            return;
        }
        if topic_state.is_deleted() {
            drop(topic_state);
            self.inner.channel_groups.retire_worker(topic, worker_id);
            fail_requests(requests, &BrokerError::TopicNotFound);
            return;
        }
        let mut pending = Vec::with_capacity(requests.len());
        let mut touched = BTreeSet::new();
        let mut requests = requests.into_iter();

        while let Some(request) = requests.next() {
            let ChannelRequest {
                channel,
                operation,
                enqueued_at,
                reply,
            } = request;
            self.inner
                .metrics
                .channel_group_commit_wait
                .observe(enqueued_at.elapsed());
            if let Err(error) = self.ensure_management_access(topic, Some(channel.as_ref())) {
                let _ = reply.send(Err(error));
                continue;
            }
            let result = match operation {
                ChannelOperation::Finish {
                    id,
                    require_in_flight,
                    token,
                } => topic_state.finish_buffered(channel.as_ref(), id, require_in_flight, token),
                ChannelOperation::Requeue {
                    id,
                    available_at_ms,
                    token,
                } => topic_state.requeue_buffered(channel.as_ref(), id, available_at_ms, token),
            };
            match result {
                Ok(()) => {
                    touched.insert(channel);
                    pending.push(PendingChannel { reply });
                }
                Err(error) if is_storage_error(&error) => {
                    self.observe_storage_result::<()>(Err(copy_error(&error)))
                        .ok();
                    let _ = reply.send(Err(copy_error(&error)));
                    fail_pending(pending);
                    fail_requests(requests, &BrokerError::StorageUnavailable);
                    return;
                }
                Err(error) => {
                    let _ = reply.send(Err(error));
                }
            }
        }
        if pending.is_empty() {
            return;
        }

        rustqueue_storage::crash_failpoint("channel_group_after_append_before_fsync");
        let syncs = match topic_state.prepare_channel_wal_syncs(touched.iter()) {
            Ok(syncs) => syncs,
            Err(error) => {
                self.observe_storage_result::<()>(Err(copy_error(&error)))
                    .ok();
                fail_pending(pending);
                return;
            }
        };
        // Delivery reservations only need the Topic state lock. The Channel
        // gate above keeps WAL/checkpoint writers serialized during this fsync.
        drop(topic_state);
        let sync_result = {
            let _timer = self.inner.metrics.channel_fsync.timer();
            self.inner
                .sync_backend
                .sync_data(syncs)
                .map_err(BrokerError::from)
        };
        if let Err(error) = sync_result {
            handle
                .state
                .lock()
                .mark_channel_wal_sync_failed(touched.iter());
            self.observe_storage_result::<()>(Err(copy_error(&error)))
                .ok();
            fail_pending(pending);
            return;
        }
        let snapshots = {
            let topic_state = handle.state.lock();
            match topic_state.prepare_channel_checkpoints(touched.iter()) {
                Ok(snapshots) => snapshots,
                Err(error) => {
                    self.observe_storage_result::<()>(Err(copy_error(&error)))
                        .ok();
                    fail_pending(pending);
                    return;
                }
            }
        };
        if !snapshots.is_empty() {
            // Write and fsync checkpoint files outside handle.state.lock() while
            // channel_commit_gate serializes durable Channel WAL/checkpoint mutations.
            for (_, path, checkpoint) in &snapshots {
                if let Err(error) = crate::channel_store::write_checkpoint(path, checkpoint) {
                    handle
                        .state
                        .lock()
                        .mark_channel_wal_sync_failed(touched.iter());
                    self.observe_storage_result::<()>(Err(copy_error(&error)))
                        .ok();
                    fail_pending(pending);
                    return;
                }
            }
            let reset_names: Vec<_> = snapshots
                .iter()
                .map(|(name, _, _)| Arc::clone(name))
                .collect();
            let mut topic_state = handle.state.lock();
            if let Err(error) = topic_state.reset_channel_wals_after_checkpoint(reset_names.iter())
            {
                self.observe_storage_result::<()>(Err(copy_error(&error)))
                    .ok();
                fail_pending(pending);
                return;
            }
        }
        rustqueue_storage::crash_failpoint("channel_group_after_fsync_before_reply");
        self.inner.channel_groups.0.record(pending.len());
        handle.signal();
        for pending in pending {
            let _ = pending.reply.send(Ok(()));
        }
    }
}

async fn run_worker(
    broker: Weak<BrokerInner>,
    topic: String,
    worker_id: u64,
    idle_timeout: Duration,
    mut receiver: mpsc::Receiver<ChannelRequest>,
) {
    loop {
        let first = match tokio::time::timeout(idle_timeout, receiver.recv()).await {
            Ok(Some(request)) => request,
            Ok(None) => return,
            Err(_) => {
                let Some(inner) = broker.upgrade() else {
                    return;
                };
                if inner.channel_groups.0.retire_idle(&topic, worker_id) {
                    return;
                }
                continue;
            }
        };
        let Some(inner) = broker.upgrade() else {
            return;
        };
        let requests = collect_group(
            first,
            &mut receiver,
            inner.config.channel_group_max_requests,
            inner.config.channel_group_delay,
        )
        .await;
        let worker_broker = Broker { inner };
        let worker_topic = topic.clone();
        if tokio::task::spawn_blocking(move || {
            worker_broker.commit_channel_group(&worker_topic, worker_id, requests)
        })
        .await
        .is_err()
        {
            if let Some(inner) = broker.upgrade() {
                inner.storage_healthy.store(false, Ordering::Release);
            }
            return;
        }
    }
}

async fn collect_group(
    first: ChannelRequest,
    receiver: &mut mpsc::Receiver<ChannelRequest>,
    max_requests: usize,
    coalesce_delay: Duration,
) -> Vec<ChannelRequest> {
    let deadline = tokio::time::Instant::from_std(crate::channel::saturating_instant_add(
        Instant::now(),
        coalesce_delay,
    ));
    let mut requests = vec![first];
    loop {
        if requests.len() >= max_requests {
            return requests;
        }
        let next = match receiver.try_recv() {
            Ok(request) => Some(request),
            Err(mpsc::error::TryRecvError::Disconnected) => None,
            Err(mpsc::error::TryRecvError::Empty) if coalesce_delay.is_zero() => None,
            Err(mpsc::error::TryRecvError::Empty) => {
                tokio::time::timeout_at(deadline, receiver.recv())
                    .await
                    .ok()
                    .flatten()
            }
        };
        let Some(next) = next else {
            return requests;
        };
        requests.push(next);
    }
}

fn fail_pending(pending: Vec<PendingChannel>) {
    for pending in pending {
        let _ = pending.reply.send(Err(BrokerError::StorageUnavailable));
    }
}

fn fail_requests(requests: impl IntoIterator<Item = ChannelRequest>, error: &BrokerError) {
    for request in requests {
        let _ = request.reply.send(Err(copy_error(error)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> ChannelRequest {
        let (reply, _) = oneshot::channel();
        ChannelRequest {
            channel: "workers".into(),
            operation: ChannelOperation::Finish {
                id: 1,
                require_in_flight: true,
                token: None,
            },
            enqueued_at: Instant::now(),
            reply,
        }
    }

    #[tokio::test]
    async fn group_size_is_bounded() {
        let (sender, mut receiver) = mpsc::channel(4);
        for _ in 0..4 {
            sender.send(request()).await.unwrap();
        }
        let first = receiver.recv().await.unwrap();
        assert_eq!(
            collect_group(first, &mut receiver, 3, Duration::ZERO)
                .await
                .len(),
            3
        );
        assert!(receiver.try_recv().is_ok());
    }

    #[tokio::test]
    async fn group_collects_requests_arriving_anytime_within_the_window() {
        let (sender, mut receiver) = mpsc::channel(8);
        sender.send(request()).await.unwrap();
        sender.send(request()).await.unwrap();
        let first = receiver.recv().await.unwrap();
        let collector = tokio::spawn(async move {
            collect_group(first, &mut receiver, 8, Duration::from_secs(1)).await
        });
        tokio::task::yield_now().await;
        sender.send(request()).await.unwrap();
        assert_eq!(collector.await.unwrap().len(), 3);
    }
}
