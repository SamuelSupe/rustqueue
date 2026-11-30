use super::*;
use crate::model::{BrokerStats, QueueAggregateStats, TopicStats};

impl Broker {
    /// Settles timed-out reservations and reads exact queue stats on a blocking worker.
    pub async fn settled_filtered_stats(
        &self,
        topic: Option<String>,
        channel: Option<String>,
    ) -> Result<BrokerStats, BrokerError> {
        let broker = self.clone();
        self.storage_task(move || {
            broker.expire_in_flight_blocking()?;
            broker.filtered_stats(topic.as_deref(), channel.as_deref())
        })
        .await
    }

    /// Settles timeouts and collects the aggregate and requested metric series on a blocking worker.
    pub async fn settled_metrics_stats(
        &self,
        detailed: bool,
        max_series: usize,
    ) -> Result<BrokerStats, BrokerError> {
        let broker = self.clone();
        self.storage_task(move || {
            broker.expire_in_flight_blocking()?;
            broker.metrics_stats(detailed, max_series)
        })
        .await
    }

    /// Returns an exact snapshot, or a storage error if deferred metadata cannot
    /// be read. Integrity errors also isolate the Broker through storage health.
    pub fn stats(&self) -> Result<BrokerStats, BrokerError> {
        self.filtered_stats(None, None)
    }

    pub fn filtered_stats(
        &self,
        topic: Option<&str>,
        channel: Option<&str>,
    ) -> Result<BrokerStats, BrokerError> {
        let mut topics = self.observe_storage_result(self.topic_stats(topic))?;
        if let Some(channel) = channel {
            for topic in &mut topics {
                topic.channels.retain(|candidate| candidate.name == channel);
            }
        }
        topics.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(self.snapshot(topics))
    }

    pub fn metrics_stats(
        &self,
        detailed: bool,
        max_series: usize,
    ) -> Result<BrokerStats, BrokerError> {
        let handles: Vec<_> = self.inner.topics.read().values().cloned().collect();
        let mut aggregate = QueueAggregateStats::default();
        let mut topics = Vec::new();
        let mut remaining = max_series;
        for handle in handles {
            let _commit_gate = handle.commit_gate.lock();
            let topic = handle.state.lock();
            let mut stats = self.observe_storage_result(topic.stats())?;
            aggregate.add_topic(&stats);
            if detailed && remaining >= 6 {
                remaining = remaining.saturating_sub(6);
                let channel_limit = remaining / 4;
                stats.channels.truncate(channel_limit);
                remaining = remaining.saturating_sub(stats.channels.len().saturating_mul(4));
                topics.push(stats);
            }
        }
        topics.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(BrokerStats {
            aggregate,
            ..self.snapshot(topics)
        })
    }

    fn topic_stats(&self, topic: Option<&str>) -> Result<Vec<TopicStats>, BrokerError> {
        let handles: Vec<_> = match topic {
            Some(name) => self
                .inner
                .topics
                .read()
                .get(name)
                .cloned()
                .into_iter()
                .collect(),
            None => self.inner.topics.read().values().cloned().collect(),
        };
        handles
            .into_iter()
            .map(|topic| {
                let _commit_gate = topic.commit_gate.lock();
                topic.state.lock().stats()
            })
            .collect()
    }

    fn snapshot(&self, topics: Vec<TopicStats>) -> BrokerStats {
        let mut aggregate = QueueAggregateStats::default();
        for topic in &topics {
            aggregate.add_topic(topic);
        }
        BrokerStats {
            io_uring_enabled: self.inner.config.io_uring_enabled,
            publish_group_commit: self.inner.publish_groups.stats(),
            channel_group_commit: self.inner.channel_groups.stats(),
            latency: self.inner.metrics.snapshot(),
            delivery_budget: self.inner.delivery_budget.snapshot(),
            ttl_discarded_messages: self
                .inner
                .metrics
                .ttl_discarded_messages
                .load(Ordering::Relaxed),
            aggregate,
            topics,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn stats_waiting_on_storage_leave_the_single_runtime_thread_available() {
        let root = tempdir().unwrap();
        let broker = Broker::open(BrokerConfig {
            data_path: root.path().into(),
            ..BrokerConfig::default()
        })
        .unwrap();
        let topic = broker.get_or_create_topic("events").unwrap();
        let (held, ready) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let _guard = topic.state.lock();
            held.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(3)).unwrap();
        });
        ready.recv().unwrap();
        let mut stats = std::pin::pin!(broker.settled_filtered_stats(None, None));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(stats.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        release.send(()).unwrap();
        assert_eq!(stats.await.unwrap().aggregate.topic_count, 1);
        writer.join().unwrap();
    }

    #[tokio::test]
    async fn filtered_stats_only_return_the_requested_topic_and_channel() {
        let root = tempdir().unwrap();
        let broker = Broker::open(BrokerConfig {
            data_path: root.path().into(),
            ..BrokerConfig::default()
        })
        .unwrap();
        broker.create_channel("events", "workers").await.unwrap();
        broker.create_channel("events", "audit").await.unwrap();
        broker.create_channel("other", "workers").await.unwrap();

        let stats = broker
            .filtered_stats(Some("events"), Some("workers"))
            .unwrap();
        assert_eq!(stats.aggregate.topic_count, 1);
        assert_eq!(stats.aggregate.channel_count, 1);
        assert_eq!(stats.topics.len(), 1);
        assert_eq!(stats.topics[0].name, "events");
        assert_eq!(stats.topics[0].channels.len(), 1);
        assert_eq!(stats.topics[0].channels[0].name, "workers");

        assert!(broker
            .filtered_stats(Some("missing"), None)
            .unwrap()
            .topics
            .is_empty());
    }

    #[test]
    fn detailed_topic_metrics_reserve_all_six_topic_series() {
        let root = tempdir().unwrap();
        let broker = Broker::open(BrokerConfig {
            data_path: root.path().into(),
            ..BrokerConfig::default()
        })
        .unwrap();
        broker.get_or_create_topic("events").unwrap();

        assert!(broker.metrics_stats(true, 5).unwrap().topics.is_empty());
        assert_eq!(broker.metrics_stats(true, 6).unwrap().topics.len(), 1);
    }
}
