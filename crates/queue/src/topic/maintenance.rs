use super::*;
use crate::eviction::{self, ProtectiveEviction};
use crate::model::TopicStats;
use rustqueue_storage::ScrubTarget;
use std::collections::BTreeSet;
use std::sync::Arc;

pub(crate) struct PreparedTtlDiscard {
    pub through_position: u64,
    pub messages: u64,
    pub channels: Vec<Arc<str>>,
}

impl Topic {
    pub fn empty_channel(&mut self, channel: &str) -> Result<(), BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        self.persist_channel(
            channel,
            ChannelCommand::Empty {
                through_position: self.last_position(),
            },
        )
    }

    pub fn empty_topic(&mut self) -> Result<(), BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        let through = self.last_position();
        let has_durable_channels = self.has_durable_channels();
        let channels: Vec<_> = self.channels.keys().cloned().collect();
        for channel in channels {
            self.persist_channel(
                &channel,
                ChannelCommand::Empty {
                    through_position: through,
                },
            )?;
        }
        if !has_durable_channels {
            self.set_unrouted_from_position(Some(self.manifest.next_position))?;
        }
        Ok(())
    }

    pub fn set_channel_paused(&mut self, channel: &str, paused: bool) -> Result<(), BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        self.persist_channel(channel, ChannelCommand::Pause { paused })
    }

    pub fn stats(&self) -> Result<TopicStats, BrokerError> {
        let last = self.deliverable_position;
        let now_ms = now_ms();
        let (segment_count, segment_bytes) = self.log.storage_usage();
        let pending_sync = self.pending_sync();
        let channels: Vec<_> = self
            .channels
            .values()
            .map(|channel| &channel.state)
            .collect();
        let mut scheduled = vec![0u64; channels.len()];
        self.messages
            .for_each_deferred_range(now_ms, last, |first, last| {
                for (channel, count) in channels.iter().zip(&mut scheduled) {
                    *count =
                        count.saturating_add(channel.scheduled_count_in_range(first, last, now_ms));
                }
            })?;
        let mut channels: Vec<_> = channels
            .into_iter()
            .zip(scheduled)
            .map(|(channel, count)| channel.stats(last, count, now_ms))
            .collect();
        channels.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(TopicStats {
            name: self.name.clone(),
            paused: self.manifest.paused,
            delivery_mode: self.manifest.delivery_mode,
            message_ttl_seconds: self.manifest.message_ttl_seconds,
            ttl_discarded_messages: self.manifest.ttl_discarded_messages,
            published_count: self.published_count,
            message_count: self
                .messages
                .count_after_position(self.manifest.expired_through_position),
            segment_count,
            segment_bytes,
            last_durable_position: self.durable_position,
            unsynced_messages: pending_sync.map_or(0, |pending| pending.messages),
            unsynced_bytes: pending_sync.map_or(0, |pending| pending.bytes),
            sync_lag_ms: pending_sync.map_or(0, |pending| {
                pending.since.elapsed().as_millis().min(u64::MAX as u128) as u64
            }),
            channels,
        })
    }

    pub fn oldest_message_timestamp(&self) -> Option<i64> {
        self.messages.oldest_timestamp_ns()
    }

    pub fn protective_evict_oldest(
        &mut self,
        audit_directory: &Path,
        retained_paths: &BTreeSet<PathBuf>,
    ) -> Result<Option<ProtectiveEviction>, BrokerError> {
        if self.manifest.deleted || self.messages.total_count() == 0 {
            return Ok(None);
        }
        let mut boundary = self
            .log
            .oldest_inactive_boundary_retaining(retained_paths)?;
        if boundary.is_none() {
            // Only seal the active segment if there are no older sealed segments
            // blocked by reader leases and the active segment itself is unleased.
            let segments = self.log.segment_paths()?;
            let oldest_is_current = segments
                .first()
                .is_some_and(|path| path == self.log.current_segment_path());
            if !oldest_is_current || retained_paths.contains(self.log.current_segment_path()) {
                return Ok(None);
            }
            self.seal_log()?;
            boundary = self
                .log
                .oldest_inactive_boundary_retaining(retained_paths)?;
        }
        let Some((segment, through_index)) = boundary else {
            return Ok(None);
        };
        let Some((first_position, through_position, messages)) =
            self.messages.eviction_range(through_index)
        else {
            return Ok(None);
        };
        let report = ProtectiveEviction {
            topic: self.name.clone(),
            first_position,
            through_position,
            messages,
            segment: segment.clone(),
            created_at_ms: now_ms().max(0) as u64,
        };
        store_atomic(&self.manifest_path, &self.manifest)?;
        eviction::write_intent(audit_directory, &report)?;
        if !self.has_durable_channels() {
            let retained_from = self
                .unrouted_start_position()?
                .max(through_position.saturating_add(1))
                .min(self.manifest.next_position);
            self.set_unrouted_from_position(Some(retained_from))?;
        }
        let channels: Vec<_> = self.channels.keys().cloned().collect();
        for channel in channels {
            self.persist_channel(&channel, ChannelCommand::Evict { through_position })?;
        }
        if self
            .log
            .purge_prefix_retaining(through_index, retained_paths)?
            == 0
        {
            return Err(BrokerError::InvalidRecord(
                "protective eviction found no removable segment".into(),
            ));
        }
        self.remove_purged_messages()?;
        Ok(Some(report))
    }

    pub fn compact(
        &mut self,
        bootstrap_retention: Duration,
        retained_paths: &BTreeSet<PathBuf>,
        retained_message_ids: &BTreeSet<u64>,
    ) -> Result<usize, BrokerError> {
        if self.manifest.deleted {
            return Ok(0);
        }
        let cutoff =
            now_ns().saturating_sub(bootstrap_retention.as_nanos().min(i64::MAX as u128) as i64);
        let bootstrap_from = self
            .messages
            .retain_from_timestamp(cutoff, self.manifest.next_position)
            .max(self.manifest.expired_through_position.saturating_add(1));
        let channel_from = self
            .channels
            .values()
            .filter(|channel| !channel.state.ephemeral)
            .map(|channel| channel.state.ack_floor_position.saturating_add(1))
            .min();
        let channel_from = match channel_from {
            Some(position) => position,
            None => self.unrouted_start_position()?,
        };
        let in_flight_from = self
            .channels
            .values()
            .filter_map(|channel| channel.state.first_in_flight_position())
            .min()
            .unwrap_or(self.manifest.next_position);
        let outbox_from = self
            .messages
            .retain_from_ids(retained_message_ids, self.manifest.next_position);
        let retain_from = bootstrap_from
            .min(channel_from)
            .min(in_flight_from)
            .min(outbox_from);
        if self
            .messages
            .active_last_position()
            .is_some_and(|position| position < retain_from)
            && !retained_paths.contains(self.log.current_segment_path())
            && self
                .messages
                .first_purge_path(retain_from)
                .is_none_or(|path| !retained_paths.contains(path))
        {
            self.seal_log()?;
        }
        let through_index = self.messages.purge_through_log_index(retain_from);
        let Some(through_index) = through_index else {
            return Ok(0);
        };
        if self
            .messages
            .first_purge_path(retain_from)
            .is_some_and(|path| retained_paths.contains(path))
        {
            return Ok(0);
        }
        // The manifest position must reach disk before its source segments are
        // removed, otherwise an empty topic could reuse positions after restart.
        store_atomic(&self.manifest_path, &self.manifest)?;
        let removed = self
            .log
            .purge_prefix_retaining(through_index, retained_paths)?;
        if removed > 0 {
            self.remove_purged_messages()?;
        }
        Ok(removed)
    }

    pub fn prepare_ttl_discard(
        &mut self,
        now_ns: i64,
        max_messages: u64,
    ) -> Result<Option<PreparedTtlDiscard>, BrokerError> {
        if self.manifest.deleted {
            return Ok(None);
        }
        let Some(ttl_seconds) = self.policy().ttl_seconds() else {
            return Ok(None);
        };
        let ttl_ns = ttl_seconds
            .saturating_mul(1_000_000_000)
            .min(i64::MAX as u64) as i64;
        let cutoff_ns = now_ns.saturating_sub(ttl_ns);
        let Some((through_position, messages)) = self.messages.through_timestamp_after(
            self.manifest.expired_through_position,
            cutoff_ns,
            max_messages.max(1),
        )?
        else {
            return Ok(None);
        };
        let channels: Vec<Arc<str>> = self.channels.keys().cloned().map(Arc::from).collect();
        for channel in &channels {
            self.persist_channel_buffered(channel, ChannelCommand::Evict { through_position })?;
        }
        Ok(Some(PreparedTtlDiscard {
            through_position,
            messages,
            channels,
        }))
    }

    pub fn commit_ttl_discard(
        &mut self,
        through_position: u64,
        messages: u64,
    ) -> Result<(), BrokerError> {
        if through_position <= self.manifest.expired_through_position {
            return Ok(());
        }
        let mut manifest = self.manifest.clone();
        manifest.expired_through_position = through_position;
        manifest.ttl_discarded_messages = manifest.ttl_discarded_messages.saturating_add(messages);
        if !self.has_durable_channels() {
            manifest.unrouted_from_position = Some(
                manifest
                    .unrouted_from_position
                    .unwrap_or(1)
                    .max(through_position.saturating_add(1))
                    .min(manifest.next_position),
            );
        }
        store_atomic(&self.manifest_path, &manifest)?;
        self.manifest = manifest;
        Ok(())
    }

    pub fn scrub_targets(&self) -> Result<Vec<ScrubTarget>, BrokerError> {
        Ok(self.log.scrub_targets(false)?)
    }

    pub fn sync(&mut self) -> Result<(), BrokerError> {
        if self.manifest.deleted {
            return Ok(());
        }
        self.log.sync()?;
        self.mark_durable_through(self.last_position());
        self.checkpoint_channels()?;
        store_atomic(&self.manifest_path, &self.manifest)?;
        Ok(())
    }

    pub fn expire_in_flight(&mut self) -> Result<usize, BrokerError> {
        if self.manifest.deleted {
            return Ok(0);
        }
        self.channels
            .values_mut()
            .try_fold(0usize, |total, channel| {
                Ok(total.saturating_add(channel.expire_in_flight()?))
            })
    }

    pub fn expire_channel_in_flight(&mut self, channel: &str) -> Result<usize, BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        self.channels
            .get_mut(channel)
            .ok_or(BrokerError::ChannelNotFound)?
            .expire_in_flight()
    }

    pub fn has_expired_in_flight(&self) -> bool {
        self.channels
            .values()
            .any(|channel| channel.has_expired_in_flight())
    }

    pub fn channel_has_expired_in_flight(&self, channel: &str) -> Result<bool, BrokerError> {
        Ok(self
            .channels
            .get(channel)
            .ok_or(BrokerError::ChannelNotFound)?
            .has_expired_in_flight())
    }

    pub fn checkpoint_channels(&mut self) -> Result<(), BrokerError> {
        if self.manifest.deleted {
            return Ok(());
        }
        for runtime in self.channels.values_mut() {
            if let Some(store) = runtime.store.as_mut() {
                store.checkpoint(&runtime.state)?;
            }
        }
        Ok(())
    }

    pub fn mark_deleted(&mut self) -> Result<(), BrokerError> {
        self.manifest.deleted = true;
        store_atomic(&self.manifest_path, &self.manifest)?;
        Ok(())
    }

    fn remove_purged_messages(&mut self) -> Result<(), BrokerError> {
        let existing: BTreeSet<_> = self.log.segment_paths()?.into_iter().collect();
        self.messages.remove_missing_paths(&existing);
        let last = self.manifest.next_position.saturating_sub(1);
        self.position_gaps = Arc::from(self.messages.position_gaps(last));
        for channel in self.channels.values_mut() {
            if channel.state.ephemeral {
                channel
                    .state
                    .set_absent_ranges(Arc::clone(&self.position_gaps));
            }
        }
        Ok(())
    }
}
