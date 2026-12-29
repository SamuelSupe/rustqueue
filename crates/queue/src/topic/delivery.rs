use super::*;
use crate::channel::{MessageAvailability, NextCandidate};
use crate::model::ReservedDelivery;
use crate::topic::index::{LoadedPage, Lookup, PageRequest};
use std::time::Instant;

impl Topic {
    pub(crate) fn next_deferred_at_ms(&self, channel: &str) -> Option<i64> {
        if self.manifest.paused {
            return None;
        }
        self.channels.get(channel)?.state.next_deferred_at_ms()
    }

    pub fn reserve_batch(
        &mut self,
        channel_name: &str,
        reserved: &mut Vec<ReservedDelivery>,
        (max_messages, mut remaining_bytes): (usize, usize),
        timeout: Duration,
        budget: &crate::delivery_budget::DeliveryBudget,
        loaded: Option<&LoadedPage>,
    ) -> Result<Option<PageRequest>, BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        if self.manifest.paused {
            return Ok(None);
        }
        let ttl_ns = self
            .policy()
            .ttl_seconds()
            .map(|seconds| seconds.saturating_mul(1_000_000_000).min(i64::MAX as u64) as i64);
        let now_ns = ttl_ns.map(|_| now_ns());
        let last = self.deliverable_position;
        let messages = &self.messages;
        let channel = self
            .channels
            .get_mut(channel_name)
            .ok_or(BrokerError::ChannelNotFound)?;
        while reserved.len() < max_messages {
            let candidate =
                channel.state.next_candidate(now_ms(), last, |position| {
                    match messages.lookup_with_page(position, loaded) {
                        Lookup::Found(message) => {
                            MessageAvailability::Ready(message.available_at_ms, message)
                        }
                        Lookup::Load(request) => MessageAvailability::Missing(request),
                        Lookup::Absent => MessageAvailability::Absent,
                    }
                });
            let message = match candidate {
                NextCandidate::Ready(message) => message,
                NextCandidate::Load(request) => return Ok(Some(request)),
                NextCandidate::None => break,
            };
            let position = message.position;
            if let (Some(ttl_ns), Some(now_ns)) = (ttl_ns, now_ns) {
                if message.timestamp_ns.saturating_add(ttl_ns) <= now_ns {
                    channel.state.defer_candidate(position);
                    break;
                }
            }
            let next_bytes = message.payload.len as usize;
            if !reserved.is_empty() && next_bytes > remaining_bytes {
                channel.state.defer_candidate(position);
                break;
            }
            let Some(lease) = budget.try_reserve_message() else {
                channel.state.defer_candidate(position);
                break;
            };
            let (token, attempts, attempts_exhausted) = channel.state.reserve_timestamped(
                position,
                message.id,
                message.timestamp_ns,
                timeout,
                Some(lease.clone()),
            );
            remaining_bytes = remaining_bytes.saturating_sub(next_bytes);
            reserved.push(ReservedDelivery {
                position,
                id: message.id,
                timestamp_ns: message.timestamp_ns,
                attempts,
                attempts_exhausted,
                token,
                lease,
                payload: message.payload,
            });
        }
        Ok(None)
    }

    pub fn cancel(&mut self, channel: &str, reservations: &[ReservedDelivery]) {
        if let Some(channel) = self.channels.get_mut(channel) {
            for reservation in reservations {
                channel
                    .state
                    .cancel(reservation.position, reservation.token);
            }
        }
    }

    pub fn is_channel_ephemeral(&self, channel: &str) -> Result<bool, BrokerError> {
        Ok(self
            .channels
            .get(channel)
            .ok_or(BrokerError::ChannelNotFound)?
            .state
            .ephemeral)
    }

    pub fn are_reservations_valid(
        &self,
        channel: &str,
        items: &[ReservedDelivery],
        now_ns: Option<i64>,
    ) -> bool {
        if self.manifest.deleted {
            return false;
        }
        let Some(runtime) = self.channels.get(channel) else {
            return false;
        };
        let ttl_ns = self
            .policy()
            .ttl_seconds()
            .map(|seconds| seconds.saturating_mul(1_000_000_000).min(i64::MAX as u64) as i64);
        let now = ttl_ns.map(|_| now_ns.unwrap_or_else(rustqueue_telemetry::now_ns));
        items.iter().all(|item| {
            runtime
                .state
                .in_flight_token_at(item.position)
                .is_some_and(|token| token == item.token)
                && match (ttl_ns, now) {
                    (Some(ttl), Some(now)) => item.timestamp_ns.saturating_add(ttl) > now,
                    _ => true,
                }
        })
    }

    pub fn finish(
        &mut self,
        channel: &str,
        id: u64,
        require_in_flight: bool,
    ) -> Result<(), BrokerError> {
        let command = self.finish_command(channel, id, require_in_flight, None)?;
        self.persist_channel(channel, command)
    }

    pub fn finish_buffered(
        &mut self,
        channel: &str,
        id: u64,
        require_in_flight: bool,
        token: Option<u64>,
    ) -> Result<(), BrokerError> {
        let command = self.finish_command(channel, id, require_in_flight, token)?;
        self.persist_channel_buffered(channel, command)
    }

    fn finish_command(
        &self,
        channel: &str,
        id: u64,
        require_in_flight: bool,
        token: Option<u64>,
    ) -> Result<ChannelCommand, BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        let position = if require_in_flight {
            let state = &self
                .channels
                .get(channel)
                .ok_or(BrokerError::ChannelNotFound)?
                .state;
            if state
                .in_flight_timestamp(id, token)
                .and_then(|timestamp| self.expiration_ns_for_timestamp(timestamp))
                .is_some_and(|expires_at| expires_at <= now_ns())
            {
                return Err(BrokerError::MessageNotInFlight);
            }
            match token {
                Some(token) => state.in_flight_position_with_token(id, token),
                None => state.in_flight_position(id),
            }
            .ok_or(BrokerError::MessageNotInFlight)?
        } else {
            self.position_by_id(id)?
                .ok_or(BrokerError::MessageNotFound)?
        };
        Ok(ChannelCommand::Finish {
            position,
            message_id: id,
        })
    }

    pub fn requeue_buffered(
        &mut self,
        channel: &str,
        id: u64,
        available_at_ms: i64,
        token: Option<u64>,
    ) -> Result<(), BrokerError> {
        let command = self.requeue_command(channel, id, available_at_ms, token)?;
        self.persist_channel_buffered(channel, command)
    }

    fn requeue_command(
        &self,
        channel: &str,
        id: u64,
        available_at_ms: i64,
        token: Option<u64>,
    ) -> Result<ChannelCommand, BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        let runtime = self
            .channels
            .get(channel)
            .ok_or(BrokerError::ChannelNotFound)?;
        if runtime
            .state
            .in_flight_timestamp(id, token)
            .and_then(|timestamp| self.expiration_ns_for_timestamp(timestamp))
            .is_some_and(|expires_at| expires_at <= now_ns())
        {
            return Err(BrokerError::MessageNotInFlight);
        }
        let position = match token {
            Some(token) => runtime.state.in_flight_position_with_token(id, token),
            None => runtime.state.in_flight_position(id),
        }
        .ok_or(BrokerError::MessageNotInFlight)?;
        let attempts = runtime.state.delivery_attempts(position);
        Ok(ChannelCommand::Requeue {
            position,
            message_id: id,
            available_at_ms,
            attempts,
            cumulative_count: runtime
                .durable_counters
                .then(|| runtime.state.next_requeue_count()),
        })
    }

    pub fn touch(&mut self, channel: &str, id: u64, timeout: Duration) -> Result<(), BrokerError> {
        self.touch_with_token(channel, id, None, timeout)
    }

    pub fn touch_with_token(
        &mut self,
        channel: &str,
        id: u64,
        token: Option<u64>,
        timeout: Duration,
    ) -> Result<(), BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        let expired = self
            .channels
            .get(channel)
            .ok_or(BrokerError::ChannelNotFound)?
            .state
            .in_flight_timestamp(id, token)
            .and_then(|timestamp| self.expiration_ns_for_timestamp(timestamp))
            .is_some_and(|expires_at| expires_at <= now_ns());
        if expired {
            return Err(BrokerError::MessageNotInFlight);
        }
        let channel = self
            .channels
            .get_mut(channel)
            .expect("validated channel remains present");
        let position = match token {
            Some(token) => channel.state.in_flight_position_with_token(id, token),
            None => channel.state.in_flight_position(id),
        }
        .ok_or(BrokerError::MessageNotInFlight)?;
        if channel.state.touch(position, timeout) {
            Ok(())
        } else {
            Err(BrokerError::MessageNotInFlight)
        }
    }

    pub fn touch_deliveries_with_tokens(
        &mut self,
        channel: &str,
        deliveries: &[(u64, u64)],
        timeout: Duration,
    ) -> Result<(), BrokerError> {
        if self.manifest.deleted {
            return Err(BrokerError::TopicNotFound);
        }
        let expires_at = self
            .channels
            .get(channel)
            .ok_or(BrokerError::ChannelNotFound)?;
        if deliveries.iter().any(|(id, token)| {
            expires_at
                .state
                .in_flight_timestamp(*id, Some(*token))
                .and_then(|timestamp| self.expiration_ns_for_timestamp(timestamp))
                .is_some_and(|expires_at| expires_at <= now_ns())
        }) {
            return Err(BrokerError::MessageNotInFlight);
        }
        let channel = self
            .channels
            .get_mut(channel)
            .expect("validated channel remains present");
        let positions: Vec<_> = deliveries
            .iter()
            .map(|(id, token)| {
                channel
                    .state
                    .in_flight_position_with_token(*id, *token)
                    .ok_or(BrokerError::MessageNotInFlight)
            })
            .collect::<Result<_, _>>()?;
        let deadline = crate::channel::saturating_instant_add(Instant::now(), timeout);
        for position in positions {
            let touched = channel.state.touch_until(position, deadline);
            debug_assert!(touched);
        }
        Ok(())
    }

    pub fn release(&mut self, channel: &str, ids: &[u64]) {
        let Some(channel) = self.channels.get_mut(channel) else {
            return;
        };
        for id in ids {
            if let Some(position) = channel.state.in_flight_position(*id) {
                channel.state.release(position);
            }
        }
    }

    pub fn release_with_tokens(&mut self, channel: &str, deliveries: &[(u64, u64)]) {
        let Some(channel) = self.channels.get_mut(channel) else {
            return;
        };
        for (id, token) in deliveries {
            if let Some(position) = channel.state.in_flight_position_with_token(*id, *token) {
                channel.state.release(position);
            }
        }
    }

    pub fn release_all(&mut self) -> usize {
        self.channels
            .values_mut()
            .map(|channel| channel.state.release_all())
            .sum()
    }

    pub fn message_is_unacknowledged(
        &self,
        channel: &str,
        id: u64,
    ) -> Result<Option<bool>, BrokerError> {
        if self.manifest.deleted {
            return Ok(None);
        }
        let Some(position) = self.position_by_id(id)? else {
            return Ok(None);
        };
        Ok(self
            .channels
            .get(channel)
            .map(|runtime| runtime.state.is_unacknowledged(position)))
    }

    fn position_by_id(&self, id: u64) -> Result<Option<u64>, BrokerError> {
        self.messages.position_by_id(id)
    }
}
