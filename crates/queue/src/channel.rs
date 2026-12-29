use crate::channel_store::ChannelStore;
use crate::model::ChannelStats;
use crate::BrokerError;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

// Old sessions and guards can outlive deletion of a Channel. Tokens must stay
// distinct when that Channel name is recreated and delivers the same message.
static NEXT_DELIVERY_TOKEN: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) enum ChannelCommand {
    Finish {
        position: u64,
        message_id: u64,
    },
    Requeue {
        position: u64,
        message_id: u64,
        available_at_ms: i64,
        attempts: u16,
        #[serde(default)]
        cumulative_count: Option<u64>,
    },
    Pause {
        paused: bool,
    },
    Empty {
        through_position: u64,
    },
    Evict {
        through_position: u64,
    },
    Timeout {
        cumulative_count: u64,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct ChannelCheckpoint {
    pub format: u8,
    pub name: String,
    pub barrier_position: u64,
    pub ack_floor_position: u64,
    pub acknowledged: BTreeSet<u64>,
    pub requeued_until: BTreeMap<u64, i64>,
    #[serde(default)]
    pub attempts: BTreeMap<u64, u16>,
    #[serde(default)]
    pub message_count_origin_position: Option<u64>,
    #[serde(default)]
    pub requeue_count: u64,
    #[serde(default)]
    pub timeout_count: u64,
    pub paused: bool,
    pub ephemeral: bool,
}

struct InFlight {
    id: u64,
    timestamp_ns: i64,
    deadline: Instant,
    token: u64,
    // The wire count saturates, so subtracting one cannot undo the reservation.
    previous_attempts: u16,
    _lease: Option<crate::delivery_budget::DeliveryLease>,
}

pub(crate) struct ChannelRuntime {
    pub state: ChannelState,
    pub store: Option<ChannelStore>,
    pub durable_counters: bool,
}

pub(crate) struct ChannelState {
    pub name: String,
    pub barrier_position: u64,
    pub ack_floor_position: u64,
    pub acknowledged: BTreeSet<u64>,
    pub requeued_until: BTreeMap<u64, i64>,
    pub paused: bool,
    pub ephemeral: bool,
    message_count_origin_position: u64,
    next_position: u64,
    // DPUB deadlines already live in shared Topic metadata. One rewind point
    // avoids copying every skipped deadline into each Channel's requeue state.
    deferred_scan: Option<(u64, i64)>,
    in_flight: BTreeMap<u64, InFlight>,
    in_flight_ids: HashMap<u64, u64>,
    in_flight_deadlines: BTreeSet<(Instant, u64, u64)>,
    // Only due REQs join redelivery. Its position order also covers timeout and disconnect.
    requeue_deadlines: BTreeSet<(i64, u64)>,
    redelivery: BTreeSet<u64>,
    attempts: HashMap<u64, u16>,
    max_ack_gap: usize,
    requeue_count: u64,
    timeout_count: u64,
    // Rebuilt from Topic segment ranges on open. Lost relaxed positions are
    // never reused, so this shared index needs no additional v7 persistence.
    absent_ranges: Arc<[(u64, u64)]>,
}

pub(crate) enum MessageAvailability<T, M> {
    Ready(i64, T),
    Missing(M),
    Absent,
}

pub(crate) enum NextCandidate<T, M> {
    Ready(T),
    Load(M),
    None,
}

impl ChannelState {
    pub fn new(name: String, barrier_position: u64, ephemeral: bool, max_ack_gap: usize) -> Self {
        Self {
            name,
            barrier_position,
            ack_floor_position: barrier_position,
            acknowledged: BTreeSet::new(),
            requeued_until: BTreeMap::new(),
            paused: false,
            ephemeral,
            message_count_origin_position: barrier_position,
            next_position: barrier_position.saturating_add(1),
            deferred_scan: None,
            in_flight: BTreeMap::new(),
            in_flight_ids: HashMap::new(),
            in_flight_deadlines: BTreeSet::new(),
            requeue_deadlines: BTreeSet::new(),
            redelivery: BTreeSet::new(),
            attempts: HashMap::new(),
            max_ack_gap: max_ack_gap.max(1),
            requeue_count: 0,
            timeout_count: 0,
            absent_ranges: Arc::from(Vec::new()),
        }
    }

    pub fn from_checkpoint(
        checkpoint: ChannelCheckpoint,
        max_ack_gap: usize,
    ) -> Result<Self, BrokerError> {
        let message_count_origin_position = checkpoint
            .message_count_origin_position
            .unwrap_or(checkpoint.barrier_position);
        if checkpoint.format != 7
            || checkpoint.ack_floor_position < checkpoint.barrier_position
            || message_count_origin_position > checkpoint.barrier_position
            || checkpoint
                .acknowledged
                .iter()
                .any(|&position| position <= checkpoint.ack_floor_position)
            || checkpoint.requeued_until.keys().any(|&position| {
                position <= checkpoint.ack_floor_position
                    || checkpoint.acknowledged.contains(&position)
            })
            || checkpoint
                .attempts
                .keys()
                .any(|&position| position <= checkpoint.ack_floor_position)
        {
            return Err(BrokerError::InvalidRecord(
                "invalid channel checkpoint".into(),
            ));
        }
        let next_position = checkpoint.ack_floor_position.saturating_add(1);
        let requeue_deadlines = checkpoint
            .requeued_until
            .iter()
            .map(|(&position, &until)| (until, position))
            .collect();
        let mut state = Self {
            name: checkpoint.name,
            barrier_position: checkpoint.barrier_position,
            ack_floor_position: checkpoint.ack_floor_position,
            acknowledged: checkpoint.acknowledged,
            requeued_until: checkpoint.requeued_until,
            paused: checkpoint.paused,
            ephemeral: checkpoint.ephemeral,
            message_count_origin_position,
            next_position,
            deferred_scan: None,
            in_flight: BTreeMap::new(),
            in_flight_ids: HashMap::new(),
            in_flight_deadlines: BTreeSet::new(),
            requeue_deadlines,
            redelivery: BTreeSet::new(),
            attempts: checkpoint.attempts.into_iter().collect(),
            max_ack_gap: max_ack_gap.max(1),
            requeue_count: checkpoint.requeue_count,
            timeout_count: checkpoint.timeout_count,
            absent_ranges: Arc::from(Vec::new()),
        };
        state.advance_ack_floor();
        Ok(state)
    }

    pub(crate) fn compact_recovered_dpubs(
        &mut self,
        mut available_at: impl FnMut(u64) -> Result<Option<i64>, BrokerError>,
    ) -> Result<(), BrokerError> {
        let mut cursor = std::ops::Bound::Unbounded;
        while let Some((position, until)) = self
            .requeued_until
            .range((cursor, std::ops::Bound::Unbounded))
            .next()
            .map(|(position, until)| (*position, *until))
        {
            cursor = std::ops::Bound::Excluded(position);
            // Old DPUB scans copied the immutable deadline without recording
            // a delivery attempt. Explicit REQ state keeps its own deadline.
            if !self.attempts.contains_key(&position) && available_at(position)? == Some(until) {
                self.requeued_until.remove(&position);
                self.requeue_deadlines.remove(&(until, position));
                self.redelivery.remove(&position);
            }
        }
        Ok(())
    }

    pub fn checkpoint(&self) -> ChannelCheckpoint {
        ChannelCheckpoint {
            format: 7,
            name: self.name.clone(),
            barrier_position: self.barrier_position,
            ack_floor_position: self.ack_floor_position,
            acknowledged: self.acknowledged.clone(),
            requeued_until: self.requeued_until.clone(),
            attempts: self
                .attempts
                .iter()
                .filter_map(|(&position, &attempts)| {
                    let durable_attempts = self
                        .in_flight
                        .get(&position)
                        .map_or(attempts, |flight| flight.previous_attempts);
                    (durable_attempts > 0).then_some((position, durable_attempts))
                })
                .collect(),
            message_count_origin_position: Some(self.message_count_origin_position),
            requeue_count: self.requeue_count,
            timeout_count: self.timeout_count,
            paused: self.paused,
            ephemeral: self.ephemeral,
        }
    }

    pub fn apply(&mut self, command: &ChannelCommand) {
        match *command {
            ChannelCommand::Finish { position, .. } => self.acknowledge(position),
            ChannelCommand::Requeue {
                position,
                available_at_ms,
                attempts,
                cumulative_count,
                ..
            } => {
                if position <= self.ack_floor_position || self.acknowledged.contains(&position) {
                    if let Some(count) = cumulative_count {
                        self.requeue_count = self.requeue_count.max(count);
                    }
                    return;
                }
                let already_applied = self.requeued_until.get(&position) == Some(&available_at_ms)
                    && self
                        .attempts
                        .get(&position)
                        .is_some_and(|&existing| existing >= attempts);
                self.remove_in_flight(position);
                self.redelivery.remove(&position);
                if let Some(previous) = self.requeued_until.insert(position, available_at_ms) {
                    self.requeue_deadlines.remove(&(previous, position));
                }
                self.requeue_deadlines.insert((available_at_ms, position));
                self.attempts
                    .entry(position)
                    .and_modify(|existing| *existing = (*existing).max(attempts))
                    .or_insert(attempts);
                if let Some(count) = cumulative_count {
                    self.requeue_count = self.requeue_count.max(count);
                } else if !already_applied {
                    self.requeue_count = self.requeue_count.saturating_add(1);
                }
            }
            ChannelCommand::Pause { paused } => self.paused = paused,
            ChannelCommand::Empty { through_position }
            | ChannelCommand::Evict { through_position } => {
                self.ack_floor_position = self.ack_floor_position.max(through_position);
                self.acknowledged
                    .retain(|position| *position > through_position);
                self.requeued_until
                    .retain(|position, _| *position > through_position);
                self.requeue_deadlines
                    .retain(|(_, position)| *position > through_position);
                self.attempts
                    .retain(|position, _| *position > through_position);
                let removed: Vec<_> = self
                    .in_flight
                    .range(..=through_position)
                    .map(|(&position, _)| position)
                    .collect();
                for position in removed {
                    self.remove_in_flight(position);
                }
                self.redelivery
                    .retain(|position| *position > through_position);
                if self
                    .deferred_scan
                    .is_some_and(|(first, _)| first <= through_position)
                {
                    self.deferred_scan = None;
                    self.next_position = self.ack_floor_position.saturating_add(1);
                }
                self.advance_ack_floor();
            }
            ChannelCommand::Timeout { cumulative_count } => {
                self.timeout_count = self.timeout_count.max(cumulative_count);
            }
        }
    }

    pub(crate) fn next_deferred_at_ms(&self) -> Option<i64> {
        if self.paused {
            return None;
        }
        self.deferred_scan
            .map(|(_, deadline)| deadline)
            .into_iter()
            .chain(
                self.requeue_deadlines
                    .first()
                    .map(|&(deadline, _)| deadline),
            )
            .min()
    }

    pub fn next_candidate<T, M>(
        &mut self,
        now_ms: i64,
        last_position: u64,
        available_at: impl Fn(u64) -> MessageAvailability<T, M>,
    ) -> NextCandidate<T, M> {
        if self.paused {
            return NextCandidate::None;
        }
        if let Some((first, until)) = self.deferred_scan {
            if until <= now_ms {
                self.next_position = self
                    .next_position
                    .min(first.max(self.ack_floor_position.saturating_add(1)));
                self.deferred_scan = None;
            }
        }
        while let Some(&(until, position)) = self.requeue_deadlines.first() {
            if until > now_ms {
                break;
            }
            self.requeue_deadlines.pop_first();
            self.redelivery.insert(position);
        }
        let mut cursor = std::ops::Bound::Unbounded;
        while let Some(position) = self
            .redelivery
            .range((cursor, std::ops::Bound::Unbounded))
            .next()
            .copied()
        {
            cursor = std::ops::Bound::Excluded(position);
            if position <= self.ack_floor_position || self.acknowledged.contains(&position) {
                self.redelivery.remove(&position);
                self.requeued_until.remove(&position);
                self.attempts.remove(&position);
                continue;
            }
            if self.is_absent(position) {
                self.redelivery.remove(&position);
                self.requeued_until.remove(&position);
                self.attempts.remove(&position);
                self.advance_ack_floor();
                continue;
            }
            // A backwards wall-clock adjustment can make a promoted REQ future again.
            if let Some(&until) = self
                .requeued_until
                .get(&position)
                .filter(|until| **until > now_ms)
            {
                self.redelivery.remove(&position);
                self.requeue_deadlines.insert((until, position));
                continue;
            }
            match available_at(position) {
                MessageAvailability::Ready(available, value) if available <= now_ms => {
                    self.redelivery.remove(&position);
                    self.requeued_until.remove(&position);
                    return NextCandidate::Ready(value);
                }
                MessageAvailability::Missing(request) => return NextCandidate::Load(request),
                MessageAvailability::Absent => {
                    self.acknowledge(position);
                }
                MessageAvailability::Ready(..) => {}
            }
        }
        while self.next_position <= last_position {
            if let Some(end) = self.absent_range_end(self.next_position) {
                self.advance_ack_floor();
                let Some(after) = end.checked_add(1) else {
                    break;
                };
                self.next_position = self.next_position.max(after);
                continue;
            }
            if self.present_distance(self.next_position) > self.max_ack_gap as u64 {
                return NextCandidate::None;
            }
            let position = self.next_position;
            if position <= self.ack_floor_position
                || self.acknowledged.contains(&position)
                || self.in_flight.contains_key(&position)
                || self.redelivery.contains(&position)
                || self.requeued_until.contains_key(&position)
            {
                let Some(next) = position.checked_add(1) else {
                    break;
                };
                self.next_position = next;
                continue;
            }
            let (available, value) = match available_at(position) {
                MessageAvailability::Ready(available, value) => (available, value),
                MessageAvailability::Missing(request) => return NextCandidate::Load(request),
                MessageAvailability::Absent => {
                    self.acknowledge(position);
                    let Some(next) = position.checked_add(1) else {
                        break;
                    };
                    self.next_position = self.next_position.max(next);
                    continue;
                }
            };
            let next = position.checked_add(1);
            if let Some(next) = next {
                self.next_position = next;
            }
            if available > now_ms {
                self.deferred_scan = Some(match self.deferred_scan {
                    Some((first, until)) => (first.min(position), until.min(available)),
                    None => (position, available),
                });
                if next.is_none() {
                    break;
                }
                continue;
            }
            return NextCandidate::Ready(value);
        }
        NextCandidate::None
    }

    pub fn set_absent_ranges(&mut self, ranges: Arc<[(u64, u64)]>) {
        debug_assert!(ranges
            .windows(2)
            .all(|pair| pair[0].0 <= pair[0].1 && pair[0].1 < pair[1].0));
        debug_assert!(ranges.last().is_none_or(|range| range.0 <= range.1));
        debug_assert!(self
            .in_flight
            .keys()
            .all(|position| !position_in_ranges(&ranges, *position)));
        self.acknowledged
            .retain(|position| !position_in_ranges(&ranges, *position));
        self.redelivery
            .retain(|position| !position_in_ranges(&ranges, *position));
        self.requeued_until
            .retain(|position, _| !position_in_ranges(&ranges, *position));
        self.requeue_deadlines
            .retain(|(_, position)| !position_in_ranges(&ranges, *position));
        self.attempts
            .retain(|position, _| !position_in_ranges(&ranges, *position));
        self.absent_ranges = ranges;
        self.advance_ack_floor();
    }

    pub fn recovered_position_high_watermark(&self) -> u64 {
        self.ack_floor_position
            .max(self.acknowledged.last().copied().unwrap_or(0))
            .max(
                self.requeued_until
                    .last_key_value()
                    .map_or(0, |(position, _)| *position),
            )
            .max(self.attempts.keys().copied().max().unwrap_or(0))
    }

    #[cfg(test)]
    pub fn reserve(&mut self, position: u64, id: u64, timeout: Duration) -> (u64, u16) {
        let (token, attempts, _) = self.reserve_timestamped(position, id, 0, timeout, None);
        (token, attempts)
    }

    pub fn reserve_timestamped(
        &mut self,
        position: u64,
        id: u64,
        timestamp_ns: i64,
        timeout: Duration,
        lease: Option<crate::delivery_budget::DeliveryLease>,
    ) -> (u64, u16, bool) {
        let token = NEXT_DELIVERY_TOKEN.fetch_add(1, Ordering::Relaxed);
        let attempts = self.attempts.entry(position).or_insert(0);
        let previous_attempts = *attempts;
        *attempts = attempts.saturating_add(1);
        let deadline = saturating_instant_add(Instant::now(), timeout);
        self.in_flight.insert(
            position,
            InFlight {
                id,
                timestamp_ns,
                deadline,
                token,
                previous_attempts,
                _lease: lease,
            },
        );
        self.in_flight_deadlines.insert((deadline, position, token));
        self.in_flight_ids.insert(id, position);
        (token, *attempts, previous_attempts == u16::MAX)
    }

    pub fn cancel(&mut self, position: u64, token: u64) {
        if let Some(previous_attempts) = self
            .in_flight
            .get(&position)
            .filter(|flight| flight.token == token)
            .map(|flight| flight.previous_attempts)
        {
            self.remove_in_flight(position);
            self.redelivery.insert(position);
            if previous_attempts == 0 {
                self.attempts.remove(&position);
            } else {
                self.attempts.insert(position, previous_attempts);
            }
        }
    }

    pub fn defer_candidate(&mut self, position: u64) {
        self.redelivery.insert(position);
    }

    pub fn in_flight_position(&self, id: u64) -> Option<u64> {
        self.in_flight_ids.get(&id).copied()
    }

    pub fn in_flight_token_at(&self, position: u64) -> Option<u64> {
        self.in_flight.get(&position).map(|flight| flight.token)
    }

    pub fn in_flight_position_with_token(&self, id: u64, token: u64) -> Option<u64> {
        let position = self.in_flight_position(id)?;
        self.in_flight
            .get(&position)
            .is_some_and(|flight| flight.token == token)
            .then_some(position)
    }

    pub fn in_flight_timestamp(&self, id: u64, token: Option<u64>) -> Option<i64> {
        let position = self.in_flight_position(id)?;
        self.in_flight.get(&position).and_then(|flight| {
            token
                .is_none_or(|token| flight.token == token)
                .then_some(flight.timestamp_ns)
        })
    }

    pub fn is_unacknowledged(&self, position: u64) -> bool {
        position > self.ack_floor_position && !self.acknowledged.contains(&position)
    }

    pub fn delivery_attempts(&self, position: u64) -> u16 {
        self.attempts.get(&position).copied().unwrap_or_default()
    }

    pub fn next_requeue_count(&self) -> u64 {
        self.requeue_count.saturating_add(1)
    }

    pub fn touch(&mut self, position: u64, timeout: Duration) -> bool {
        self.touch_until(position, saturating_instant_add(Instant::now(), timeout))
    }

    pub fn touch_until(&mut self, position: u64, deadline: Instant) -> bool {
        let Some(flight) = self.in_flight.get(&position) else {
            return false;
        };
        self.in_flight_deadlines
            .remove(&(flight.deadline, position, flight.token));
        let token = flight.token;
        self.in_flight
            .get_mut(&position)
            .expect("in-flight delivery remains present")
            .deadline = deadline;
        self.in_flight_deadlines.insert((deadline, position, token));
        true
    }

    pub fn release(&mut self, position: u64) {
        if self.remove_in_flight(position) {
            self.redelivery.insert(position);
        }
    }

    pub fn release_all(&mut self) -> usize {
        let positions: Vec<_> = self.in_flight.keys().copied().collect();
        let count = positions.len();
        for position in positions {
            self.remove_in_flight(position);
            self.redelivery.insert(position);
        }
        count
    }

    fn expired_positions(&self, now: Instant) -> Vec<u64> {
        self.in_flight_deadlines
            .range(..=(now, u64::MAX, u64::MAX))
            .map(|(_, position, _)| *position)
            .collect()
    }

    fn has_expired_in_flight(&self, now: Instant) -> bool {
        self.in_flight_deadlines
            .first()
            .is_some_and(|(deadline, _, _)| *deadline <= now)
    }

    fn expire_positions(&mut self, positions: &[u64]) {
        for position in positions {
            self.remove_in_flight(*position);
            self.redelivery.insert(*position);
        }
    }

    pub fn first_in_flight_position(&self) -> Option<u64> {
        self.in_flight
            .first_key_value()
            .map(|(&position, _)| position)
    }

    pub fn stats(
        &self,
        last_position: u64,
        scheduled_without_requeues: u64,
        now_ms: i64,
    ) -> ChannelStats {
        let (depth, in_flight_count, deferred_count, ack_gap) =
            self.metric_counts(last_position, scheduled_without_requeues, now_ms);
        ChannelStats {
            name: self.name.clone(),
            depth,
            message_count: last_position.saturating_sub(self.message_count_origin_position),
            in_flight_count,
            deferred_count,
            requeue_count: self.requeue_count,
            timeout_count: self.timeout_count,
            paused: self.paused,
            ephemeral: self.ephemeral,
            ack_cursor: self.ack_floor_position,
            ack_gap,
        }
    }

    pub fn metric_counts(
        &self,
        last_position: u64,
        scheduled_without_requeues: u64,
        now_ms: i64,
    ) -> (u64, u64, u64, u64) {
        let total = last_position
            .saturating_sub(self.ack_floor_position)
            .saturating_sub(
                self.absent_count(self.ack_floor_position.saturating_add(1), last_position),
            );
        let requeued_count = self
            .requeued_until
            .iter()
            .filter(|(position, until)| {
                **until > now_ms && self.is_outstanding(**position, last_position)
            })
            .count() as u64;
        (
            total.saturating_sub(self.acknowledged.len() as u64),
            self.in_flight.len() as u64,
            scheduled_without_requeues.saturating_add(requeued_count),
            self.acknowledged.len() as u64,
        )
    }

    pub(crate) fn scheduled_count_in_range(&self, first: u64, last: u64, now_ms: i64) -> u64 {
        let first = first.max(self.ack_floor_position.saturating_add(1));
        if first > last || last <= self.ack_floor_position {
            return 0;
        }
        let acknowledged = self
            .acknowledged
            .range(first..=last)
            .filter(|position| !self.is_absent(**position))
            .count() as u64;
        let in_flight = self
            .in_flight
            .range(first..=last)
            .filter(|(position, _)| !self.is_absent(**position))
            .count() as u64;
        // Legacy checkpoints can contain DPUB scan deadlines. Exclude these
        // and any overlapping explicit REQ deadline from the Topic count.
        let requeued = self
            .requeued_until
            .range(first..=last)
            .filter(|(position, until)| **until > now_ms && self.is_outstanding(**position, last))
            .count() as u64;
        last.saturating_sub(first)
            .saturating_add(1)
            .saturating_sub(self.absent_count(first, last))
            .saturating_sub(acknowledged)
            .saturating_sub(in_flight)
            .saturating_sub(requeued)
    }

    fn is_outstanding(&self, position: u64, last_position: u64) -> bool {
        position > self.ack_floor_position
            && position <= last_position
            && !self.is_absent(position)
            && !self.acknowledged.contains(&position)
            && !self.in_flight.contains_key(&position)
    }

    fn acknowledge(&mut self, position: u64) {
        self.remove_in_flight(position);
        self.redelivery.remove(&position);
        if let Some(until) = self.requeued_until.remove(&position) {
            self.requeue_deadlines.remove(&(until, position));
        }
        self.attempts.remove(&position);
        if position <= self.ack_floor_position {
            return;
        }
        self.acknowledged.insert(position);
        self.advance_ack_floor();
    }

    fn advance_ack_floor(&mut self) {
        loop {
            let next = self.ack_floor_position.saturating_add(1);
            if next == self.ack_floor_position {
                break;
            }
            if let Some(end) = self.absent_range_end(next) {
                self.ack_floor_position = end;
                continue;
            }
            if self.acknowledged.remove(&next) {
                self.ack_floor_position = next;
                continue;
            }
            break;
        }
        self.next_position = self
            .next_position
            .max(self.ack_floor_position.saturating_add(1));
    }

    fn is_absent(&self, position: u64) -> bool {
        self.absent_range_end(position).is_some()
    }

    fn absent_range_end(&self, position: u64) -> Option<u64> {
        let index = self
            .absent_ranges
            .partition_point(|(_, end)| *end < position);
        self.absent_ranges
            .get(index)
            .filter(|(start, _)| position >= *start)
            .map(|(_, end)| *end)
    }

    fn absent_count(&self, first: u64, last: u64) -> u64 {
        if first > last {
            return 0;
        }
        let start = self.absent_ranges.partition_point(|(_, end)| *end < first);
        self.absent_ranges[start..]
            .iter()
            .take_while(|(start, _)| *start <= last)
            .map(|(range_first, range_last)| {
                let overlap_first = first.max(*range_first);
                let overlap_last = last.min(*range_last);
                if overlap_first <= overlap_last {
                    overlap_last.saturating_sub(overlap_first).saturating_add(1)
                } else {
                    0
                }
            })
            .fold(0u64, u64::saturating_add)
    }

    fn present_distance(&self, position: u64) -> u64 {
        position
            .saturating_sub(self.ack_floor_position)
            .saturating_sub(self.absent_count(self.ack_floor_position.saturating_add(1), position))
    }

    fn remove_in_flight(&mut self, position: u64) -> bool {
        let Some(delivery) = self.in_flight.remove(&position) else {
            return false;
        };
        self.in_flight_deadlines
            .remove(&(delivery.deadline, position, delivery.token));
        self.in_flight_ids.remove(&delivery.id);
        true
    }
}

pub(crate) fn saturating_instant_add(base: Instant, duration: Duration) -> Instant {
    if let Some(deadline) = base.checked_add(duration) {
        return deadline;
    }
    let mut low = 0u64;
    let mut high = duration.as_secs();
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if base.checked_add(Duration::from_secs(mid)).is_some() {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    base.checked_add(Duration::from_secs(low)).unwrap_or(base)
}

fn position_in_ranges(ranges: &[(u64, u64)], position: u64) -> bool {
    let index = ranges.partition_point(|(_, end)| *end < position);
    ranges
        .get(index)
        .is_some_and(|(start, _)| position >= *start)
}

impl ChannelRuntime {
    pub fn has_expired_in_flight(&self) -> bool {
        self.state.has_expired_in_flight(Instant::now())
    }

    pub fn expire_in_flight(&mut self) -> Result<usize, BrokerError> {
        let positions = self.state.expired_positions(Instant::now());
        if positions.is_empty() {
            return Ok(0);
        }
        let cumulative_count = self
            .state
            .timeout_count
            .saturating_add(positions.len() as u64);
        if self.durable_counters {
            let command = ChannelCommand::Timeout { cumulative_count };
            if let Some(store) = self.store.as_mut() {
                store.append(&command)?;
            }
            self.state.expire_positions(&positions);
            self.state.apply(&command);
        } else {
            self.state.expire_positions(&positions);
            self.state.timeout_count = cumulative_count;
        }
        if let Some(store) = self.store.as_mut() {
            store.checkpoint_if_needed(&self.state)?;
        }
        Ok(positions.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Availability = MessageAvailability<u64, u64>;

    #[test]
    fn requeue_order_survives_new_deadlines_recovery_and_clock_changes() {
        let mut channel = ChannelState::new("workers".into(), 0, false, 16);
        for (position, until) in [(1, 20), (2, 10), (3, 20), (2, 30)] {
            channel.apply(&ChannelCommand::Requeue {
                position,
                message_id: position,
                available_at_ms: until,
                attempts: 1,
                cumulative_count: None,
            });
        }
        let mut channel = ChannelState::from_checkpoint(channel.checkpoint(), 16).unwrap();
        let ready = |position| Availability::Ready(0, position);
        assert!(matches!(
            channel.next_candidate(10, 4, ready),
            NextCandidate::Ready(4)
        ));
        assert!(matches!(
            channel.next_candidate(20, 4, ready),
            NextCandidate::Ready(1)
        ));
        assert!(matches!(
            channel.next_candidate(15, 4, ready),
            NextCandidate::None
        ));
        assert!(matches!(
            channel.next_candidate(20, 4, ready),
            NextCandidate::Ready(3)
        ));
        channel.apply(&ChannelCommand::Empty {
            through_position: 4,
        });
        assert!(matches!(
            channel.next_candidate(30, 4, ready),
            NextCandidate::None
        ));
    }

    #[test]
    fn deferred_scan_window_stays_compact_and_preserves_requeue_after_recovery() {
        let last = 65_536;
        let availability =
            |position| Availability::Ready(if position == last { 150 } else { 200 }, position);
        let mut channel = ChannelState::new("workers".into(), 0, false, last as usize);
        assert!(matches!(
            channel.next_candidate(100, last, availability),
            NextCandidate::None
        ));
        let checkpoint = serde_json::to_vec(&channel.checkpoint()).unwrap();
        assert!(
            checkpoint.len() < 1024,
            "scanning DPUB must not expand the Channel checkpoint: {} bytes",
            checkpoint.len()
        );
        let mut channel = ChannelState::from_checkpoint(
            serde_json::from_slice(&checkpoint).unwrap(),
            last as usize,
        )
        .unwrap();
        assert!(matches!(
            channel.next_candidate(100, last, availability),
            NextCandidate::None
        ));
        assert!(matches!(
            channel.next_candidate(150, last, availability),
            NextCandidate::Ready(position) if position == last
        ));
        channel.reserve(last, last, Duration::from_secs(30));
        channel.apply(&ChannelCommand::Requeue {
            position: last,
            message_id: last,
            available_at_ms: 250,
            attempts: 1,
            cumulative_count: Some(1),
        });
        let mut channel =
            ChannelState::from_checkpoint(channel.checkpoint(), last as usize).unwrap();
        assert!(matches!(
            channel.next_candidate(150, last, availability),
            NextCandidate::None
        ));
        for position in 1..last {
            assert!(matches!(
                channel.next_candidate(200, last, availability),
                NextCandidate::Ready(candidate) if candidate == position
            ));
            channel.reserve(position, position, Duration::from_secs(30));
            channel.apply(&ChannelCommand::Finish {
                position,
                message_id: position,
            });
        }
        assert!(matches!(
            channel.next_candidate(249, last, availability),
            NextCandidate::None
        ));
        assert!(matches!(
            channel.next_candidate(250, last, availability),
            NextCandidate::Ready(position) if position == last
        ));
        assert_eq!(channel.reserve(last, last, Duration::from_secs(30)).1, 2);
        channel.apply(&ChannelCommand::Finish {
            position: last,
            message_id: last,
        });
        let stats = channel.stats(last, 0, 250);
        assert_eq!(
            (stats.ack_cursor, stats.depth, stats.requeue_count),
            (last, 0, 1)
        );
    }

    #[test]
    fn deferred_scan_rewinds_across_a_cache_miss_and_empty() {
        let mut channel = ChannelState::new("workers".into(), 10, false, 8);
        assert!(matches!(
            channel.next_candidate(0, 14, |position| match position {
                11 => Availability::Ready(30, position),
                12 => Availability::Missing(position),
                _ => panic!("scan must stop at the cache miss"),
            }),
            NextCandidate::Load(12)
        ));
        assert!(matches!(
            channel.next_candidate(35, 14, |position| match position {
                11 => Availability::Ready(30, position),
                _ => panic!("due message must be revisited before the missing page"),
            }),
            NextCandidate::Ready(11)
        ));
        channel.reserve(11, 11, Duration::from_secs(30));
        channel.apply(&ChannelCommand::Finish {
            position: 11,
            message_id: 11,
        });
        assert!(matches!(
            channel.next_candidate(35, 14, |position| match position {
                12 => Availability::Ready(40, position),
                13 => Availability::Ready(0, position),
                _ => panic!("scan must stop at the ready message"),
            }),
            NextCandidate::Ready(13)
        ));
        channel.apply(&ChannelCommand::Empty {
            through_position: 13,
        });
        assert!(matches!(
            channel.next_candidate(45, 14, |position| {
                assert_eq!(position, 14);
                Availability::Ready(0, position)
            }),
            NextCandidate::Ready(14)
        ));
    }

    #[test]
    fn recovered_position_gaps_do_not_consume_the_ack_window() {
        let mut channel = ChannelState::new("workers".into(), 0, false, 2);
        channel.set_absent_ranges(Arc::from(vec![(2, 10)]));
        let stats = channel.stats(11, 0, i64::MAX);
        assert_eq!(stats.depth, 2);
        assert_eq!(stats.message_count, 11);

        assert!(matches!(
            channel.next_candidate(0, 11, |position| match position {
                1 | 11 => Availability::Ready(0, position),
                _ => panic!("known gaps must not be looked up"),
            }),
            NextCandidate::Ready(1)
        ));
        channel.reserve(1, 100, Duration::from_secs(30));
        assert!(matches!(
            channel.next_candidate(0, 11, |position| match position {
                1 | 11 => Availability::Ready(0, position),
                _ => panic!("known gaps must not be looked up"),
            }),
            NextCandidate::Ready(11)
        ));
        channel.reserve(11, 110, Duration::from_secs(30));
        channel.apply(&ChannelCommand::Finish {
            position: 11,
            message_id: 110,
        });
        channel.apply(&ChannelCommand::Finish {
            position: 1,
            message_id: 100,
        });

        let stats = channel.stats(11, 0, i64::MAX);
        assert_eq!(stats.ack_cursor, 11);
        assert_eq!(stats.ack_gap, 0);
        assert_eq!(stats.depth, 0);
    }

    #[test]
    fn cancelling_an_unhanded_delivery_restores_attempt_count() {
        let mut channel = ChannelState::new("workers".into(), 0, false, 16);
        let (token, attempts) = channel.reserve(1, 10, Duration::from_secs(30));
        assert_eq!(attempts, 1);
        channel.cancel(1, token);
        assert_eq!(channel.delivery_attempts(1), 0);

        let (_, attempts) = channel.reserve(1, 10, Duration::from_secs(30));
        assert_eq!(attempts, 1);
    }

    #[test]
    fn removing_one_delivery_preserves_other_in_flight_id_lookups() {
        let mut channel = ChannelState::new("workers".into(), 0, false, 16);
        channel.reserve(1, 10, Duration::from_secs(30));
        channel.reserve(2, 20, Duration::from_secs(30));

        channel.apply(&ChannelCommand::Finish {
            position: 1,
            message_id: 10,
        });

        assert_eq!(channel.in_flight_position(10), None);
        assert_eq!(channel.in_flight_position(20), Some(2));
    }

    #[test]
    fn in_flight_expiry_uses_a_monotonic_deadline() {
        let mut channel = ChannelState::new("workers".into(), 0, false, 16);
        channel.reserve(1, 10, Duration::ZERO);
        let mut runtime = ChannelRuntime {
            state: channel,
            store: None,
            durable_counters: true,
        };
        assert_eq!(runtime.expire_in_flight().unwrap(), 1);
        let channel = runtime.state;
        assert_eq!(channel.in_flight_position(10), None);
        assert_eq!(channel.stats(1, 0, i64::MAX).timeout_count, 1);
    }

    #[test]
    fn in_flight_deadline_index_tracks_touch_and_finish() {
        let mut channel = ChannelState::new("workers".into(), 0, false, 16);
        channel.reserve(1, 10, Duration::from_secs(60));
        channel.reserve(2, 20, Duration::from_secs(60));

        let now = Instant::now();
        assert!(channel.touch_until(1, now - Duration::from_secs(1)));
        assert_eq!(channel.expired_positions(now), vec![1]);

        channel.apply(&ChannelCommand::Finish {
            position: 1,
            message_id: 10,
        });
        assert!(channel.expired_positions(now).is_empty());
    }

    #[test]
    fn cumulative_counters_and_message_count_survive_checkpoint_and_empty() {
        let mut channel = ChannelState::new("workers".into(), 0, false, 16);
        channel.reserve(1, 10, Duration::ZERO);
        let mut runtime = ChannelRuntime {
            state: channel,
            store: None,
            durable_counters: true,
        };
        runtime.state.apply(&ChannelCommand::Requeue {
            position: 1,
            message_id: 10,
            available_at_ms: 0,
            attempts: 1,
            cumulative_count: Some(1),
        });
        runtime.state.reserve(2, 11, Duration::ZERO);
        runtime.expire_in_flight().unwrap();
        runtime.state.apply(&ChannelCommand::Empty {
            through_position: 2,
        });
        let current = runtime.state.stats(2, 0, i64::MAX);
        assert_eq!(current.message_count, 2);
        assert_eq!(current.requeue_count, 1);
        assert_eq!(current.timeout_count, 1);

        let recovered = ChannelState::from_checkpoint(runtime.state.checkpoint(), 16).unwrap();
        let restarted = recovered.stats(4, 0, i64::MAX);
        assert_eq!(restarted.message_count, 4);
        assert_eq!(restarted.requeue_count, 1);
        assert_eq!(restarted.timeout_count, 1);
    }

    #[test]
    fn legacy_checkpoint_starts_monotonic_count_at_its_persisted_barrier() {
        let checkpoint: ChannelCheckpoint = serde_json::from_value(serde_json::json!({
            "format": 7,
            "name": "workers",
            "barrier_position": 5,
            "ack_floor_position": 5,
            "acknowledged": [],
            "requeued_until": {},
            "paused": false,
            "ephemeral": false
        }))
        .unwrap();
        let mut state = ChannelState::from_checkpoint(checkpoint, 16).unwrap();
        assert_eq!(state.stats(7, 0, i64::MAX).message_count, 2);
        state.apply(&ChannelCommand::Empty {
            through_position: 7,
        });
        assert_eq!(state.stats(7, 0, i64::MAX).message_count, 2);
    }

    #[test]
    fn partial_evict_rewinds_deferred_scan_and_delivers_surviving_dpubs() {
        let max_ack_gap = 4;
        let mut channel = ChannelState::new("workers".into(), 0, false, max_ack_gap);
        let availability = |position| match position {
            1 | 2 => Availability::Ready(500, position),
            _ => Availability::Ready(0, position),
        };
        assert!(matches!(
            channel.next_candidate(100, 3, availability),
            NextCandidate::Ready(3)
        ));
        channel.reserve(3, 30, Duration::from_secs(30));
        channel.apply(&ChannelCommand::Finish {
            position: 3,
            message_id: 30,
        });

        // Partial eviction clears pos 1 while pos 2 remains deferred inside (ack_floor, next_position).
        channel.apply(&ChannelCommand::Evict {
            through_position: 1,
        });
        assert!(matches!(
            channel.next_candidate(500, 3, availability),
            NextCandidate::Ready(2)
        ));
        channel.reserve(2, 20, Duration::from_secs(30));
        channel.apply(&ChannelCommand::Finish {
            position: 2,
            message_id: 20,
        });
        assert_eq!(channel.ack_floor_position, 3);

        // Channel continues making progress well past max_ack_gap.
        for pos in 4..=(4 + max_ack_gap as u64 + 4) {
            assert!(matches!(
                channel.next_candidate(500, pos, availability),
                NextCandidate::Ready(candidate) if candidate == pos
            ));
            channel.reserve(pos, pos * 10, Duration::from_secs(30));
            channel.apply(&ChannelCommand::Finish {
                position: pos,
                message_id: pos * 10,
            });
        }
    }

    #[test]
    fn checkpoint_excludes_volatile_in_flight_attempts() {
        let mut channel = ChannelState::new("workers".into(), 0, false, 16);
        let (_, attempts_1) = channel.reserve(1, 10, Duration::from_secs(30));
        assert_eq!(attempts_1, 1);

        let (_, attempts_2) = channel.reserve(2, 20, Duration::from_secs(30));
        assert_eq!(attempts_2, 1);
        channel.apply(&ChannelCommand::Requeue {
            position: 2,
            message_id: 20,
            available_at_ms: 0,
            attempts: 1,
            cumulative_count: Some(1),
        });
        let (_, attempts_2_second) = channel.reserve(2, 20, Duration::from_secs(30));
        assert_eq!(attempts_2_second, 2);

        let checkpoint = channel.checkpoint();
        assert!(!checkpoint.attempts.contains_key(&1));
        assert_eq!(checkpoint.attempts.get(&2), Some(&1));

        let mut recovered = ChannelState::from_checkpoint(checkpoint, 16).unwrap();
        assert_eq!(recovered.reserve(1, 10, Duration::from_secs(30)).1, 1);
        assert_eq!(recovered.reserve(2, 20, Duration::from_secs(30)).1, 2);
    }

    #[test]
    fn saturating_instant_add_handles_duration_max_without_panicking() {
        let mut channel = ChannelState::new("workers".into(), 0, false, 16);
        let now = Instant::now();
        assert!(saturating_instant_add(now, Duration::MAX) >= now);
        channel.reserve(1, 10, Duration::MAX);
        assert!(channel.touch(1, Duration::MAX));
        assert!(!channel.has_expired_in_flight(Instant::now()));
    }
}
