use crate::delivery_budget::{DeliveryHold, DeliveryLease};
use crate::model::ReservedDelivery;
use crate::topic::TopicHandle;
use std::collections::HashMap;
use std::sync::Arc;

pub struct DeliveryGuard {
    handle: Option<Arc<TopicHandle>>,
    channel: String,
    reservations: Vec<ReservedDelivery>,
    positions: Option<HashMap<u64, usize>>,
    _hold: Option<DeliveryHold>,
}

impl DeliveryGuard {
    pub(crate) fn new(
        handle: Arc<TopicHandle>,
        channel: String,
        reservations: Vec<ReservedDelivery>,
        hold: DeliveryHold,
    ) -> Self {
        // Avoid building an index on the common small-batch path, but keep
        // per-message token lookups and handoffs linear overall on large fetches.
        let positions = (reservations.len() > crate::broker::DEFAULT_FETCH_MESSAGES).then(|| {
            reservations
                .iter()
                .enumerate()
                .map(|(index, item)| (item.id, index))
                .collect()
        });
        Self {
            handle: Some(handle),
            channel,
            reservations,
            positions,
            _hold: Some(hold),
        }
    }

    pub(crate) fn empty() -> Self {
        Self {
            handle: None,
            channel: String::new(),
            reservations: Vec::new(),
            positions: None,
            _hold: None,
        }
    }

    pub fn accept(&mut self, id: u64) {
        let _ = self.accept_with_token(id);
    }

    pub fn accept_with_token(&mut self, id: u64) -> Option<u64> {
        self.accept_with_lease(id).map(|(token, _lease)| token)
    }

    /// Transfers the consumer's metadata hold together with the delivery token.
    /// Keep the lease until FIN/REQ completion, timeout, or disconnect cleanup.
    pub fn accept_with_lease(&mut self, id: u64) -> Option<(u64, DeliveryLease)> {
        let index = self.position(id)?;
        let reservation = self.reservations.swap_remove(index);
        if let Some(positions) = &mut self.positions {
            positions.remove(&id);
            if let Some(moved) = self.reservations.get(index) {
                positions.insert(moved.id, index);
            }
        }
        Some((reservation.token, reservation.lease))
    }

    fn position(&self, id: u64) -> Option<usize> {
        match &self.positions {
            Some(positions) => positions.get(&id).copied(),
            None => self
                .reservations
                .iter()
                .position(|reservation| reservation.id == id),
        }
    }

    pub fn token(&self, id: u64) -> Option<u64> {
        self.position(id)
            .map(|index| self.reservations[index].token)
    }

    /// True for a pending reservation after all 65,535 representable attempts
    /// have already been made. The final allowed attempt itself returns false.
    pub fn attempts_exhausted(&self, id: u64) -> bool {
        self.position(id)
            .is_some_and(|index| self.reservations[index].attempts_exhausted)
    }

    pub fn accept_all(&mut self) {
        self.reservations.clear();
        self.positions = None;
    }
}

impl Default for DeliveryGuard {
    fn default() -> Self {
        Self::empty()
    }
}

impl Drop for DeliveryGuard {
    fn drop(&mut self) {
        if self.reservations.is_empty() {
            return;
        }
        if let Some(handle) = &self.handle {
            handle
                .state
                .lock()
                .cancel(&self.channel, &self.reservations);
            handle.signal();
        }
    }
}
