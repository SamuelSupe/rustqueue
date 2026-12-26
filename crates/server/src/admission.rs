use crate::metrics::Metrics;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const PERMIT_BYTES: usize = 4096;
const RECORD_FIXED_BYTES: usize = rustqueue_storage::HEADER_LEN + 4;
const MESSAGE_WORKING_BYTES: usize = 128;

#[derive(Clone, Copy)]
pub enum PublishShape {
    Single,
    Multi,
}

pub struct PublishAdmission {
    permits: Arc<Semaphore>,
    metrics: Arc<Metrics>,
    storage_ready: AtomicBool,
}

pub struct ConnectionBudget {
    permits: Arc<Semaphore>,
}

pub struct PublishReservation {
    bytes: usize,
    publish_metrics: bool,
    metrics: Arc<Metrics>,
    node: OwnedSemaphorePermit,
    connection: Option<OwnedSemaphorePermit>,
}

impl PublishReservation {
    pub fn shrink(&mut self, new_bytes: usize) {
        if new_bytes >= self.bytes {
            return;
        }
        let target_units = units(new_bytes);
        let current_node = self.node.num_permits();
        if current_node > target_units {
            let _ = self.node.split(current_node - target_units);
        }
        if let Some(conn) = &mut self.connection {
            let current_conn = conn.num_permits();
            if current_conn > target_units {
                let _ = conn.split(current_conn - target_units);
            }
        }
        if self.publish_metrics {
            self.metrics
                .publish_inflight_bytes
                .fetch_sub((self.bytes - new_bytes) as i64, Ordering::Relaxed);
        }
        self.bytes = new_bytes;
    }

    pub fn try_grow(
        &mut self,
        admission: &PublishAdmission,
        connection: Option<&ConnectionBudget>,
        new_total_bytes: usize,
    ) -> bool {
        if new_total_bytes <= self.bytes {
            return true;
        }
        let target_units = units(new_total_bytes);
        let current_units = self.node.num_permits();
        let extra_units = target_units.saturating_sub(current_units);
        if extra_units > 0 {
            if self.publish_metrics && !admission.storage_ready() {
                admission.record_rejected(new_total_bytes - self.bytes);
                return false;
            }
            let Ok(extra_u32) = u32::try_from(extra_units) else {
                if self.publish_metrics {
                    admission.record_rejected(new_total_bytes - self.bytes);
                }
                return false;
            };
            let extra_conn = match connection {
                Some(budget) => match Arc::clone(&budget.permits).try_acquire_many_owned(extra_u32)
                {
                    Ok(permit) => Some(permit),
                    Err(_) => {
                        if self.publish_metrics {
                            admission.record_rejected(new_total_bytes - self.bytes);
                        }
                        return false;
                    }
                },
                None => None,
            };
            let extra_node = match Arc::clone(&admission.permits).try_acquire_many_owned(extra_u32)
            {
                Ok(permit) => permit,
                Err(_) => {
                    if self.publish_metrics {
                        admission.record_rejected(new_total_bytes - self.bytes);
                    }
                    return false;
                }
            };
            self.node.merge(extra_node);
            if let (Some(existing), Some(extra)) = (&mut self.connection, extra_conn) {
                existing.merge(extra);
            }
        }
        if self.publish_metrics {
            self.metrics
                .publish_inflight_bytes
                .fetch_add((new_total_bytes - self.bytes) as i64, Ordering::Relaxed);
        }
        self.bytes = new_total_bytes;
        true
    }
}

impl std::fmt::Debug for PublishReservation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PublishReservation")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl PublishAdmission {
    pub fn new(capacity_bytes: usize, metrics: Arc<Metrics>) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(units(capacity_bytes))),
            metrics,
            storage_ready: AtomicBool::new(true),
        }
    }

    pub fn set_storage_ready(&self, ready: bool) {
        self.storage_ready.store(ready, Ordering::Release);
    }

    pub fn storage_ready(&self) -> bool {
        self.storage_ready.load(Ordering::Acquire)
    }

    pub fn try_reserve(&self, bytes: usize) -> Option<PublishReservation> {
        self.try_reserve_inner(bytes, None, true)
    }

    pub fn try_reserve_connection(
        &self,
        bytes: usize,
        connection: &ConnectionBudget,
    ) -> Option<PublishReservation> {
        let connection = match connection.try_acquire(bytes) {
            Some(permit) => Some(permit),
            None => {
                self.record_rejected(bytes);
                return None;
            }
        };
        self.try_reserve_inner(bytes, connection, true)
    }

    pub fn try_reserve_control(
        &self,
        bytes: usize,
        connection: &ConnectionBudget,
    ) -> Option<PublishReservation> {
        let bytes = bytes.saturating_mul(2);
        let connection = connection.try_acquire(bytes)?;
        self.try_reserve_inner(bytes, Some(connection), false)
    }

    fn try_reserve_inner(
        &self,
        bytes: usize,
        connection: Option<OwnedSemaphorePermit>,
        publish_metrics: bool,
    ) -> Option<PublishReservation> {
        if publish_metrics && !self.storage_ready() {
            self.record_rejected(bytes);
            return None;
        }
        let count = u32::try_from(units(bytes)).ok()?;
        let node = match Arc::clone(&self.permits).try_acquire_many_owned(count) {
            Ok(permit) => permit,
            Err(_) => {
                if publish_metrics {
                    self.record_rejected(bytes);
                }
                return None;
            }
        };
        if publish_metrics {
            self.metrics
                .publish_inflight_bytes
                .fetch_add(bytes as i64, Ordering::Relaxed);
        }
        Some(PublishReservation {
            bytes,
            publish_metrics,
            metrics: Arc::clone(&self.metrics),
            node,
            connection,
        })
    }

    fn record_rejected(&self, bytes: usize) {
        self.metrics
            .publish_throttled_requests
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .publish_throttled_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }
}

impl ConnectionBudget {
    pub fn new(capacity_bytes: usize) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(units(capacity_bytes))),
        }
    }

    fn try_acquire(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        let count = u32::try_from(units(bytes)).ok()?;
        Arc::clone(&self.permits).try_acquire_many_owned(count).ok()
    }
}

pub(crate) fn capacity_is_supported(bytes: usize) -> bool {
    bytes <= i64::MAX as usize
        && units(bytes) <= tokio::sync::Semaphore::MAX_PERMITS
        && units(bytes) <= u32::MAX as usize
}

impl Drop for PublishReservation {
    fn drop(&mut self) {
        if self.publish_metrics {
            self.metrics
                .publish_inflight_bytes
                .fetch_sub(self.bytes as i64, Ordering::Relaxed);
        }
    }
}

fn units(bytes: usize) -> usize {
    bytes.max(1).div_ceil(PERMIT_BYTES)
}

pub(crate) fn working_set_bytes(bytes: usize, shape: PublishShape) -> usize {
    let messages = match shape {
        PublishShape::Single => 1,
        // A four-byte malformed MPUB body can still declare the maximum count,
        // causing the parser to allocate its full message table before it can
        // reject the truncated body.
        PublishShape::Multi => rustqueue_protocol::MAX_MPUB_MESSAGES,
    };
    bytes
        .saturating_add(RECORD_FIXED_BYTES)
        .saturating_add(messages.saturating_mul(MESSAGE_WORKING_BYTES))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_is_bounded_by_bytes_and_releases_on_drop() {
        let metrics = Arc::new(Metrics::default());
        let admission = PublishAdmission::new(8192, Arc::clone(&metrics));
        let first = admission.try_reserve(5000).unwrap();
        assert!(admission.try_reserve(4096).is_none());
        assert_eq!(metrics.publish_inflight_bytes.load(Ordering::Relaxed), 5000);
        drop(first);
        assert!(admission.try_reserve(8192).is_some());
    }

    #[test]
    fn publish_reservation_charges_internal_metadata_without_body_copies() {
        assert_eq!(
            working_set_bytes(20 * 1024 * 1024, PublishShape::Single),
            20 * 1024 * 1024 + RECORD_FIXED_BYTES + MESSAGE_WORKING_BYTES
        );
        assert!(working_set_bytes(64 * 1024 * 1024, PublishShape::Multi) > 64 * 1024 * 1024);
        assert_eq!(
            working_set_bytes(4, PublishShape::Multi),
            4 + RECORD_FIXED_BYTES + rustqueue_protocol::MAX_MPUB_MESSAGES * MESSAGE_WORKING_BYTES
        );
    }

    #[test]
    fn admission_capacity_must_fit_runtime_and_metrics_primitives() {
        assert!(capacity_is_supported(512 * 1024 * 1024));
        assert!(!capacity_is_supported(usize::MAX));
    }

    #[test]
    fn control_bodies_share_the_node_budget_without_publish_metrics() {
        let metrics = Arc::new(Metrics::default());
        let admission = PublishAdmission::new(8192, Arc::clone(&metrics));
        let first_connection = ConnectionBudget::new(8192);
        let second_connection = ConnectionBudget::new(8192);
        admission.set_storage_ready(false);

        let first = admission
            .try_reserve_control(4096, &first_connection)
            .unwrap();
        assert!(admission
            .try_reserve_control(1, &second_connection)
            .is_none());
        assert_eq!(metrics.publish_inflight_bytes.load(Ordering::Relaxed), 0);

        drop(first);
        assert!(admission
            .try_reserve_control(4096, &second_connection)
            .is_some());
    }

    #[test]
    fn reservation_grow_and_shrink_keep_permits_and_metrics_exact() {
        let metrics = Arc::new(Metrics::default());
        let admission = PublishAdmission::new(16 * 1024, Arc::clone(&metrics));
        let connection = ConnectionBudget::new(16 * 1024);
        let mut res = admission.try_reserve_connection(4096, &connection).unwrap();
        assert_eq!(metrics.publish_inflight_bytes.load(Ordering::Relaxed), 4096);
        assert!(res.try_grow(&admission, Some(&connection), 12 * 1024));
        assert_eq!(
            metrics.publish_inflight_bytes.load(Ordering::Relaxed),
            12 * 1024
        );
        assert!(!res.try_grow(&admission, Some(&connection), 20 * 1024));
        res.shrink(4096);
        assert_eq!(metrics.publish_inflight_bytes.load(Ordering::Relaxed), 4096);
        // 12 KiB is free again after shrinking from 12 KiB to 4 KiB
        assert!(admission
            .try_reserve_connection(12 * 1024, &connection)
            .is_some());
        drop(res);
        assert_eq!(metrics.publish_inflight_bytes.load(Ordering::Relaxed), 0);
    }
}
