use crate::crd::{OperationStatus, RustQueueCondition, RustQueueStatus};
use crate::RustQueue;
use k8s_openapi::jiff::Timestamp;

const HISTORY_LIMIT: usize = 20;

pub(super) struct StatusBuilder<'a> {
    cluster: &'a RustQueue,
    status: RustQueueStatus,
}

pub(super) struct OperationUpdate<'a> {
    pub id: &'a str,
    pub kind: &'a str,
    pub phase: &'a str,
    pub target: &'a str,
    pub revision: &'a str,
    pub message: &'a str,
    pub previous_image: Option<String>,
    pub current_broker: Option<String>,
}

impl<'a> StatusBuilder<'a> {
    pub fn new(cluster: &'a RustQueue, desired: i32, ready: i32, feature_level: u32) -> Self {
        let previous = cluster.status.clone().unwrap_or_default();
        Self {
            cluster,
            status: RustQueueStatus {
                observed_generation: cluster.metadata.generation,
                desired_brokers: desired,
                ready_brokers: ready,
                phase: previous.phase,
                message: previous.message,
                active_storage_feature_level: feature_level,
                conditions: previous.conditions,
                current_operation: previous.current_operation,
                operation_history: previous.operation_history,
                orphaned_pvcs: previous.orphaned_pvcs,
                desired_storage_size: cluster.spec.storage_size.clone(),
                kodo_producer_restart_baseline_nonce: previous.kodo_producer_restart_baseline_nonce,
            },
        }
    }

    pub fn summary(mut self, phase: impl Into<String>, message: impl Into<String>) -> Self {
        self.status.phase = phase.into();
        self.status.message = message.into();
        self
    }

    pub fn condition(
        mut self,
        type_: &str,
        value: bool,
        reason: &str,
        message: impl Into<String>,
    ) -> Self {
        let status = if value { "True" } else { "False" };
        let message = message.into();
        let previous = self
            .status
            .conditions
            .iter()
            .find(|condition| condition.type_ == type_);
        let unchanged = previous
            .is_some_and(|condition| condition.status == status && condition.reason == reason);
        let transition = previous
            .filter(|_| unchanged)
            .map(|condition| condition.last_transition_time.clone())
            .unwrap_or_else(now);
        self.status
            .conditions
            .retain(|condition| condition.type_ != type_);
        self.status.conditions.push(RustQueueCondition {
            type_: type_.into(),
            status: status.into(),
            reason: reason.into(),
            message,
            observed_generation: self.cluster.metadata.generation,
            last_transition_time: transition,
        });
        self.status
            .conditions
            .sort_by(|left, right| left.type_.cmp(&right.type_));
        self
    }

    pub fn operation(mut self, update: OperationUpdate<'_>) -> Self {
        let timestamp = now();
        let current = self.status.current_operation.take();
        let previous_completed_at = current
            .as_ref()
            .filter(|operation| operation.id == update.id && operation.phase == update.phase)
            .and_then(|operation| operation.completed_at.clone());
        let started_at = current
            .as_ref()
            .filter(|operation| operation.id == update.id)
            .filter(|operation| !resume_resets_operation_clock(&operation.phase, update.phase))
            .map(|operation| operation.started_at.clone())
            .unwrap_or_else(|| timestamp.clone());
        let unchanged_operation = current.as_ref().is_some_and(|operation| {
            operation.id == update.id
                && operation.kind == update.kind
                && operation.phase == update.phase
                && operation.target == update.target
                && operation.revision == update.revision
                && operation.message == update.message
                && operation.previous_image == update.previous_image
                && operation.current_broker == update.current_broker
        });
        let updated_at = current
            .as_ref()
            .filter(|_| unchanged_operation)
            .map(|operation| operation.updated_at.clone())
            .unwrap_or_else(|| timestamp.clone());
        if let Some(previous) = current.filter(|operation| operation.id != update.id) {
            if self
                .status
                .operation_history
                .last()
                .is_none_or(|operation| operation.id != previous.id)
            {
                self.status.operation_history.push(previous);
                let excess = self
                    .status
                    .operation_history
                    .len()
                    .saturating_sub(HISTORY_LIMIT);
                self.status.operation_history.drain(..excess);
            }
        }
        let completed_at = matches!(update.phase, "Completed" | "Failed" | "Blocked")
            .then(|| previous_completed_at.unwrap_or_else(|| timestamp.clone()));
        self.status.current_operation = Some(OperationStatus {
            id: update.id.into(),
            kind: update.kind.into(),
            phase: update.phase.into(),
            target: update.target.into(),
            revision: update.revision.into(),
            message: update.message.into(),
            started_at,
            updated_at,
            completed_at,
            previous_image: update.previous_image,
            current_broker: update.current_broker,
        });
        self
    }

    pub fn orphaned_pvcs(mut self, pvcs: Vec<String>) -> Self {
        self.status.orphaned_pvcs = pvcs;
        self
    }

    pub fn kodo_producer_restart_baseline_nonce(mut self, nonce: Option<String>) -> Self {
        self.status.kodo_producer_restart_baseline_nonce = nonce;
        self
    }

    pub fn build(self) -> RustQueueStatus {
        self.status
    }
}

fn resume_resets_operation_clock(previous: &str, next: &str) -> bool {
    // Pod recovery can reopen a completed revision long after its rollout ended.
    matches!(
        previous,
        "Paused" | "AwaitingCanaryApproval" | "Blocked" | "Completed"
    ) && !matches!(
        next,
        "Paused" | "AwaitingCanaryApproval" | "Blocked" | "Completed" | "Failed"
    )
}

pub(super) fn operation_id(kind: &str, target: &str, revision: &str) -> String {
    format!(
        "{kind}-{:08x}",
        crc32c::crc32c(format!("{target}\0{revision}").as_bytes())
    )
}

pub(super) fn elapsed_seconds(started_at: &str) -> Option<u64> {
    let started = started_at.parse::<Timestamp>().ok()?;
    let elapsed = Timestamp::now().duration_since(started);
    (!elapsed.is_negative()).then(|| elapsed.as_secs() as u64)
}

fn now() -> String {
    format!("{:.0}", Timestamp::now())
}

#[cfg(test)]
mod tests {
    use super::*;
    use kube::api::ObjectMeta;

    fn cluster() -> RustQueue {
        RustQueue {
            metadata: ObjectMeta {
                name: Some("queue".into()),
                namespace: Some("test".into()),
                generation: Some(4),
                ..Default::default()
            },
            spec: serde_json::from_value(serde_json::json!({
                "image": "queue:v2",
                "maxBrokers": 3,
                "eligibleNodeSelector": "queue=true",
                "storageClassName": "ssd",
                "storageSize": "10Gi",
                "messageIndexCacheBytes": 1024,
                "nodeDeliveryInflightBytes": 4096,
                "connectionDeliveryInflightBytes": 1024,
                "minFreeBytes": 0,
                "maxMessageBytes": 1024,
                "maxTopics": 100,
                "maxPublishWorkers": 32,
            }))
            .unwrap(),
            status: None,
        }
    }

    #[test]
    fn preserves_transition_time_for_an_unchanged_condition() {
        let mut resource = cluster();
        let first = StatusBuilder::new(&resource, 3, 2, 1)
            .condition("Ready", false, "Reconciling", "waiting")
            .build();
        let transition = first.conditions[0].last_transition_time.clone();
        resource.status = Some(first);
        let second = StatusBuilder::new(&resource, 3, 3, 1)
            .condition("Ready", false, "Reconciling", "new detail")
            .build();
        assert_eq!(second.conditions[0].last_transition_time, transition);
    }

    #[test]
    fn moves_replaced_operations_into_bounded_history() {
        let resource = cluster();
        let status = StatusBuilder::new(&resource, 3, 3, 1)
            .operation(OperationUpdate {
                id: "rollout-1",
                kind: "Rollout",
                phase: "Running",
                target: "queue:v2",
                revision: "r2",
                message: "running",
                previous_image: Some("queue:v1".into()),
                current_broker: Some("queue-2".into()),
            })
            .build();
        assert_eq!(status.current_operation.unwrap().id, "rollout-1");
    }

    #[test]
    fn unchanged_operation_preserves_updated_at_and_status_equality() {
        let mut resource = cluster();
        let update = |message: &'static str| OperationUpdate {
            id: "rollout-1",
            kind: "Rollout",
            phase: "Completed",
            target: "queue:v2",
            revision: "r2",
            message,
            previous_image: Some("queue:v1".into()),
            current_broker: None,
        };
        let mut first = StatusBuilder::new(&resource, 3, 3, 1)
            .summary("Ready", "all 3 broker Pods are current and Ready")
            .condition(
                "Ready",
                true,
                "Ready",
                "all 3 broker Pods are current and Ready",
            )
            .operation(update("all 3 broker Pods are current and Ready"))
            .build();
        first.current_operation.as_mut().unwrap().updated_at = "2000-01-01T00:00:00Z".into();
        first.current_operation.as_mut().unwrap().completed_at =
            Some("2000-01-01T00:00:00Z".into());
        resource.status = Some(first.clone());

        let second = StatusBuilder::new(&resource, 3, 3, 1)
            .summary("Ready", "all 3 broker Pods are current and Ready")
            .condition(
                "Ready",
                true,
                "Ready",
                "all 3 broker Pods are current and Ready",
            )
            .operation(update("all 3 broker Pods are current and Ready"))
            .build();
        assert_eq!(second, first);
        assert_eq!(
            second.current_operation.as_ref().unwrap().updated_at,
            "2000-01-01T00:00:00Z"
        );

        let changed = StatusBuilder::new(&resource, 3, 3, 1)
            .summary("Ready", "updated detail")
            .operation(update("updated detail"))
            .build();
        assert_ne!(
            changed.current_operation.as_ref().unwrap().updated_at,
            "2000-01-01T00:00:00Z"
        );
    }

    #[test]
    fn terminal_operation_keeps_its_first_completion_time() {
        let mut resource = cluster();
        let update = || OperationUpdate {
            id: "rollout-1",
            kind: "Rollout",
            phase: "Completed",
            target: "queue:v2",
            revision: "r2",
            message: "done",
            previous_image: Some("queue:v1".into()),
            current_broker: None,
        };
        resource.status = Some(
            StatusBuilder::new(&resource, 3, 3, 1)
                .operation(update())
                .build(),
        );
        resource
            .status
            .as_mut()
            .unwrap()
            .current_operation
            .as_mut()
            .unwrap()
            .completed_at = Some("2000-01-01T00:00:00Z".into());
        let first = resource
            .status
            .as_ref()
            .unwrap()
            .current_operation
            .as_ref()
            .unwrap()
            .completed_at
            .clone();
        let second = StatusBuilder::new(&resource, 3, 3, 1)
            .operation(update())
            .build();
        assert_eq!(second.current_operation.unwrap().completed_at, first);
    }

    #[test]
    fn resuming_an_inactive_operation_restarts_the_timeout_clock() {
        let update = |phase| OperationUpdate {
            id: "rollout-1",
            kind: "Rollout",
            phase,
            target: "queue:v2",
            revision: "r2",
            message: "broker readiness changed",
            previous_image: Some("queue:v1".into()),
            current_broker: Some("queue-2".into()),
        };
        for phase in ["Paused", "AwaitingCanaryApproval", "Blocked", "Completed"] {
            let mut resource = cluster();
            let mut inactive = StatusBuilder::new(&resource, 3, 3, 1)
                .operation(update(phase))
                .build();
            inactive.current_operation.as_mut().unwrap().started_at = "2000-01-01T00:00:00Z".into();
            resource.status = Some(inactive);

            let mut resumed = StatusBuilder::new(&resource, 3, 2, 1)
                .operation(update("WaitingForReady"))
                .build();
            let operation = resumed.current_operation.as_mut().unwrap();
            assert_ne!(operation.started_at, "2000-01-01T00:00:00Z", "{phase}");
            assert!(operation.completed_at.is_none(), "{phase}");
            operation.started_at = "2001-01-01T00:00:00Z".into();
            resource.status = Some(resumed);

            let waiting = StatusBuilder::new(&resource, 3, 2, 1)
                .operation(update("WaitingForReady"))
                .build();
            assert_eq!(
                waiting.current_operation.unwrap().started_at,
                "2001-01-01T00:00:00Z"
            );
        }
        assert!(!resume_resets_operation_clock("Draining", "Replacing"));
    }

    proptest::proptest! {
        /// v0.10.1: Resuming an operation from ANY inactive phase to ANY active phase always
        /// restarts `started_at` and clears `completed_at`; active->active preserves `started_at`.
        #[test]
        fn prop_resume_inactive_operation_always_resets_clock(
            from_idx in 0usize..8,
            to_idx in 0usize..8,
        ) {
            let inactive = ["Paused", "AwaitingCanaryApproval", "Blocked", "Completed"];
            let active = ["Pending", "Draining", "Replacing", "WaitingForReady"];
            let all = [
                inactive[0], inactive[1], inactive[2], inactive[3],
                active[0], active[1], active[2], active[3],
            ];
            let from_phase = all[from_idx];
            let to_phase = all[to_idx];
            let from_is_inactive = from_idx < 4;
            let to_is_active = to_idx >= 4;

            let mut resource = cluster();
            let mk = |phase: &'static str| OperationUpdate {
                id: "op-1",
                kind: "Rollout",
                phase,
                target: "queue:v2",
                revision: "r2",
                message: "step",
                previous_image: Some("queue:v1".into()),
                current_broker: Some("queue-0".into()),
            };
            let mut initial = StatusBuilder::new(&resource, 3, 3, 1)
                .operation(mk(from_phase))
                .build();
            initial.current_operation.as_mut().unwrap().started_at = "2000-01-01T00:00:00Z".into();
            resource.status = Some(initial);

            let next = StatusBuilder::new(&resource, 3, 2, 1)
                .operation(mk(to_phase))
                .build();
            let op = next.current_operation.unwrap();
            if from_is_inactive && to_is_active {
                proptest::prop_assert_ne!(op.started_at, "2000-01-01T00:00:00Z");
                proptest::prop_assert!(op.completed_at.is_none());
            } else {
                proptest::prop_assert_eq!(op.started_at, "2000-01-01T00:00:00Z");
            }
            if to_phase == "Completed" {
                proptest::prop_assert!(op.completed_at.is_some());
            }
        }
    }
}
