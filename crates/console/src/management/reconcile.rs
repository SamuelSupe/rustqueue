use super::resource_state::ManagedObject;
use super::{backend, event, resource_state, ManagementError};
use crate::app::AppState;
use crate::management::preview::{current_snapshot, ensure_owners_healthy};
use crate::resources;
use rustqueue_operator::{
    ManagedResourceAction, ManagedResourcePhase, RustQueueChannel, RustQueueTopic,
};

pub struct Reconciler {
    state: AppState,
}

impl Reconciler {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }

    pub async fn run(self) {
        let mut interval = tokio::time::interval(self.state.config.poll_interval);
        loop {
            interval.tick().await;
            if let Err(error) = self.reconcile().await {
                tracing::warn!(
                    error = error.detail(),
                    "console management reconciliation deferred"
                );
            }
        }
    }

    async fn reconcile(&self) -> Result<(), ManagementError> {
        let _guard = self.state.mutation_lock.lock().await;
        let snapshot = current_snapshot(&self.state)?;
        let catalog = resources::list(
            &self.state.client,
            &self.state.config.namespace,
            &self.state.config.queue_name,
        )
        .await
        .map_err(|error| ManagementError::unavailable(error.to_string()))?;
        for topic in catalog.topics.into_iter().filter(is_pending) {
            self.reconcile_topic(&snapshot, topic).await;
        }
        let catalog = resources::list(
            &self.state.client,
            &self.state.config.namespace,
            &self.state.config.queue_name,
        )
        .await
        .map_err(|error| ManagementError::unavailable(error.to_string()))?;
        let active_topics: std::collections::BTreeSet<_> = catalog
            .topics
            .iter()
            .filter(|topic| topic.spec.phase == ManagedResourcePhase::Active)
            .map(|topic| topic.spec.topic.clone())
            .collect();
        for channel in catalog
            .channels
            .into_iter()
            .filter(is_pending)
            .filter(|channel| active_topics.contains(channel.spec.topic.as_str()))
        {
            self.reconcile_channel(&snapshot, channel).await;
        }
        Ok(())
    }

    async fn reconcile_topic(&self, snapshot: &crate::model::Snapshot, resource: RustQueueTopic) {
        let operation = resource.spec.operation.clone().expect("pending operation");
        let is_policy_op = matches!(
            operation.action,
            ManagedResourceAction::Create | ManagedResourceAction::Configure
        );
        let delivery_mode = is_policy_op.then_some(match resource.spec.delivery_mode {
            rustqueue_operator::TopicDeliveryMode::Reliable => "RELIABLE",
            rustqueue_operator::TopicDeliveryMode::TtlDiscard => "TTL_DISCARD",
        });
        let message_ttl_seconds = is_policy_op
            .then_some(resource.spec.message_ttl_seconds)
            .flatten();
        let target = resource.spec.topic.clone();
        self.reconcile_object(
            snapshot,
            resource,
            target,
            is_policy_op,
            None,
            delivery_mode,
            message_ttl_seconds,
        )
        .await;
    }

    async fn reconcile_channel(
        &self,
        snapshot: &crate::model::Snapshot,
        resource: RustQueueChannel,
    ) {
        let target = format!("{}/{}", resource.spec.topic, resource.spec.channel);
        let channel = Some(resource.spec.channel.clone());
        self.reconcile_object(snapshot, resource, target, false, channel, None, None)
            .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn reconcile_object<K: ManagedObject>(
        &self,
        snapshot: &crate::model::Snapshot,
        resource: K,
        target: String,
        check_policy_owner: bool,
        channel: Option<String>,
        delivery_mode: Option<&str>,
        message_ttl_seconds: Option<u64>,
    ) {
        let operation = resource.operation().cloned().expect("pending operation");
        let action = resource_state::action_name(operation.action);
        let topic = match channel.as_deref() {
            Some(_) => target.split_once('/').expect("topic/channel").0,
            None => target.as_str(),
        };
        let mut owned = resource.clone();
        let owners = owned.owners_mut().clone();
        let tombstone_until_ms = *owned.tombstone_mut();
        let result: Result<bool, ManagementError> = async {
            if check_policy_owner {
                ensure_policy_owner_stable(snapshot, topic, &owners, operation.action)?;
            }
            ensure_owners_healthy(snapshot, &owners)?;
            if matches!(
                operation.action,
                ManagedResourceAction::Create | ManagedResourceAction::Delete
            ) {
                backend::sync_fences(&self.state, snapshot).await?;
            }
            if let Some(owner) = next_owner(&owners, &operation.completed_owners) {
                backend::apply_owner(
                    &self.state,
                    snapshot,
                    backend::OwnerOperation {
                        owner,
                        operation_id: &operation.id,
                        topic,
                        channel: channel.as_deref(),
                        action,
                        tombstone_until_ms,
                        delivery_mode,
                        message_ttl_seconds,
                    },
                )
                .await?;
                resource_state::record_owner(&self.state, resource.clone(), owner).await?;
                return Ok(false);
            }
            if channel.is_none() && operation.action == ManagedResourceAction::Delete {
                resource_state::tombstone_topic_channels(&self.state, topic, tombstone_until_ms)
                    .await?;
            }
            resource_state::finish_operation(&self.state, resource.clone()).await?;
            Ok(true)
        }
        .await;
        match result {
            Ok(true) => {
                event::emit(
                    &self.state,
                    &format!("{}.{action}", K::KIND),
                    &target,
                    "success",
                    "operation completed",
                )
                .await;
            }
            Ok(false) => {}
            Err(error) if error.retryable() => {
                resource_state::note_error(&self.state, resource, error.detail()).await;
            }
            Err(error) => {
                resource_state::fail_operation(&self.state, resource, error.detail()).await;
                event::emit(
                    &self.state,
                    &format!("{}.{action}", K::KIND),
                    &target,
                    "failed",
                    error.detail(),
                )
                .await;
            }
        }
    }
}

fn is_pending<K: ManagedObject>(resource: &K) -> bool {
    matches!(
        resource.phase(),
        ManagedResourcePhase::Preparing | ManagedResourcePhase::Applying
    ) && resource.operation().is_some()
}

fn next_owner<'a>(owners: &'a [String], completed: &[String]) -> Option<&'a str> {
    owners
        .iter()
        .find(|owner| !completed.contains(owner))
        .map(String::as_str)
}

pub(super) fn ensure_policy_owner_stable(
    snapshot: &crate::model::Snapshot,
    topic: &str,
    expected_owners: &[String],
    action: ManagedResourceAction,
) -> Result<(), ManagementError> {
    if expected_owners.len() != 1 {
        return Err(ManagementError::conflict(
            "E_MIGRATION_IN_PROGRESS",
            "topic delivery policy cannot change while ownership is migrating",
        ));
    }
    let observed = snapshot
        .topics
        .iter()
        .find(|candidate| candidate.name == topic);
    if action == ManagedResourceAction::Create {
        let Some(observed) = observed else {
            // Brand-new topic before the next collector tick merges the Preparing CRD.
            return Ok(());
        };
        let live_owners: Vec<&String> = observed
            .owners
            .iter()
            .filter(|owner| snapshot.brokers.iter().any(|broker| &broker.name == *owner))
            .collect();
        if !live_owners.is_empty() && live_owners != [&expected_owners[0]] {
            return Err(ManagementError::conflict(
                "E_MIGRATION_IN_PROGRESS",
                "topic delivery policy cannot change while ownership is migrating",
            ));
        }
        return Ok(());
    }
    let observed = observed
        .ok_or_else(|| ManagementError::unavailable("policy target topic is not observable"))?;
    if observed.owners != expected_owners {
        return Err(ManagementError::conflict(
            "E_MIGRATION_IN_PROGRESS",
            "topic delivery policy cannot change while ownership is migrating",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resumes_at_the_first_unfinished_owner() {
        let owners = vec!["one".into(), "two".into(), "three".into()];
        let completed = vec!["one".into(), "three".into()];
        assert_eq!(next_owner(&owners, &completed), Some("two"));
    }

    #[test]
    fn policy_operations_require_the_same_single_observed_owner() {
        let mut snapshot = crate::model::Snapshot::default();
        snapshot.topics.push(crate::model::TopicView {
            name: "events".into(),
            owners: vec!["one".into()],
            ..Default::default()
        });
        assert!(ensure_policy_owner_stable(
            &snapshot,
            "events",
            &["one".into()],
            ManagedResourceAction::Configure,
        )
        .is_ok());

        snapshot.topics[0].owners.push("two".into());
        assert!(ensure_policy_owner_stable(
            &snapshot,
            "events",
            &["one".into()],
            ManagedResourceAction::Configure,
        )
        .is_err());
        assert!(ensure_policy_owner_stable(
            &snapshot,
            "events",
            &["two".into()],
            ManagedResourceAction::Configure,
        )
        .is_err());
    }
}
