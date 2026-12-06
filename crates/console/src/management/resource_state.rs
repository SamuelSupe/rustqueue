use super::apply::ApplyRequest;
pub use super::operation_state::{action_name, StartedOperation};
use super::operation_state::{
    final_phase, new_operation, phase_for, retry_operation, started_operation, update_paused,
    update_tombstone,
};
use super::ManagementError;
use crate::app::AppState;
use crate::resources;
use crate::session::{now_ms, ActionChallenge};
use kube::api::{Api, ObjectMeta, PostParams};
use kube::{Resource, ResourceExt};
use rustqueue_operator::{
    ManagedResourceOperation, ManagedResourcePhase, RustQueue, RustQueueChannel,
    RustQueueChannelSpec, RustQueueTopic, RustQueueTopicSpec, TopicDeliveryMode,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::collections::BTreeMap;
use std::fmt::Debug;

pub(super) trait ManagedObject:
    Resource<Scope = kube::core::NamespaceResourceScope, DynamicType = ()>
    + Clone
    + Debug
    + DeserializeOwned
    + Serialize
    + Send
    + Sync
    + 'static
{
    const KIND: &'static str;
    fn owners_mut(&mut self) -> &mut Vec<String>;
    fn phase(&self) -> ManagedResourcePhase;
    fn phase_mut(&mut self) -> &mut ManagedResourcePhase;
    fn revision(&self) -> u64;
    fn revision_mut(&mut self) -> &mut u64;
    fn paused_mut(&mut self) -> &mut bool;
    fn tombstone_mut(&mut self) -> &mut Option<i64>;
    fn last_error_mut(&mut self) -> &mut Option<String>;
    fn operation(&self) -> Option<&ManagedResourceOperation>;
    fn operation_mut(&mut self) -> &mut Option<ManagedResourceOperation>;
}

macro_rules! impl_managed_object {
    ($ty:ty, $kind:literal) => {
        impl ManagedObject for $ty {
            const KIND: &'static str = $kind;
            fn owners_mut(&mut self) -> &mut Vec<String> {
                &mut self.spec.owners
            }
            fn phase(&self) -> ManagedResourcePhase {
                self.spec.phase.clone()
            }
            fn phase_mut(&mut self) -> &mut ManagedResourcePhase {
                &mut self.spec.phase
            }
            fn revision(&self) -> u64 {
                self.spec.revision
            }
            fn revision_mut(&mut self) -> &mut u64 {
                &mut self.spec.revision
            }
            fn paused_mut(&mut self) -> &mut bool {
                &mut self.spec.paused
            }
            fn tombstone_mut(&mut self) -> &mut Option<i64> {
                &mut self.spec.tombstone_until_ms
            }
            fn last_error_mut(&mut self) -> &mut Option<String> {
                &mut self.spec.last_error
            }
            fn operation(&self) -> Option<&ManagedResourceOperation> {
                self.spec.operation.as_ref()
            }
            fn operation_mut(&mut self) -> &mut Option<ManagedResourceOperation> {
                &mut self.spec.operation
            }
        }
    };
}

impl_managed_object!(RustQueueTopic, "topic");
impl_managed_object!(RustQueueChannel, "channel");

pub async fn verify_subject(
    state: &AppState,
    challenge: &ActionChallenge,
) -> Result<(), ManagementError> {
    let namespace = &state.config.namespace;
    let queue = &state.config.queue_name;
    let current = match challenge.subject_kind.as_str() {
        "channel" => resources::get_channel(
            &state.client,
            namespace,
            queue,
            &challenge.topic,
            challenge.channel.as_deref().expect("channel challenge"),
        )
        .await
        .map_err(kube_unavailable)?
        .map(identity),
        "topic" => resources::get_topic(&state.client, namespace, queue, &challenge.topic)
            .await
            .map_err(kube_unavailable)?
            .map(identity),
        "catalog" => {
            let cluster = Api::<RustQueue>::namespaced(state.client.clone(), namespace)
                .get(queue)
                .await
                .map_err(|error| ManagementError::unavailable(error.to_string()))?;
            let catalog = resources::list(&state.client, namespace, queue)
                .await
                .map_err(kube_unavailable)?;
            Some((cluster.uid().unwrap_or_default(), catalog.fences().revision))
        }
        _ => None,
    };
    if current.as_ref()
        != Some(&(
            challenge.subject_uid.clone(),
            challenge.resource_version.clone(),
        ))
    {
        return Err(ManagementError::conflict(
            "E_RESOURCE_CHANGED",
            "resource UID or revision changed after preview",
        ));
    }
    if challenge.subject_kind == "catalog"
        && resources::get_topic(&state.client, namespace, queue, &challenge.topic)
            .await
            .map_err(kube_unavailable)?
            .is_some()
    {
        return Err(ManagementError::conflict(
            "E_RESOURCE_CHANGED",
            "target resource appeared after preview",
        ));
    }
    if challenge.kind == "channel"
        && challenge.subject_kind != "channel"
        && resources::get_channel(
            &state.client,
            namespace,
            queue,
            &challenge.topic,
            challenge.channel.as_deref().expect("channel challenge"),
        )
        .await
        .map_err(kube_unavailable)?
        .is_some()
    {
        return Err(ManagementError::conflict(
            "E_RESOURCE_CHANGED",
            "channel appeared after preview",
        ));
    }
    Ok(())
}

pub async fn begin_topic(
    state: &AppState,
    request: &ApplyRequest,
    challenge: &ActionChallenge,
    tombstone_until_ms: Option<i64>,
) -> Result<StartedOperation, ManagementError> {
    let api = Api::<RustQueueTopic>::namespaced(state.client.clone(), &state.config.namespace);
    let current = resources::get_topic(
        &state.client,
        &state.config.namespace,
        &state.config.queue_name,
        &request.topic,
    )
    .await
    .map_err(kube_unavailable)?;
    let now = now_ms() as i64;
    let mut resource = match current {
        Some(resource) => resource,
        None if request.action == "create" => {
            let operation = new_operation(request, challenge, now)?;
            let mut resource = RustQueueTopic::new(
                &resources::topic_resource_name(&state.config.queue_name, &request.topic),
                RustQueueTopicSpec {
                    queue: state.config.queue_name.clone(),
                    topic: request.topic.clone(),
                    owners: challenge.owners.clone(),
                    phase: phase_for(operation.action),
                    revision: 1,
                    paused: false,
                    delivery_mode: request_topic_mode(request)?,
                    message_ttl_seconds: request.message_ttl_seconds,
                    tombstone_until_ms: None,
                    last_error: None,
                    operation: Some(operation),
                },
            );
            attach_metadata(state, &mut resource.metadata).await?;
            let created = api
                .create(&PostParams::default(), &resource)
                .await
                .map_err(kube_conflict)?;
            return Ok(started_operation(
                &created.spec.operation,
                created.spec.revision,
            ));
        }
        None => return Err(not_found("topic")),
    };
    ensure_topic_children_idle(state, &request.topic).await?;
    if matches!(request.action.as_str(), "create" | "configure") {
        resource.spec.delivery_mode = request_topic_mode(request)?;
        resource.spec.message_ttl_seconds = request.message_ttl_seconds;
    }
    transition_existing(state, resource, request, challenge, tombstone_until_ms, now).await
}

fn request_topic_mode(request: &ApplyRequest) -> Result<TopicDeliveryMode, ManagementError> {
    match request.delivery_mode.as_deref().unwrap_or("RELIABLE") {
        "RELIABLE" => Ok(TopicDeliveryMode::Reliable),
        "TTL_DISCARD" => Ok(TopicDeliveryMode::TtlDiscard),
        _ => Err(ManagementError::bad_request(
            "E_BAD_TOPIC_POLICY",
            "delivery_mode must be RELIABLE or TTL_DISCARD",
        )),
    }
}

pub async fn begin_channel(
    state: &AppState,
    request: &ApplyRequest,
    challenge: &ActionChallenge,
    tombstone_until_ms: Option<i64>,
) -> Result<StartedOperation, ManagementError> {
    let channel = request.channel.as_deref().expect("validated channel");
    let api = Api::<RustQueueChannel>::namespaced(state.client.clone(), &state.config.namespace);
    let parent = resources::get_topic(
        &state.client,
        &state.config.namespace,
        &state.config.queue_name,
        &request.topic,
    )
    .await
    .map_err(kube_unavailable)?
    .ok_or_else(|| not_found("topic"))?;
    if parent.spec.phase != ManagedResourcePhase::Active || parent.spec.operation.is_some() {
        return Err(ManagementError::conflict(
            "E_TOPIC_OPERATION_IN_PROGRESS",
            "channel operations require an active parent topic",
        ));
    }
    let current = resources::get_channel(
        &state.client,
        &state.config.namespace,
        &state.config.queue_name,
        &request.topic,
        channel,
    )
    .await
    .map_err(kube_unavailable)?;
    let now = now_ms() as i64;
    let resource = match current {
        Some(resource) => resource,
        None if request.action == "create" => {
            let operation = new_operation(request, challenge, now)?;
            let mut resource = RustQueueChannel::new(
                &resources::channel_resource_name(
                    &state.config.queue_name,
                    &request.topic,
                    channel,
                ),
                RustQueueChannelSpec {
                    queue: state.config.queue_name.clone(),
                    topic: request.topic.clone(),
                    channel: channel.into(),
                    owners: challenge.owners.clone(),
                    phase: phase_for(operation.action),
                    revision: 1,
                    paused: false,
                    ephemeral: false,
                    tombstone_until_ms: None,
                    last_error: None,
                    operation: Some(operation),
                },
            );
            attach_metadata(state, &mut resource.metadata).await?;
            let created = api
                .create(&PostParams::default(), &resource)
                .await
                .map_err(kube_conflict)?;
            return Ok(started_operation(
                &created.spec.operation,
                created.spec.revision,
            ));
        }
        None => return Err(not_found("channel")),
    };
    if resource.spec.ephemeral {
        return Err(ManagementError::conflict(
            "E_EPHEMERAL_UNMANAGED",
            "ephemeral channels are observation-only",
        ));
    }
    transition_existing(state, resource, request, challenge, tombstone_until_ms, now).await
}

async fn transition_existing<K: ManagedObject>(
    state: &AppState,
    mut resource: K,
    request: &ApplyRequest,
    challenge: &ActionChallenge,
    tombstone_until_ms: Option<i64>,
    now: i64,
) -> Result<StartedOperation, ManagementError> {
    *resource.owners_mut() = challenge.owners.clone();
    let phase = resource.phase();
    if request.action == "retry" {
        retry_operation(resource.operation_mut(), &phase, now)?;
    } else {
        *resource.operation_mut() = Some(new_operation(request, challenge, now)?);
    }
    let action = resource.operation().expect("operation set").action;
    *resource.phase_mut() = phase_for(action);
    *resource.revision_mut() = resource.revision().saturating_add(1);
    *resource.last_error_mut() = None;
    update_tombstone(resource.tombstone_mut(), action, tombstone_until_ms);
    let replaced = replace_resource(state, resource).await?;
    Ok(started_operation(
        &replaced.operation().cloned(),
        replaced.revision(),
    ))
}

pub(super) async fn record_owner<K: ManagedObject>(
    state: &AppState,
    mut resource: K,
    owner: &str,
) -> Result<(), ManagementError> {
    let operation = resource
        .operation_mut()
        .as_mut()
        .ok_or_else(|| ManagementError::internal(format!("{} operation disappeared", K::KIND)))?;
    if !operation
        .completed_owners
        .iter()
        .any(|value| value == owner)
    {
        operation.completed_owners.push(owner.into());
    }
    operation.updated_at_ms = now_ms() as i64;
    *resource.last_error_mut() = None;
    replace_resource(state, resource).await.map(|_| ())
}

pub(super) async fn finish_operation<K: ManagedObject>(
    state: &AppState,
    mut resource: K,
) -> Result<u64, ManagementError> {
    let action = resource
        .operation()
        .ok_or_else(|| ManagementError::internal(format!("{} operation disappeared", K::KIND)))?
        .action;
    *resource.phase_mut() = final_phase(action);
    update_paused(resource.paused_mut(), action);
    *resource.last_error_mut() = None;
    *resource.operation_mut() = None;
    Ok(replace_resource(state, resource).await?.revision())
}

pub(super) async fn fail_operation<K: ManagedObject>(
    state: &AppState,
    mut resource: K,
    detail: &str,
) {
    *resource.phase_mut() = ManagedResourcePhase::Failed;
    *resource.last_error_mut() = Some(truncate_error(detail));
    if let Some(operation) = resource.operation_mut().as_mut() {
        operation.updated_at_ms = now_ms() as i64;
    }
    let _ = replace_resource(state, resource).await;
}

pub(super) async fn note_error<K: ManagedObject>(state: &AppState, mut resource: K, detail: &str) {
    *resource.last_error_mut() = Some(truncate_error(detail));
    if let Some(operation) = resource.operation_mut().as_mut() {
        operation.updated_at_ms = now_ms() as i64;
    }
    let _ = replace_resource(state, resource).await;
}

pub async fn tombstone_topic_channels(
    state: &AppState,
    topic: &str,
    tombstone_until_ms: Option<i64>,
) -> Result<(), ManagementError> {
    let api = Api::<RustQueueChannel>::namespaced(state.client.clone(), &state.config.namespace);
    let catalog = resources::list(
        &state.client,
        &state.config.namespace,
        &state.config.queue_name,
    )
    .await
    .map_err(kube_unavailable)?;
    for mut channel in catalog
        .channels
        .into_iter()
        .filter(|channel| channel.spec.topic == topic)
    {
        channel.spec.phase = ManagedResourcePhase::Tombstoned;
        channel.spec.tombstone_until_ms = tombstone_until_ms;
        channel.spec.last_error = None;
        channel.spec.operation = None;
        channel.spec.revision = channel.spec.revision.saturating_add(1);
        api.replace(&channel.name_any(), &PostParams::default(), &channel)
            .await
            .map_err(kube_conflict)?;
    }
    Ok(())
}

async fn replace_resource<K: ManagedObject>(
    state: &AppState,
    resource: K,
) -> Result<K, ManagementError> {
    Api::<K>::namespaced(state.client.clone(), &state.config.namespace)
        .replace(&resource.name_any(), &PostParams::default(), &resource)
        .await
        .map_err(kube_conflict)
}

async fn attach_metadata(
    state: &AppState,
    metadata: &mut ObjectMeta,
) -> Result<(), ManagementError> {
    let cluster = Api::<RustQueue>::namespaced(state.client.clone(), &state.config.namespace)
        .get(&state.config.queue_name)
        .await
        .map_err(|error| ManagementError::unavailable(error.to_string()))?;
    metadata.labels = Some(BTreeMap::from([(
        "rustqueue.io/queue".into(),
        state.config.queue_name.clone(),
    )]));
    metadata.owner_references = Some(vec![cluster
        .controller_owner_ref(&())
        .ok_or_else(|| ManagementError::internal("RustQueue owner reference is unavailable"))?]);
    Ok(())
}

fn identity<K: ResourceExt>(resource: K) -> (String, String) {
    (
        resource.uid().unwrap_or_default(),
        resource.resource_version().unwrap_or_default(),
    )
}

fn truncate_error(detail: &str) -> String {
    detail.chars().take(1024).collect()
}

async fn ensure_topic_children_idle(state: &AppState, topic: &str) -> Result<(), ManagementError> {
    let catalog = resources::list(
        &state.client,
        &state.config.namespace,
        &state.config.queue_name,
    )
    .await
    .map_err(kube_unavailable)?;
    if catalog.channels.iter().any(|channel| {
        channel.spec.topic == topic
            && !matches!(
                channel.spec.phase,
                ManagedResourcePhase::Active | ManagedResourcePhase::Tombstoned
            )
    }) {
        return Err(ManagementError::conflict(
            "E_CHANNEL_OPERATION_IN_PROGRESS",
            "topic has an unfinished channel operation",
        ));
    }
    Ok(())
}

fn not_found(kind: &str) -> ManagementError {
    ManagementError::conflict(
        "E_NOT_FOUND",
        format!("{kind} control resource does not exist"),
    )
}

fn kube_unavailable(error: anyhow::Error) -> ManagementError {
    ManagementError::unavailable(error.to_string())
}

fn kube_conflict(error: kube::Error) -> ManagementError {
    if matches!(&error, kube::Error::Api(response) if response.code == 409) {
        ManagementError::conflict(
            "E_RESOURCE_CHANGED",
            "Kubernetes resource revision changed during the operation",
        )
    } else {
        ManagementError::unavailable(error.to_string())
    }
}
