use crate::model::TopicView;
use crate::session::now_ms;
use anyhow::{bail, Context};
use kube::api::{Api, ListParams, ObjectMeta, PostParams};
use kube::{Resource, ResourceExt};
use rustqueue_operator::{
    ManagedResourcePhase, RustQueue, RustQueueChannel, RustQueueChannelSpec, RustQueueTopic,
    RustQueueTopicSpec, TopicDeliveryMode,
};
use rustqueue_queue::{ChannelFence, ManagementFenceSnapshot};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Default)]
pub struct ManagedResources {
    pub topics: Vec<RustQueueTopic>,
    pub channels: Vec<RustQueueChannel>,
}

impl ManagedResources {
    pub fn fences(&self) -> ManagementFenceSnapshot {
        let now = now_ms() as i64;
        let topics = self
            .topics
            .iter()
            .filter_map(|topic| {
                let until = topic.spec.tombstone_until_ms?;
                (until > now).then(|| (topic.spec.topic.clone(), until))
            })
            .collect();
        let channels = self
            .channels
            .iter()
            .filter_map(|channel| {
                let until = channel.spec.tombstone_until_ms?;
                (until > now).then(|| ChannelFence {
                    topic: channel.spec.topic.clone(),
                    channel: channel.spec.channel.clone(),
                    until_ms: until,
                })
            })
            .collect();
        let mut revisions: Vec<_> = self
            .topics
            .iter()
            .map(|resource| resource.resource_version().unwrap_or_default())
            .collect();
        revisions.extend(
            self.channels
                .iter()
                .map(|resource| resource.resource_version().unwrap_or_default()),
        );
        revisions.sort();
        ManagementFenceSnapshot {
            revision: format!("{:08x}", crc32c::crc32c(revisions.join("\0").as_bytes())),
            topics,
            channels,
        }
    }
}

pub async fn list(
    client: &kube::Client,
    namespace: &str,
    queue: &str,
) -> anyhow::Result<ManagedResources> {
    let params = ListParams::default().labels(&format!("rustqueue.io/queue={queue}"));
    let topics = Api::<RustQueueTopic>::namespaced(client.clone(), namespace)
        .list(&params)
        .await?
        .items;
    let channels = Api::<RustQueueChannel>::namespaced(client.clone(), namespace)
        .list(&params)
        .await?
        .items;
    Ok(ManagedResources { topics, channels })
}

pub async fn reconcile(
    client: &kube::Client,
    cluster: &RustQueue,
    observed: &[TopicView],
) -> anyhow::Result<ManagedResources> {
    let namespace = cluster.namespace().context("RustQueue namespace")?;
    let queue = cluster.name_any();
    let current = list(client, &namespace, &queue).await?;
    let topic_api = Api::<RustQueueTopic>::namespaced(client.clone(), &namespace);
    let channel_api = Api::<RustQueueChannel>::namespaced(client.clone(), &namespace);
    let owner = cluster
        .controller_owner_ref(&())
        .context("RustQueue owner reference")?;
    let mut known_topics: BTreeMap<_, _> = current
        .topics
        .iter()
        .map(|resource| (resource.spec.topic.clone(), resource.clone()))
        .collect();
    let mut known_channels: BTreeMap<_, _> = current
        .channels
        .iter()
        .map(|resource| {
            (
                (resource.spec.topic.clone(), resource.spec.channel.clone()),
                resource.clone(),
            )
        })
        .collect();
    let mut observed_ephemeral = BTreeSet::new();

    for topic in observed {
        match known_topics.remove(&topic.name) {
            Some(mut resource)
                if may_reconcile(&resource.spec.phase, resource.spec.tombstone_until_ms) =>
            {
                if apply_observed_topic(&mut resource, topic) {
                    topic_api
                        .replace(&resource.name_any(), &PostParams::default(), &resource)
                        .await?;
                }
            }
            Some(_) => {}
            None => {
                let mut resource = RustQueueTopic::new(
                    &topic_resource_name(&queue, &topic.name),
                    RustQueueTopicSpec {
                        queue: queue.clone(),
                        topic: topic.name.clone(),
                        owners: topic.owners.clone(),
                        phase: ManagedResourcePhase::Active,
                        revision: 1,
                        paused: topic.paused,
                        delivery_mode: topic_delivery_mode(&topic.delivery_mode),
                        message_ttl_seconds: topic.message_ttl_seconds,
                        tombstone_until_ms: None,
                        last_error: None,
                        operation: None,
                    },
                );
                resource.metadata = metadata(resource.metadata, &queue, owner.clone());
                topic_api.create(&PostParams::default(), &resource).await?;
            }
        }
        for channel in &topic.channels {
            let key = (topic.name.clone(), channel.name.clone());
            if channel.ephemeral {
                observed_ephemeral.insert(key.clone());
            }
            match known_channels.remove(&key) {
                Some(mut resource)
                    if may_reconcile(&resource.spec.phase, resource.spec.tombstone_until_ms) =>
                {
                    if apply_observed_channel(&mut resource, channel) {
                        channel_api
                            .replace(&resource.name_any(), &PostParams::default(), &resource)
                            .await?;
                    }
                }
                Some(_) => {}
                None => {
                    let mut resource = RustQueueChannel::new(
                        &channel_resource_name(&queue, &topic.name, &channel.name),
                        RustQueueChannelSpec {
                            queue: queue.clone(),
                            topic: topic.name.clone(),
                            channel: channel.name.clone(),
                            owners: channel.owners.clone(),
                            phase: ManagedResourcePhase::Active,
                            revision: 1,
                            paused: channel.paused,
                            ephemeral: channel.ephemeral,
                            tombstone_until_ms: None,
                            last_error: None,
                            operation: None,
                        },
                    );
                    resource.metadata = metadata(resource.metadata, &queue, owner.clone());
                    channel_api
                        .create(&PostParams::default(), &resource)
                        .await?;
                }
            }
        }
    }

    for resource in known_channels
        .values()
        .filter(|resource| resource.spec.ephemeral)
    {
        let key = (resource.spec.topic.clone(), resource.spec.channel.clone());
        if !observed_ephemeral.contains(&key) {
            channel_api
                .delete(&resource.name_any(), &Default::default())
                .await?;
        }
    }
    list(client, &namespace, &queue).await
}

fn topic_delivery_mode(value: &str) -> TopicDeliveryMode {
    if value == "TTL_DISCARD" {
        TopicDeliveryMode::TtlDiscard
    } else {
        TopicDeliveryMode::Reliable
    }
}

fn apply_observed_topic(resource: &mut RustQueueTopic, topic: &TopicView) -> bool {
    let stable_owner = topic.owners.len() == 1;
    let delivery_mode = topic_delivery_mode(&topic.delivery_mode);
    let policy_changed = stable_owner
        && (resource.spec.delivery_mode != delivery_mode
            || resource.spec.message_ttl_seconds != topic.message_ttl_seconds);
    if !apply_observed_common(
        &mut resource.spec.owners,
        &mut resource.spec.paused,
        &mut resource.spec.phase,
        &mut resource.spec.tombstone_until_ms,
        &mut resource.spec.last_error,
        &mut resource.spec.revision,
        &topic.owners,
        topic.paused,
        policy_changed,
    ) {
        return false;
    }
    if stable_owner {
        resource.spec.delivery_mode = delivery_mode;
        resource.spec.message_ttl_seconds = topic.message_ttl_seconds;
    }
    true
}

fn apply_observed_channel(
    resource: &mut RustQueueChannel,
    channel: &crate::model::ChannelView,
) -> bool {
    if !apply_observed_common(
        &mut resource.spec.owners,
        &mut resource.spec.paused,
        &mut resource.spec.phase,
        &mut resource.spec.tombstone_until_ms,
        &mut resource.spec.last_error,
        &mut resource.spec.revision,
        &channel.owners,
        channel.paused,
        resource.spec.ephemeral != channel.ephemeral,
    ) {
        return false;
    }
    resource.spec.ephemeral = channel.ephemeral;
    true
}

#[allow(clippy::too_many_arguments)]
fn apply_observed_common(
    owners: &mut Vec<String>,
    paused: &mut bool,
    phase: &mut ManagedResourcePhase,
    tombstone_until_ms: &mut Option<i64>,
    last_error: &mut Option<String>,
    revision: &mut u64,
    observed_owners: &[String],
    observed_paused: bool,
    extra_changed: bool,
) -> bool {
    let changed = owners.as_slice() != observed_owners
        || *paused != observed_paused
        || *phase != ManagedResourcePhase::Active
        || tombstone_until_ms.is_some()
        || extra_changed;
    if !changed {
        return false;
    }
    *owners = observed_owners.to_vec();
    *paused = observed_paused;
    *phase = ManagedResourcePhase::Active;
    *tombstone_until_ms = None;
    *last_error = None;
    *revision = revision.saturating_add(1);
    true
}

pub async fn get_topic(
    client: &kube::Client,
    namespace: &str,
    queue: &str,
    topic: &str,
) -> anyhow::Result<Option<RustQueueTopic>> {
    let value = Api::<RustQueueTopic>::namespaced(client.clone(), namespace)
        .get_opt(&topic_resource_name(queue, topic))
        .await?;
    if value
        .as_ref()
        .is_some_and(|resource| resource.spec.queue != queue || resource.spec.topic != topic)
    {
        bail!("topic resource hash collision")
    }
    Ok(value)
}

pub async fn get_channel(
    client: &kube::Client,
    namespace: &str,
    queue: &str,
    topic: &str,
    channel: &str,
) -> anyhow::Result<Option<RustQueueChannel>> {
    let value = Api::<RustQueueChannel>::namespaced(client.clone(), namespace)
        .get_opt(&channel_resource_name(queue, topic, channel))
        .await?;
    if value.as_ref().is_some_and(|resource| {
        resource.spec.queue != queue
            || resource.spec.topic != topic
            || resource.spec.channel != channel
    }) {
        bail!("channel resource hash collision")
    }
    Ok(value)
}

pub fn topic_resource_name(queue: &str, topic: &str) -> String {
    hashed_name("topic", &[queue, topic])
}

pub fn channel_resource_name(queue: &str, topic: &str, channel: &str) -> String {
    hashed_name("channel", &[queue, topic, channel])
}

fn hashed_name(prefix: &str, fields: &[&str]) -> String {
    let mut digest = Sha256::new();
    for field in fields {
        digest.update((field.len() as u64).to_be_bytes());
        digest.update(field.as_bytes());
    }
    format!("{prefix}-{}", &hex::encode(digest.finalize())[..32])
}

fn metadata(
    mut metadata: ObjectMeta,
    queue: &str,
    owner: k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference,
) -> ObjectMeta {
    metadata.labels = Some(BTreeMap::from([(
        "rustqueue.io/queue".into(),
        queue.into(),
    )]));
    metadata.owner_references = Some(vec![owner]);
    metadata
}

fn may_reconcile(phase: &ManagedResourcePhase, tombstone_until_ms: Option<i64>) -> bool {
    *phase == ManagedResourcePhase::Active
        || (*phase == ManagedResourcePhase::Tombstoned
            && tombstone_until_ms.is_none_or(|until| until <= now_ms() as i64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resource_names_are_stable_and_distinguish_boundaries() {
        assert_eq!(
            topic_resource_name("q", "orders"),
            topic_resource_name("q", "orders")
        );
        assert_ne!(
            channel_resource_name("q", "a:b", "c"),
            channel_resource_name("q", "a", "b:c")
        );
    }

    #[test]
    fn multi_owner_observation_does_not_rewrite_topic_policy() {
        let mut resource = RustQueueTopic::new(
            "topic",
            RustQueueTopicSpec {
                queue: "queue".into(),
                topic: "orders".into(),
                owners: vec!["broker-a".into()],
                phase: ManagedResourcePhase::Active,
                revision: 1,
                paused: false,
                delivery_mode: TopicDeliveryMode::TtlDiscard,
                message_ttl_seconds: Some(60),
                tombstone_until_ms: None,
                last_error: None,
                operation: None,
            },
        );
        let mut observed = TopicView {
            name: "orders".into(),
            owners: vec!["broker-a".into(), "broker-b".into()],
            delivery_mode: "RELIABLE".into(),
            ..Default::default()
        };

        assert!(apply_observed_topic(&mut resource, &observed));
        assert_eq!(resource.spec.delivery_mode, TopicDeliveryMode::TtlDiscard);
        assert_eq!(resource.spec.message_ttl_seconds, Some(60));

        observed.owners.pop();
        assert!(apply_observed_topic(&mut resource, &observed));
        assert_eq!(resource.spec.delivery_mode, TopicDeliveryMode::Reliable);
        assert_eq!(resource.spec.message_ttl_seconds, None);
    }

    #[test]
    fn observed_resources_reactivate_expired_tombstones_without_field_drift() {
        let mut topic = RustQueueTopic::new(
            "topic",
            RustQueueTopicSpec {
                queue: "queue".into(),
                topic: "orders".into(),
                owners: vec!["broker-a".into()],
                phase: ManagedResourcePhase::Tombstoned,
                revision: 1,
                paused: false,
                delivery_mode: TopicDeliveryMode::Reliable,
                message_ttl_seconds: None,
                tombstone_until_ms: Some(1),
                last_error: None,
                operation: None,
            },
        );
        let observed = TopicView {
            name: "orders".into(),
            owners: vec!["broker-a".into()],
            delivery_mode: "RELIABLE".into(),
            ..Default::default()
        };

        assert!(apply_observed_topic(&mut topic, &observed));
        assert_eq!(topic.spec.phase, ManagedResourcePhase::Active);
        assert_eq!(topic.spec.tombstone_until_ms, None);

        let mut channel = RustQueueChannel::new(
            "channel",
            RustQueueChannelSpec {
                queue: "queue".into(),
                topic: "orders".into(),
                channel: "workers".into(),
                owners: vec!["broker-a".into()],
                phase: ManagedResourcePhase::Tombstoned,
                revision: 1,
                paused: false,
                ephemeral: false,
                tombstone_until_ms: Some(1),
                last_error: None,
                operation: None,
            },
        );
        let observed = crate::model::ChannelView {
            name: "workers".into(),
            owners: vec!["broker-a".into()],
            ..Default::default()
        };

        assert!(apply_observed_channel(&mut channel, &observed));
        assert_eq!(channel.spec.phase, ManagedResourcePhase::Active);
        assert_eq!(channel.spec.tombstone_until_ms, None);
    }
}
