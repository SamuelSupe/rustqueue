use crate::crd::RustQueueStatus;
use crate::resources::{ResourceSet, MANAGER};
use crate::RustQueue;
use k8s_openapi::api::apps::v1::{DaemonSet, Deployment, StatefulSet};
use k8s_openapi::api::core::v1::{Service, ServiceAccount};
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use k8s_openapi::api::rbac::v1::{Role, RoleBinding};
use kube::api::{Api, DeleteParams, ObjectMeta, Patch, PatchParams};
use kube::core::NamespaceResourceScope;
use kube::{Resource, ResourceExt};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::json;
use std::fmt::Debug;

async fn ssa_apply<K>(
    client: &kube::Client,
    namespace: &str,
    params: &PatchParams,
    resource: &K,
) -> anyhow::Result<()>
where
    K: Resource<Scope = NamespaceResourceScope, DynamicType = ()>
        + Clone
        + Debug
        + DeserializeOwned
        + Serialize,
{
    Api::<K>::namespaced(client.clone(), namespace)
        .patch(&resource.name_any(), params, &Patch::Apply(resource))
        .await?;
    Ok(())
}

async fn delete_if_owned<K>(
    client: &kube::Client,
    namespace: &str,
    name: &str,
    owner_uid: Option<&str>,
) -> anyhow::Result<()>
where
    K: Resource<Scope = NamespaceResourceScope, DynamicType = ()>
        + Clone
        + Debug
        + DeserializeOwned,
{
    let api = Api::<K>::namespaced(client.clone(), namespace);
    if api
        .get_opt(name)
        .await?
        .as_ref()
        .is_some_and(|resource| controlled_by(resource.meta(), owner_uid))
    {
        api.delete(name, &DeleteParams::default()).await?;
    }
    Ok(())
}

pub(super) async fn resources(
    client: &kube::Client,
    namespace: &str,
    set: ResourceSet,
) -> anyhow::Result<()> {
    let params = PatchParams::apply(MANAGER).force();
    let cluster_name = set.brokers.name_any();
    let owner_uid = set
        .brokers
        .metadata
        .owner_references
        .as_deref()
        .and_then(|owners| owners.iter().find(|owner| owner.controller == Some(true)))
        .map(|owner| owner.uid.clone());
    ssa_apply(client, namespace, &params, &set.config).await?;
    ssa_apply(client, namespace, &params, &set.broker_network_policy).await?;
    ssa_apply(client, namespace, &params, &set.brokers).await?;
    ssa_apply(client, namespace, &params, &set.broker_pdb).await?;
    runtime_resources(client, namespace, &set).await?;

    if !set.retain_existing_kodo_resources {
        let uid = owner_uid.as_deref();
        let gateway_name = format!("{cluster_name}-kodo-gateway");
        if set.kodo_gateway.is_none() {
            delete_if_owned::<StatefulSet>(client, namespace, &gateway_name, uid).await?;
        }
        if set.kodo_gateway_service.is_none() {
            delete_if_owned::<Service>(
                client,
                namespace,
                &format!("{cluster_name}-kodo-publish"),
                uid,
            )
            .await?;
        }
        if set.kodo_gateway_headless_service.is_none() {
            delete_if_owned::<Service>(
                client,
                namespace,
                &format!("{cluster_name}-kodo-gateways"),
                uid,
            )
            .await?;
        }
        if set.kodo_gateway_pdb.is_none() {
            delete_if_owned::<PodDisruptionBudget>(
                client,
                namespace,
                &format!("{gateway_name}-pdb"),
                uid,
            )
            .await?;
        }
        if set.kodo_gateway_network_policy.is_none() {
            delete_if_owned::<NetworkPolicy>(
                client,
                namespace,
                &format!("{cluster_name}-kodo-gateway-ingress"),
                uid,
            )
            .await?;
        }
    }
    Ok(())
}

pub(super) async fn runtime_resources(
    client: &kube::Client,
    namespace: &str,
    set: &ResourceSet,
) -> anyhow::Result<()> {
    let params = PatchParams::apply(MANAGER).force();
    ssa_apply::<ServiceAccount>(client, namespace, &params, &set.service_account).await?;
    ssa_apply::<Role>(client, namespace, &params, &set.role).await?;
    ssa_apply::<RoleBinding>(client, namespace, &params, &set.role_binding).await?;
    ssa_apply::<NetworkPolicy>(client, namespace, &params, &set.network_policy).await?;
    if let Some(policy) = &set.kodo_gateway_network_policy {
        ssa_apply(client, namespace, &params, policy).await?;
    }
    for service in [
        Some(&set.broker_service),
        Some(&set.discovery_service),
        Some(&set.proxy_service),
        set.kodo_gateway_service.as_ref(),
        set.kodo_gateway_headless_service.as_ref(),
    ]
    .into_iter()
    .flatten()
    {
        ssa_apply(client, namespace, &params, service).await?;
    }
    ssa_apply::<Deployment>(client, namespace, &params, &set.discovery).await?;
    ssa_apply::<DaemonSet>(client, namespace, &params, &set.proxy).await?;
    if let Some(gateway) = &set.kodo_gateway {
        ssa_apply(client, namespace, &params, gateway).await?;
    }
    ssa_apply::<PodDisruptionBudget>(client, namespace, &params, &set.discovery_pdb).await?;
    if let Some(pdb) = &set.kodo_gateway_pdb {
        ssa_apply(client, namespace, &params, pdb).await?;
    }
    Ok(())
}

fn controlled_by(metadata: &ObjectMeta, owner_uid: Option<&str>) -> bool {
    owner_uid.is_some_and(|owner_uid| {
        metadata.owner_references.as_deref().is_some_and(|owners| {
            owners
                .iter()
                .any(|owner| owner.controller == Some(true) && owner.uid == owner_uid)
        })
    })
}

pub(super) async fn status(
    client: &kube::Client,
    cluster: &RustQueue,
    status: RustQueueStatus,
) -> anyhow::Result<()> {
    if !status_changed(cluster, &status) {
        return Ok(());
    }
    let namespace = cluster.namespace().expect("validated namespace");
    Api::<RustQueue>::namespaced(client.clone(), &namespace)
        .patch_status(
            &cluster.name_any(),
            &PatchParams::apply(MANAGER),
            &Patch::Merge(json!({"status": status})),
        )
        .await?;
    Ok(())
}

fn status_changed(cluster: &RustQueue, next: &RustQueueStatus) -> bool {
    cluster.status.as_ref() != Some(next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;

    #[test]
    fn optional_resource_cleanup_requires_the_cluster_owner() {
        let metadata = ObjectMeta {
            owner_references: Some(vec![OwnerReference {
                api_version: "rustqueue.io/v1".into(),
                kind: "RustQueue".into(),
                name: "queue".into(),
                uid: "queue-uid".into(),
                controller: Some(true),
                block_owner_deletion: Some(true),
            }]),
            ..Default::default()
        };
        assert!(controlled_by(&metadata, Some("queue-uid")));
        assert!(!controlled_by(&metadata, Some("other-uid")));
        assert!(!controlled_by(&metadata, None));
    }

    #[test]
    fn unchanged_status_does_not_trigger_patch() {
        let status = RustQueueStatus {
            observed_generation: Some(2),
            desired_brokers: 3,
            ready_brokers: 3,
            phase: "Ready".into(),
            message: "ok".into(),
            active_storage_feature_level: 1,
            ..Default::default()
        };
        let mut cluster: RustQueue = serde_json::from_value(json!({
            "apiVersion": "rustqueue.io/v1",
            "kind": "RustQueue",
            "metadata": {"name": "queue", "namespace": "test"},
            "spec": {"image": "rustqueue:test"}
        }))
        .unwrap();
        assert!(status_changed(&cluster, &status));
        cluster.status = Some(status.clone());
        assert!(!status_changed(&cluster, &status));

        let mut updated = status;
        updated.ready_brokers = 2;
        assert!(status_changed(&cluster, &updated));
    }
}
