mod apply;
mod auth;
mod drain;
mod kodo_cutover;
mod leadership;
mod nodes;
mod operations;
mod preflight;
mod status;
mod storage;
mod validation;

use validation::{validate, with_storage_feature_floor};

use crate::resources::{self, BuildInput};
use crate::RustQueue;
use anyhow::{bail, Context as _};
use futures::StreamExt;
use k8s_openapi::api::apps::v1::{Deployment, StatefulSet};
use k8s_openapi::api::core::v1::Service;
use kube::api::Api;
use kube::runtime::controller::{Action, Controller};
use kube::runtime::watcher;
use kube::{Client, ResourceExt};
use status::{OperationUpdate, StatusBuilder};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

const KODO_REPLICAS: i32 = rustqueue_telemetry::routing::kodo::SHARDS as i32;
const KODO_BOOTSTRAP_RETENTION_SECONDS: u64 = 180;
const MAX_BROKER_CONTROL_RESPONSE_BYTES: usize = 64 * 1024;

pub(super) struct ContextData {
    pub client: Client,
    pub http: reqwest::Client,
    pub leader: Arc<AtomicBool>,
    pub leadership: watch::Receiver<bool>,
}

async fn read_broker_json<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
) -> anyhow::Result<T> {
    rustqueue_telemetry::read_json_bounded(response, MAX_BROKER_CONTROL_RESPONSE_BYTES).await
}

#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct ReconcileError(#[from] anyhow::Error);

pub async fn run(leader: Arc<AtomicBool>) -> anyhow::Result<()> {
    let client = Client::try_default().await?;
    let namespace = watch_namespace();
    let (mut leadership, leadership_updates) =
        leadership::start(client.clone(), namespace.clone(), Arc::clone(&leader));
    let context = Arc::new(ContextData {
        client: client.clone(),
        http: reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_secs(3))
            .redirect(reqwest::redirect::Policy::none())
            .build()?,
        leader,
        leadership: leadership_updates,
    });
    let clusters = Api::<RustQueue>::namespaced(client.clone(), &namespace);
    let stateful_sets = Api::<StatefulSet>::namespaced(client.clone(), &namespace);
    let deployments = Api::<Deployment>::namespaced(client.clone(), &namespace);
    let services = Api::<Service>::namespaced(client, &namespace);
    tracing::info!(%namespace, "share-nothing RustQueue Operator started");
    let controller = Controller::new(clusters, watcher::Config::default())
        .owns(stateful_sets, watcher::Config::default())
        .owns(deployments, watcher::Config::default())
        .owns(services, watcher::Config::default())
        .run(reconcile, error_policy, context)
        .for_each(|result| async move {
            match result {
                Ok((reference, _)) => tracing::debug!(object = %reference.name, "reconciled"),
                Err(error) => tracing::warn!(%error, "controller stream error"),
            }
        });
    tokio::select! {
        result = &mut leadership => {
            bail!("operator leader election task stopped unexpectedly: {result:?}")
        }
        _ = controller => {
            leadership.abort();
            bail!("operator controller stream stopped unexpectedly")
        }
    }
}

async fn reconcile(
    cluster: Arc<RustQueue>,
    context: Arc<ContextData>,
) -> Result<Action, ReconcileError> {
    if !context.leader.load(Ordering::Acquire) {
        return Ok(Action::requeue(Duration::from_secs(2)));
    }
    let result = tokio::select! {
        result = reconcile_inner(Arc::clone(&cluster), Arc::clone(&context)) => result,
        _ = wait_for_leadership_loss(context.leadership.clone()) => {
            return Ok(Action::requeue(Duration::from_secs(2)));
        }
    };
    if !context.leader.load(Ordering::Acquire) {
        return Ok(Action::requeue(Duration::from_secs(2)));
    }
    match result {
        Ok(action) => Ok(action),
        Err(error) => {
            if context.leader.load(Ordering::Acquire) {
                record_reconcile_error(&context, &cluster, &error).await;
            }
            Err(error.into())
        }
    }
}

async fn wait_for_leadership_loss(mut leadership: watch::Receiver<bool>) {
    if !*leadership.borrow() {
        return;
    }
    while leadership.changed().await.is_ok() {
        if !*leadership.borrow() {
            return;
        }
    }
}

async fn reconcile_inner(
    cluster: Arc<RustQueue>,
    context: Arc<ContextData>,
) -> anyhow::Result<Action> {
    if is_terminating(&cluster) {
        tracing::debug!(
            cluster = %cluster.name_any(),
            "RustQueue is terminating; skipping reconciliation"
        );
        return Ok(Action::await_change());
    }
    let active_feature_floor = previous_feature_level(&cluster);
    validate(&cluster, active_feature_floor)?;
    let mut cluster = with_storage_feature_floor(cluster, active_feature_floor);
    let namespace = cluster
        .namespace()
        .context("RustQueue must be namespaced")?;
    let effective_image = cluster
        .spec
        .rollout
        .rollback_to_image
        .as_deref()
        .unwrap_or(&cluster.spec.image);
    let effective_image = effective_image.to_owned();
    let statefulsets: Api<StatefulSet> = Api::namespaced(context.client.clone(), &namespace);
    let current_set = statefulsets.get_opt(&cluster.name_any()).await?;
    let current = current_set
        .as_ref()
        .and_then(|set| set.spec.as_ref())
        .and_then(|spec| spec.replicas)
        .unwrap_or(0);
    let current_kodo_gateway = statefulsets
        .get_opt(&format!("{}-kodo-gateway", cluster.name_any()))
        .await?;
    let current_gateways_active = statefulset_has_replicas(current_kodo_gateway.as_ref());
    let decommission_blocked = kodo_decommission_blocked(
        cluster.spec.kodo_compatibility.enabled,
        cluster.spec.kodo_compatibility.decommission_confirmed,
        current_gateways_active,
    );
    let auth = auth::ensure(&context.client, &cluster, &namespace).await?;
    let eligible = nodes::eligible(
        &context.client,
        &cluster.spec.eligible_node_selector,
        &cluster.spec.broker_scheduling.topology_key,
    )
    .await?;
    let ordinary_desired = ordinary_desired_brokers(
        eligible.scale_capacity(current),
        cluster.spec.min_brokers,
        cluster.spec.max_brokers,
    );
    let desired = if cluster.spec.kodo_compatibility.enabled {
        KODO_REPLICAS
    } else if current_gateways_active && !cluster.spec.kodo_compatibility.decommission_confirmed {
        ordinary_desired.max(KODO_REPLICAS)
    } else {
        ordinary_desired
    };
    let current_discovery = Api::<Deployment>::namespaced(context.client.clone(), &namespace)
        .get_opt(&format!("{}-discovery", cluster.name_any()))
        .await?;
    let current_discovery_service = Api::<Service>::namespaced(context.client.clone(), &namespace)
        .get_opt(&format!("{}-discovery", cluster.name_any()))
        .await?;
    if decommission_blocked {
        recover_active_runtime(
            &context,
            &cluster,
            &namespace,
            &auth,
            current_set.as_ref(),
            current_discovery.as_ref(),
            current_discovery_service.as_ref(),
            current_gateways_active,
        )
        .await?;
        let message = "Kodo Gateway decommission is blocked: stop every Kodo workload using this \
                       Discovery service, then set \
                       spec.kodoCompatibility.decommissionConfirmed=true";
        let ready = nodes::ready_brokers(&context.client, &namespace, &cluster.name_any()).await?;
        let status = StatusBuilder::new(
            &cluster,
            desired,
            ready.min(current),
            previous_feature_level(&cluster),
        )
        .summary("KodoDecommissionBlocked", message)
        .condition("Ready", false, "KodoDecommissionBlocked", message)
        .condition("Progressing", false, "KodoDecommissionBlocked", message)
        .condition("Degraded", true, "KodoDecommissionBlocked", message)
        .condition(
            "KodoGatewaysActive",
            true,
            "RetainedForSafety",
            "Kodo Gateways and their existing Discovery route remain active",
        )
        .condition(
            "KodoDecommissionConfirmed",
            false,
            "ConfirmationRequired",
            message,
        )
        .build();
        apply::status(&context.client, &cluster, status).await?;
        return Ok(Action::requeue(Duration::from_secs(5)));
    }

    let target_preflight =
        preflight::target_image(&context, &cluster, &namespace, &effective_image).await?;
    if !matches!(target_preflight, preflight::Outcome::Ready { .. }) && current > 0 {
        recover_active_runtime(
            &context,
            &cluster,
            &namespace,
            &auth,
            current_set.as_ref(),
            current_discovery.as_ref(),
            current_discovery_service.as_ref(),
            current_gateways_active,
        )
        .await?;
    }
    if preflight_status(
        &context,
        &cluster,
        desired,
        current,
        &effective_image,
        &target_preflight,
    )
    .await?
    {
        return Ok(Action::requeue(Duration::from_secs(5)));
    }

    let mut active_feature_level = previous_feature_level(&cluster);
    let mut broker_preflight_pending: Option<String> = None;
    if current > 0 {
        let broker_preflight =
            preflight::current_brokers(&context, &cluster, &namespace, &auth).await?;
        match &broker_preflight {
            preflight::Outcome::Ready {
                active_feature_level: active,
            } => {
                let lifted = *active > active_feature_level;
                active_feature_level = *active;
                cluster = with_storage_feature_floor(cluster, active_feature_level);
                validate(&cluster, active_feature_level)?;
                if lifted {
                    // Re-verify the target image against the live PVC feature floor
                    // so a stale or reset status cannot bypass the rollback fence.
                    let recheck =
                        preflight::target_image(&context, &cluster, &namespace, &effective_image)
                            .await?;
                    if preflight_status(
                        &context,
                        &cluster,
                        desired,
                        current,
                        &effective_image,
                        &recheck,
                    )
                    .await?
                    {
                        return Ok(Action::requeue(Duration::from_secs(5)));
                    }
                }
            }
            preflight::Outcome::Partial {
                active_feature_level: active,
                reason,
            } => {
                let lifted = *active > active_feature_level;
                active_feature_level = active_feature_level.max(*active);
                cluster = with_storage_feature_floor(cluster, active_feature_level);
                validate(&cluster, active_feature_level)?;
                if lifted {
                    let recheck =
                        preflight::target_image(&context, &cluster, &namespace, &effective_image)
                            .await?;
                    if preflight_status(
                        &context,
                        &cluster,
                        desired,
                        current,
                        &effective_image,
                        &recheck,
                    )
                    .await?
                    {
                        return Ok(Action::requeue(Duration::from_secs(5)));
                    }
                }
                if should_block_apply_on_partial_preflight(
                    cluster.spec.storage_feature_level,
                    active_feature_level,
                ) {
                    recover_active_runtime(
                        &context,
                        &cluster,
                        &namespace,
                        &auth,
                        current_set.as_ref(),
                        current_discovery.as_ref(),
                        current_discovery_service.as_ref(),
                        current_gateways_active,
                    )
                    .await?;
                    let pending = preflight::Outcome::Pending(reason.clone());
                    if preflight_status(
                        &context,
                        &cluster,
                        desired,
                        current,
                        &effective_image,
                        &pending,
                    )
                    .await?
                    {
                        return Ok(Action::requeue(Duration::from_secs(5)));
                    }
                }
                tracing::warn!(
                    cluster = %cluster.name_any(),
                    %reason,
                    "proceeding with resource reconciliation while some Brokers are unreachable; disruptive rollouts remain gated"
                );
                broker_preflight_pending = Some(reason.clone());
            }
            preflight::Outcome::Pending(_) | preflight::Outcome::Blocked(_) => {
                recover_active_runtime(
                    &context,
                    &cluster,
                    &namespace,
                    &auth,
                    current_set.as_ref(),
                    current_discovery.as_ref(),
                    current_discovery_service.as_ref(),
                    current_gateways_active,
                )
                .await?;
                if preflight_status(
                    &context,
                    &cluster,
                    desired,
                    current,
                    &effective_image,
                    &broker_preflight,
                )
                .await?
                {
                    return Ok(Action::requeue(Duration::from_secs(5)));
                }
            }
        }
    }
    preflight::cleanup_old_probes(&context, &cluster, &namespace, &effective_image).await?;

    let storage =
        storage::reconcile(&context.client, &cluster, &namespace, current.max(desired)).await?;
    if storage.state != storage::StorageState::Ready {
        if current > 0 {
            recover_active_runtime(
                &context,
                &cluster,
                &namespace,
                &auth,
                current_set.as_ref(),
                current_discovery.as_ref(),
                current_discovery_service.as_ref(),
                current_gateways_active,
            )
            .await?;
        }
        let ready = nodes::ready_brokers(&context.client, &namespace, &cluster.name_any()).await?;
        let blocked = storage.state == storage::StorageState::Blocked;
        let phase = if blocked {
            "StorageBlocked"
        } else {
            "StorageResizing"
        };
        let status =
            StatusBuilder::new(&cluster, desired, ready.min(current), active_feature_level)
                .summary(phase, &storage.message)
                .condition("Ready", false, phase, &storage.message)
                .condition("Progressing", !blocked, phase, &storage.message)
                .condition("Degraded", blocked, phase, &storage.message)
                .condition("StorageReady", false, phase, &storage.message)
                .condition(
                    "Upgradeable",
                    true,
                    "PreflightPassed",
                    "binary compatibility checks passed",
                )
                .orphaned_pvcs(storage.orphaned_pvcs)
                .build();
        apply::status(&context.client, &cluster, status).await?;
        return Ok(Action::requeue(Duration::from_secs(5)));
    }

    let applied_replicas = if current == 0 || desired > current {
        desired
    } else {
        current
    };
    let mounted_secret_revision =
        auth::mounted_secret_revision(&context.client, &cluster, &namespace, &auth).await?;
    let claim_template_size =
        storage::claim_template_size(current_set.as_ref(), &cluster.spec.storage_size);
    let staged = resources::build(BuildInput {
        cluster: &cluster,
        replicas: applied_replicas,
        kodo_gateway_replicas: 0,
        advertise_kodo_gateways: false,
        discovery_service_kodo: Some(false),
        activate_kodo_cleanup: false,
        retain_existing_kodo_resources: !cluster.spec.kodo_compatibility.enabled
            && current_gateways_active,
        image: &effective_image,
        claim_template_size: &claim_template_size,
        secret_name: &auth.name,
        mounted_secret_revision: &mounted_secret_revision,
    })?;
    let target_brokers_ready =
        drain::brokers_current_and_ready(&context, &cluster, &namespace, &staged.revision, desired)
            .await?;
    let ready_brokers =
        nodes::ready_brokers(&context.client, &namespace, &cluster.name_any()).await?;
    let brokers_available_for_kodo = cluster.spec.kodo_compatibility.enabled
        && kodo_gateway_activation_ready(current, ready_brokers);
    let kodo_gateways_active = cluster.spec.kodo_compatibility.enabled
        && (current_gateways_active || brokers_available_for_kodo);
    let current_gateways_ready = if current_gateways_active {
        let updated = nodes::ready_component(
            &context.client,
            &namespace,
            &cluster.name_any(),
            "kodo-gateway",
        )
        .await?;
        let configured = nodes::ready_component_revision(
            &context.client,
            &namespace,
            &cluster.name_any(),
            "kodo-gateway",
            &staged.revision,
        )
        .await?;
        complete_kodo_gateway_set(updated, configured)
    } else {
        false
    };
    let current_discovery_kodo = deployment_requests_kodo_mode(current_discovery.as_ref());
    let current_discovery_route = discovery_service_kodo_route(current_discovery_service.as_ref());
    let direct_inventory_safe =
        cluster.spec.kodo_compatibility.decommission_confirmed || ordinary_desired >= KODO_REPLICAS;
    let hold_kodo_for_disable = should_hold_kodo_for_disable(
        cluster.spec.kodo_compatibility.enabled,
        current_gateways_active,
        target_brokers_ready,
        direct_inventory_safe,
    );
    let desired_discovery_kodo = cluster.spec.kodo_compatibility.enabled || hold_kodo_for_disable;
    let (advertise_kodo_gateways, discovery_label_adoption) = discovery_target_mode(
        desired_discovery_kodo,
        current_gateways_ready,
        current_discovery.is_some(),
        current_discovery_kodo,
        current_discovery_route,
        deployment_template_has_discovery_mode(current_discovery.as_ref(), current_discovery_kodo),
        deployment_is_fully_ready(current_discovery.as_ref()),
    );
    let ready_target_discovery = nodes::ready_discovery_mode(
        &context.client,
        &namespace,
        &cluster.name_any(),
        advertise_kodo_gateways,
    )
    .await?;
    let ready_fallback_discovery = nodes::ready_discovery_mode(
        &context.client,
        &namespace,
        &cluster.name_any(),
        !advertise_kodo_gateways,
    )
    .await?;
    let discovery_replicas = cluster.spec.discovery_replicas.max(2);
    let discovery_service_kodo = discovery_target_route(
        current_discovery.is_some(),
        discovery_label_adoption,
        current_discovery_route,
        current_discovery_kodo,
        advertise_kodo_gateways,
        (ready_target_discovery, ready_fallback_discovery),
        discovery_replicas,
    );
    let kodo_gateways_advertised = cluster.spec.kodo_compatibility.enabled
        && advertise_kodo_gateways
        && discovery_service_kodo == Some(true)
        && ready_target_discovery >= discovery_replicas;
    let direct_brokers_advertised = !cluster.spec.kodo_compatibility.enabled
        && !advertise_kodo_gateways
        && current_discovery_route == Some(false)
        && deployment_runs_without_kodo(current_discovery.as_ref())
        && ready_target_discovery >= discovery_replicas;
    let kodo_cutover_elapsed = condition_true_for(
        &cluster,
        "KodoGatewaysAdvertised",
        cluster.spec.kodo_compatibility.cutover_grace_seconds,
    );
    let producer_restart = kodo_cutover::producer_restart_fence(
        cluster.spec.kodo_compatibility.enabled,
        kodo_gateways_advertised,
        &cluster.spec.kodo_compatibility.producer_restart_nonce,
        cluster
            .status
            .as_ref()
            .and_then(|status| status.kodo_producer_restart_baseline_nonce.as_deref()),
    );
    let direct_cutover_elapsed = condition_true_for(
        &cluster,
        "KodoDirectBrokersAdvertised",
        cluster.spec.kodo_compatibility.cutover_grace_seconds,
    );
    let retain_existing_kodo_resources = !cluster.spec.kodo_compatibility.enabled
        && current_gateways_active
        && (!direct_inventory_safe
            || !direct_brokers_advertised
            || (!cluster.spec.kodo_compatibility.decommission_confirmed
                && !direct_cutover_elapsed));
    let set = resources::build(BuildInput {
        cluster: &cluster,
        replicas: applied_replicas,
        kodo_gateway_replicas: if kodo_gateways_active || retain_existing_kodo_resources {
            KODO_REPLICAS
        } else {
            0
        },
        advertise_kodo_gateways,
        discovery_service_kodo,
        activate_kodo_cleanup: false,
        retain_existing_kodo_resources,
        image: &effective_image,
        claim_template_size: &claim_template_size,
        secret_name: &auth.name,
        mounted_secret_revision: &mounted_secret_revision,
    })?;
    let revision = set.revision.clone();
    apply::resources(&context.client, &namespace, set).await?;

    let disruptions_allowed = if cluster.spec.kodo_compatibility.enabled {
        current_gateways_ready
            && kodo_gateways_advertised
            && kodo_cutover_elapsed
            && producer_restart.confirmed
    } else if current_gateways_active && direct_brokers_advertised {
        cluster.spec.kodo_compatibility.decommission_confirmed || direct_cutover_elapsed
    } else {
        true
    };
    let (mut phase, mut message, operation) = operations::reconcile(
        &context,
        &cluster,
        &namespace,
        &auth,
        eligible,
        desired,
        current,
        &revision,
        &effective_image,
        disruptions_allowed,
        broker_preflight_pending,
    )
    .await?;
    let broker_health =
        nodes::broker_health(&context.client, &namespace, &cluster.name_any()).await?;
    let ready = broker_health.ready;
    let ready_kodo_gateways = if kodo_gateways_active {
        nodes::ready_component(
            &context.client,
            &namespace,
            &cluster.name_any(),
            "kodo-gateway",
        )
        .await?
    } else {
        0
    };
    let kodo_gateways_ready = !cluster.spec.kodo_compatibility.enabled
        || (kodo_gateways_active && ready_kodo_gateways == KODO_REPLICAS);
    if phase == "Ready" && !kodo_gateways_ready {
        phase = "WaitingForKodoGateways".into();
        message =
            format!("{ready_kodo_gateways} of {KODO_REPLICAS} Kodo publish gateways are Ready");
    }
    let kodo_advertisement_ready =
        !cluster.spec.kodo_compatibility.enabled || kodo_gateways_advertised;
    if phase == "Ready" && !kodo_advertisement_ready {
        phase = "WaitingForKodoAdvertisement".into();
        message = "waiting for the replacement Discovery set to become Ready".into();
    }
    let kodo_cutover_ready = !cluster.spec.kodo_compatibility.enabled
        || (current_gateways_ready && kodo_gateways_advertised && kodo_cutover_elapsed);
    if phase == "Ready" && !kodo_cutover_ready {
        phase = "WaitingForKodoCutover".into();
        message = format!(
            "waiting {} seconds for the Gateway Discovery cutover to remain stable",
            cluster.spec.kodo_compatibility.cutover_grace_seconds
        );
    }
    let kodo_producer_restart_ready =
        !cluster.spec.kodo_compatibility.enabled || producer_restart.confirmed;
    let producer_restart_is_only_blocker = cluster.spec.kodo_compatibility.enabled
        && current_gateways_ready
        && kodo_gateways_advertised
        && kodo_cutover_elapsed
        && !producer_restart.confirmed;
    if !kodo_producer_restart_ready
        && (phase == "Ready"
            || (phase == "WaitingForKodoCutover" && producer_restart_is_only_blocker))
    {
        phase = "WaitingForKodoProducerRestart".into();
        message = "restart every Kodo publisher after Gateway advertisement, then change \
                   spec.kodoCompatibility.producerRestartNonce"
            .into();
    }
    if phase == "Ready" && retain_existing_kodo_resources {
        phase = "DisablingKodo".into();
        message = if !direct_inventory_safe {
            "at least three direct Brokers are required before Kodo Gateways can be removed".into()
        } else if !direct_brokers_advertised {
            "waiting for Discovery to advertise direct Broker addresses".into()
        } else {
            format!(
                "waiting {} seconds before removing the previous Kodo Gateways",
                cluster.spec.kodo_compatibility.cutover_grace_seconds
            )
        };
    }
    let kodo = cluster.spec.kodo_compatibility.enabled;
    let ready_condition = phase == "Ready"
        && ready == desired
        && kodo_gateways_ready
        && kodo_advertisement_ready
        && kodo_cutover_ready
        && kodo_producer_restart_ready
        && !retain_existing_kodo_resources;
    let degraded = matches!(
        phase.as_str(),
        "InsufficientNodes" | "MaintenanceBlocked" | "RolloutBlocked" | "RolloutFailed"
    );
    let progressing = !ready_condition && !degraded && phase != "Maintenance";
    let maintenance_enabled = cluster
        .spec
        .maintenance
        .as_ref()
        .is_some_and(|request| request.enabled);
    let (maint_reason, maint_msg) = if maintenance_enabled {
        ("Requested", "a Broker is intentionally drained")
    } else {
        ("NotRequested", "no Broker maintenance is requested")
    };
    let (orphan_reason, orphan_msg) = if storage.orphaned_pvcs.is_empty() {
        ("None", "no retained orphan PVCs")
    } else {
        (
            "RetainedAfterScaleDown",
            "retained PVCs require an explicit operator decision",
        )
    };
    let (avail_reason, avail_msg) = if broker_health.unavailable.is_empty() {
        ("AllReady", "all Broker Pods are Ready".into())
    } else {
        ("PodsUnavailable", broker_health.unavailable.join("; "))
    };
    let (gw_active_r, gw_active_m) = match (kodo, kodo_gateways_active) {
        (false, _) => ("Disabled", "Kodo compatibility is disabled"),
        (true, true) => ("Active", "Kodo publish gateway replicas are activated"),
        (true, false) => (
            "WaitingForBrokers",
            "waiting for two Ready Brokers before starting Kodo Gateways",
        ),
    };
    let (gw_ready_r, gw_ready_m) = match (kodo, kodo_gateways_ready) {
        (false, _) => ("Disabled", "Kodo compatibility is disabled".into()),
        (true, true) => (
            "AllReady",
            format!("{ready_kodo_gateways} of {KODO_REPLICAS} Kodo publish gateways are Ready"),
        ),
        (true, false) => (
            "PodsUnavailable",
            format!("{ready_kodo_gateways} of {KODO_REPLICAS} Kodo publish gateways are Ready"),
        ),
    };
    let (gw_adv_r, gw_adv_m) = match (kodo, kodo_gateways_advertised) {
        (false, _) => ("Disabled", "Kodo compatibility is disabled"),
        (true, true) => (
            "Advertised",
            "Discovery advertises the stable Kodo Gateway addresses",
        ),
        (true, false) => (
            "WaitingForGateways",
            "Discovery Service has not switched to the stable Kodo Gateway addresses",
        ),
    };
    let (cutover_r, cutover_m) = match (kodo, kodo_cutover_ready) {
        (false, _) => ("Disabled", "Kodo compatibility is disabled".into()),
        (true, true) => (
            "DiscoveryGraceElapsed",
            "Kodo Gateway Discovery stability grace has elapsed".into(),
        ),
        (true, false) => (
            "WaitingForDiscoveryGrace",
            format!(
                "waiting {} seconds after Gateway advertisement",
                cluster.spec.kodo_compatibility.cutover_grace_seconds
            ),
        ),
    };
    let (restart_r, restart_m) = match (kodo, producer_restart.confirmed, kodo_gateways_advertised) {
        (false, _, _) => ("Disabled", "Kodo compatibility is disabled"),
        (true, true, _) => ("NonceChangedAfterAdvertisement", "Kodo producer restart was explicitly confirmed after Gateway advertisement"),
        (true, false, true) => ("WaitingForRestart", "restart every Kodo publisher, wait for it to become Ready, then change producerRestartNonce"),
        (true, false, false) => ("WaitingForAdvertisement", "producer restart confirmation is accepted only after Gateway advertisement"),
    };
    let (direct_r, direct_m) = match (kodo, direct_brokers_advertised, direct_inventory_safe) {
        (true, _, _) => ("GatewayMode", "Discovery advertises Kodo Gateway addresses"),
        (false, true, _) => ("Advertised", "Discovery advertises direct Broker addresses"),
        (false, false, false) => (
            "WaitingForSafeInventory",
            "fewer than three direct Brokers would be visible to Kodo",
        ),
        (false, false, true) => (
            "WaitingForSafeInventory",
            "Discovery has not completed its direct Broker cutover",
        ),
    };
    let (cleanup_r, cleanup_m) = if kodo {
        ("NotRequested", "Kodo automatic cleanup is disabled")
    } else {
        ("Disabled", "Kodo compatibility is disabled")
    };
    let (decomm_r, decomm_m) = match (kodo, cluster.spec.kodo_compatibility.decommission_confirmed)
    {
        (true, _) => ("CompatibilityActive", "Kodo compatibility is active"),
        (false, true) => (
            "Confirmed",
            "all Kodo workloads were explicitly confirmed stopped",
        ),
        (false, false) => ("NotRequired", "no Kodo Gateway decommission is in progress"),
    };
    let mut builder = StatusBuilder::new(&cluster, desired, ready, active_feature_level)
        .summary(&phase, &message)
        .condition("Ready", ready_condition, &phase, &message)
        .condition("Progressing", progressing, &phase, &message)
        .condition("Degraded", degraded, &phase, &message)
        .condition("StorageReady", true, "CapacityReady", &storage.message)
        .condition(
            "Upgradeable",
            true,
            "PreflightPassed",
            "binary compatibility checks passed",
        )
        .condition("Maintenance", maintenance_enabled, maint_reason, maint_msg)
        .condition(
            "OrphanedPVCs",
            !storage.orphaned_pvcs.is_empty(),
            orphan_reason,
            orphan_msg,
        )
        .condition(
            "BrokersAvailable",
            broker_health.unavailable.is_empty(),
            avail_reason,
            avail_msg,
        )
        .condition(
            "KodoGatewaysActive",
            kodo_gateways_active,
            gw_active_r,
            gw_active_m,
        )
        .condition(
            "KodoGatewaysReady",
            kodo && kodo_gateways_ready,
            gw_ready_r,
            gw_ready_m,
        )
        .condition(
            "KodoGatewaysAdvertised",
            kodo_gateways_advertised,
            gw_adv_r,
            gw_adv_m,
        )
        .condition(
            "KodoCutoverReady",
            kodo && kodo_cutover_ready,
            cutover_r,
            cutover_m,
        )
        .condition(
            "KodoProducerRestartConfirmed",
            kodo && producer_restart.confirmed,
            restart_r,
            restart_m,
        )
        .condition(
            "KodoDirectBrokersAdvertised",
            direct_brokers_advertised,
            direct_r,
            direct_m,
        )
        .condition("KodoCleanupActive", false, cleanup_r, cleanup_m)
        .condition(
            "KodoDecommissionConfirmed",
            !kodo && cluster.spec.kodo_compatibility.decommission_confirmed,
            decomm_r,
            decomm_m,
        )
        .orphaned_pvcs(storage.orphaned_pvcs)
        .kodo_producer_restart_baseline_nonce(producer_restart.baseline_nonce);
    if let Some(operation) = &operation {
        operation.audit(&cluster);
        builder = operation.apply(builder);
    }
    apply::status(&context.client, &cluster, builder.build()).await?;
    Ok(Action::requeue(Duration::from_secs(5)))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct KodoRuntimeRecovery {
    gateway_replicas: i32,
    advertise_gateways: bool,
    discovery_service_kodo: bool,
    retain_gateways: bool,
}

#[derive(Clone, Copy, Debug, Default)]
struct KodoRuntimeSignals {
    gateway_active: bool,
    discovery_mode: Option<bool>,
    discovery_route: Option<bool>,
    previously_active: bool,
    previously_advertised: bool,
}

fn kodo_runtime_recovery(
    enabled: bool,
    current_brokers: i32,
    ready_brokers: i32,
    signals: KodoRuntimeSignals,
) -> KodoRuntimeRecovery {
    let gateway_was_active =
        signals.gateway_active || signals.previously_active || signals.previously_advertised;
    let advertise_gateways = signals
        .discovery_mode
        .or(signals.discovery_route)
        .unwrap_or(gateway_was_active);
    let discovery_service_kodo = signals.discovery_route.unwrap_or(advertise_gateways);
    let gateway_was_active = gateway_was_active || advertise_gateways || discovery_service_kodo;
    let gateway_replicas = if gateway_was_active
        || (enabled && kodo_gateway_activation_ready(current_brokers, ready_brokers))
    {
        KODO_REPLICAS
    } else {
        0
    };
    KodoRuntimeRecovery {
        gateway_replicas,
        advertise_gateways,
        discovery_service_kodo,
        retain_gateways: !enabled && gateway_was_active,
    }
}

#[allow(clippy::too_many_arguments)]
async fn recover_runtime_resources(
    context: &ContextData,
    cluster: &RustQueue,
    namespace: &str,
    auth: &auth::AuthSecret,
    image: &str,
    current_set: Option<&StatefulSet>,
    current_discovery: Option<&Deployment>,
    current_discovery_service: Option<&Service>,
    current_gateway_active: bool,
) -> anyhow::Result<()> {
    let resumed = drain::resume_all(context, cluster, namespace, auth).await?;
    if !resumed.is_empty() {
        tracing::warn!(
            brokers = %resumed.join(","),
            "resumed Broker drains while reconciliation is blocked"
        );
    }
    let current_brokers = current_set
        .and_then(|set| set.spec.as_ref())
        .and_then(|spec| spec.replicas)
        .unwrap_or_default();
    let ready_brokers =
        nodes::ready_brokers(&context.client, namespace, &cluster.name_any()).await?;
    let recovery = kodo_runtime_recovery(
        cluster.spec.kodo_compatibility.enabled,
        current_brokers,
        ready_brokers,
        KodoRuntimeSignals {
            gateway_active: current_gateway_active,
            discovery_mode: current_discovery
                .map(|deployment| deployment_requests_kodo_mode(Some(deployment))),
            discovery_route: discovery_service_kodo_route(current_discovery_service),
            previously_active: condition_true(cluster, "KodoGatewaysActive"),
            previously_advertised: condition_true(cluster, "KodoGatewaysAdvertised"),
        },
    );
    let mounted_secret_revision =
        auth::mounted_secret_revision(&context.client, cluster, namespace, auth).await?;
    let claim_template_size = storage::claim_template_size(current_set, &cluster.spec.storage_size);
    let set = resources::build(BuildInput {
        cluster,
        replicas: current_brokers,
        kodo_gateway_replicas: recovery.gateway_replicas,
        advertise_kodo_gateways: recovery.advertise_gateways,
        discovery_service_kodo: Some(recovery.discovery_service_kodo),
        activate_kodo_cleanup: deployment_requests_kodo_cleanup(current_discovery),
        retain_existing_kodo_resources: recovery.retain_gateways,
        image,
        claim_template_size: &claim_template_size,
        secret_name: &auth.name,
        mounted_secret_revision: &mounted_secret_revision,
    })?;
    apply::runtime_resources(&context.client, namespace, &set).await?;
    tracing::warn!(
        ready_brokers,
        "reconciled runtime entrypoints without mutating Brokers"
    );
    Ok(())
}

async fn preflight_status(
    context: &ContextData,
    cluster: &RustQueue,
    desired: i32,
    current: i32,
    target_image: &str,
    outcome: &preflight::Outcome,
) -> anyhow::Result<bool> {
    let (phase, message, blocked) = match outcome {
        preflight::Outcome::Ready { .. } | preflight::Outcome::Partial { .. } => return Ok(false),
        preflight::Outcome::Pending(message) => ("Preflight", message, false),
        preflight::Outcome::Blocked(message) => ("PreflightBlocked", message, true),
    };
    let ready = nodes::ready_brokers(
        &context.client,
        &cluster.namespace().expect("validated namespace"),
        &cluster.name_any(),
    )
    .await?;
    let kind = if cluster.spec.rollout.rollback_to_image.is_some() {
        "Rollback"
    } else {
        "Rollout"
    };
    let preflight_revision = format!(
        "preflight:{}:{}",
        cluster.spec.storage_feature_level, cluster.spec.rollout.retry_nonce
    );
    let existing = cluster
        .status
        .as_ref()
        .and_then(|status| status.current_operation.as_ref())
        .filter(|operation| operation.kind == kind && operation.target == target_image);
    let revision = existing
        .map(|operation| operation.revision.clone())
        .unwrap_or(preflight_revision);
    let operation_id = existing
        .map(|operation| operation.id.clone())
        .unwrap_or_else(|| {
            status::operation_id(&kind.to_ascii_lowercase(), target_image, &revision)
        });
    let status = StatusBuilder::new(
        cluster,
        desired,
        ready.min(current),
        previous_feature_level(cluster),
    )
    .summary(phase, message)
    .condition("Ready", false, phase, message)
    .condition("Progressing", !blocked, phase, message)
    .condition("Degraded", blocked, phase, message)
    .condition("Upgradeable", false, phase, message)
    .operation(OperationUpdate {
        id: &operation_id,
        kind,
        phase: if blocked { "Blocked" } else { "Preflight" },
        target: target_image,
        revision: &revision,
        message,
        previous_image: existing
            .and_then(|operation| operation.previous_image.clone())
            .or_else(|| {
                cluster
                    .spec
                    .rollout
                    .rollback_to_image
                    .as_ref()
                    .map(|_| cluster.spec.image.clone())
            }),
        current_broker: None,
    })
    .build();
    apply::status(&context.client, cluster, status).await?;
    Ok(true)
}

fn is_terminating(cluster: &RustQueue) -> bool {
    cluster.metadata.deletion_timestamp.is_some()
}

fn should_block_apply_on_partial_preflight(
    requested_feature_level: u32,
    active_feature_level: u32,
) -> bool {
    requested_feature_level > active_feature_level
}

fn previous_feature_level(cluster: &RustQueue) -> u32 {
    cluster
        .status
        .as_ref()
        .map_or(1, |status| status.active_storage_feature_level.max(1))
}

fn statefulset_has_replicas(statefulset: Option<&StatefulSet>) -> bool {
    statefulset
        .and_then(|set| set.spec.as_ref())
        .and_then(|spec| spec.replicas)
        .is_some_and(|replicas| replicas > 0)
}

fn statefulset_broker_image(statefulset: Option<&StatefulSet>) -> Option<&str> {
    statefulset?
        .spec
        .as_ref()?
        .template
        .spec
        .as_ref()?
        .containers
        .iter()
        .find(|container| container.name == "broker")?
        .image
        .as_deref()
}

fn kodo_decommission_blocked(enabled: bool, confirmed: bool, gateways_active: bool) -> bool {
    gateways_active && !enabled && !confirmed
}

fn kodo_gateway_activation_ready(current_brokers: i32, ready_brokers: i32) -> bool {
    current_brokers >= 2 && ready_brokers >= 2
}

fn complete_kodo_gateway_set(updated: i32, configured: i32) -> bool {
    updated == KODO_REPLICAS && configured == KODO_REPLICAS
}

fn condition_true(cluster: &RustQueue, type_: &str) -> bool {
    cluster.status.as_ref().is_some_and(|status| {
        status
            .conditions
            .iter()
            .any(|condition| condition.type_ == type_ && condition.status == "True")
    })
}

fn condition_true_for(cluster: &RustQueue, type_: &str, seconds: u64) -> bool {
    cluster
        .status
        .as_ref()
        .and_then(|status| {
            status
                .conditions
                .iter()
                .find(|condition| condition.type_ == type_ && condition.status == "True")
        })
        .and_then(|condition| status::elapsed_seconds(&condition.last_transition_time))
        .is_some_and(|elapsed| elapsed >= seconds)
}

fn should_hold_kodo_for_disable(
    enabled: bool,
    gateways_active: bool,
    target_brokers_ready: bool,
    direct_inventory_safe: bool,
) -> bool {
    !enabled && gateways_active && (!target_brokers_ready || !direct_inventory_safe)
}

fn deployment_env_value<'a>(deployment: Option<&'a Deployment>, name: &str) -> Option<&'a str> {
    deployment
        .and_then(|deployment| deployment.spec.as_ref())
        .and_then(|spec| spec.template.spec.as_ref())
        .and_then(|spec| {
            spec.containers.iter().find_map(|container| {
                container.env.as_deref().and_then(|environment| {
                    environment
                        .iter()
                        .find(|variable| variable.name == name)
                        .and_then(|variable| variable.value.as_deref())
                })
            })
        })
}

fn deployment_requests_kodo_mode(deployment: Option<&Deployment>) -> bool {
    deployment_env_value(deployment, "RUSTQUEUE_KODO_COMPATIBILITY_ENABLED") == Some("true")
}

fn deployment_requests_kodo_cleanup(deployment: Option<&Deployment>) -> bool {
    deployment_env_value(deployment, "RUSTQUEUE_KODO_CLEANUP_ENABLED") == Some("true")
}

fn deployment_template_has_discovery_mode(deployment: Option<&Deployment>, kodo: bool) -> bool {
    deployment
        .and_then(|deployment| deployment.spec.as_ref())
        .and_then(|spec| spec.template.metadata.as_ref())
        .and_then(|metadata| metadata.labels.as_ref())
        .and_then(|labels| labels.get(resources::DISCOVERY_MODE_LABEL))
        .is_some_and(|mode| mode == if kodo { "kodo" } else { "direct" })
}

fn discovery_service_kodo_route(service: Option<&Service>) -> Option<bool> {
    match service
        .and_then(|service| service.spec.as_ref())
        .and_then(|spec| spec.selector.as_ref())
        .and_then(|selector| selector.get(resources::DISCOVERY_MODE_LABEL))
        .map(String::as_str)
    {
        Some("kodo") => Some(true),
        Some("direct") => Some(false),
        _ => None,
    }
}

fn discovery_target_mode(
    desired_kodo: bool,
    gateways_ready: bool,
    has_deployment: bool,
    current_kodo: bool,
    current_route: Option<bool>,
    template_mode_matches: bool,
    deployment_fully_ready: bool,
) -> (bool, bool) {
    let adopting_labels = has_deployment
        && current_route.is_none()
        && (!template_mode_matches || !deployment_fully_ready);
    let target_kodo = if adopting_labels {
        current_kodo
    } else {
        desired_kodo && (current_kodo || gateways_ready)
    };
    (target_kodo, adopting_labels)
}

fn discovery_target_route(
    has_deployment: bool,
    adopting_labels: bool,
    current_route: Option<bool>,
    current_kodo: bool,
    target_kodo: bool,
    ready: (i32, i32),
    replicas: i32,
) -> Option<bool> {
    let (target_ready, fallback_ready) = ready;
    if !has_deployment {
        return Some(target_kodo);
    }
    if adopting_labels {
        return None;
    }
    if target_ready >= replicas {
        return Some(target_kodo);
    }
    if current_route == Some(target_kodo) && fallback_ready >= replicas {
        return Some(!target_kodo);
    }
    current_route.or(Some(current_kodo))
}

fn deployment_is_fully_ready(deployment: Option<&Deployment>) -> bool {
    let Some(deployment) = deployment else {
        return false;
    };
    let generation = deployment.metadata.generation.unwrap_or_default();
    let desired = deployment
        .spec
        .as_ref()
        .and_then(|spec| spec.replicas)
        .unwrap_or_default();
    let ready = deployment
        .status
        .as_ref()
        .and_then(|status| status.ready_replicas)
        .unwrap_or_default();
    let updated = deployment
        .status
        .as_ref()
        .and_then(|status| status.updated_replicas)
        .unwrap_or_default();
    let available = deployment
        .status
        .as_ref()
        .and_then(|status| status.available_replicas)
        .unwrap_or_default();
    let observed = deployment
        .status
        .as_ref()
        .and_then(|status| status.observed_generation)
        .unwrap_or_default();
    desired > 0
        && ready >= desired
        && updated >= desired
        && available >= desired
        && observed >= generation
}

#[cfg(test)]
fn deployment_matches_revision(deployment: &Deployment, target_revision: &str) -> bool {
    deployment
        .spec
        .as_ref()
        .and_then(|spec| spec.template.metadata.as_ref())
        .and_then(|metadata| metadata.annotations.as_ref())
        .and_then(|annotations| annotations.get("rustqueue.io/revision"))
        .is_some_and(|revision| revision == target_revision)
}

#[allow(clippy::too_many_arguments)]
async fn recover_active_runtime(
    context: &ContextData,
    cluster: &RustQueue,
    namespace: &str,
    auth: &auth::AuthSecret,
    current_set: Option<&StatefulSet>,
    current_discovery: Option<&Deployment>,
    current_discovery_service: Option<&Service>,
    current_gateways_active: bool,
) -> anyhow::Result<()> {
    let active_image = statefulset_broker_image(current_set)
        .context("current Broker StatefulSet has no broker image")?;
    recover_runtime_resources(
        context,
        cluster,
        namespace,
        auth,
        active_image,
        current_set,
        current_discovery,
        current_discovery_service,
        current_gateways_active,
    )
    .await
}

#[cfg(test)]
fn deployment_advertises_kodo_cleanup(
    deployment: Option<&Deployment>,
    target_revision: &str,
) -> bool {
    let Some(deployment) = deployment else {
        return false;
    };
    deployment_requests_kodo_cleanup(Some(deployment))
        && deployment_matches_revision(deployment, target_revision)
        && deployment_is_fully_ready(Some(deployment))
}

fn deployment_runs_without_kodo(deployment: Option<&Deployment>) -> bool {
    deployment.is_some()
        && !deployment_requests_kodo_mode(deployment)
        && deployment_is_fully_ready(deployment)
}

async fn record_reconcile_error(context: &ContextData, cluster: &RustQueue, error: &anyhow::Error) {
    if let Some(namespace) = cluster.namespace() {
        match auth::ensure(&context.client, cluster, &namespace).await {
            Ok(auth) => match drain::resume_all(context, cluster, &namespace, &auth).await {
                Ok(resumed) if !resumed.is_empty() => {
                    tracing::warn!(
                        brokers = %resumed.join(","),
                        "resumed Broker drains after reconciliation failure"
                    );
                }
                Ok(_) => {}
                Err(resume_error) => {
                    tracing::warn!(%resume_error, "failed to inspect Broker drains after reconciliation failure");
                }
            },
            Err(auth_error) => {
                tracing::warn!(%auth_error, "could not load Broker credentials for failure recovery");
            }
        }
    }
    let previous = cluster.status.as_ref();
    let desired = previous.map_or(cluster.spec.min_brokers, |status| status.desired_brokers);
    let ready = previous.map_or(0, |status| status.ready_brokers);
    let message = format!("reconciliation failed: {error:#}");
    let status = StatusBuilder::new(cluster, desired, ready, previous_feature_level(cluster))
        .summary("ReconcileError", &message)
        .condition("Ready", false, "ReconcileError", &message)
        .condition("Progressing", false, "ReconcileError", &message)
        .condition("Degraded", true, "ReconcileError", &message)
        .build();
    if let Err(status_error) = apply::status(&context.client, cluster, status).await {
        tracing::warn!(%status_error, "failed to persist reconciliation error status");
    }
}

fn ordinary_desired_brokers(eligible: usize, minimum: i32, maximum: i32) -> i32 {
    i32::try_from(eligible)
        .unwrap_or(i32::MAX)
        .clamp(minimum, maximum)
}

fn error_policy(
    cluster: Arc<RustQueue>,
    error: &ReconcileError,
    _context: Arc<ContextData>,
) -> Action {
    tracing::warn!(cluster = %cluster.name_any(), %error, "reconciliation failed; retrying");
    Action::requeue(Duration::from_secs(10))
}

fn watch_namespace() -> String {
    std::env::var("WATCH_NAMESPACE")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| {
            std::fs::read_to_string("/var/run/secrets/kubernetes.io/serviceaccount/namespace").ok()
        })
        .map(|value| value.trim().to_owned())
        .unwrap_or_else(|| "default".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn broker_control_json_is_bounded() {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(
                listener,
                axum::Router::new().route(
                    "/",
                    axum::routing::get(|| async {
                        "x".repeat(MAX_BROKER_CONTROL_RESPONSE_BYTES + 1)
                    }),
                ),
            )
            .await
            .unwrap();
        });
        let response = reqwest::get(format!("http://{address}")).await.unwrap();

        let error = read_broker_json::<serde_json::Value>(response)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("byte limit"));
        task.abort();
    }

    #[test]
    fn existing_gateway_replicas_preserve_activation_without_status() {
        let gateway: StatefulSet = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1",
            "kind": "StatefulSet",
            "metadata": {"name": "queue-kodo-gateway"},
            "spec": {
                "serviceName": "queue-kodo-gateways",
                "replicas": 3,
                "selector": {"matchLabels": {"app": "gateway"}},
                "template": {
                    "metadata": {"labels": {"app": "gateway"}},
                    "spec": {"containers": []}
                }
            }
        }))
        .unwrap();
        assert!(statefulset_has_replicas(Some(&gateway)));
        assert!(!statefulset_has_replicas(None));
    }

    #[test]
    fn blocked_target_preflight_reuses_the_active_broker_image() {
        let brokers: StatefulSet = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1",
            "kind": "StatefulSet",
            "metadata": {"name": "queue"},
            "spec": {
                "serviceName": "queue-brokers",
                "selector": {"matchLabels": {"app": "broker"}},
                "template": {
                    "metadata": {"labels": {"app": "broker"}},
                    "spec": {"containers": [
                        {"name": "sidecar", "image": "sidecar:v1"},
                        {"name": "broker", "image": "rustqueue:active"}
                    ]}
                }
            }
        }))
        .unwrap();
        assert_eq!(
            statefulset_broker_image(Some(&brokers)),
            Some("rustqueue:active")
        );
        assert_eq!(statefulset_broker_image(None), None);
    }

    #[test]
    fn kodo_decommission_requires_confirmation_only_for_a_live_gateway_set() {
        assert!(kodo_decommission_blocked(false, false, true));
        assert!(!kodo_decommission_blocked(false, true, true));
        assert!(!kodo_decommission_blocked(true, false, true));
        assert!(!kodo_decommission_blocked(false, false, false));
    }

    #[test]
    fn kodo_gateways_can_bootstrap_during_one_broker_outage() {
        assert!(kodo_gateway_activation_ready(3, 2));
        assert!(kodo_gateway_activation_ready(2, 2));
        assert!(!kodo_gateway_activation_ready(3, 1));
        assert!(!kodo_gateway_activation_ready(1, 1));
    }

    #[test]
    fn runtime_recovery_recreates_gateways_without_advancing_discovery() {
        assert_eq!(
            kodo_runtime_recovery(
                true,
                3,
                2,
                KodoRuntimeSignals {
                    discovery_mode: Some(false),
                    discovery_route: Some(false),
                    ..Default::default()
                },
            ),
            KodoRuntimeRecovery {
                gateway_replicas: 3,
                advertise_gateways: false,
                discovery_service_kodo: false,
                retain_gateways: false,
            }
        );
    }

    #[test]
    fn runtime_recovery_preserves_an_in_progress_kodo_disable() {
        assert_eq!(
            kodo_runtime_recovery(
                false,
                3,
                2,
                KodoRuntimeSignals {
                    discovery_mode: Some(false),
                    discovery_route: Some(true),
                    previously_active: true,
                    ..Default::default()
                },
            ),
            KodoRuntimeRecovery {
                gateway_replicas: 3,
                advertise_gateways: false,
                discovery_service_kodo: true,
                retain_gateways: true,
            }
        );
    }

    #[test]
    fn runtime_recovery_keeps_live_gateways_advertised_when_discovery_is_missing() {
        assert_eq!(
            kodo_runtime_recovery(
                false,
                3,
                2,
                KodoRuntimeSignals {
                    gateway_active: true,
                    ..Default::default()
                },
            ),
            KodoRuntimeRecovery {
                gateway_replicas: 3,
                advertise_gateways: true,
                discovery_service_kodo: true,
                retain_gateways: true,
            }
        );
    }

    #[test]
    fn runtime_recovery_does_not_resurrect_a_completed_decommission() {
        assert_eq!(
            kodo_runtime_recovery(false, 3, 2, KodoRuntimeSignals::default()),
            KodoRuntimeRecovery {
                gateway_replicas: 0,
                advertise_gateways: false,
                discovery_service_kodo: false,
                retain_gateways: false,
            }
        );
    }

    #[test]
    fn kodo_gateway_readiness_requires_both_revision_fences() {
        assert!(complete_kodo_gateway_set(3, 3));
        assert!(!complete_kodo_gateway_set(2, 3));
        assert!(!complete_kodo_gateway_set(3, 2));
    }

    #[test]
    fn discovery_advertisement_is_recovered_from_the_live_deployment() {
        let deployment: Deployment = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "queue-discovery", "generation": 4},
            "spec": {
                "replicas": 2,
                "selector": {"matchLabels": {"app": "discovery"}},
                "template": {
                    "metadata": {
                        "labels": {
                            "app": "discovery",
                            "rustqueue.io/discovery-publisher-mode": "kodo"
                        },
                        "annotations": {"rustqueue.io/revision": "current"}
                    },
                    "spec": {
                        "containers": [{
                            "name": "discovery",
                            "image": "rustqueue:test",
                            "env": [{
                                "name": "RUSTQUEUE_KODO_COMPATIBILITY_ENABLED",
                                "value": "true"
                            }, {
                                "name": "RUSTQUEUE_KODO_GATEWAY_ADDRESS",
                                "value": "queue-kodo-publish.test.svc"
                            }, {
                                "name": "RUSTQUEUE_KODO_CLEANUP_ENABLED",
                                "value": "true"
                            }]
                        }]
                    }
                }
            },
            "status": {
                "observedGeneration": 4,
                "readyReplicas": 2,
                "updatedReplicas": 2,
                "availableReplicas": 2
            }
        }))
        .unwrap();
        assert!(deployment_requests_kodo_mode(Some(&deployment)));
        assert!(deployment_requests_kodo_cleanup(Some(&deployment)));
        assert!(deployment_template_has_discovery_mode(
            Some(&deployment),
            true
        ));
        assert!(deployment_advertises_kodo_cleanup(
            Some(&deployment),
            "current"
        ));
        assert!(!deployment_runs_without_kodo(Some(&deployment)));
        let direct_service: Service = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": "queue-discovery"},
            "spec": {
                "selector": {
                    "rustqueue.io/discovery-publisher-mode": "direct"
                },
                "ports": [{"port": 4161}]
            }
        }))
        .unwrap();
        assert_eq!(
            discovery_service_kodo_route(Some(&direct_service)),
            Some(false)
        );
        let mut kodo_service = direct_service;
        kodo_service
            .spec
            .as_mut()
            .unwrap()
            .selector
            .as_mut()
            .unwrap()
            .insert(resources::DISCOVERY_MODE_LABEL.into(), "kodo".into());
        assert_eq!(
            discovery_service_kodo_route(Some(&kodo_service)),
            Some(true)
        );
        assert_eq!(discovery_service_kodo_route(None), None);

        let mut unready = deployment.clone();
        unready.status.as_mut().unwrap().ready_replicas = Some(1);
        assert!(!deployment_advertises_kodo_cleanup(
            Some(&unready),
            "current"
        ));

        let mut disabled = deployment.clone();
        disabled
            .spec
            .as_mut()
            .unwrap()
            .template
            .spec
            .as_mut()
            .unwrap()
            .containers[0]
            .env
            .as_mut()
            .unwrap()
            .retain(|variable| !variable.name.starts_with("RUSTQUEUE_KODO_"));
        disabled
            .spec
            .as_mut()
            .unwrap()
            .template
            .metadata
            .as_mut()
            .unwrap()
            .labels
            .as_mut()
            .unwrap()
            .insert(resources::DISCOVERY_MODE_LABEL.into(), "direct".into());
        assert!(deployment_runs_without_kodo(Some(&disabled)));
        disabled.status.as_mut().unwrap().updated_replicas = Some(1);
        assert!(!deployment_runs_without_kodo(Some(&disabled)));
    }

    #[test]
    fn discovery_cutover_never_selects_direct_and_kodo_pods_together() {
        assert_eq!(
            discovery_target_mode(true, true, true, false, None, false, true),
            (false, true),
            "legacy unlabeled Pods are first relabeled without changing topology"
        );
        assert_eq!(
            discovery_target_route(true, true, None, false, false, (2, 0), 2),
            None,
            "label adoption keeps the compatibility selector broad"
        );

        let (target, adopting) = discovery_target_mode(true, true, true, false, None, true, true);
        assert_eq!((target, adopting), (true, false));
        assert_eq!(
            discovery_target_route(true, adopting, None, false, target, (0, 2), 2),
            Some(false),
            "Gateway-mode Pods roll out behind the direct-only Service"
        );
        assert_eq!(
            discovery_target_route(true, adopting, Some(false), false, target, (2, 2), 2),
            Some(true),
            "the Service switches only after every Gateway-mode Pod is Ready"
        );
        assert_eq!(
            discovery_target_route(true, adopting, Some(true), true, target, (0, 2), 2),
            Some(false),
            "the Service rolls back when Gateway-mode Pods fail during the soak"
        );

        let (target, adopting) =
            discovery_target_mode(false, false, true, true, Some(true), true, true);
        assert_eq!((target, adopting), (false, false));
        assert_eq!(
            discovery_target_route(true, adopting, Some(true), true, target, (0, 2), 2),
            Some(true)
        );
        assert_eq!(
            discovery_target_route(true, adopting, Some(true), true, target, (2, 2), 2),
            Some(false),
            "disable switches back only after every direct-mode Pod is Ready"
        );
        assert_eq!(
            discovery_target_route(true, adopting, Some(false), false, target, (0, 2), 2),
            Some(true),
            "the Service restores Gateway mode when direct Pods fail during the soak"
        );
    }

    #[test]
    fn kodo_disable_holds_gateways_until_target_brokers_are_safe() {
        assert!(should_hold_kodo_for_disable(false, true, false, true));
        assert!(should_hold_kodo_for_disable(false, true, true, false));
        assert!(!should_hold_kodo_for_disable(false, true, true, true));
        assert!(!should_hold_kodo_for_disable(true, true, false, false));
    }

    #[test]
    fn kodo_cutover_grace_uses_the_condition_transition_time() {
        let mut cluster: RustQueue = serde_json::from_value(serde_json::json!({
            "apiVersion": "rustqueue.io/v1",
            "kind": "RustQueue",
            "metadata": {"name": "queue", "namespace": "test"},
            "spec": {"image": "rustqueue:test"},
            "status": {
                "desiredBrokers": 3,
                "readyBrokers": 3,
                "phase": "Ready",
                "message": "ready",
                "activeStorageFeatureLevel": 1,
                "conditions": [{
                    "type": "KodoGatewaysAdvertised",
                    "status": "True",
                    "reason": "Advertised",
                    "message": "ready",
                    "lastTransitionTime": "2020-01-01T00:00:00Z"
                }]
            }
        }))
        .unwrap();
        assert!(condition_true_for(&cluster, "KodoGatewaysAdvertised", 630));
        cluster.status.as_mut().unwrap().conditions[0].status = "False".into();
        assert!(!condition_true_for(&cluster, "KodoGatewaysAdvertised", 630));
    }

    #[test]
    fn ordinary_scaling_honors_the_configured_floor_and_ceiling() {
        assert_eq!(ordinary_desired_brokers(0, 3, 10), 3);
        assert_eq!(ordinary_desired_brokers(7, 3, 10), 7);
        assert_eq!(ordinary_desired_brokers(12, 3, 10), 10);
        assert_eq!(ordinary_desired_brokers(usize::MAX, 3, 10), 10);
    }

    #[test]
    fn terminating_clusters_short_circuit_reconciliation() {
        let mut cluster: RustQueue = serde_json::from_value(serde_json::json!({
            "apiVersion": "rustqueue.io/v1",
            "kind": "RustQueue",
            "metadata": {"name": "queue", "namespace": "test"},
            "spec": {"image": "rustqueue:test"}
        }))
        .unwrap();
        assert!(!is_terminating(&cluster));
        cluster.metadata.deletion_timestamp =
            Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(
                k8s_openapi::jiff::Timestamp::now(),
            ));
        assert!(is_terminating(&cluster));
    }

    #[test]
    fn partial_preflight_blocks_feature_upgrades_but_allows_repair_and_rollback() {
        assert!(!should_block_apply_on_partial_preflight(1, 1));
        assert!(!should_block_apply_on_partial_preflight(2, 2));
        assert!(should_block_apply_on_partial_preflight(2, 1));
    }
}
