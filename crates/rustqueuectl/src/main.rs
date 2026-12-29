use anyhow::{bail, Context};
use clap::{Parser, Subcommand, ValueEnum};
use futures::{stream, StreamExt};
use k8s_openapi::api::core::v1::{PersistentVolumeClaim, Pod, Secret};
use k8s_openapi::api::storage::v1::StorageClass;
use kube::api::{Api, ListParams, Patch, PatchParams};
use kube::{Client, ResourceExt};
use rustqueue_operator::RustQueue;
use rustqueue_telemetry::broker_response::{BrokerResponseLimit, LIMIT_ENV};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Parser)]
#[command(version, about = "Operate a Kubernetes RustQueue cluster")]
struct Cli {
    #[arg(
        short = 'n',
        long,
        env = "RUSTQUEUE_NAMESPACE",
        default_value = "default"
    )]
    namespace: String,
    #[arg(long, env = "RUSTQUEUE_NAME", default_value = "rustqueue")]
    name: String,
    /// HTTP port of the broker Pods used by stats and scrub.
    #[arg(long, env = "RUSTQUEUE_BROKER_HTTP_PORT", default_value_t = 4151, value_parser = clap::value_parser!(u16).range(1..))]
    broker_http_port: u16,
    /// Maximum JSON response per broker, in bytes (1–256 MiB).
    #[arg(long, env = LIMIT_ENV, default_value_t = BrokerResponseLimit::default())]
    max_broker_response_bytes: BrokerResponseLimit,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Status,
    Brokers,
    Doctor {
        #[arg(long)]
        json: bool,
    },
    Stats,
    Scrub,
    Maintenance {
        broker: String,
        #[arg(value_enum)]
        action: MaintenanceAction,
    },
    Rollout {
        #[command(subcommand)]
        action: RolloutAction,
    },
    Storage {
        size: String,
    },
}

#[derive(Clone, ValueEnum)]
enum MaintenanceAction {
    Enable,
    Disable,
}

#[derive(Subcommand)]
enum RolloutAction {
    Pause,
    Resume,
    Approve,
    Retry,
    Rollback { image: String },
    Forward,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let cli = Cli::parse();
    let client = Client::try_default().await?;
    let clusters = Api::<RustQueue>::namespaced(client.clone(), &cli.namespace);
    match cli.command {
        Command::Status => {
            let cluster = clusters.get(&cli.name).await?;
            println!("{}", serde_json::to_string_pretty(&cluster)?);
        }
        Command::Brokers => brokers(&client, &cli.namespace, &cli.name).await?,
        Command::Doctor { json } => doctor(&client, &cli.namespace, &cli.name, json).await?,
        Command::Stats => fanout(&client, &cli, Fanout::Stats).await?,
        Command::Scrub => fanout(&client, &cli, Fanout::Scrub).await?,
        Command::Maintenance { broker, action } => {
            let enabled = matches!(action, MaintenanceAction::Enable);
            patch_spec(
                &clusters,
                &cli.name,
                json!({"maintenance": {"broker": broker, "enabled": enabled}}),
            )
            .await?;
            println!("maintenance request submitted");
        }
        Command::Rollout { action } => rollout(&clusters, &cli.name, action).await?,
        Command::Storage { size } => {
            patch_spec(&clusters, &cli.name, json!({"storageSize": size})).await?;
            println!("storage expansion request submitted");
        }
    }
    Ok(())
}

async fn rollout(api: &Api<RustQueue>, name: &str, action: RolloutAction) -> anyhow::Result<()> {
    let patch = match action {
        RolloutAction::Pause => json!({"rollout": {"paused": true}}),
        RolloutAction::Resume => json!({"rollout": {"paused": false}}),
        RolloutAction::Retry => json!({"rollout": {
            "paused": false,
            "retryNonce": unix_nanos().to_string(),
        }}),
        RolloutAction::Rollback { image } => {
            if image.trim().is_empty() {
                bail!("rollback image cannot be empty");
            }
            json!({"rollout": {"paused": false, "rollbackToImage": image}})
        }
        RolloutAction::Forward => {
            json!({"rollout": {"paused": false, "rollbackToImage": null}})
        }
        RolloutAction::Approve => {
            let cluster = api.get(name).await?;
            let revision = cluster
                .status
                .as_ref()
                .and_then(|status| status.current_operation.as_ref())
                .filter(|operation| operation.phase == "AwaitingCanaryApproval")
                .map(|operation| operation.revision.clone())
                .context("cluster is not awaiting canary approval")?;
            json!({"rollout": {"approvedRevision": revision}})
        }
    };
    patch_spec(api, name, patch).await?;
    println!("rollout request submitted");
    Ok(())
}

async fn patch_spec(api: &Api<RustQueue>, name: &str, spec: Value) -> anyhow::Result<()> {
    api.patch(
        name,
        &PatchParams::default(),
        &Patch::Merge(json!({"spec": spec})),
    )
    .await?;
    Ok(())
}

async fn brokers(client: &Client, namespace: &str, name: &str) -> anyhow::Result<()> {
    let pods = broker_pods(client, namespace, name).await?;
    println!("BROKER\tREADY\tNODE\tIP\tREVISION");
    for pod in pods {
        let ready = is_ready(&pod);
        let node = pod
            .spec
            .as_ref()
            .and_then(|spec| spec.node_name.as_deref())
            .unwrap_or("-");
        let ip = pod
            .status
            .as_ref()
            .and_then(|status| status.pod_ip.as_deref())
            .unwrap_or("-");
        let revision = pod
            .metadata
            .annotations
            .as_ref()
            .and_then(|annotations| annotations.get("rustqueue.io/revision"))
            .map(String::as_str)
            .unwrap_or("-");
        println!(
            "{}\t{}\t{}\t{}\t{}",
            pod.name_any(),
            ready,
            node,
            ip,
            revision
        );
    }
    Ok(())
}

enum Fanout {
    Stats,
    Scrub,
}

async fn fanout(client: &Client, cli: &Cli, operation: Fanout) -> anyhow::Result<()> {
    let namespace = &cli.namespace;
    let name = &cli.name;
    let limit = cli.max_broker_response_bytes;
    let cluster = Api::<RustQueue>::namespaced(client.clone(), namespace)
        .get(name)
        .await?;
    let secret_name = cluster
        .spec
        .registry_secret_name
        .unwrap_or_else(|| format!("{name}-auth"));
    let secret = Api::<Secret>::namespaced(client.clone(), namespace)
        .get(&secret_name)
        .await?;
    let token_key = match operation {
        Fanout::Stats => "registry-token",
        Fanout::Scrub => "admin-token",
    };
    let token = secret_token(&secret, token_key)?;
    let pods = broker_pods(client, namespace, name).await?;
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let is_scrub = matches!(operation, Fanout::Scrub);
    let mut results = stream::iter(pods.into_iter().map(|pod| {
        let http = http.clone();
        let token = token.clone();
        async move {
            let pod_name = pod.name_any();
            let ip = pod
                .status
                .as_ref()
                .and_then(|status| status.pod_ip.as_deref())
                .context("Pod has no IP")?;
            let path = if is_scrub {
                "v1/storage/scrub"
            } else {
                "v1/stats"
            };
            let url = format!(
                "{}/{}",
                rustqueue_telemetry::http_origin(ip, cli.broker_http_port),
                path
            );
            let request = if is_scrub {
                http.post(url)
            } else {
                http.get(url)
            };
            let response = request
                .bearer_auth(token)
                .send()
                .await?
                .error_for_status()?;
            let response = limit
                .read_json::<Value>(response)
                .await
                .with_context(|| format!("read {pod_name} {path}"))?;
            Ok::<_, anyhow::Error>((pod_name, response))
        }
    }))
    .buffer_unordered(limit.concurrency(256 * 1024 * 1024, 16));
    let mut failed = false;
    while let Some(result) = results.next().await {
        match result {
            Ok((pod, response)) => println!("{pod}\t{}", serde_json::to_string(&response)?),
            Err(error) => {
                failed = true;
                eprintln!("broker request failed: {error:#}");
            }
        }
    }
    if failed {
        bail!("one or more Broker operations failed");
    }
    Ok(())
}

async fn broker_pods(client: &Client, namespace: &str, name: &str) -> anyhow::Result<Vec<Pod>> {
    let selector = format!("app.kubernetes.io/instance={name},app.kubernetes.io/component=broker");
    let mut pods = Api::<Pod>::namespaced(client.clone(), namespace)
        .list(&ListParams::default().labels(&selector))
        .await?
        .items;
    pods.sort_by_key(ResourceExt::name_any);
    Ok(pods)
}

fn secret_token(secret: &Secret, key: &str) -> anyhow::Result<String> {
    let bytes = secret
        .data
        .as_ref()
        .and_then(|data| data.get(key))
        .with_context(|| format!("Secret {} is missing {key}", secret.name_any()))?;
    Ok(String::from_utf8(bytes.0.clone())?.trim().to_owned())
}

fn is_ready(pod: &Pod) -> bool {
    pod.status
        .as_ref()
        .and_then(|status| status.conditions.as_ref())
        .is_some_and(|conditions| {
            conditions
                .iter()
                .any(|condition| condition.type_ == "Ready" && condition.status == "True")
        })
}

fn unix_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
enum CheckSeverity {
    Ok,
    Warn,
    Fail,
}

#[derive(Clone, Debug, Serialize)]
struct DoctorCheck {
    name: &'static str,
    status: CheckSeverity,
    detail: String,
}

#[derive(Clone, Debug, Serialize)]
struct DoctorReport {
    namespace: String,
    name: String,
    healthy: bool,
    checks: Vec<DoctorCheck>,
}

async fn doctor(client: &Client, namespace: &str, name: &str, as_json: bool) -> anyhow::Result<()> {
    let cluster = Api::<RustQueue>::namespaced(client.clone(), namespace)
        .get(name)
        .await
        .with_context(|| format!("fetch RustQueue {namespace}/{name}"))?;
    let pods = broker_pods(client, namespace, name).await?;
    let pvc_selector =
        format!("app.kubernetes.io/instance={name},app.kubernetes.io/component=broker");
    let pvcs = Api::<PersistentVolumeClaim>::namespaced(client.clone(), namespace)
        .list(&ListParams::default().labels(&pvc_selector))
        .await?
        .items;
    let storage_class = Api::<StorageClass>::all(client.clone())
        .get(&cluster.spec.storage_class_name)
        .await
        .ok();
    let report = evaluate_doctor(
        namespace,
        name,
        &cluster,
        &pods,
        &pvcs,
        storage_class.as_ref(),
    );
    if as_json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!("CHECK\tSTATUS\tDETAIL");
        for check in &report.checks {
            let status = match check.status {
                CheckSeverity::Ok => "OK",
                CheckSeverity::Warn => "WARN",
                CheckSeverity::Fail => "FAIL",
            };
            println!("{}\t{}\t{}", check.name, status, check.detail);
        }
    }
    if !report.healthy {
        bail!("cluster doctor found one or more failing checks");
    }
    Ok(())
}

fn evaluate_doctor(
    namespace: &str,
    name: &str,
    cluster: &RustQueue,
    pods: &[Pod],
    pvcs: &[PersistentVolumeClaim],
    storage_class: Option<&StorageClass>,
) -> DoctorReport {
    let mut checks = Vec::new();
    let status = cluster.status.as_ref();
    let desired = status.map_or(0, |status| status.desired_brokers.max(0) as usize);

    let (ready_status, ready_detail) = match status {
        Some(status) if status.observed_generation != cluster.metadata.generation => (
            CheckSeverity::Fail,
            format!(
                "Operator has not reconciled generation {}",
                cluster.metadata.generation.unwrap_or_default()
            ),
        ),
        Some(status) => {
            let ready_condition = status
                .conditions
                .iter()
                .find(|condition| condition.type_ == "Ready");
            let is_ready = status.phase == "Ready"
                && status.ready_brokers >= status.desired_brokers
                && status.desired_brokers > 0
                && ready_condition.is_none_or(|condition| condition.status == "True");
            let severity = if is_ready {
                CheckSeverity::Ok
            } else {
                CheckSeverity::Fail
            };
            (
                severity,
                format!(
                    "phase={} ready={}/{} message={}",
                    status.phase, status.ready_brokers, status.desired_brokers, status.message
                ),
            )
        }
        None => (
            CheckSeverity::Fail,
            "RustQueue status has not been reported by the Operator yet".into(),
        ),
    };
    checks.push(DoctorCheck {
        name: "cluster_ready",
        status: ready_status,
        detail: ready_detail,
    });

    let ready_names: BTreeSet<_> = pods
        .iter()
        .filter(|pod| is_ready(pod) && pod.metadata.deletion_timestamp.is_none())
        .map(ResourceExt::name_any)
        .collect();
    let ready_pods = ready_names.len();
    let revisions: BTreeSet<&str> = pods
        .iter()
        .filter_map(|pod| {
            pod.metadata
                .annotations
                .as_ref()
                .and_then(|annotations| annotations.get("rustqueue.io/revision"))
                .map(String::as_str)
        })
        .collect();
    let (pod_status, pod_detail) = if pods.is_empty() {
        (CheckSeverity::Fail, "no broker Pods found".into())
    } else if let Some(ordinal) =
        (0..desired).find(|ordinal| !ready_names.contains(&format!("{name}-{ordinal}")))
    {
        (
            CheckSeverity::Fail,
            format!("expected a Ready Pod for {name}-{ordinal} (desired={desired})"),
        )
    } else if ready_pods < pods.len() {
        (
            CheckSeverity::Fail,
            format!("{ready_pods}/{} broker Pods are Ready", pods.len()),
        )
    } else if revisions.len() > 1 {
        (
            CheckSeverity::Warn,
            format!(
                "{ready_pods}/{} broker Pods Ready across {} revisions (rollout in progress)",
                pods.len(),
                revisions.len()
            ),
        )
    } else {
        (
            CheckSeverity::Ok,
            format!(
                "{ready_pods}/{} broker Pods Ready on revision {}",
                pods.len(),
                revisions.iter().next().copied().unwrap_or("-")
            ),
        )
    };
    checks.push(DoctorCheck {
        name: "broker_pods",
        status: pod_status,
        detail: pod_detail,
    });

    let bound_pvcs: BTreeSet<_> = pvcs
        .iter()
        .filter(|pvc| {
            pvc.metadata.deletion_timestamp.is_none()
                && pvc
                    .status
                    .as_ref()
                    .and_then(|status| status.phase.as_deref())
                    == Some("Bound")
        })
        .map(ResourceExt::name_any)
        .collect();
    // Retained claims above the target replica count cannot cover an active ordinal.
    let missing_claim = (0..desired)
        .map(|ordinal| format!("data-{name}-{ordinal}"))
        .find(|claim| !bound_pvcs.contains(claim));
    checks.push(DoctorCheck {
        name: "broker_pvcs",
        status: if missing_claim.is_some() {
            CheckSeverity::Fail
        } else {
            CheckSeverity::Ok
        },
        detail: match missing_claim {
            Some(claim) => format!("expected a Bound PVC for {claim}"),
            None => format!("{desired} required broker PVCs Bound"),
        },
    });
    let (sc_status, sc_detail) = match storage_class {
        Some(sc) if sc.allow_volume_expansion == Some(true) => (
            CheckSeverity::Ok,
            format!(
                "StorageClass {} allows volume expansion",
                cluster.spec.storage_class_name
            ),
        ),
        Some(_) => (
            CheckSeverity::Warn,
            format!(
                "StorageClass {} does not enable allowVolumeExpansion; online PVC growth will be blocked",
                cluster.spec.storage_class_name
            ),
        ),
        None => (
            CheckSeverity::Warn,
            format!(
                "StorageClass {} could not be read (check ClusterRole or class name)",
                cluster.spec.storage_class_name
            ),
        ),
    };
    checks.push(DoctorCheck {
        name: "storage_class",
        status: sc_status,
        detail: sc_detail,
    });

    let orphaned = status.map_or(0, |status| status.orphaned_pvcs.len());
    checks.push(DoctorCheck {
        name: "orphaned_pvcs",
        status: if orphaned == 0 {
            CheckSeverity::Ok
        } else {
            CheckSeverity::Warn
        },
        detail: if orphaned == 0 {
            "none".into()
        } else {
            format!(
                "{orphaned} retained PVC(s) above desired replica count: {}",
                status.unwrap().orphaned_pvcs.join(", ")
            )
        },
    });

    let active_feature = status.map_or(0, |status| status.active_storage_feature_level);
    let desired_feature = cluster.spec.storage_feature_level;
    checks.push(DoctorCheck {
        name: "storage_feature_fence",
        status: if active_feature >= desired_feature && active_feature > 0 {
            CheckSeverity::Ok
        } else {
            CheckSeverity::Warn
        },
        detail: format!("active={active_feature} desired={desired_feature}"),
    });

    let mut durability_notes = Vec::new();
    if cluster.spec.publish_ack_mode != "durable" {
        durability_notes.push(format!(
            "publishAckMode={} has an explicit crash-loss window",
            cluster.spec.publish_ack_mode
        ));
    }
    if cluster.spec.protective_eviction_enabled {
        durability_notes.push(
            "protectiveEvictionEnabled=true may drop oldest segments under sustained disk pressure"
                .into(),
        );
    }
    if cluster.spec.io_uring_enabled {
        durability_notes.push("ioUringEnabled=true (experimental opt-in backend)".into());
    }
    checks.push(DoctorCheck {
        name: "durability_policy",
        status: if durability_notes.is_empty() {
            CheckSeverity::Ok
        } else {
            CheckSeverity::Warn
        },
        detail: if durability_notes.is_empty() {
            "durable local-fsync publish ACK, protective eviction disabled".into()
        } else {
            durability_notes.join("; ")
        },
    });

    let tls_summary = match cluster.spec.client_tls_secret_name.as_deref() {
        Some(secret) => format!(
            "tls=enabled(secret={secret},required={},mtls={})",
            cluster.spec.client_tls.required, cluster.spec.client_tls.require_client_certificate
        ),
        None => "tls=disabled".into(),
    };
    let auth_summary = if cluster.spec.auth_http_addresses.is_empty() {
        "auth=disabled".into()
    } else {
        format!(
            "auth={} endpoint(s)",
            cluster.spec.auth_http_addresses.len()
        )
    };
    let netpol_summary = if cluster.spec.network_policy.restrict_ingress {
        "ingress=restricted"
    } else if cluster.spec.kodo_compatibility.enabled {
        "ingress=partial(kodo-gateway-only; broker-http/discovery/proxy cluster-wide)"
    } else {
        "ingress=cluster-wide"
    };
    checks.push(DoctorCheck {
        name: "security_posture",
        status: if cluster.spec.client_tls_secret_name.is_none()
            && cluster.spec.auth_http_addresses.is_empty()
            && !cluster.spec.network_policy.restrict_ingress
        {
            CheckSeverity::Warn
        } else {
            CheckSeverity::Ok
        },
        detail: format!("{tls_summary}, {auth_summary}, {netpol_summary}"),
    });

    if let Some(op) = status.and_then(|status| status.current_operation.as_ref()) {
        let severity = match op.phase.as_str() {
            "Completed" => CheckSeverity::Ok,
            "Failed" | "Blocked" | "TimedOut" => CheckSeverity::Fail,
            _ => CheckSeverity::Warn,
        };
        checks.push(DoctorCheck {
            name: "current_operation",
            status: severity,
            detail: format!(
                "kind={} phase={} target={} message={}",
                op.kind, op.phase, op.target, op.message
            ),
        });
    }

    let healthy = checks
        .iter()
        .all(|check| check.status != CheckSeverity::Fail);
    DoctorReport {
        namespace: namespace.into(),
        name: name.into(),
        healthy,
        checks,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_cluster(phase: &str, ready: i32, desired: i32) -> RustQueue {
        serde_json::from_value(json!({
            "apiVersion": "rustqueue.io/v1",
            "kind": "RustQueue",
            "metadata": {"name": "rustqueue", "namespace": "rustqueue", "generation": 2},
            "spec": {
                "image": "ghcr.io/samuelsupe/rustqueue:0.12.0",
                "storageClassName": "ssd-rwo",
                "clientTlsSecretName": "broker-tls",
                "clientTls": {"required": true, "requireClientCertificate": true},
                "networkPolicy": {
                    "restrictIngress": true,
                    "allowedNamespaceSelector": {"env": "prod"}
                }
            },
            "status": {
                "observedGeneration": 2,
                "desiredBrokers": desired,
                "readyBrokers": ready,
                "phase": phase,
                "message": "all brokers ready",
                "activeStorageFeatureLevel": 1,
                "conditions": [{
                    "type": "Ready",
                    "status": if phase == "Ready" { "True" } else { "False" },
                    "reason": "Ready",
                    "message": "ok",
                    "lastTransitionTime": "2026-01-01T00:00:00Z"
                }],
                "orphanedPvcs": []
            }
        }))
        .unwrap()
    }

    fn sample_pod(name: &str, ready: bool, revision: &str) -> Pod {
        serde_json::from_value(json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": name,
                "annotations": {"rustqueue.io/revision": revision}
            },
            "status": {
                "conditions": [{
                    "type": "Ready",
                    "status": if ready { "True" } else { "False" }
                }]
            }
        }))
        .unwrap()
    }

    #[test]
    fn doctor_reports_healthy_production_cluster() {
        let cluster = sample_cluster("Ready", 3, 3);
        let pods = vec![
            sample_pod("rustqueue-0", true, "rev1"),
            sample_pod("rustqueue-1", true, "rev1"),
            sample_pod("rustqueue-2", true, "rev1"),
        ];
        let sc: StorageClass = serde_json::from_value(json!({
            "apiVersion": "storage.k8s.io/v1",
            "kind": "StorageClass",
            "metadata": {"name": "ssd-rwo"},
            "provisioner": "ebs.csi.aws.com",
            "allowVolumeExpansion": true
        }))
        .unwrap();

        let pvcs = pods
            .iter()
            .map(|pod| {
                serde_json::from_value(json!({
                    "metadata": {"name": format!("data-{}", pod.name_any())},
                    "status": {"phase": "Bound"}
                }))
                .unwrap()
            })
            .collect::<Vec<_>>();
        let report = evaluate_doctor("rustqueue", "rustqueue", &cluster, &pods, &pvcs, Some(&sc));
        assert!(report.healthy);
        assert!(report
            .checks
            .iter()
            .all(|check| check.status == CheckSeverity::Ok));
    }

    #[test]
    fn doctor_checks_live_ordinals_and_observed_generation_before_reporting_ready() {
        let mut cluster = sample_cluster("Ready", 2, 2);
        let pods = [
            sample_pod("rustqueue-0", true, "rev1"),
            sample_pod("rustqueue-1", true, "rev1"),
        ];
        let mut pvcs: Vec<PersistentVolumeClaim> = (0..3)
            .map(|ordinal| {
                serde_json::from_value(json!({
                    "metadata": {"name": format!("data-rustqueue-{ordinal}")},
                    "status": {"phase": "Bound"}
                }))
                .unwrap()
            })
            .collect();
        let diagnose = |cluster: &RustQueue, pods: &[Pod], claims: &[PersistentVolumeClaim]| {
            evaluate_doctor("rustqueue", "rustqueue", cluster, pods, claims, None).healthy
        };
        assert!(diagnose(&cluster, &pods, &pvcs));
        assert!(!diagnose(&cluster, &pods[..1], &pvcs));
        // A retained scale-down claim cannot replace the missing claim for ordinal 0.
        assert!(!diagnose(&cluster, &pods, &pvcs[1..]));
        pvcs[0].status.as_mut().unwrap().phase = Some("Pending".into());
        assert!(!diagnose(&cluster, &pods, &pvcs));
        pvcs[0].status.as_mut().unwrap().phase = Some("Bound".into());
        cluster.metadata.generation = Some(3);
        assert!(!diagnose(&cluster, &pods, &pvcs));
    }

    #[test]
    fn doctor_flags_unready_pods_orphaned_pvcs_and_relaxed_durability() {
        let mut cluster = sample_cluster("Degraded", 2, 3);
        cluster.spec.publish_ack_mode = "nsq_relaxed".into();
        cluster
            .status
            .as_mut()
            .unwrap()
            .orphaned_pvcs
            .push("data-rustqueue-3".into());
        let pods = vec![
            sample_pod("rustqueue-0", true, "rev1"),
            sample_pod("rustqueue-1", true, "rev2"),
            sample_pod("rustqueue-2", false, "rev1"),
        ];

        let report = evaluate_doctor("rustqueue", "rustqueue", &cluster, &pods, &[], None);
        assert!(!report.healthy);
        assert_eq!(
            report
                .checks
                .iter()
                .find(|c| c.name == "broker_pods")
                .unwrap()
                .status,
            CheckSeverity::Fail
        );
        assert_eq!(
            report
                .checks
                .iter()
                .find(|c| c.name == "orphaned_pvcs")
                .unwrap()
                .status,
            CheckSeverity::Warn
        );
        assert_eq!(
            report
                .checks
                .iter()
                .find(|c| c.name == "durability_policy")
                .unwrap()
                .status,
            CheckSeverity::Warn
        );
    }

    #[test]
    fn doctor_warns_when_kodo_enabled_without_restrict_ingress_tls_or_auth() {
        let mut cluster = sample_cluster("Ready", 3, 3);
        cluster.spec.client_tls_secret_name = None;
        cluster.spec.client_tls.required = false;
        cluster.spec.client_tls.require_client_certificate = false;
        cluster.spec.network_policy.restrict_ingress = false;
        cluster.spec.kodo_compatibility.enabled = true;

        let report = evaluate_doctor("rustqueue", "rustqueue", &cluster, &[], &[], None);
        let security = report
            .checks
            .iter()
            .find(|c| c.name == "security_posture")
            .unwrap();
        assert_eq!(security.status, CheckSeverity::Warn);
        assert!(security.detail.contains("ingress=partial"));
    }

    #[tokio::test]
    async fn read_json_bounded_rejects_oversized_broker_responses() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut req_buf = [0u8; 512];
            let _ = socket.read(&mut req_buf).await;
            let payload = format!("{{\"blob\":\"{}\"}}", "a".repeat(1024 * 1024));
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload.len(),
                payload
            );
            let _ = socket.write_all(response.as_bytes()).await;
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let resp = client
            .get(format!("http://{addr}/v1/stats"))
            .send()
            .await
            .unwrap();
        let cli = Cli::try_parse_from([
            "rustqueuectl",
            "--max-broker-response-bytes",
            "1048576",
            "--broker-http-port",
            "14151",
            "stats",
        ])
        .unwrap();
        assert_eq!(cli.broker_http_port, 14151);
        let err = cli
            .max_broker_response_bytes
            .read_json::<Value>(resp)
            .await
            .unwrap_err();
        assert!(err.to_string().contains(LIMIT_ENV));
        let _ = server.await;
    }
}
