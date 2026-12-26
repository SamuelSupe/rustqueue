use crate::RustQueue;
use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::core::v1::PersistentVolumeClaim;
use k8s_openapi::api::storage::v1::StorageClass;
use kube::api::{Api, ListParams, Patch, PatchParams};
use kube::ResourceExt;
use serde_json::json;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum StorageState {
    Ready,
    Resizing,
    Blocked,
}

pub(super) struct StorageReport {
    pub state: StorageState,
    pub message: String,
    pub orphaned_pvcs: Vec<String>,
}

pub(super) async fn reconcile(
    client: &kube::Client,
    cluster: &RustQueue,
    namespace: &str,
    active_replicas: i32,
) -> anyhow::Result<StorageReport> {
    let queue = cluster.name_any();
    let selector = format!("app.kubernetes.io/instance={queue},app.kubernetes.io/component=broker");
    let api = Api::<PersistentVolumeClaim>::namespaced(client.clone(), namespace);
    let claims = api
        .list(&ListParams::default().labels(&selector))
        .await?
        .items;
    let storage_class = Api::<StorageClass>::all(client.clone())
        .get(&cluster.spec.storage_class_name)
        .await?;
    let expansion_supported = storage_class.allow_volume_expansion == Some(true);
    let plan = evaluate_claims(cluster, claims, expansion_supported, active_replicas)?;
    if let Some(blocked_report) = plan.blocked {
        return Ok(blocked_report);
    }
    let mut resizing = plan.resizing;
    // Growth cannot be undone. Validate the entire set before the first
    // patch, and let a conflicting change trigger a fresh reconciliation.
    for (name, version) in plan.expansions {
        api.patch(
            &name,
            &PatchParams::default(),
            &Patch::Merge(json!({
                "metadata": {"resourceVersion": version},
                "spec": {"resources": {"requests": {"storage": cluster.spec.storage_size}}}
            })),
        )
        .await?;
        resizing.push(name);
    }
    let mut orphaned = plan.orphaned;
    orphaned.sort();
    if resizing.is_empty() {
        Ok(StorageReport {
            state: StorageState::Ready,
            message: format!(
                "all PVCs satisfy requested capacity {}",
                cluster.spec.storage_size
            ),
            orphaned_pvcs: orphaned,
        })
    } else {
        resizing.sort();
        Ok(StorageReport {
            state: StorageState::Resizing,
            message: format!(
                "waiting for PVC expansion to {}: {}",
                cluster.spec.storage_size,
                resizing.join(", ")
            ),
            orphaned_pvcs: orphaned,
        })
    }
}

struct ClaimPlan {
    blocked: Option<StorageReport>,
    expansions: Vec<(String, Option<String>)>,
    resizing: Vec<String>,
    orphaned: Vec<String>,
}

fn evaluate_claims(
    cluster: &RustQueue,
    claims: Vec<PersistentVolumeClaim>,
    expansion_supported: bool,
    active_replicas: i32,
) -> anyhow::Result<ClaimPlan> {
    let desired = parse_quantity(&cluster.spec.storage_size)?;
    let queue = cluster.name_any();
    let mut expansions = Vec::new();
    let mut resizing = Vec::new();
    let mut orphaned = Vec::new();

    for claim in claims {
        let name = claim.name_any();
        let Some(ordinal) = claim_ordinal(&name, &queue) else {
            continue;
        };
        if ordinal >= active_replicas.max(0) as u32 {
            orphaned.push(name);
            continue;
        }
        let actual_class = claim
            .spec
            .as_ref()
            .and_then(|spec| spec.storage_class_name.as_deref());
        if actual_class != Some(cluster.spec.storage_class_name.as_str()) {
            return Ok(ClaimPlan {
                blocked: Some(blocked(
                    orphaned,
                    format!(
                        "PVC {name} uses StorageClass {:?}, expected {}",
                        actual_class, cluster.spec.storage_class_name
                    ),
                )),
                expansions,
                resizing,
                orphaned: Vec::new(),
            });
        }
        let requested_text = claim_request(&claim).unwrap_or("0");
        let requested = parse_quantity(requested_text)?;
        if desired < requested {
            return Ok(ClaimPlan {
                blocked: Some(blocked(
                    orphaned,
                    format!(
                        "PVC {name} requests {requested_text}; storage shrink to {} is forbidden",
                        cluster.spec.storage_size
                    ),
                )),
                expansions,
                resizing,
                orphaned: Vec::new(),
            });
        }
        if desired > requested {
            if !expansion_supported {
                return Ok(ClaimPlan {
                    blocked: Some(blocked(
                        orphaned,
                        format!(
                            "StorageClass {} does not allow volume expansion",
                            cluster.spec.storage_class_name
                        ),
                    )),
                    expansions,
                    resizing,
                    orphaned: Vec::new(),
                });
            }
            expansions.push((name, claim.metadata.resource_version));
            continue;
        }
        // Only treat already-Bound PVCs whose capacity lags behind the requested size as resizing.
        // Unbound WaitForFirstConsumer PVCs report no capacity while waiting for Pod scheduling and
        // must not block StatefulSet reconciliation.
        let bound = claim
            .status
            .as_ref()
            .and_then(|status| status.phase.as_deref())
            == Some("Bound");
        if bound {
            let capacity = claim_capacity(&claim)
                .map(parse_quantity)
                .transpose()?
                .unwrap_or(0);
            if capacity < requested {
                resizing.push(name);
            }
        }
    }

    Ok(ClaimPlan {
        blocked: None,
        expansions,
        resizing,
        orphaned,
    })
}

pub(super) fn claim_template_size(set: Option<&StatefulSet>, fallback: &str) -> String {
    set.and_then(|set| set.spec.as_ref())
        .and_then(|spec| spec.volume_claim_templates.as_ref())
        .and_then(|templates| templates.first())
        .and_then(claim_request)
        .unwrap_or(fallback)
        .to_owned()
}

fn blocked(orphaned_pvcs: Vec<String>, message: String) -> StorageReport {
    StorageReport {
        state: StorageState::Blocked,
        message,
        orphaned_pvcs,
    }
}

fn claim_request(claim: &PersistentVolumeClaim) -> Option<&str> {
    claim
        .spec
        .as_ref()?
        .resources
        .as_ref()?
        .requests
        .as_ref()?
        .get("storage")
        .map(|quantity| quantity.0.as_str())
}

fn claim_capacity(claim: &PersistentVolumeClaim) -> Option<&str> {
    claim
        .status
        .as_ref()?
        .capacity
        .as_ref()?
        .get("storage")
        .map(|quantity| quantity.0.as_str())
}

fn claim_ordinal(name: &str, cluster: &str) -> Option<u32> {
    let suffix = name.strip_prefix(&format!("data-{cluster}-"))?;
    let ordinal = suffix.parse::<u32>().ok()?;
    (suffix == ordinal.to_string()).then_some(ordinal)
}

pub(super) fn parse_quantity(value: &str) -> anyhow::Result<u128> {
    let split = value
        .find(|character: char| {
            !character.is_ascii_digit() && !matches!(character, '.' | 'e' | 'E' | '+' | '-')
        })
        .unwrap_or(value.len());
    // Handle trailing "E" (Exabytes) vs scientific exponent like "1e9" / "1E6".
    let split = if split == value.len() && value.ends_with('E') {
        value.len() - 1
    } else {
        split
    };
    let (number, suffix) = value.split_at(split);
    anyhow::ensure!(!number.is_empty(), "invalid resource quantity {value}");
    let number: f64 = number.parse()?;
    anyhow::ensure!(
        number.is_finite() && number >= 0.0,
        "invalid resource quantity {value}"
    );
    let multiplier = match suffix {
        "" => 1_u128,
        "k" | "K" => 1_000,
        "M" => 1_000_000,
        "G" => 1_000_000_000,
        "T" => 1_000_000_000_000,
        "P" => 1_000_000_000_000_000,
        "E" => 1_000_000_000_000_000_000,
        "Ki" => 1_u128 << 10,
        "Mi" => 1_u128 << 20,
        "Gi" => 1_u128 << 30,
        "Ti" => 1_u128 << 40,
        "Pi" => 1_u128 << 50,
        "Ei" => 1_u128 << 60,
        _ => anyhow::bail!("unsupported resource quantity suffix in {value}"),
    };
    Ok((number * multiplier as f64) as u128)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compares_binary_and_decimal_quantities() {
        assert_eq!(parse_quantity("1Gi").unwrap(), 1 << 30);
        assert_eq!(parse_quantity("1.5Gi").unwrap(), 3 << 29);
        assert!(parse_quantity("1GiB").is_err());
    }

    #[test]
    fn identifies_only_this_statefulsets_retained_claims() {
        assert_eq!(claim_ordinal("data-queue-12", "queue"), Some(12));
        assert_eq!(claim_ordinal("data-queue-01", "queue"), None);
        assert_eq!(claim_ordinal("data-other-12", "queue"), None);
    }

    #[test]
    fn pending_wait_for_first_consumer_pvc_does_not_block_as_resizing() {
        let cluster: RustQueue = serde_json::from_value(json!({
            "apiVersion": "rustqueue.io/v1",
            "kind": "RustQueue",
            "metadata": {"name": "queue", "namespace": "test"},
            "spec": {"image": "rustqueue:test", "storageClassName": "local-path", "storageSize": "100Gi"}
        }))
        .unwrap();
        let pending_pvc: PersistentVolumeClaim = serde_json::from_value(json!({
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaim",
            "metadata": {"name": "data-queue-0"},
            "spec": {
                "storageClassName": "local-path",
                "resources": {"requests": {"storage": "100Gi"}}
            },
            "status": {"phase": "Pending"}
        }))
        .unwrap();
        let bound_resizing_pvc: PersistentVolumeClaim = serde_json::from_value(json!({
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaim",
            "metadata": {"name": "data-queue-1"},
            "spec": {
                "storageClassName": "local-path",
                "resources": {"requests": {"storage": "100Gi"}}
            },
            "status": {
                "phase": "Bound",
                "capacity": {"storage": "50Gi"}
            }
        }))
        .unwrap();

        let pending_plan = evaluate_claims(&cluster, vec![pending_pvc], true, 1).unwrap();
        assert!(pending_plan.blocked.is_none());
        assert!(pending_plan.resizing.is_empty());

        let resizing_plan = evaluate_claims(&cluster, vec![bound_resizing_pvc], true, 2).unwrap();
        assert!(resizing_plan.blocked.is_none());
        assert_eq!(resizing_plan.resizing, vec!["data-queue-1"]);
    }

    #[test]
    fn scale_down_active_pvcs_are_not_marked_orphaned() {
        let cluster: RustQueue = serde_json::from_value(json!({
            "apiVersion": "rustqueue.io/v1",
            "kind": "RustQueue",
            "metadata": {"name": "queue", "namespace": "test"},
            "spec": {"image": "rustqueue:test", "storageClassName": "local-path", "storageSize": "100Gi"}
        }))
        .unwrap();
        let claims: Vec<PersistentVolumeClaim> = (0..6)
            .map(|ordinal| {
                serde_json::from_value(json!({
                    "apiVersion": "v1",
                    "kind": "PersistentVolumeClaim",
                    "metadata": {"name": format!("data-queue-{ordinal}")},
                    "spec": {
                        "storageClassName": "local-path",
                        "resources": {"requests": {"storage": "100Gi"}}
                    },
                    "status": {"phase": "Bound", "capacity": {"storage": "100Gi"}}
                }))
                .unwrap()
            })
            .collect();
        // current=5, desired=3 => active_replicas = current.max(desired) = 5.
        // Ordinals 0..=4 are active (draining or running); only ordinal 5 is orphaned.
        let plan = evaluate_claims(&cluster, claims, true, 5).unwrap();
        assert!(plan.blocked.is_none());
        assert!(plan.resizing.is_empty());
        assert_eq!(plan.orphaned, vec!["data-queue-5"]);
    }

    proptest::proptest! {
        /// Operator Bug #22: parse_quantity handles Kubernetes SI (`k`/`K`, `M`, `G`, `E`),
        /// binary (`Ki`, `Mi`, `Gi`), and scientific notation (`NeM`) consistently and monotonically.
        #[test]
        fn prop_parse_quantity_equivalence_and_monotonicity(
            a in 1u64..100_000,
            delta in 1u64..100_000,
        ) {
            let b = a + delta;
            // Equivalence across k, K, and e3
            let k_lower = parse_quantity(&format!("{a}k")).unwrap();
            let k_upper = parse_quantity(&format!("{a}K")).unwrap();
            let e3 = parse_quantity(&format!("{a}e3")).unwrap();
            proptest::prop_assert_eq!(k_lower, (a as u128) * 1_000);
            proptest::prop_assert_eq!(k_lower, k_upper);
            proptest::prop_assert_eq!(k_lower, e3);

            // Equivalence across M/e6 and G/e9
            proptest::prop_assert_eq!(
                parse_quantity(&format!("{a}M")).unwrap(),
                parse_quantity(&format!("{a}e6")).unwrap()
            );
            proptest::prop_assert_eq!(
                parse_quantity(&format!("{a}G")).unwrap(),
                parse_quantity(&format!("{a}E9")).unwrap()
            );

            // Trailing Exabyte 'E' distinct from scientific 'E'
            proptest::prop_assert_eq!(
                parse_quantity("1E").unwrap(),
                1_000_000_000_000_000_000u128
            );

            // Monotonicity across units & values
            let ki = parse_quantity(&format!("{a}Ki")).unwrap();
            let mi = parse_quantity(&format!("{a}Mi")).unwrap();
            let gi = parse_quantity(&format!("{a}Gi")).unwrap();
            proptest::prop_assert!(ki < mi && mi < gi);
            let ki_b = parse_quantity(&format!("{b}Ki")).unwrap();
            let gi_b = parse_quantity(&format!("{b}Gi")).unwrap();
            proptest::prop_assert!(ki < ki_b);
            proptest::prop_assert!(gi < gi_b);
        }
    }
}
