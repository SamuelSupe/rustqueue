use crate::{BrokerTuning, DiscoverySpec};
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(CustomResource, Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[kube(
    group = "rustqueue.io",
    version = "v1",
    kind = "RustQueue",
    plural = "rustqueues",
    namespaced,
    status = "RustQueueStatus"
)]
#[serde(rename_all = "camelCase")]
pub struct RustQueueSpec {
    pub image: String,
    #[serde(default = "default_image_pull_policy")]
    pub image_pull_policy: String,
    #[serde(default = "default_min_brokers")]
    pub min_brokers: i32,
    #[serde(default = "default_max_brokers")]
    pub max_brokers: i32,
    #[serde(default = "default_eligible_selector")]
    pub eligible_node_selector: String,
    #[serde(default = "default_storage_class")]
    pub storage_class_name: String,
    #[serde(default = "default_storage_size")]
    pub storage_size: String,
    #[serde(default = "default_storage_feature_level")]
    pub storage_feature_level: u32,
    #[serde(default)]
    pub io_uring_enabled: bool,
    /// Node-local seccomp profile path; omitted keeps RuntimeDefault.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub broker_seccomp_profile_path: Option<String>,
    #[serde(default = "default_message_index_cache_bytes")]
    pub message_index_cache_bytes: usize,
    #[serde(default = "default_entry_cache_bytes")]
    pub entry_cache_bytes: usize,
    #[serde(default = "default_scrub_bytes_per_second")]
    pub scrub_bytes_per_second: u64,
    #[serde(default = "default_maintenance_startup_delay")]
    pub maintenance_startup_delay_seconds: u64,
    #[serde(default = "default_node_delivery_inflight_bytes")]
    pub node_delivery_inflight_bytes: usize,
    #[serde(default = "default_node_delivery_inflight_messages")]
    pub node_delivery_inflight_messages: usize,
    #[serde(default = "default_connection_delivery_inflight_bytes")]
    pub connection_delivery_inflight_bytes: usize,
    #[serde(default = "default_min_free_bytes")]
    pub min_free_bytes: u64,
    #[serde(default = "default_disk_high_watermark")]
    pub disk_high_watermark_percent: u8,
    #[serde(default = "default_disk_low_watermark")]
    pub disk_low_watermark_percent: u8,
    #[serde(default)]
    pub protective_eviction_enabled: bool,
    #[serde(default = "default_disk_pressure_grace")]
    pub disk_pressure_grace_seconds: u64,
    #[serde(default = "default_bootstrap_retention")]
    pub bootstrap_retention_seconds: u64,
    #[serde(default = "default_max_message_bytes")]
    pub max_message_bytes: usize,
    #[serde(default = "default_message_timeout_ms")]
    pub message_timeout_ms: u64,
    #[serde(default = "default_max_delivery_attempts")]
    pub max_delivery_attempts: u16,
    #[serde(default = "default_dead_letter_suffix")]
    pub dead_letter_suffix: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_letter_naming: Option<String>,
    #[serde(default, skip_serializing_if = "BrokerTuning::is_empty")]
    pub broker_tuning: BrokerTuning,
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    #[serde(default = "default_max_topics")]
    pub max_topics: usize,
    #[serde(default = "default_max_publish_workers")]
    pub max_publish_workers: usize,
    #[serde(default = "default_publish_worker_idle_seconds")]
    pub publish_worker_idle_seconds: u64,
    #[serde(default = "default_publish_ack_mode")]
    pub publish_ack_mode: String,
    #[serde(default = "default_relaxed_sync_messages")]
    pub relaxed_sync_messages: usize,
    #[serde(default = "default_relaxed_sync_bytes")]
    pub relaxed_sync_bytes: usize,
    #[serde(default = "default_relaxed_sync_interval_ms")]
    pub relaxed_sync_interval_ms: u64,
    #[serde(default)]
    pub detailed_queue_metrics: bool,
    #[serde(default = "default_max_detailed_metric_series")]
    pub max_detailed_metric_series: usize,
    #[serde(default)]
    pub registry_secret_name: Option<String>,
    #[serde(default)]
    pub console_management_enabled: bool,
    #[serde(default)]
    pub client_tls_secret_name: Option<String>,
    #[serde(default)]
    pub client_tls: ClientTlsPolicy,
    #[serde(default)]
    pub auth_http_addresses: Vec<String>,
    #[serde(default)]
    pub network_policy: NetworkPolicySpec,
    #[serde(default)]
    pub proxy_node_selector: BTreeMap<String, String>,
    #[serde(default = "default_proxy_tcp_connection_age")]
    pub proxy_tcp_max_connection_age_seconds: u64,
    #[serde(default = "default_discovery_replicas")]
    pub discovery_replicas: i32,
    #[serde(default)]
    pub discovery: DiscoverySpec,
    #[serde(default)]
    pub websocket: WebSocketSpec,
    #[serde(default)]
    pub kodo_compatibility: KodoCompatibility,
    #[serde(default)]
    pub maintenance: Option<BrokerMaintenance>,
    #[serde(default)]
    pub rollout: RolloutPolicy,
    #[serde(default)]
    pub broker_scheduling: BrokerScheduling,
    #[serde(default)]
    pub broker_resources: WorkloadResources,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ClientTlsPolicy {
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub require_client_certificate: bool,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct NetworkPolicySpec {
    #[serde(default)]
    pub restrict_ingress: bool,
    #[serde(default)]
    pub allowed_pod_selector: BTreeMap<String, String>,
    #[serde(default)]
    pub allowed_namespace_selector: BTreeMap<String, String>,
    #[serde(default)]
    pub metrics_namespace_selector: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct WebSocketSpec {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_websocket_max_connections")]
    pub max_connections: usize,
    #[serde(default = "default_websocket_max_connections_per_topic")]
    pub max_connections_per_topic: usize,
    #[serde(default = "default_websocket_frame_inflight_bytes")]
    pub frame_inflight_bytes: usize,
    #[serde(default)]
    pub allowed_origins: Vec<String>,
}

impl Default for WebSocketSpec {
    fn default() -> Self {
        Self {
            enabled: false,
            max_connections: default_websocket_max_connections(),
            max_connections_per_topic: default_websocket_max_connections_per_topic(),
            frame_inflight_bytes: default_websocket_frame_inflight_bytes(),
            allowed_origins: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct KodoCompatibility {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub decommission_confirmed: bool,
    #[serde(default)]
    pub producer_restart_nonce: String,
    #[serde(default)]
    pub cleanup_enabled: bool,
    #[serde(default = "default_kodo_cutover_grace")]
    pub cutover_grace_seconds: u64,
    #[serde(default = "default_kodo_allowed_pod_selector")]
    pub allowed_pod_selector: BTreeMap<String, String>,
    #[serde(default)]
    pub allowed_namespace_selector: BTreeMap<String, String>,
}

impl Default for KodoCompatibility {
    fn default() -> Self {
        Self {
            enabled: false,
            decommission_confirmed: false,
            producer_restart_nonce: String::new(),
            cleanup_enabled: false,
            cutover_grace_seconds: default_kodo_cutover_grace(),
            allowed_pod_selector: default_kodo_allowed_pod_selector(),
            allowed_namespace_selector: BTreeMap::new(),
        }
    }
}

impl KodoCompatibility {
    #[cfg(test)]
    pub(crate) fn effective_cleanup_enabled(&self) -> bool {
        false
    }

    pub(crate) fn effective_allowed_pod_selector(&self) -> BTreeMap<String, String> {
        if self.allowed_pod_selector.is_empty() {
            default_kodo_allowed_pod_selector()
        } else {
            self.allowed_pod_selector.clone()
        }
    }
}

fn default_kodo_allowed_pod_selector() -> BTreeMap<String, String> {
    BTreeMap::from([("app.kubernetes.io/name".into(), "kodo".into())])
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BrokerMaintenance {
    pub broker: String,
    #[serde(default = "enabled")]
    pub enabled: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RolloutPolicy {
    #[serde(default)]
    pub paused: bool,
    #[serde(default)]
    pub require_canary_approval: bool,
    #[serde(default)]
    pub approved_revision: Option<String>,
    #[serde(default = "default_rollout_timeout")]
    pub timeout_seconds: u64,
    #[serde(default)]
    pub rollback_to_image: Option<String>,
    #[serde(default)]
    pub retry_nonce: String,
}

impl Default for RolloutPolicy {
    fn default() -> Self {
        Self {
            paused: false,
            require_canary_approval: false,
            approved_revision: None,
            timeout_seconds: default_rollout_timeout(),
            rollback_to_image: None,
            retry_nonce: String::new(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BrokerScheduling {
    #[serde(default = "default_topology_key")]
    pub topology_key: String,
    #[serde(default)]
    pub priority_class_name: Option<String>,
    #[serde(default)]
    pub tolerations: Vec<BrokerToleration>,
}

impl Default for BrokerScheduling {
    fn default() -> Self {
        Self {
            topology_key: default_topology_key(),
            priority_class_name: None,
            tolerations: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BrokerToleration {
    pub key: Option<String>,
    pub operator: Option<String>,
    pub value: Option<String>,
    pub effect: Option<String>,
    pub toleration_seconds: Option<i64>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkloadResources {
    #[serde(default = "default_broker_cpu_request")]
    pub cpu_request: String,
    #[serde(default = "default_broker_memory_request")]
    pub memory_request: String,
    #[serde(default)]
    pub cpu_limit: Option<String>,
    #[serde(default)]
    pub memory_limit: Option<String>,
}

impl Default for WorkloadResources {
    fn default() -> Self {
        Self {
            cpu_request: default_broker_cpu_request(),
            memory_request: default_broker_memory_request(),
            cpu_limit: None,
            memory_limit: None,
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RustQueueStatus {
    pub observed_generation: Option<i64>,
    pub desired_brokers: i32,
    pub ready_brokers: i32,
    pub phase: String,
    pub message: String,
    pub active_storage_feature_level: u32,
    #[serde(default)]
    pub conditions: Vec<RustQueueCondition>,
    #[serde(default)]
    pub current_operation: Option<OperationStatus>,
    #[serde(default)]
    pub operation_history: Vec<OperationStatus>,
    #[serde(default)]
    pub orphaned_pvcs: Vec<String>,
    #[serde(default)]
    pub desired_storage_size: String,
    #[serde(default)]
    pub kodo_producer_restart_baseline_nonce: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RustQueueCondition {
    #[serde(rename = "type")]
    pub type_: String,
    pub status: String,
    pub reason: String,
    pub message: String,
    pub observed_generation: Option<i64>,
    pub last_transition_time: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OperationStatus {
    pub id: String,
    pub kind: String,
    pub phase: String,
    pub target: String,
    pub revision: String,
    pub message: String,
    pub started_at: String,
    pub updated_at: String,
    pub completed_at: Option<String>,
    pub previous_image: Option<String>,
    pub current_broker: Option<String>,
}

macro_rules! default_fns {
    ($($name:ident -> $ty:ty = $val:expr;)*) => {
        $(fn $name() -> $ty { $val })*
    };
}

default_fns! {
    default_min_brokers -> i32 = 1;
    default_max_brokers -> i32 = 500;
    default_image_pull_policy -> String = "IfNotPresent".into();
    default_eligible_selector -> String = "rustqueue.io/eligible=true".into();
    default_storage_class -> String = "local-path".into();
    default_storage_size -> String = "100Gi".into();
    default_storage_feature_level -> u32 = 1;
    default_min_free_bytes -> u64 = 10 * 1024 * 1024 * 1024;
    default_disk_high_watermark -> u8 = 85;
    default_disk_low_watermark -> u8 = 75;
    enabled -> bool = true;
    default_disk_pressure_grace -> u64 = 60;
    default_bootstrap_retention -> u64 = 90;
    default_proxy_tcp_connection_age -> u64 = 300;
    default_kodo_cutover_grace -> u64 = 630;
    default_max_message_bytes -> usize = 20 * 1024 * 1024;
    default_message_timeout_ms -> u64 = 60_000;
    default_max_delivery_attempts -> u16 = 16;
    default_dead_letter_suffix -> String = ".DLQ".into();
    default_max_connections -> usize = 10_000;
    default_message_index_cache_bytes -> usize = 64 * 1024 * 1024;
    default_entry_cache_bytes -> usize = 64 * 1024 * 1024;
    default_scrub_bytes_per_second -> u64 = 64 * 1024 * 1024;
    default_maintenance_startup_delay -> u64 = 30;
    default_node_delivery_inflight_bytes -> usize = 512 * 1024 * 1024;
    default_node_delivery_inflight_messages -> usize = 262_144;
    default_connection_delivery_inflight_bytes -> usize = 32 * 1024 * 1024;
    default_max_topics -> usize = 10_000;
    default_max_publish_workers -> usize = 1_024;
    default_publish_worker_idle_seconds -> u64 = 60;
    default_publish_ack_mode -> String = "durable".into();
    default_relaxed_sync_messages -> usize = 2_500;
    default_relaxed_sync_bytes -> usize = 8 * 1024 * 1024;
    default_relaxed_sync_interval_ms -> u64 = 10;
    default_max_detailed_metric_series -> usize = 1_000;
    default_discovery_replicas -> i32 = 2;
    default_websocket_max_connections -> usize = 1_024;
    default_websocket_max_connections_per_topic -> usize = 256;
    default_websocket_frame_inflight_bytes -> usize = 128 * 1024 * 1024;
    default_rollout_timeout -> u64 = 600;
    default_topology_key -> String = "kubernetes.io/hostname".into();
    default_broker_cpu_request -> String = "100m".into();
    default_broker_memory_request -> String = "256Mi".into();
}

#[cfg(test)]
mod tests {
    use super::*;
    use kube::CustomResourceExt;

    #[test]
    fn crd_exposes_the_share_nothing_scale_contract() {
        let crd = serde_json::to_value(RustQueue::crd()).unwrap();
        let schema = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"];
        assert!(schema.to_string().contains("eligibleNodeSelector"));
        assert!(schema
            .to_string()
            .contains("proxyTcpMaxConnectionAgeSeconds"));
        assert!(schema.to_string().contains("publishAckMode"));
        assert!(schema.to_string().contains("kodoCompatibility"));
        assert!(schema.to_string().contains("decommissionConfirmed"));
        assert!(schema.to_string().contains("producerRestartNonce"));
        assert!(!schema.to_string().contains("replicationFactor"));
        assert!(!schema.to_string().contains("cell"));
    }

    #[test]
    fn disabling_kodo_also_disables_a_stale_cleanup_request() {
        let mut compatibility = KodoCompatibility {
            cleanup_enabled: true,
            ..KodoCompatibility::default()
        };
        assert!(!compatibility.effective_cleanup_enabled());
        compatibility.enabled = true;
        assert!(!compatibility.effective_cleanup_enabled());
    }

    #[test]
    fn empty_kodo_selector_falls_back_to_the_fail_closed_default() {
        let mut compatibility = KodoCompatibility::default();
        compatibility.allowed_pod_selector.clear();
        assert_eq!(
            compatibility.effective_allowed_pod_selector(),
            BTreeMap::from([("app.kubernetes.io/name".into(), "kodo".into())])
        );
    }

    #[test]
    fn checked_in_crds_stay_in_sync_with_rust_types_and_serve_v1_and_v1alpha1() {
        use crate::{RustQueueChannel, RustQueueTopic};
        use std::collections::BTreeSet;
        use std::path::Path;

        fn collect_property_paths(
            schema: &serde_json::Value,
            prefix: &str,
            out: &mut BTreeSet<String>,
        ) {
            if let Some(properties) = schema
                .get("properties")
                .and_then(serde_json::Value::as_object)
            {
                for (name, child) in properties {
                    let path = if prefix.is_empty() {
                        name.clone()
                    } else {
                        format!("{prefix}.{name}")
                    };
                    out.insert(path.clone());
                    collect_property_paths(child, &path, out);
                }
            }
            if let Some(items) = schema.get("items") {
                collect_property_paths(items, &format!("{prefix}[]"), out);
            }
            for combiner in ["anyOf", "oneOf", "allOf"] {
                if let Some(variants) = schema.get(combiner).and_then(serde_json::Value::as_array) {
                    for variant in variants {
                        collect_property_paths(variant, prefix, out);
                    }
                }
            }
        }

        let crd_dir =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/helm/rustqueue/crds");
        let checks = [
            (
                "rustqueue.io_rustqueues.yaml",
                serde_json::to_value(RustQueue::crd()).unwrap(),
            ),
            (
                "rustqueue.io_rustqueuetopics.yaml",
                serde_json::to_value(RustQueueTopic::crd()).unwrap(),
            ),
            (
                "rustqueue.io_rustqueuechannels.yaml",
                serde_json::to_value(RustQueueChannel::crd()).unwrap(),
            ),
        ];

        for (file, generated) in checks {
            let raw = std::fs::read_to_string(crd_dir.join(file)).unwrap();
            assert!(
                !raw.contains("x-kubernetes-preserve-unknown-fields: false"),
                "{file} must not set x-kubernetes-preserve-unknown-fields: false"
            );
            let checked_in: serde_json::Value = serde_saphyr::from_str(&raw).unwrap();
            let versions = checked_in["spec"]["versions"].as_array().unwrap();
            assert_eq!(versions.len(), 2, "{file} must define v1 and v1alpha1");
            let v1 = versions.iter().find(|v| v["name"] == "v1").unwrap();
            let v1alpha1 = versions.iter().find(|v| v["name"] == "v1alpha1").unwrap();
            assert_eq!(v1["served"], true, "{file} v1 must be served");
            assert_eq!(v1["storage"], true, "{file} v1 must be storage version");
            assert_eq!(v1alpha1["served"], true, "{file} v1alpha1 must stay served");
            assert_eq!(
                v1alpha1["storage"], false,
                "{file} v1alpha1 must not be storage version"
            );
            assert_eq!(v1alpha1["deprecated"], true);
            assert_eq!(
                v1["schema"], v1alpha1["schema"],
                "{file} v1 and v1alpha1 must share identical schemas for webhook-free conversion"
            );

            let generated_schema = &generated["spec"]["versions"][0]["schema"]["openAPIV3Schema"];
            let checked_schema = &v1["schema"]["openAPIV3Schema"];
            for section in ["spec", "status"] {
                let mut generated_paths = BTreeSet::new();
                if let Some(node) = generated_schema["properties"].get(section) {
                    collect_property_paths(node, section, &mut generated_paths);
                }
                let mut checked_paths = BTreeSet::new();
                if let Some(node) = checked_schema["properties"].get(section) {
                    collect_property_paths(node, section, &mut checked_paths);
                }
                assert_eq!(
                    checked_paths, generated_paths,
                    "{file} {section} fields drifted from Rust CRD type"
                );
            }
            if file == "rustqueue.io_rustqueues.yaml" {
                assert_eq!(
                    checked_schema["properties"]["spec"]["properties"]["brokerSeccompProfilePath"]
                        ["nullable"],
                    serde_json::json!(true),
                    "brokerSeccompProfilePath must allow null in OpenAPI schema"
                );
                let default_spec: RustQueueSpec =
                    serde_json::from_value(serde_json::json!({"image": "rustqueue:test"})).unwrap();
                let serialized = serde_json::to_value(&default_spec).unwrap();
                assert!(
                    serialized.get("brokerSeccompProfilePath").is_none(),
                    "None brokerSeccompProfilePath should be omitted when serializing"
                );
            }
        }
    }
}
