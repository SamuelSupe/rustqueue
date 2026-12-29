use super::{
    hardened_container_security_context, hardened_pod_security_context, http_liveness_probe,
    http_readiness_probe, internal_control_peers, labels_for, typed,
};
use crate::RustQueue;
use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::core::v1::Service;
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;
use rustqueue_telemetry::routing::kodo::{METRICS_HTTP_PORT, STATS_HTTP_PORTS, TCP_PORTS};
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub(super) struct KodoResources {
    pub service: Service,
    pub headless_service: Service,
    pub gateway: StatefulSet,
    pub pdb: PodDisruptionBudget,
    pub network_policy: NetworkPolicy,
}

pub(super) struct BuildInput<'a> {
    pub cluster: &'a RustQueue,
    pub replicas: i32,
    pub image: &'a str,
    pub revision: &'a str,
    pub name: &'a str,
    pub namespace: &'a str,
    pub owner: OwnerReference,
    pub labels: &'a BTreeMap<String, String>,
    pub discovery_name: &'a str,
    pub secret_name: &'a str,
}

pub(super) fn build(input: BuildInput<'_>) -> anyhow::Result<KodoResources> {
    let gateway_name = format!("{}-kodo-gateway", input.name);
    let publish_service_name = format!("{}-kodo-publish", input.name);
    let headless_service_name = format!("{}-kodo-gateways", input.name);
    let gateway_labels = labels_for(input.labels, "kodo-gateway");
    let allowed_peer = allowed_peer(input.cluster);
    let metadata = |name: &str| {
        json!({
            "name": name,
            "namespace": input.namespace,
            "labels": gateway_labels,
            "ownerReferences": [input.owner],
        })
    };
    let mut publish_metadata = metadata(&publish_service_name);
    publish_metadata["labels"]["rustqueue.io/metrics"] = json!("true");
    let service = typed(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": publish_metadata,
        "spec": {
            "selector": gateway_labels,
            "ports": [
                {"name": "tcp-0", "port": TCP_PORTS[0], "targetPort": "tcp"},
                {"name": "tcp-1", "port": TCP_PORTS[1], "targetPort": "tcp"},
                {"name": "tcp-2", "port": TCP_PORTS[2], "targetPort": "tcp"},
                {"name": "http-0", "port": STATS_HTTP_PORTS[0], "targetPort": "http-0"},
                {"name": "http-1", "port": STATS_HTTP_PORTS[1], "targetPort": "http-1"},
                {"name": "http-2", "port": STATS_HTTP_PORTS[2], "targetPort": "http-2"},
                {"name": "metrics", "port": METRICS_HTTP_PORT, "targetPort": "metrics"}
            ]
        }
    }))?;
    let headless_service = typed(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": metadata(&headless_service_name),
        "spec": {
            "clusterIP": "None",
            "publishNotReadyAddresses": true,
            "selector": gateway_labels,
            "ports": [
                {"name": "tcp", "port": TCP_PORTS[0], "targetPort": "tcp"},
                {"name": "http-0", "port": STATS_HTTP_PORTS[0], "targetPort": "http-0"}
            ]
        }
    }))?;
    let env = vec![
        json!({"name": "POD_NAME", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}),
        json!({"name": "RUSTQUEUE_DISCOVERY_URLS", "value": format!("http://{}:4161", input.discovery_name)}),
        json!({"name": "RUSTQUEUE_REGISTRY_TOKEN_FILE", "value": "/run/secrets/rustqueue/registry-token"}),
        json!({"name": "RUSTQUEUE_KODO_COMPATIBILITY_ENABLED", "value": "true"}),
        json!({"name": "RUSTQUEUE_KODO_CLEANUP_ENABLED", "value": "false"}),
        json!({"name": "RUSTQUEUE_PROXY_MAX_MESSAGE_BYTES", "value": (100 * 1024 * 1024).to_string()}),
        json!({"name": "RUSTQUEUE_PROXY_MAX_BODY_BYTES", "value": (128 * 1024 * 1024).to_string()}),
        json!({"name": "RUSTQUEUE_PROXY_MAX_INFLIGHT_BYTES", "value": (512 * 1024 * 1024).to_string()}),
        json!({"name": "RUSTQUEUE_PROXY_TCP_COMMAND_TIMEOUT_MS", "value": "120000"}),
        json!({"name": "RUSTQUEUE_PROXY_TCP_MAX_CONNECTION_AGE_SECONDS", "value": "0"}),
        json!({"name": "RUSTQUEUE_PROXY_SHUTDOWN_GRACE_SECONDS", "value": "60"}),
    ];
    let gateway = typed(json!({
        "apiVersion": "apps/v1", "kind": "StatefulSet",
        "metadata": metadata(&gateway_name),
        "spec": {
            "serviceName": headless_service_name,
            "replicas": input.replicas,
            "podManagementPolicy": "Parallel",
            "selector": {"matchLabels": gateway_labels},
            "template": {
                "metadata": {
                    "labels": gateway_labels,
                    "annotations": {"rustqueue.io/revision": input.revision}
                },
                "spec": {
                    "automountServiceAccountToken": false,
                    "terminationGracePeriodSeconds": 75,
                    "nodeSelector": input.cluster.spec.proxy_node_selector,
                    "affinity": {"podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{
                            "labelSelector": {"matchLabels": gateway_labels},
                            "topologyKey": "kubernetes.io/hostname"
                    }]}},
                    "securityContext": hardened_pod_security_context(json!({"type": "RuntimeDefault"}), None),
                    "containers": [{
                        "name": "gateway", "image": input.image,
                        "imagePullPolicy": input.cluster.spec.image_pull_policy,
                        "command": ["rustqueue-proxy"],
                        "ports": [
                            {"name": "tcp", "containerPort": TCP_PORTS[0]},
                            {"name": "http-0", "containerPort": STATS_HTTP_PORTS[0]},
                            {"name": "http-1", "containerPort": STATS_HTTP_PORTS[1]},
                            {"name": "http-2", "containerPort": STATS_HTTP_PORTS[2]},
                            {"name": "metrics", "containerPort": METRICS_HTTP_PORT}
                        ],
                        "env": env,
                        "volumeMounts": [{"name": "auth", "mountPath": "/run/secrets/rustqueue", "readOnly": true}],
                        "securityContext": hardened_container_security_context(),
                        "readinessProbe": http_readiness_probe("http-0", Some(2)),
                        "livenessProbe": http_liveness_probe("http-0"),
                        "resources": {
                            "requests": {"cpu": "1", "memory": "768Mi"},
                            "limits": {"memory": "1Gi"}
                        }
                    }],
                    "volumes": [{
                        "name": "auth",
                        "secret": {
                            "secretName": input.secret_name,
                            "items": [{"key": "registry-token", "path": "registry-token"}]
                        }
                    }]
                }
            }
        }
    }))?;
    let pdb = typed(json!({
        "apiVersion": "policy/v1", "kind": "PodDisruptionBudget",
        "metadata": metadata(&format!("{gateway_name}-pdb")),
        "spec": {
            "minAvailable": if input.replicas == 0 { 0 } else { 2 },
            "selector": {"matchLabels": gateway_labels}
        }
    }))?;
    let metrics_from = if !input
        .cluster
        .spec
        .network_policy
        .metrics_namespace_selector
        .is_empty()
    {
        vec![json!({
            "namespaceSelector": {
                "matchLabels": input.cluster.spec.network_policy.metrics_namespace_selector
            }
        })]
    } else if input.cluster.spec.network_policy.restrict_ingress {
        internal_control_peers(input.name)
    } else {
        vec![json!({"namespaceSelector": {}})]
    };
    let network_policy = typed(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
        "metadata": metadata(&format!("{}-kodo-gateway-ingress", input.name)),
        "spec": {
            "podSelector": {"matchLabels": gateway_labels},
            "policyTypes": ["Ingress"],
            "ingress": [
                {
                    "from": [allowed_peer],
                    "ports": [
                        {"protocol": "TCP", "port": TCP_PORTS[0]},
                        {"protocol": "TCP", "port": TCP_PORTS[1]},
                        {"protocol": "TCP", "port": TCP_PORTS[2]},
                        {"protocol": "TCP", "port": STATS_HTTP_PORTS[0]},
                        {"protocol": "TCP", "port": STATS_HTTP_PORTS[1]},
                        {"protocol": "TCP", "port": STATS_HTTP_PORTS[2]}
                    ]
                },
                {
                    "from": metrics_from,
                    "ports": [{"protocol": "TCP", "port": METRICS_HTTP_PORT}]
                }
            ]
        }
    }))?;
    Ok(KodoResources {
        service,
        headless_service,
        gateway,
        pdb,
        network_policy,
    })
}

pub(super) fn allowed_peer(cluster: &RustQueue) -> Value {
    let allowed_pod_selector = cluster
        .spec
        .kodo_compatibility
        .effective_allowed_pod_selector();
    let mut peer = json!({
        "podSelector": {
            "matchLabels": allowed_pod_selector
        }
    });
    if !cluster
        .spec
        .kodo_compatibility
        .allowed_namespace_selector
        .is_empty()
    {
        peer["namespaceSelector"] = json!({
            "matchLabels": cluster.spec.kodo_compatibility.allowed_namespace_selector
        });
    }
    peer
}
