#[path = "resources/kodo.rs"]
mod kodo;

use crate::RustQueue;
use anyhow::{bail, Context};
use k8s_openapi::api::apps::v1::{DaemonSet, Deployment, StatefulSet};
use k8s_openapi::api::core::v1::{ConfigMap, Service, ServiceAccount};
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use k8s_openapi::api::rbac::v1::{Role, RoleBinding};
use kube::{Resource, ResourceExt};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const MANAGER: &str = "rustqueue-operator";
pub const DISCOVERY_MODE_LABEL: &str = "rustqueue.io/discovery-publisher-mode";

pub struct ResourceSet {
    pub revision: String,
    pub retain_existing_kodo_resources: bool,
    pub config: ConfigMap,
    pub service_account: ServiceAccount,
    pub role: Role,
    pub role_binding: RoleBinding,
    pub broker_service: Service,
    pub brokers: StatefulSet,
    pub broker_pdb: PodDisruptionBudget,
    pub broker_network_policy: NetworkPolicy,
    pub discovery_service: Service,
    pub discovery: Deployment,
    pub discovery_pdb: PodDisruptionBudget,
    pub proxy_service: Service,
    pub proxy: DaemonSet,
    pub kodo_gateway_service: Option<Service>,
    pub kodo_gateway_headless_service: Option<Service>,
    pub kodo_gateway: Option<StatefulSet>,
    pub kodo_gateway_pdb: Option<PodDisruptionBudget>,
    pub kodo_gateway_network_policy: Option<NetworkPolicy>,
    pub network_policy: NetworkPolicy,
}

pub struct BuildInput<'a> {
    pub cluster: &'a RustQueue,
    pub replicas: i32,
    pub kodo_gateway_replicas: i32,
    pub advertise_kodo_gateways: bool,
    pub discovery_service_kodo: Option<bool>,
    pub activate_kodo_cleanup: bool,
    pub retain_existing_kodo_resources: bool,
    pub image: &'a str,
    pub claim_template_size: &'a str,
    pub secret_name: &'a str,
    pub mounted_secret_revision: &'a str,
}

pub fn build(input: BuildInput<'_>) -> anyhow::Result<ResourceSet> {
    let cluster = input.cluster;
    let name = cluster.name_any();
    let namespace = cluster
        .namespace()
        .context("RustQueue must be namespaced")?;
    let owner = cluster
        .controller_owner_ref(&())
        .context("RustQueue owner reference")?;
    let labels = base_labels(&name);
    let metadata = |resource_name: &str, component: &str| {
        json!({
            "name": resource_name, "namespace": namespace,
            "labels": labels_for(&labels, component),
            "ownerReferences": [owner],
        })
    };
    let broker_service_name = format!("{name}-brokers");
    let discovery_name = format!("{name}-discovery");
    let proxy_name = format!("{name}-proxy");
    let kodo_gateway_publish_service_name = format!("{name}-kodo-publish");
    let service_account_name = format!("{name}-runtime");
    let config_name = format!("{name}-config");
    let config_text = broker_config(cluster, input.secret_name);
    let broker_overrides = cluster.spec.broker_overrides()?;
    let mut revision_contract = json!({
        "image": input.image,
        "imagePullPolicy": cluster.spec.image_pull_policy,
        "config": &config_text,
        "secretName": input.secret_name,
        "mountedSecretRevision": input.mounted_secret_revision,
        "clientTlsSecretName": cluster.spec.client_tls_secret_name,
        "messageIndexCacheBytes": cluster.spec.message_index_cache_bytes,
        "eligibleNodeSelector": cluster.spec.eligible_node_selector,
        "brokerScheduling": &cluster.spec.broker_scheduling,
        "brokerSeccompProfilePath": &cluster.spec.broker_seccomp_profile_path,
        "brokerResources": &cluster.spec.broker_resources,
    });
    // Adding an empty key would roll every existing Broker on upgrade.
    if !broker_overrides.is_empty() {
        revision_contract["brokerOverrides"] = json!(broker_overrides);
    }
    let revision_digest = Sha256::digest(serde_json::to_vec(&revision_contract)?);
    let revision = hex::encode(&revision_digest[..16]);
    let node_selector = pod_node_selector(&cluster.spec.eligible_node_selector)?;
    let broker_resources = workload_resources(&cluster.spec.broker_resources);
    // Endpoint removal and SIGTERM race. Let the Proxy serve stale Service
    // routes and a drained Broker return E_DRAINING while routes converge.
    let routing_grace = json!({"preStop": {"exec": {"command": ["/bin/sleep", "5"]}}});
    let tolerations: Vec<_> = cluster
        .spec
        .broker_scheduling
        .tolerations
        .iter()
        .map(|item| serde_json::to_value(item).expect("serializable toleration"))
        .collect();

    let config = typed(json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": metadata(&config_name, "broker"),
        "data": {"rustqueue.toml": config_text},
    }))?;
    let service_account = typed(json!({
        "apiVersion": "v1", "kind": "ServiceAccount",
        "metadata": metadata(&service_account_name, "runtime"),
    }))?;
    let role = typed(json!({
        "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role",
        "metadata": metadata(&service_account_name, "runtime"),
        "rules": [{
            "apiGroups": ["discovery.k8s.io"], "resources": ["endpointslices"],
            "verbs": ["get", "list", "watch"]
        }],
    }))?;
    let role_binding = typed(json!({
        "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding",
        "metadata": metadata(&service_account_name, "runtime"),
        "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": service_account_name},
        "subjects": [{"kind": "ServiceAccount", "name": service_account_name, "namespace": namespace}],
    }))?;
    let broker_service = typed(json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": metadata(&broker_service_name, "broker"),
        "spec": {
            "clusterIP": "None", "publishNotReadyAddresses": true,
            "selector": labels_for(&labels, "broker"),
            "ports": [
                {"name": "tcp", "port": 4150, "targetPort": "tcp"},
                {"name": "http", "port": 4151, "targetPort": "http"}
            ]
        }
    }))?;

    let mut broker_volumes = vec![
        json!({"name": "config", "configMap": {"name": config_name}}),
        json!({"name": "auth", "secret": {"secretName": input.secret_name}}),
    ];
    let mut broker_mounts = vec![
        json!({"name": "data", "mountPath": "/data"}),
        json!({"name": "config", "mountPath": "/etc/rustqueue", "readOnly": true}),
        json!({"name": "auth", "mountPath": "/run/secrets/rustqueue", "readOnly": true}),
    ];
    if let Some(tls_secret) = &cluster.spec.client_tls_secret_name {
        broker_volumes.push(json!({"name": "client-tls", "secret": {"secretName": tls_secret}}));
        broker_mounts.push(
            json!({"name": "client-tls", "mountPath": "/run/tls/rustqueue", "readOnly": true}),
        );
    }
    let broker_seccomp = match &cluster.spec.broker_seccomp_profile_path {
        Some(path) => json!({"type": "Localhost", "localhostProfile": path}),
        None => json!({"type": "RuntimeDefault"}),
    };
    let mut broker_env = vec![
        json!({"name": "POD_NAME", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}),
        json!({"name": "POD_NAMESPACE", "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}}),
        json!({"name": "RUSTQUEUE_BROADCAST_ADDRESS", "value": format!("$(POD_NAME).{broker_service_name}.$(POD_NAMESPACE).svc")}),
        json!({"name": "RUSTQUEUE_DATA_PATH", "value": "/data"}),
        json!({"name": "RUSTQUEUE_MESSAGE_INDEX_CACHE_BYTES", "value": cluster.spec.message_index_cache_bytes.to_string()}),
    ];
    broker_env.extend(
        broker_overrides
            .into_iter()
            .map(|(name, value)| json!({ "name": name, "value": value })),
    );
    let brokers = typed(json!({
        "apiVersion": "apps/v1", "kind": "StatefulSet",
        "metadata": metadata(&name, "broker"),
        "spec": {
            "serviceName": broker_service_name,
            "replicas": input.replicas,
            "podManagementPolicy": "Parallel",
            "updateStrategy": {"type": "OnDelete"},
            "persistentVolumeClaimRetentionPolicy": {"whenDeleted": "Retain", "whenScaled": "Retain"},
            "selector": {"matchLabels": labels_for(&labels, "broker")},
            "template": {
                "metadata": {
                    "labels": labels_for(&labels, "broker"),
                    "annotations": {"rustqueue.io/revision": revision}
                },
                "spec": {
                    "automountServiceAccountToken": false,
                    "terminationGracePeriodSeconds": 45,
                    "securityContext": hardened_pod_security_context(broker_seccomp, Some(65532)),
                    "nodeSelector": node_selector,
                    "affinity": {
                        "nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {
                            "nodeSelectorTerms": [{"matchExpressions": [
                                {"key": cluster.spec.broker_scheduling.topology_key, "operator": "Exists"},
                                {"key": cluster.spec.broker_scheduling.topology_key, "operator": "NotIn", "values": [""]}
                            ]}]
                        }},
                        "podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{
                            "labelSelector": {"matchLabels": labels_for(&labels, "broker")},
                            "topologyKey": cluster.spec.broker_scheduling.topology_key
                        }]}
                    },
                    "priorityClassName": cluster.spec.broker_scheduling.priority_class_name,
                    "tolerations": tolerations,
                    "containers": [{
                        "name": "broker", "image": input.image,
                        "imagePullPolicy": cluster.spec.image_pull_policy,
                        "command": ["rustqueued"], "args": ["--config", "/etc/rustqueue/rustqueue.toml"],
                        "ports": [
                            {"name": "tcp", "containerPort": 4150},
                            {"name": "http", "containerPort": 4151}
                        ],
                        "env": broker_env,
                        "volumeMounts": broker_mounts,
                        "lifecycle": routing_grace,
                        "securityContext": hardened_container_security_context(),
                        "readinessProbe": http_readiness_probe("http", Some(2)),
                        "livenessProbe": http_liveness_probe("http"),
                        "resources": broker_resources
                    }],
                    "volumes": broker_volumes
                }
            },
            "volumeClaimTemplates": [{
                "metadata": {"name": "data", "labels": labels_for(&labels, "broker")},
                "spec": {
                    "accessModes": ["ReadWriteOnce"], "storageClassName": cluster.spec.storage_class_name,
                    "resources": {"requests": {"storage": input.claim_template_size}}
                }
            }]
        }
    }))?;
    let broker_pdb = typed(json!({
        "apiVersion": "policy/v1", "kind": "PodDisruptionBudget",
        "metadata": metadata(&format!("{name}-brokers"), "broker"),
        "spec": {
            "minAvailable": (input.replicas - 1).max(1),
            "selector": {"matchLabels": labels_for(&labels, "broker")}
        }
    }))?;

    let discovery_mode = if input.advertise_kodo_gateways {
        "kodo"
    } else {
        "direct"
    };
    let mut discovery_pod_labels = labels_for(&labels, "discovery");
    discovery_pod_labels.insert(DISCOVERY_MODE_LABEL.into(), discovery_mode.into());
    let mut discovery_service_selector = labels_for(&labels, "discovery");
    if let Some(kodo) = input.discovery_service_kodo {
        discovery_service_selector.insert(
            DISCOVERY_MODE_LABEL.into(),
            if kodo { "kodo" } else { "direct" }.into(),
        );
    }
    let discovery_service = typed(service_json(
        metadata(&discovery_name, "discovery"),
        discovery_service_selector,
        vec![json!({"name": "http", "port": 4161, "targetPort": "http"})],
    ))?;
    let discovery_settings = &cluster.spec.discovery;
    let mut discovery_env = vec![
        json!({"name": "POD_NAMESPACE", "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}}),
        json!({"name": "RUSTQUEUE_BROKER_SERVICE", "value": broker_service_name}),
        json!({"name": "RUSTQUEUE_DISCOVERY_BROADCAST_ADDRESS", "value": discovery_name}),
        json!({"name": "RUSTQUEUE_DISCOVERY_POLL_INTERVAL_MS", "value": discovery_settings.poll_interval_ms.to_string()}),
        json!({"name": "RUSTQUEUE_DISCOVERY_STALE_AFTER_MS", "value": discovery_settings.stale_after_ms.to_string()}),
        json!({"name": "RUSTQUEUE_ENDPOINT_SLICE_TIMEOUT_MS", "value": discovery_settings.endpoint_slice_timeout_ms.to_string()}),
        json!({"name": "RUSTQUEUE_DISCOVERY_REGISTRY_CONNECT_TIMEOUT_MS", "value": discovery_settings.registry_connect_timeout_ms.to_string()}),
        json!({"name": "RUSTQUEUE_DISCOVERY_REGISTRY_TIMEOUT_MS", "value": discovery_settings.registry_timeout_ms.to_string()}),
        json!({"name": "RUSTQUEUE_DISCOVERY_MAX_PARALLEL_POLLS", "value": discovery_settings.max_parallel_polls.to_string()}),
        json!({"name": "RUSTQUEUE_REGISTRY_TOKEN_FILE", "value": "/run/secrets/rustqueue/registry-token"}),
    ];
    if !cluster.spec.websocket.allowed_origins.is_empty() {
        discovery_env.push(json!({
            "name": "RUSTQUEUE_WEBSOCKET_ALLOWED_ORIGINS",
            "value": cluster.spec.websocket.allowed_origins.join(",")
        }));
    }
    if input.advertise_kodo_gateways {
        discovery_env.extend([
            json!({"name": "RUSTQUEUE_KODO_COMPATIBILITY_ENABLED", "value": "true"}),
            json!({"name": "RUSTQUEUE_KODO_CLEANUP_ENABLED", "value": "false"}),
        ]);
        let address = format!("{kodo_gateway_publish_service_name}.{namespace}.svc");
        discovery_env.push(json!({"name": "RUSTQUEUE_KODO_GATEWAY_ADDRESS", "value": address}));
    }
    let discovery_strategy = json!({
        "type": "RollingUpdate",
        "rollingUpdate": {"maxUnavailable": 0, "maxSurge": "100%"}
    });
    let discovery_min_ready_seconds =
        if cluster.spec.kodo_compatibility.enabled || input.retain_existing_kodo_resources {
            i32::try_from(
                cluster
                    .spec
                    .kodo_compatibility
                    .cutover_grace_seconds
                    .saturating_add(30),
            )
            .context("Kodo cutover grace exceeds the Deployment minReadySeconds range")?
        } else {
            30
        };
    let discovery = typed(json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": metadata(&discovery_name, "discovery"),
        "spec": {
            "replicas": cluster.spec.discovery_replicas.max(2),
            "minReadySeconds": discovery_min_ready_seconds,
            "strategy": discovery_strategy,
            "selector": {"matchLabels": labels_for(&labels, "discovery")},
            "template": {
                "metadata": {
                    "labels": discovery_pod_labels,
                    "annotations": {"rustqueue.io/revision": revision}
                },
                "spec": {
                    "serviceAccountName": service_account_name,
                    "securityContext": hardened_pod_security_context(json!({"type": "RuntimeDefault"}), None),
                    "containers": [{
                        "name": "discovery", "image": input.image,
                        "imagePullPolicy": cluster.spec.image_pull_policy,
                        "command": ["rustqueue-discovery"],
                        "ports": [{"name": "http", "containerPort": 4161}],
                        "env": discovery_env,
                        "volumeMounts": [{"name": "auth", "mountPath": "/run/secrets/rustqueue", "readOnly": true}],
                        "securityContext": hardened_container_security_context(),
                        "readinessProbe": http_readiness_probe("http", None),
                        "livenessProbe": http_liveness_probe("http"),
                        "resources": {"requests": {"cpu": "50m", "memory": "64Mi"}}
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
    let discovery_pdb = typed(json!({
        "apiVersion": "policy/v1", "kind": "PodDisruptionBudget",
        "metadata": metadata(&format!("{discovery_name}-pdb"), "discovery"),
        "spec": {
            "minAvailable": 1,
            "selector": {"matchLabels": labels_for(&labels, "discovery")}
        }
    }))?;

    let proxy_service = typed(service_json(
        metadata(&proxy_name, "proxy"),
        labels_for(&labels, "proxy"),
        vec![
            json!({"name": "tcp", "port": 4150, "targetPort": "tcp"}),
            json!({"name": "http", "port": 4151, "targetPort": "http"}),
        ],
    ))?;
    let proxy = typed(json!({
        "apiVersion": "apps/v1", "kind": "DaemonSet",
        "metadata": metadata(&proxy_name, "proxy"),
        "spec": {
            "selector": {"matchLabels": labels_for(&labels, "proxy")},
            "updateStrategy": {
                "type": "RollingUpdate",
                "rollingUpdate": {"maxUnavailable": 0, "maxSurge": 1}
            },
            "template": {
                "metadata": {"labels": labels_for(&labels, "proxy"), "annotations": {"rustqueue.io/revision": revision}},
                "spec": {
                    "automountServiceAccountToken": false,
                    "nodeSelector": cluster.spec.proxy_node_selector,
                    "terminationGracePeriodSeconds": 45,
                    "securityContext": hardened_pod_security_context(json!({"type": "RuntimeDefault"}), None),
                    "containers": [{
                        "name": "proxy", "image": input.image,
                        "imagePullPolicy": cluster.spec.image_pull_policy,
                        "command": ["rustqueue-proxy"],
                        "lifecycle": routing_grace,
                        "ports": [{"name": "tcp", "containerPort": 4150}, {"name": "http", "containerPort": 4151}],
                        "env": [
                            {"name": "RUSTQUEUE_DISCOVERY_URLS", "value": format!("http://{discovery_name}:4161")},
                            {"name": "RUSTQUEUE_PROXY_MAX_BODY_BYTES", "value": cluster.spec.max_body_bytes().to_string()},
                            {"name": "RUSTQUEUE_PROXY_MAX_MESSAGE_BYTES", "value": cluster.spec.max_message_bytes.to_string()},
                            {"name": "RUSTQUEUE_PROXY_TCP_MAX_CONNECTION_AGE_SECONDS", "value": cluster.spec.proxy_tcp_max_connection_age_seconds.to_string()},
                            {"name": "RUSTQUEUE_PROXY_SHUTDOWN_GRACE_SECONDS", "value": "30"}
                        ],
                        "securityContext": hardened_container_security_context(),
                        "readinessProbe": http_readiness_probe("http", None),
                        "livenessProbe": http_liveness_probe("http"),
                        "resources": {"requests": {"cpu": "50m", "memory": "64Mi"}}
                    }]
                }
            }
        }
    }))?;
    let kodo_resources = (cluster.spec.kodo_compatibility.enabled
        || input.retain_existing_kodo_resources)
        .then(|| {
            kodo::build(kodo::BuildInput {
                cluster,
                replicas: input.kodo_gateway_replicas,
                image: input.image,
                revision: &revision,
                name: &name,
                namespace: &namespace,
                owner: owner.clone(),
                labels: &labels,
                discovery_name: &discovery_name,
                secret_name: input.secret_name,
            })
        })
        .transpose()?;
    let (
        kodo_gateway_service,
        kodo_gateway_headless_service,
        kodo_gateway,
        kodo_gateway_pdb,
        kodo_gateway_network_policy,
    ) = kodo_resources.map_or((None, None, None, None, None), |resources| {
        (
            Some(resources.service),
            Some(resources.headless_service),
            Some(resources.gateway),
            Some(resources.pdb),
            Some(resources.network_policy),
        )
    });
    let broker_ingress = if cluster.spec.network_policy.restrict_ingress {
        let mut peers = internal_control_peers(&name);
        if cluster.spec.kodo_compatibility.enabled {
            peers.push(kodo::allowed_peer(cluster));
        }
        if let Some(peer) = configured_client_peer(&cluster.spec.network_policy) {
            peers.push(peer);
        }
        let mut rules = vec![json!({
            "from": peers,
            "ports": [
                {"protocol": "TCP", "port": 4150},
                {"protocol": "TCP", "port": 4151}
            ]
        })];
        if !cluster
            .spec
            .network_policy
            .metrics_namespace_selector
            .is_empty()
        {
            rules.push(json!({
                "from": [{
                    "namespaceSelector": {
                        "matchLabels": cluster.spec.network_policy.metrics_namespace_selector
                    }
                }],
                "ports": [{"protocol": "TCP", "port": 4151}]
            }));
        }
        rules
    } else if cluster.spec.kodo_compatibility.enabled {
        let mut rules = vec![json!({
            "from": [
                {"podSelector": {"matchLabels": {"app.kubernetes.io/instance": name}}},
                kodo::allowed_peer(cluster)
            ],
            "ports": [{"protocol": "TCP", "port": 4150}]
        })];
        if !cluster
            .spec
            .network_policy
            .metrics_namespace_selector
            .is_empty()
        {
            let mut http_peers = internal_control_peers(&name);
            http_peers.push(kodo::allowed_peer(cluster));
            http_peers.push(json!({
                "namespaceSelector": {
                    "matchLabels": cluster.spec.network_policy.metrics_namespace_selector
                }
            }));
            rules.push(json!({
                "from": http_peers,
                "ports": [{"protocol": "TCP", "port": 4151}]
            }));
        } else {
            rules.push(json!({
                "from": [{"namespaceSelector": {}}],
                "ports": [{"protocol": "TCP", "port": 4151}]
            }));
        }
        rules
    } else {
        vec![json!({
            "from": [{"namespaceSelector": {}}],
            "ports": [
                {"protocol": "TCP", "port": 4150},
                {"protocol": "TCP", "port": 4151}
            ]
        })]
    };
    let broker_network_policy = typed(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
        "metadata": metadata(&format!("{name}-broker-ingress"), "broker"),
        "spec": {
            "podSelector": {"matchLabels": labels_for(&labels, "broker")},
            "policyTypes": ["Ingress"],
            "ingress": broker_ingress
        }
    }))?;
    let runtime_ingress = if cluster.spec.network_policy.restrict_ingress {
        let mut peers = internal_control_peers(&name);
        if cluster.spec.kodo_compatibility.enabled {
            peers.push(kodo::allowed_peer(cluster));
        }
        if let Some(peer) = configured_client_peer(&cluster.spec.network_policy) {
            peers.push(peer);
        }
        let mut rules = vec![json!({"from": peers})];
        if !cluster
            .spec
            .network_policy
            .metrics_namespace_selector
            .is_empty()
        {
            rules.push(json!({
                "from": [{
                    "namespaceSelector": {
                        "matchLabels": cluster.spec.network_policy.metrics_namespace_selector
                    }
                }],
                "ports": [
                    {"protocol": "TCP", "port": 4151},
                    {"protocol": "TCP", "port": 4161}
                ]
            }));
        }
        rules
    } else {
        vec![json!({"from": [{"namespaceSelector": {}}]})]
    };
    let network_policy = typed(json!({
        "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
        "metadata": metadata(&format!("{name}-internal"), "runtime"),
        "spec": {
            "podSelector": {
                "matchLabels": {"app.kubernetes.io/instance": name},
                "matchExpressions": [{
                    "key": "app.kubernetes.io/component",
                    "operator": "NotIn",
                    "values": ["broker", "kodo-gateway"]
                }]
            },
            "policyTypes": ["Ingress"],
            "ingress": runtime_ingress
        }
    }))?;
    Ok(ResourceSet {
        revision,
        retain_existing_kodo_resources: input.retain_existing_kodo_resources,
        config,
        service_account,
        role,
        role_binding,
        broker_service,
        brokers,
        broker_pdb,
        broker_network_policy,
        discovery_service,
        discovery,
        discovery_pdb,
        proxy_service,
        proxy,
        kodo_gateway_service,
        kodo_gateway_headless_service,
        kodo_gateway,
        kodo_gateway_pdb,
        kodo_gateway_network_policy,
        network_policy,
    })
}

fn broker_config(cluster: &RustQueue, secret_name: &str) -> String {
    let kodo = cluster.spec.kodo_compatibility.enabled;
    let large_messages = cluster.spec.max_message_bytes > 64 * 1024 * 1024;
    let max_segment_bytes = if kodo || large_messages {
        256 * 1024 * 1024
    } else {
        100 * 1024 * 1024
    };
    let max_body_bytes = cluster.spec.max_body_bytes();
    let connection_publish_inflight_bytes = if kodo || large_messages {
        160 * 1024 * 1024
    } else {
        80 * 1024 * 1024
    };
    let node_publish_inflight_bytes = if kodo || large_messages {
        1024 * 1024 * 1024
    } else {
        512 * 1024 * 1024
    };
    let publish_token = if kodo {
        "publish_token_file = \"/run/secrets/rustqueue/admin-token\"\n"
    } else {
        ""
    };
    let websocket_origins = cluster
        .spec
        .websocket
        .allowed_origins
        .iter()
        .map(|origin| serde_json::to_string(origin).expect("origin is serializable"))
        .collect::<Vec<_>>()
        .join(", ");
    let websocket = if cluster.spec.websocket.enabled {
        format!(
            "[websocket]\nenabled = true\nmax_connections = {}\nmax_connections_per_topic = {}\nframe_inflight_bytes = {}\nallowed_origins = [{websocket_origins}]\n\n",
            cluster.spec.websocket.max_connections,
            cluster.spec.websocket.max_connections_per_topic,
            cluster.spec.websocket.frame_inflight_bytes,
        )
    } else {
        String::new()
    };
    let auth_http_addresses = if cluster.spec.auth_http_addresses.is_empty() {
        String::new()
    } else {
        let rendered = cluster
            .spec
            .auth_http_addresses
            .iter()
            .map(|address| serde_json::to_string(address).expect("auth address is serializable"))
            .collect::<Vec<_>>()
            .join(", ");
        format!("auth_http_addresses = [{rendered}]\n")
    };
    let dead_letter_suffix = serde_json::to_string(&cluster.spec.dead_letter_suffix)
        .expect("dead_letter_suffix is serializable");
    let mut output = format!(
        "{websocket}[storage]\ndata_path = \"/data\"\nfeature_level = {}\nio_uring_enabled = {}\nmax_segment_bytes = {max_segment_bytes}\nentry_cache_bytes = {}\nscrub_bytes_per_second = {}\nmin_free_bytes = {}\ndisk_high_watermark_percent = {}\ndisk_low_watermark_percent = {}\nprotective_eviction_enabled = {}\ndisk_pressure_grace_seconds = {}\nmaintenance_startup_delay_seconds = {}\n\n[queue]\nbootstrap_retention_seconds = {}\nmax_message_bytes = {}\nmessage_timeout_ms = {}\nmax_delivery_attempts = {}\ndead_letter_suffix = {dead_letter_suffix}\nmax_topics = {}\nmax_publish_workers = {}\npublish_worker_idle_seconds = {}\npublish_ack_mode = \"{}\"\nrelaxed_sync_messages = {}\nrelaxed_sync_bytes = {}\nrelaxed_sync_interval_ms = {}\n\n[limits]\nmax_body_bytes = {max_body_bytes}\nmax_connections = {}\nnode_publish_inflight_bytes = {node_publish_inflight_bytes}\nconnection_publish_inflight_bytes = {connection_publish_inflight_bytes}\nnode_delivery_inflight_bytes = {}\nnode_delivery_inflight_messages = {}\nconnection_delivery_inflight_bytes = {}\ndisconnect_on_retriable_publish_error = false\n\n[metrics]\ndetailed_queue_metrics = {}\nmax_detailed_series = {}\n\n[security]\n{auth_http_addresses}admin_token_file = \"/run/secrets/rustqueue/admin-token\"\n{publish_token}registry_token_file = \"/run/secrets/rustqueue/registry-token\"\nconsole_token_file = \"/run/secrets/rustqueue/console-token\"\nconsole_management_enabled = {}\nkodo_cleanup_enabled = false\n# secret: {secret_name}\n",
        cluster.spec.storage_feature_level,
        cluster.spec.io_uring_enabled,
        cluster.spec.entry_cache_bytes,
        cluster.spec.scrub_bytes_per_second,
        cluster.spec.min_free_bytes,
        cluster.spec.disk_high_watermark_percent,
        cluster.spec.disk_low_watermark_percent,
        cluster.spec.protective_eviction_enabled,
        cluster.spec.disk_pressure_grace_seconds,
        cluster.spec.maintenance_startup_delay_seconds,
        cluster.spec.bootstrap_retention_seconds,
        cluster.spec.max_message_bytes,
        cluster.spec.message_timeout_ms,
        cluster.spec.max_delivery_attempts,
        cluster.spec.max_topics,
        cluster.spec.max_publish_workers,
        cluster.spec.publish_worker_idle_seconds,
        cluster.spec.publish_ack_mode,
        cluster.spec.relaxed_sync_messages,
        cluster.spec.relaxed_sync_bytes,
        cluster.spec.relaxed_sync_interval_ms,
        cluster.spec.max_connections,
        cluster.spec.node_delivery_inflight_bytes,
        cluster.spec.node_delivery_inflight_messages,
        cluster.spec.connection_delivery_inflight_bytes,
        cluster.spec.detailed_queue_metrics,
        cluster.spec.max_detailed_metric_series,
        cluster.spec.console_management_enabled,
    );
    if cluster.spec.client_tls_secret_name.is_some() {
        let client_ca = if cluster.spec.client_tls.require_client_certificate {
            "client_ca_file = \"/run/tls/rustqueue/ca.crt\"\n"
        } else {
            ""
        };
        output.push_str(&format!(
            "\n[security.tls]\ncertificate_file = \"/run/tls/rustqueue/tls.crt\"\nprivate_key_file = \"/run/tls/rustqueue/tls.key\"\n{client_ca}require_client_certificate = {}\nrequired = {}\n",
            cluster.spec.client_tls.require_client_certificate,
            cluster.spec.client_tls.required,
        ));
    }
    output
}

pub(crate) fn internal_control_peers(instance_name: &str) -> Vec<Value> {
    vec![
        json!({"podSelector": {"matchLabels": {"app.kubernetes.io/instance": instance_name}}}),
        json!({"podSelector": {"matchLabels": {
            "app.kubernetes.io/name": "rustqueue",
            "app.kubernetes.io/component": "operator"
        }}}),
    ]
}

fn configured_client_peer(policy: &crate::crd::NetworkPolicySpec) -> Option<Value> {
    if policy.allowed_pod_selector.is_empty() && policy.allowed_namespace_selector.is_empty() {
        return None;
    }
    let mut peer = serde_json::Map::new();
    if !policy.allowed_pod_selector.is_empty() {
        peer.insert(
            "podSelector".into(),
            json!({"matchLabels": policy.allowed_pod_selector}),
        );
    }
    if !policy.allowed_namespace_selector.is_empty() {
        peer.insert(
            "namespaceSelector".into(),
            json!({"matchLabels": policy.allowed_namespace_selector}),
        );
    }
    Some(Value::Object(peer))
}

fn hardened_pod_security_context(seccomp: Value, fs_group: Option<u32>) -> Value {
    let mut ctx = json!({
        "runAsNonRoot": true, "runAsUser": 65532, "runAsGroup": 65532,
        "seccompProfile": seccomp,
    });
    if let Some(group) = fs_group {
        ctx["fsGroup"] = json!(group);
        ctx["fsGroupChangePolicy"] = json!("OnRootMismatch");
    }
    ctx
}

fn hardened_container_security_context() -> Value {
    json!({
        "allowPrivilegeEscalation": false,
        "readOnlyRootFilesystem": true,
        "capabilities": {"drop": ["ALL"]}
    })
}

fn http_readiness_probe(port: &str, failure_threshold: Option<u32>) -> Value {
    let mut probe = json!({"httpGet": {"path": "/v1/health", "port": port}, "periodSeconds": 2});
    if let Some(threshold) = failure_threshold {
        probe["failureThreshold"] = json!(threshold);
    }
    probe
}

fn http_liveness_probe(port: &str) -> Value {
    json!({"httpGet": {"path": "/ping", "port": port}, "periodSeconds": 10, "failureThreshold": 3})
}

fn base_labels(name: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("app.kubernetes.io/name".into(), "rustqueue".into()),
        ("app.kubernetes.io/instance".into(), name.into()),
        ("app.kubernetes.io/managed-by".into(), MANAGER.into()),
    ])
}

fn labels_for(base: &BTreeMap<String, String>, component: &str) -> BTreeMap<String, String> {
    let mut labels = base.clone();
    labels.insert("app.kubernetes.io/component".into(), component.into());
    labels
}

fn pod_node_selector(selector: &str) -> anyhow::Result<BTreeMap<String, String>> {
    let Some((key, value)) = selector.split_once('=') else {
        bail!("eligibleNodeSelector must be one key=value selector");
    };
    if key.trim().is_empty() || value.trim().is_empty() || key.contains(',') || value.contains(',')
    {
        bail!("eligibleNodeSelector must be one key=value selector");
    }
    Ok(BTreeMap::from([(key.trim().into(), value.trim().into())]))
}

fn service_json(metadata: Value, selector: BTreeMap<String, String>, ports: Vec<Value>) -> Value {
    json!({"apiVersion": "v1", "kind": "Service", "metadata": metadata, "spec": {"selector": selector, "ports": ports}})
}

fn typed<T: DeserializeOwned>(value: Value) -> anyhow::Result<T> {
    serde_json::from_value(value).context("build Kubernetes resource")
}

fn workload_resources(resources: &crate::crd::WorkloadResources) -> Value {
    let mut limits = serde_json::Map::new();
    if let Some(cpu) = &resources.cpu_limit {
        limits.insert("cpu".into(), json!(cpu));
    }
    if let Some(memory) = &resources.memory_limit {
        limits.insert("memory".into(), json!(memory));
    }
    let mut value = json!({
        "requests": {
            "cpu": resources.cpu_request,
            "memory": resources.memory_request,
        }
    });
    if !limits.is_empty() {
        value["limits"] = Value::Object(limits);
    }
    value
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
                uid: Some("uid".into()),
                ..Default::default()
            },
            spec: serde_json::from_value(json!({
                "image": "rustqueue:test",
                "imagePullPolicy": "Never",
                "storageClassName": "ssd",
                "minFreeBytes": 1024,
            }))
            .unwrap(),
            status: None,
        }
    }

    fn pod_env(pod: &k8s_openapi::api::core::v1::PodSpec) -> BTreeMap<&str, &str> {
        pod.containers[0]
            .env
            .as_ref()
            .unwrap()
            .iter()
            .filter_map(|variable| Some((variable.name.as_str(), variable.value.as_deref()?)))
            .collect()
    }

    fn enable_kodo(cluster: &mut RustQueue, cleanup_enabled: bool) {
        cluster.spec.min_brokers = 3;
        cluster.spec.max_brokers = 3;
        cluster.spec.storage_feature_level = 2;
        cluster.spec.bootstrap_retention_seconds = 180;
        cluster.spec.max_message_bytes = 100 * 1024 * 1024;
        cluster.spec.connection_delivery_inflight_bytes = 128 * 1024 * 1024;
        cluster.spec.node_delivery_inflight_bytes = 512 * 1024 * 1024;
        cluster.spec.kodo_compatibility.enabled = true;
        cluster.spec.kodo_compatibility.cleanup_enabled = cleanup_enabled;
        cluster
            .spec
            .kodo_compatibility
            .allowed_pod_selector
            .insert("app.kubernetes.io/name".into(), "kodo".into());
    }

    #[test]
    fn renders_one_share_nothing_statefulset_and_retained_pvcs() {
        let mut cluster = cluster();
        cluster.spec.io_uring_enabled = true;
        cluster.spec.broker_seccomp_profile_path = Some("rustqueue/io-uring.json".into());
        let resources = build(BuildInput {
            cluster: &cluster,
            replicas: 3,
            kodo_gateway_replicas: 0,
            advertise_kodo_gateways: false,
            discovery_service_kodo: Some(false),
            activate_kodo_cleanup: false,
            retain_existing_kodo_resources: false,
            image: "rustqueue:test",
            claim_template_size: "100Gi",
            secret_name: "queue-auth",
            mounted_secret_revision: "1",
        })
        .unwrap();
        assert!(resources
            .config
            .data
            .as_ref()
            .and_then(|data| data.get("rustqueue.toml"))
            .is_some_and(|config| {
                config.contains("console_token_file")
                    && config.contains("\nio_uring_enabled = true\n")
                    && config.contains("detailed_queue_metrics = false")
                    && config.contains("max_detailed_series = 1000")
                    && config.contains("publish_ack_mode = \"durable\"")
                    && config.contains("relaxed_sync_messages = 2500")
                    && config.contains("relaxed_sync_bytes = 8388608")
                    && config.contains("relaxed_sync_interval_ms = 10")
                    && config.contains("maintenance_startup_delay_seconds = 30")
                    && config.contains("node_delivery_inflight_bytes = 536870912")
                    && config.contains("connection_delivery_inflight_bytes = 33554432")
                    && !config.contains("message_index_cache_bytes")
            }));
        assert!(resources.kodo_gateway.is_none());
        assert!(resources.kodo_gateway_service.is_none());
        assert!(resources.kodo_gateway_headless_service.is_none());
        assert!(resources.kodo_gateway_network_policy.is_none());
        let policy = serde_json::to_value(&resources.network_policy).unwrap();
        assert_eq!(
            policy["spec"]["podSelector"]["matchExpressions"][0]["values"],
            json!(["broker", "kodo-gateway"])
        );
        let broker_policy = serde_json::to_value(&resources.broker_network_policy).unwrap();
        assert_eq!(
            broker_policy["spec"]["ingress"].as_array().unwrap().len(),
            1
        );
        assert_eq!(
            broker_policy["spec"]["ingress"][0]["from"],
            json!([{"namespaceSelector": {}}])
        );
        let spec = resources.brokers.spec.unwrap();
        let broker_pod = spec.template.spec.as_ref().unwrap();
        let seccomp = broker_pod
            .security_context
            .as_ref()
            .unwrap()
            .seccomp_profile
            .as_ref()
            .unwrap();
        assert_eq!(seccomp.type_, "Localhost");
        assert_eq!(
            seccomp.localhost_profile.as_deref(),
            Some("rustqueue/io-uring.json")
        );
        assert_eq!(spec.replicas, Some(3));
        assert_eq!(spec.service_name.as_deref(), Some("queue-brokers"));
        assert_eq!(spec.update_strategy.unwrap().type_, Some("OnDelete".into()));
        assert_eq!(spec.volume_claim_templates.unwrap().len(), 1);
        assert_eq!(
            resources.broker_pdb.spec.unwrap().min_available,
            Some(k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::Int(2))
        );
        assert_eq!(
            resources
                .discovery
                .spec
                .as_ref()
                .unwrap()
                .strategy
                .as_ref()
                .unwrap()
                .type_
                .as_deref(),
            Some("RollingUpdate")
        );
        let discovery_value = serde_json::to_value(&resources.discovery).unwrap();
        assert_eq!(discovery_value["spec"]["minReadySeconds"], 30);
        assert_eq!(
            discovery_value["spec"]["template"]["spec"]["containers"][0]["livenessProbe"]
                ["httpGet"]["path"],
            "/ping"
        );
        assert_eq!(
            discovery_value["spec"]["strategy"]["rollingUpdate"]["maxSurge"],
            "100%"
        );
        assert_eq!(
            discovery_value["spec"]["template"]["metadata"]["labels"][DISCOVERY_MODE_LABEL],
            "direct"
        );
        let discovery_service = serde_json::to_value(&resources.discovery_service).unwrap();
        assert_eq!(
            discovery_service["spec"]["selector"][DISCOVERY_MODE_LABEL],
            "direct"
        );
        assert_eq!(
            broker_pod.security_context.as_ref().unwrap().fs_group,
            Some(65532)
        );
        assert!(broker_pod
            .containers
            .first()
            .and_then(|container| container.env.as_ref())
            .is_some_and(|env| env.iter().any(|variable| {
                variable.name == "RUSTQUEUE_MESSAGE_INDEX_CACHE_BYTES"
                    && variable.value.as_deref() == Some("67108864")
            })));
        assert_eq!(resources.discovery.spec.unwrap().replicas, Some(2));
        let proxy = resources.proxy.spec.as_ref().unwrap();
        let proxy_pod = proxy.template.spec.as_ref().unwrap();
        assert!(proxy_pod
            .containers
            .first()
            .and_then(|container| container.env.as_ref())
            .is_some_and(|env| env.iter().any(|variable| {
                variable.name == "RUSTQUEUE_PROXY_TCP_MAX_CONNECTION_AGE_SECONDS"
                    && variable.value.as_deref() == Some("300")
            })));
        let proxy_value = serde_json::to_value(&resources.proxy).unwrap();
        assert_eq!(
            proxy_value["spec"]["updateStrategy"],
            json!({
                "type": "RollingUpdate",
                "rollingUpdate": {"maxUnavailable": 0, "maxSurge": 1}
            })
        );
        assert_eq!(
            proxy_value["spec"]["template"]["spec"]["containers"][0]["livenessProbe"]["httpGet"]
                ["path"],
            "/ping"
        );
        for pod in [broker_pod, proxy_pod] {
            let container = serde_json::to_value(&pod.containers[0]).unwrap();
            assert_eq!(
                container["lifecycle"]["preStop"]["exec"]["command"],
                json!(["/bin/sleep", "5"])
            );
            // The hook must leave time for the 30-second application drain.
            assert_eq!(pod.termination_grace_period_seconds, Some(45));
        }
    }

    #[test]
    fn websocket_broker_config_is_opt_in_and_renders_limits_and_origins() {
        let default_config = broker_config(&cluster(), "queue-auth");
        assert!(!default_config.contains("[websocket]"));

        let mut websocket_cluster = cluster();
        websocket_cluster.spec.websocket.enabled = true;
        websocket_cluster.spec.websocket.allowed_origins = vec![
            "https://console.example.test".into(),
            "http://127.0.0.1:14151".into(),
        ];
        let websocket_config = broker_config(&websocket_cluster, "queue-auth");

        assert!(websocket_config.contains("[websocket]\nenabled = true"));
        assert!(websocket_config.contains("max_connections = 1024"));
        assert!(websocket_config.contains("max_connections_per_topic = 256"));
        assert!(websocket_config.contains("frame_inflight_bytes = 134217728"));
        assert!(websocket_config.contains(
            "allowed_origins = [\"https://console.example.test\", \"http://127.0.0.1:14151\"]"
        ));
    }

    #[test]
    fn kodo_profile_renders_three_stable_gateways_and_large_message_limits() {
        let mut cluster = cluster();
        enable_kodo(&mut cluster, false);
        let mut resources = build(BuildInput {
            cluster: &cluster,
            replicas: 3,
            kodo_gateway_replicas: 3,
            advertise_kodo_gateways: true,
            discovery_service_kodo: Some(true),
            activate_kodo_cleanup: false,
            retain_existing_kodo_resources: false,
            image: "rustqueue:test",
            claim_template_size: "100Gi",
            secret_name: "queue-auth",
            mounted_secret_revision: "1",
        })
        .unwrap();
        let config = resources
            .config
            .data
            .as_ref()
            .unwrap()
            .get("rustqueue.toml")
            .unwrap();
        assert!(config.contains("feature_level = 2"));
        assert!(config.contains("bootstrap_retention_seconds = 180"));
        assert!(config.contains("max_message_bytes = 104857600"));
        assert!(config.contains("max_segment_bytes = 268435456"));
        assert!(config.contains("connection_publish_inflight_bytes = 167772160"));
        assert!(config.contains("node_publish_inflight_bytes = 1073741824"));
        assert!(config.contains("disconnect_on_retriable_publish_error = false"));
        assert!(config.contains("publish_token_file = \"/run/secrets/rustqueue/admin-token\""));
        assert!(config.contains("kodo_cleanup_enabled = false"));
        assert!(!config.contains("kodo_cleanup_token_file"));
        assert!(!config.contains("kodo_http_address"));
        assert_eq!(
            resources
                .discovery
                .spec
                .as_ref()
                .unwrap()
                .strategy
                .as_ref()
                .unwrap()
                .type_
                .as_deref(),
            Some("RollingUpdate")
        );
        assert_eq!(
            resources.discovery.spec.as_ref().unwrap().min_ready_seconds,
            Some(660)
        );
        assert_eq!(
            resources
                .discovery
                .spec
                .as_ref()
                .unwrap()
                .template
                .metadata
                .as_ref()
                .unwrap()
                .labels
                .as_ref()
                .unwrap()
                .get(DISCOVERY_MODE_LABEL)
                .map(String::as_str),
            Some("kodo")
        );
        assert_eq!(
            resources
                .discovery_service
                .spec
                .as_ref()
                .unwrap()
                .selector
                .as_ref()
                .unwrap()
                .get(DISCOVERY_MODE_LABEL)
                .map(String::as_str),
            Some("kodo")
        );

        let gateway = resources.kodo_gateway.take().unwrap();
        let gateway_policy = resources.kodo_gateway_network_policy.take().unwrap();
        let gateway_policy = serde_json::to_value(gateway_policy).unwrap();
        assert_eq!(
            gateway_policy["spec"]["ingress"][0]["from"][0],
            json!({"podSelector": {
                "matchLabels": {"app.kubernetes.io/name": "kodo"}
            }})
        );
        assert_eq!(
            gateway_policy["spec"]["ingress"][0]["ports"]
                .as_array()
                .unwrap()
                .iter()
                .map(|port| port["port"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            vec![4150, 4152, 4153, 4151, 4154, 4155]
        );
        assert_eq!(
            gateway_policy["spec"]["ingress"][1],
            json!({
                "from": [{"namespaceSelector": {}}],
                "ports": [{"protocol": "TCP", "port": 4160}]
            })
        );
        let broker_policy = serde_json::to_value(&resources.broker_network_policy).unwrap();
        assert_eq!(
            broker_policy["spec"]["ingress"].as_array().unwrap().len(),
            2
        );
        assert_eq!(
            broker_policy["spec"]["ingress"][0]["from"],
            json!([
                {"podSelector": {
                    "matchLabels": {"app.kubernetes.io/instance": "queue"}
                }},
                {"podSelector": {
                    "matchLabels": {"app.kubernetes.io/name": "kodo"}
                }}
            ])
        );
        assert_eq!(
            broker_policy["spec"]["ingress"][0]["ports"],
            json!([{"protocol": "TCP", "port": 4150}])
        );
        assert_eq!(
            broker_policy["spec"]["ingress"][1],
            json!({
                "from": [{"namespaceSelector": {}}],
                "ports": [{"protocol": "TCP", "port": 4151}]
            })
        );
        assert_eq!(gateway.spec.as_ref().unwrap().replicas, Some(3));
        assert_eq!(
            gateway.spec.as_ref().unwrap().service_name.as_deref(),
            Some("queue-kodo-gateways")
        );
        let gateway_service = resources.kodo_gateway_service.take().unwrap();
        assert_eq!(
            gateway_service.metadata.name.as_deref(),
            Some("queue-kodo-publish")
        );
        assert_eq!(
            gateway_service
                .metadata
                .labels
                .as_ref()
                .and_then(|labels| labels.get("rustqueue.io/metrics"))
                .map(String::as_str),
            Some("true")
        );
        let gateway_service = gateway_service.spec.unwrap();
        assert_ne!(gateway_service.cluster_ip.as_deref(), Some("None"));
        assert_eq!(
            gateway_service
                .ports
                .unwrap()
                .into_iter()
                .map(|port| (port.name.unwrap(), port.port, port.target_port.unwrap()))
                .collect::<Vec<_>>(),
            vec![
                (
                    "tcp-0".into(),
                    4150,
                    k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::String("tcp".into())
                ),
                (
                    "tcp-1".into(),
                    4152,
                    k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::String("tcp".into())
                ),
                (
                    "tcp-2".into(),
                    4153,
                    k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::String("tcp".into())
                ),
                (
                    "http-0".into(),
                    4151,
                    k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::String(
                        "http-0".into()
                    )
                ),
                (
                    "http-1".into(),
                    4154,
                    k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::String(
                        "http-1".into()
                    )
                ),
                (
                    "http-2".into(),
                    4155,
                    k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::String(
                        "http-2".into()
                    )
                ),
                (
                    "metrics".into(),
                    4160,
                    k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::String(
                        "metrics".into()
                    )
                ),
            ]
        );
        let headless_service = resources.kodo_gateway_headless_service.take().unwrap();
        assert_eq!(
            headless_service.metadata.name.as_deref(),
            Some("queue-kodo-gateways")
        );
        let headless_service = headless_service.spec.unwrap();
        assert_eq!(headless_service.cluster_ip.as_deref(), Some("None"));
        assert_eq!(headless_service.publish_not_ready_addresses, Some(true));
        let gateway_value = serde_json::to_value(&gateway).unwrap();
        assert_eq!(
            gateway_value["spec"]["template"]["spec"]["terminationGracePeriodSeconds"],
            75
        );
        assert_eq!(
            gateway_value["spec"]["template"]["spec"]["containers"][0]["livenessProbe"]["httpGet"]
                ["path"],
            "/ping"
        );
        assert_eq!(
            gateway_value["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]
                ["memory"],
            "1Gi"
        );
        assert_eq!(
            gateway_value["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"]
                ["memory"],
            "768Mi"
        );
        assert_eq!(
            gateway_value["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"]
                ["cpu"],
            "1"
        );
        assert_eq!(
            gateway_value["spec"]["template"]["spec"]["affinity"]["podAntiAffinity"]
                ["requiredDuringSchedulingIgnoredDuringExecution"][0]["topologyKey"],
            "kubernetes.io/hostname"
        );
        assert!(
            gateway_value["spec"]["template"]["spec"]["containers"][0]["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|variable| {
                    variable["name"] == "RUSTQUEUE_PROXY_MAX_MESSAGE_BYTES"
                        && variable["value"] == "104857600"
                })
        );
        assert!(
            gateway_value["spec"]["template"]["spec"]["containers"][0]["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|variable| {
                    variable["name"] == "RUSTQUEUE_PROXY_SHUTDOWN_GRACE_SECONDS"
                        && variable["value"] == "60"
                })
        );
        assert!(
            gateway_value["spec"]["template"]["spec"]["containers"][0]["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|variable| {
                    variable["name"] == "RUSTQUEUE_PROXY_MAX_INFLIGHT_BYTES"
                        && variable["value"] == "536870912"
                })
        );
        assert!(
            gateway_value["spec"]["template"]["spec"]["containers"][0]["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|variable| {
                    variable["name"] == "RUSTQUEUE_PROXY_TCP_COMMAND_TIMEOUT_MS"
                        && variable["value"] == "120000"
                })
        );
        assert!(
            gateway_value["spec"]["template"]["spec"]["containers"][0]["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|variable| {
                    variable["name"] == "RUSTQUEUE_PROXY_TCP_MAX_CONNECTION_AGE_SECONDS"
                        && variable["value"] == "0"
                })
        );
        assert!(
            gateway_value["spec"]["template"]["spec"]["containers"][0]["env"]
                .as_array()
                .unwrap()
                .iter()
                .all(|variable| variable["name"] != "RUSTQUEUE_KODO_CLEANUP_TOKEN_FILE")
        );
        assert!(
            gateway_value["spec"]["template"]["spec"]["containers"][0]["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|variable| {
                    variable["name"] == "RUSTQUEUE_REGISTRY_TOKEN_FILE"
                        && variable["value"] == "/run/secrets/rustqueue/registry-token"
                })
        );
        assert_eq!(
            gateway_value["spec"]["template"]["spec"]["containers"][0]["volumeMounts"],
            json!([{"name": "auth", "mountPath": "/run/secrets/rustqueue", "readOnly": true}])
        );
        assert_eq!(
            gateway_value["spec"]["template"]["spec"]["volumes"],
            json!([{
                "name": "auth",
                "secret": {
                    "secretName": "queue-auth",
                    "items": [{"key": "registry-token", "path": "registry-token"}]
                }
            }])
        );
        assert_eq!(
            resources
                .kodo_gateway_pdb
                .take()
                .unwrap()
                .spec
                .unwrap()
                .min_available,
            Some(k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::Int(2))
        );
        let discovery_env = resources
            .discovery
            .spec
            .take()
            .unwrap()
            .template
            .spec
            .unwrap()
            .containers
            .remove(0)
            .env
            .unwrap();
        assert!(discovery_env.iter().any(|item| {
            item.name == "RUSTQUEUE_KODO_GATEWAY_ADDRESS"
                && item.value.as_deref() == Some("queue-kodo-publish.test.svc")
        }));
        assert!(discovery_env.iter().any(|item| {
            item.name == "RUSTQUEUE_KODO_CLEANUP_ENABLED" && item.value.as_deref() == Some("false")
        }));
    }

    #[test]
    fn staged_kodo_gateways_fail_closed_without_mounting_cleanup_credentials() {
        let mut cluster = cluster();
        enable_kodo(&mut cluster, false);
        let mut resources = build(BuildInput {
            cluster: &cluster,
            replicas: 3,
            kodo_gateway_replicas: 0,
            advertise_kodo_gateways: false,
            discovery_service_kodo: Some(false),
            activate_kodo_cleanup: false,
            retain_existing_kodo_resources: false,
            image: "rustqueue:test",
            claim_template_size: "100Gi",
            secret_name: "queue-auth",
            mounted_secret_revision: "1",
        })
        .unwrap();
        let discovery = resources.discovery.spec.as_ref().unwrap();
        assert_eq!(
            discovery
                .template
                .metadata
                .as_ref()
                .unwrap()
                .labels
                .as_ref()
                .unwrap()
                .get(DISCOVERY_MODE_LABEL)
                .map(String::as_str),
            Some("direct")
        );
        assert_eq!(
            resources
                .discovery_service
                .spec
                .as_ref()
                .unwrap()
                .selector
                .as_ref()
                .unwrap()
                .get(DISCOVERY_MODE_LABEL)
                .map(String::as_str),
            Some("direct")
        );
        let discovery_env = discovery
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers
            .first()
            .unwrap()
            .env
            .as_ref()
            .unwrap();
        assert!(discovery_env
            .iter()
            .all(|variable| variable.name != "RUSTQUEUE_KODO_COMPATIBILITY_ENABLED"));
        assert!(discovery_env
            .iter()
            .all(|variable| variable.name != "RUSTQUEUE_KODO_GATEWAY_ADDRESS"));
        let gateway = resources.kodo_gateway.take().unwrap();
        assert_eq!(gateway.spec.as_ref().unwrap().replicas, Some(0));
        let pod = gateway.spec.unwrap().template.spec.unwrap();
        let volumes = pod.volumes.unwrap();
        assert_eq!(volumes.len(), 1);
        assert_eq!(volumes[0].name, "auth");
        let secret_volume = volumes[0].secret.as_ref().unwrap();
        assert_eq!(secret_volume.secret_name.as_deref(), Some("queue-auth"));
        let items = secret_volume.items.as_ref().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].key, "registry-token");
        assert_eq!(items[0].path, "registry-token");
        let container = pod.containers.first().unwrap();
        let mounts = container.volume_mounts.as_ref().unwrap();
        assert_eq!(mounts.len(), 1);
        assert_eq!(mounts[0].name, "auth");
        assert_eq!(mounts[0].mount_path, "/run/secrets/rustqueue");
        assert_eq!(mounts[0].read_only, Some(true));
        let env = container.env.as_ref().unwrap();
        assert!(env
            .iter()
            .all(|variable| variable.name != "RUSTQUEUE_KODO_CLEANUP_TOKEN_FILE"));
        assert!(env.iter().any(|variable| {
            variable.name == "RUSTQUEUE_REGISTRY_TOKEN_FILE"
                && variable.value.as_deref() == Some("/run/secrets/rustqueue/registry-token")
        }));
        assert_eq!(
            resources
                .kodo_gateway_pdb
                .take()
                .unwrap()
                .spec
                .unwrap()
                .min_available,
            Some(k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::Int(0))
        );
    }

    #[test]
    fn requested_kodo_cleanup_remains_disabled_in_rendered_resources() {
        let mut cluster = cluster();
        enable_kodo(&mut cluster, true);
        let resources = build(BuildInput {
            cluster: &cluster,
            replicas: 3,
            kodo_gateway_replicas: 3,
            advertise_kodo_gateways: true,
            discovery_service_kodo: Some(true),
            activate_kodo_cleanup: false,
            retain_existing_kodo_resources: false,
            image: "rustqueue:test",
            claim_template_size: "100Gi",
            secret_name: "queue-auth",
            mounted_secret_revision: "1",
        })
        .unwrap();
        let config = resources
            .config
            .data
            .as_ref()
            .unwrap()
            .get("rustqueue.toml")
            .unwrap();
        assert!(config.contains("kodo_cleanup_enabled = false"));
        assert!(!config.contains("kodo_http_address"));
        let discovery_env = resources
            .discovery
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0]
            .env
            .as_ref()
            .unwrap();
        assert!(discovery_env.iter().any(|variable| {
            variable.name == "RUSTQUEUE_KODO_CLEANUP_ENABLED"
                && variable.value.as_deref() == Some("false")
        }));
    }

    #[test]
    fn disabling_kodo_keeps_the_gateway_recoverable_without_cleanup() {
        let mut cluster = cluster();
        cluster.spec.kodo_compatibility.cleanup_enabled = true;
        let resources = build(BuildInput {
            cluster: &cluster,
            replicas: 3,
            kodo_gateway_replicas: 3,
            advertise_kodo_gateways: false,
            discovery_service_kodo: Some(false),
            activate_kodo_cleanup: false,
            retain_existing_kodo_resources: true,
            image: "rustqueue:test",
            claim_template_size: "100Gi",
            secret_name: "queue-auth",
            mounted_secret_revision: "1",
        })
        .unwrap();
        let config = resources
            .config
            .data
            .as_ref()
            .unwrap()
            .get("rustqueue.toml")
            .unwrap();
        assert!(config.contains("kodo_cleanup_enabled = false"));
        assert!(!config.contains("kodo_cleanup_token_file"));
        assert!(!config.contains("kodo_http_address"));
        assert_eq!(
            resources
                .kodo_gateway
                .as_ref()
                .and_then(|gateway| gateway.spec.as_ref())
                .and_then(|spec| spec.replicas),
            Some(3)
        );
        let gateway_pod = resources
            .kodo_gateway
            .as_ref()
            .unwrap()
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap();
        let gateway_env = gateway_pod.containers[0].env.as_ref().unwrap();
        assert!(gateway_env
            .iter()
            .all(|variable| variable.name != "RUSTQUEUE_KODO_CLEANUP_TOKEN_FILE"));
        assert!(gateway_env.iter().any(|variable| {
            variable.name == "RUSTQUEUE_REGISTRY_TOKEN_FILE"
                && variable.value.as_deref() == Some("/run/secrets/rustqueue/registry-token")
        }));
        let gateway_volumes = gateway_pod.volumes.as_ref().unwrap();
        assert_eq!(gateway_volumes.len(), 1);
        let gateway_items = gateway_volumes[0]
            .secret
            .as_ref()
            .unwrap()
            .items
            .as_ref()
            .unwrap();
        assert_eq!(gateway_items.len(), 1);
        assert_eq!(gateway_items[0].key, "registry-token");
        assert!(resources.retain_existing_kodo_resources);
        assert_eq!(
            resources.discovery.spec.as_ref().unwrap().min_ready_seconds,
            Some(660)
        );
    }

    #[test]
    fn standalone_large_message_profile_has_matching_publish_limits() {
        let mut cluster = cluster();
        cluster.spec.storage_feature_level = 2;
        cluster.spec.max_message_bytes = 100 * 1024 * 1024;
        cluster.spec.connection_delivery_inflight_bytes = 100 * 1024 * 1024;
        cluster.spec.node_delivery_inflight_bytes = 200 * 1024 * 1024;
        let resources = build(BuildInput {
            cluster: &cluster,
            replicas: 3,
            kodo_gateway_replicas: 0,
            advertise_kodo_gateways: false,
            discovery_service_kodo: Some(false),
            activate_kodo_cleanup: false,
            retain_existing_kodo_resources: false,
            image: "rustqueue:test",
            claim_template_size: "100Gi",
            secret_name: "queue-auth",
            mounted_secret_revision: "1",
        })
        .unwrap();
        let mut data = resources.config.data.unwrap();
        let config = data.remove("rustqueue.toml").unwrap();
        let parsed: toml::Value = toml::from_str(&config).unwrap();
        let proxy = resources
            .proxy
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap();
        let env = pod_env(proxy);
        let body_limit = parsed["limits"]["max_body_bytes"].as_integer().unwrap();
        assert_eq!(body_limit, 100 * 1024 * 1024);
        assert_eq!(
            env["RUSTQUEUE_PROXY_MAX_BODY_BYTES"],
            body_limit.to_string()
        );
        assert_eq!(
            env["RUSTQUEUE_PROXY_MAX_MESSAGE_BYTES"],
            cluster.spec.max_message_bytes.to_string()
        );
        assert!(config.contains("connection_publish_inflight_bytes = 167772160"));
        assert!(config.contains("max_segment_bytes = 268435456"));
        assert!(resources.kodo_gateway.is_none());
        assert!(resources.kodo_gateway_service.is_none());
        assert!(resources.kodo_gateway_headless_service.is_none());
    }

    #[test]
    fn broker_pod_template_changes_advance_the_rollout_revision() {
        let build_resources = |cluster: &RustQueue, secret_name: &str| {
            build(BuildInput {
                cluster,
                replicas: 3,
                kodo_gateway_replicas: 0,
                advertise_kodo_gateways: false,
                discovery_service_kodo: Some(false),
                activate_kodo_cleanup: false,
                retain_existing_kodo_resources: false,
                image: "rustqueue:test",
                claim_template_size: "100Gi",
                secret_name,
                mounted_secret_revision: "same-resource-version",
            })
            .unwrap()
        };
        let render =
            |cluster: &RustQueue, secret_name: &str| build_resources(cluster, secret_name).revision;
        let mut cluster = cluster();
        let original = render(&cluster, "queue-auth");
        cluster.spec.discovery = serde_json::from_value(json!({
            "pollIntervalMs": 1250,
            "maxParallelPolls": 17,
        }))
        .unwrap();
        let changed = build_resources(&cluster, "queue-auth");
        assert_eq!(changed.revision, original);
        let discovery = pod_env(
            changed
                .discovery
                .spec
                .as_ref()
                .unwrap()
                .template
                .spec
                .as_ref()
                .unwrap(),
        );
        assert_eq!(
            discovery["RUSTQUEUE_DISCOVERY_BROADCAST_ADDRESS"],
            "queue-discovery"
        );
        assert_eq!(discovery["RUSTQUEUE_DISCOVERY_POLL_INTERVAL_MS"], "1250");
        assert_eq!(discovery["RUSTQUEUE_DISCOVERY_MAX_PARALLEL_POLLS"], "17");
        assert_eq!(discovery["RUSTQUEUE_DISCOVERY_STALE_AFTER_MS"], "5000");
        let defaults = pod_env(
            changed
                .brokers
                .spec
                .as_ref()
                .unwrap()
                .template
                .spec
                .as_ref()
                .unwrap(),
        );
        assert!(!defaults.contains_key("RUSTQUEUE_DEAD_LETTER_NAMING"));
        assert!(!defaults.contains_key("RUSTQUEUE_MESSAGE_RETENTION_SECONDS"));
        assert!(!defaults.contains_key("RUSTQUEUE_PUBLISH_GROUP_DELAY_MICROS"));
        cluster.spec.broker_tuning = serde_json::from_value(json!({
            "publishGroupDelayMicros": 0,
            "gcTopicsPerTick": 17,
            "messageRetentionSeconds": 3600,
            "ttlScanIntervalMs": 1200,
        }))
        .unwrap();
        let tuned = render(&cluster, "queue-auth");
        assert_ne!(tuned, original);
        cluster.spec.dead_letter_naming = Some("legacy".into());
        let named = build_resources(&cluster, "queue-auth");
        assert_ne!(tuned, named.revision);
        let broker = pod_env(
            named
                .brokers
                .spec
                .as_ref()
                .unwrap()
                .template
                .spec
                .as_ref()
                .unwrap(),
        );
        assert_eq!(broker["RUSTQUEUE_DEAD_LETTER_NAMING"], "legacy");
        assert_eq!(broker["RUSTQUEUE_PUBLISH_GROUP_DELAY_MICROS"], "0");
        assert_eq!(broker["RUSTQUEUE_GC_TOPICS_PER_TICK"], "17");
        assert_eq!(broker["RUSTQUEUE_MESSAGE_RETENTION_SECONDS"], "3600");
        assert_eq!(broker["RUSTQUEUE_TTL_SCAN_INTERVAL_MS"], "1200");
        cluster.spec.broker_tuning = Default::default();
        cluster.spec.dead_letter_naming = None;
        assert_eq!(render(&cluster, "queue-auth"), original);
        cluster.spec.broker_resources.cpu_request = "2".into();
        let resources_changed = render(&cluster, "queue-auth");
        assert_ne!(original, resources_changed);
        assert_ne!(resources_changed, render(&cluster, "replacement-auth"));
        cluster.spec.io_uring_enabled = true;
        let io_changed = render(&cluster, "queue-auth");
        assert_ne!(resources_changed, io_changed);
        cluster.spec.broker_seccomp_profile_path = Some("rustqueue/io-uring.json".into());
        assert_ne!(io_changed, render(&cluster, "queue-auth"));
        assert_eq!(original.len(), 32);
    }

    #[test]
    fn renders_mtls_auth_tuning_and_restricted_network_policies() {
        let mut cluster = cluster();
        cluster.spec.client_tls_secret_name = Some("broker-tls".into());
        cluster.spec.client_tls.required = true;
        cluster.spec.client_tls.require_client_certificate = true;
        cluster.spec.auth_http_addresses = vec!["https://auth.internal:4181".into()];
        cluster.spec.entry_cache_bytes = 128 * 1024 * 1024;
        cluster.spec.scrub_bytes_per_second = 32 * 1024 * 1024;
        cluster.spec.node_delivery_inflight_messages = 131_072;
        cluster.spec.message_timeout_ms = 90_000;
        cluster.spec.max_delivery_attempts = 8;
        cluster.spec.dead_letter_suffix = ".DEAD".into();
        cluster.spec.max_connections = 4096;
        cluster.spec.network_policy.restrict_ingress = true;
        cluster
            .spec
            .network_policy
            .allowed_pod_selector
            .insert("app".into(), "payments".into());
        cluster
            .spec
            .network_policy
            .allowed_namespace_selector
            .insert("env".into(), "prod".into());
        cluster
            .spec
            .network_policy
            .metrics_namespace_selector
            .insert("kubernetes.io/metadata.name".into(), "monitoring".into());

        let resources = build(BuildInput {
            cluster: &cluster,
            replicas: 3,
            kodo_gateway_replicas: 0,
            advertise_kodo_gateways: false,
            discovery_service_kodo: Some(false),
            activate_kodo_cleanup: false,
            retain_existing_kodo_resources: false,
            image: "rustqueue:test",
            claim_template_size: "100Gi",
            secret_name: "queue-auth",
            mounted_secret_revision: "1",
        })
        .unwrap();

        let config = resources
            .config
            .data
            .as_ref()
            .and_then(|data| data.get("rustqueue.toml"))
            .unwrap();
        let parsed: toml::Value = toml::from_str(config).unwrap();
        assert_eq!(parsed["security"]["tls"]["required"].as_bool(), Some(true));
        assert_eq!(
            parsed["security"]["tls"]["require_client_certificate"].as_bool(),
            Some(true)
        );
        assert_eq!(
            parsed["security"]["auth_http_addresses"][0].as_str(),
            Some("https://auth.internal:4181")
        );
        assert_eq!(
            parsed["storage"]["entry_cache_bytes"].as_integer(),
            Some(128 * 1024 * 1024)
        );
        assert_eq!(
            parsed["storage"]["scrub_bytes_per_second"].as_integer(),
            Some(32 * 1024 * 1024)
        );
        assert_eq!(
            parsed["queue"]["message_timeout_ms"].as_integer(),
            Some(90_000)
        );
        assert_eq!(
            parsed["queue"]["max_delivery_attempts"].as_integer(),
            Some(8)
        );
        assert_eq!(
            parsed["queue"]["dead_letter_suffix"].as_str(),
            Some(".DEAD")
        );
        assert_eq!(
            parsed["limits"]["node_delivery_inflight_messages"].as_integer(),
            Some(131_072)
        );
        assert_eq!(parsed["limits"]["max_connections"].as_integer(), Some(4096));

        let broker_ports = resources
            .brokers
            .spec
            .unwrap()
            .template
            .spec
            .unwrap()
            .containers[0]
            .ports
            .clone()
            .unwrap();
        assert_eq!(broker_ports.len(), 2);

        let broker_policy = serde_json::to_value(&resources.broker_network_policy).unwrap();
        assert_eq!(
            broker_policy["spec"]["ingress"].as_array().unwrap().len(),
            2
        );
        assert_eq!(
            broker_policy["spec"]["ingress"][0]["from"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
        assert_eq!(
            broker_policy["spec"]["ingress"][0]["from"][2],
            json!({
                "podSelector": {"matchLabels": {"app": "payments"}},
                "namespaceSelector": {"matchLabels": {"env": "prod"}}
            })
        );
        assert_eq!(
            broker_policy["spec"]["ingress"][1]["ports"],
            json!([{"protocol": "TCP", "port": 4151}])
        );

        let runtime_policy = serde_json::to_value(&resources.network_policy).unwrap();
        assert_eq!(
            runtime_policy["spec"]["ingress"].as_array().unwrap().len(),
            2
        );
    }

    #[test]
    fn kodo_with_restrict_ingress_never_emits_wildcard_namespace_rules() {
        let mut cluster = cluster();
        enable_kodo(&mut cluster, false);
        cluster.spec.network_policy.restrict_ingress = true;
        cluster
            .spec
            .network_policy
            .allowed_pod_selector
            .insert("app".into(), "payments".into());
        cluster
            .spec
            .network_policy
            .metrics_namespace_selector
            .insert("kubernetes.io/metadata.name".into(), "monitoring".into());

        let resources = build(BuildInput {
            cluster: &cluster,
            replicas: 3,
            kodo_gateway_replicas: 3,
            advertise_kodo_gateways: true,
            discovery_service_kodo: Some(true),
            activate_kodo_cleanup: false,
            retain_existing_kodo_resources: false,
            image: "rustqueue:test",
            claim_template_size: "100Gi",
            secret_name: "queue-auth",
            mounted_secret_revision: "1",
        })
        .unwrap();

        for policy in [
            serde_json::to_value(&resources.broker_network_policy).unwrap(),
            serde_json::to_value(&resources.network_policy).unwrap(),
            serde_json::to_value(resources.kodo_gateway_network_policy.as_ref().unwrap()).unwrap(),
        ] {
            let rendered = policy.to_string();
            assert!(
                !rendered.contains(r#"{"namespaceSelector":{}}"#),
                "restricted policy must not allow wildcard namespaceSelector: {rendered}"
            );
        }
        let gateway_policy =
            serde_json::to_value(resources.kodo_gateway_network_policy.as_ref().unwrap()).unwrap();
        assert_eq!(
            gateway_policy["spec"]["ingress"][1]["from"][0]["namespaceSelector"]["matchLabels"]
                ["kubernetes.io/metadata.name"],
            "monitoring"
        );
    }

    #[test]
    fn only_discovery_mounts_runtime_service_account_and_server_only_tls_omits_client_ca() {
        let mut cluster = cluster();
        enable_kodo(&mut cluster, false);
        cluster.spec.client_tls_secret_name = Some("broker-tls".into());
        cluster.spec.client_tls.required = true;
        cluster.spec.client_tls.require_client_certificate = false;

        let resources = build(BuildInput {
            cluster: &cluster,
            replicas: 3,
            kodo_gateway_replicas: 3,
            advertise_kodo_gateways: true,
            discovery_service_kodo: Some(true),
            activate_kodo_cleanup: false,
            retain_existing_kodo_resources: false,
            image: "rustqueue:test",
            claim_template_size: "100Gi",
            secret_name: "queue-auth",
            mounted_secret_revision: "1",
        })
        .unwrap();

        let broker_pod = resources.brokers.spec.unwrap().template.spec.unwrap();
        assert_eq!(broker_pod.service_account_name, None);
        assert_eq!(broker_pod.automount_service_account_token, Some(false));

        let proxy_pod = resources.proxy.spec.unwrap().template.spec.unwrap();
        assert_eq!(proxy_pod.service_account_name, None);
        assert_eq!(proxy_pod.automount_service_account_token, Some(false));

        let kodo_pod = resources
            .kodo_gateway
            .unwrap()
            .spec
            .unwrap()
            .template
            .spec
            .unwrap();
        assert_eq!(kodo_pod.service_account_name, None);
        assert_eq!(kodo_pod.automount_service_account_token, Some(false));

        let discovery_pod = resources.discovery.spec.unwrap().template.spec.unwrap();
        assert_eq!(
            discovery_pod.service_account_name.as_deref(),
            Some("queue-runtime")
        );

        let config = resources
            .config
            .data
            .as_ref()
            .and_then(|data| data.get("rustqueue.toml"))
            .unwrap();
        assert!(!config.contains("client_ca_file"));
    }
}
