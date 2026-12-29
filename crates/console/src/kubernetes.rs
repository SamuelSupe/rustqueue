use crate::model::{BrokerView, EventView, PvcView};
use k8s_openapi::api::core::v1::{Event, PersistentVolumeClaim, Pod};
use kube::api::{Api, ListParams};
use kube::ResourceExt;
use rustqueue_operator::RustQueue;
use std::collections::BTreeMap;

pub fn broker_from_pod(pod: Pod, pvcs: &BTreeMap<String, PvcView>) -> BrokerView {
    let name = pod.name_any();
    let uid = pod.metadata.uid.clone().unwrap_or_default();
    let status = pod.status.as_ref();
    let container = status
        .and_then(|status| status.container_statuses.as_ref())
        .and_then(|statuses| statuses.iter().find(|status| status.name == "broker"));
    BrokerView {
        uid,
        pvc: pvcs.get(&format!("data-{name}")).cloned(),
        node_name: pod
            .spec
            .as_ref()
            .and_then(|spec| spec.node_name.clone())
            .unwrap_or_default(),
        pod_ip: status
            .and_then(|status| status.pod_ip.clone())
            .unwrap_or_default(),
        phase: status
            .and_then(|status| status.phase.clone())
            .unwrap_or_default(),
        ready: status
            .and_then(|status| status.conditions.as_ref())
            .is_some_and(|conditions| {
                conditions
                    .iter()
                    .any(|condition| condition.type_ == "Ready" && condition.status == "True")
            }),
        restarts: container
            .map(|status| status.restart_count)
            .unwrap_or_default(),
        image: container
            .map(|status| status.image.clone())
            .unwrap_or_else(|| {
                pod.spec
                    .as_ref()
                    .and_then(|spec| {
                        spec.containers
                            .iter()
                            .find(|container| container.name == "broker")
                    })
                    .map(|container| container.image.clone().unwrap_or_default())
                    .unwrap_or_default()
            }),
        image_id: container
            .map(|status| status.image_id.clone())
            .unwrap_or_default(),
        started_at: status
            .and_then(|status| status.start_time.as_ref())
            .map(|time| time.0.to_string()),
        name,
        stored_messages: 0,
        observation: None,
        error: None,
    }
}

pub fn pvc_map(pvcs: Vec<PersistentVolumeClaim>) -> BTreeMap<String, PvcView> {
    pvcs.into_iter()
        .map(|pvc| {
            let name = pvc.name_any();
            let view = PvcView {
                name: name.clone(),
                phase: pvc
                    .status
                    .as_ref()
                    .and_then(|status| status.phase.clone())
                    .unwrap_or_default(),
                requested: pvc
                    .spec
                    .as_ref()
                    .and_then(|spec| spec.resources.as_ref())
                    .and_then(|resources| resources.requests.as_ref())
                    .and_then(|requests| requests.get("storage"))
                    .map(|quantity| quantity.0.clone())
                    .unwrap_or_default(),
                capacity: pvc
                    .status
                    .as_ref()
                    .and_then(|status| status.capacity.as_ref())
                    .and_then(|capacity| capacity.get("storage"))
                    .map(|quantity| quantity.0.clone())
                    .unwrap_or_default(),
                storage_class: pvc
                    .spec
                    .as_ref()
                    .and_then(|spec| spec.storage_class_name.clone())
                    .unwrap_or_default(),
            };
            (name, view)
        })
        .collect()
}

pub async fn event_views(
    api: Api<Event>,
    cluster: &RustQueue,
    pods: &[Pod],
    pvcs: &[PersistentVolumeClaim],
) -> anyhow::Result<Vec<EventView>> {
    // Events do not inherit labels. Resolve identities from the selected resources
    // instead of treating similarly named queues as part of this cluster.
    let mut targets = BTreeMap::new();
    targets.insert(("RustQueue", cluster.name_any()), cluster.uid());
    for pod in pods {
        targets.insert(("Pod", pod.name_any()), pod.uid());
        for owner in pod.owner_references() {
            targets.insert(
                (owner.kind.as_str(), owner.name.clone()),
                Some(owner.uid.clone()),
            );
        }
    }
    for pvc in pvcs {
        targets.insert(("PersistentVolumeClaim", pvc.name_any()), pvc.uid());
    }

    let mut params = ListParams::default().limit(500);
    let mut events = Vec::new();
    loop {
        let page = api.list(&params).await?;
        for event in page.items {
            let object = event.involved_object;
            let (Some(kind), Some(name)) = (object.kind, object.name) else {
                continue;
            };
            let Some(expected_uid) = targets.get(&(kind.as_str(), name.clone())) else {
                continue;
            };
            if let (Some(actual), Some(expected)) = (object.uid.as_deref(), expected_uid.as_deref())
            {
                if !actual.is_empty() && actual != expected {
                    continue;
                }
            }
            let series = event.series.unwrap_or_default();
            let at = series
                .last_observed_time
                .map(|time| time.0)
                .or_else(|| event.last_timestamp.map(|time| time.0))
                .or_else(|| event.event_time.map(|time| time.0))
                .or_else(|| event.metadata.creation_timestamp.map(|time| time.0));
            events.push((
                at,
                EventView {
                    at: at.map(|time| time.to_string()).unwrap_or_default(),
                    type_: event.type_.unwrap_or_default(),
                    reason: event.reason.unwrap_or_default(),
                    message: event.message.unwrap_or_default(),
                    object: name,
                    count: series.count.or(event.count).unwrap_or(1),
                },
            ));
        }
        events.sort_by_key(|(at, _)| std::cmp::Reverse(*at));
        events.truncate(100);
        let Some(token) = page.metadata.continue_.filter(|token| !token.is_empty()) else {
            break;
        };
        params = params.continue_token(&token);
    }
    Ok(events.into_iter().map(|(_, view)| view).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{extract::Query, routing::get, Json, Router};
    use serde_json::json;

    #[tokio::test]
    async fn events_select_the_latest_matching_resources_across_pages() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let app = Router::new().route("/api/v1/namespaces/demo/events", get(
            |Query(params): Query<BTreeMap<String, String>>| async move {
                if params.get("continue").is_some_and(|token| token == "page 2") {
                    return Json(json!({"kind": "EventList", "apiVersion": "v1", "metadata": {}, "items": [
                        {"involvedObject": {"kind": "Pod", "name": "orders-test-0"}, "lastTimestamp": "2026-01-02T00:00:00Z"},
                        {"involvedObject": {"kind": "Pod", "name": "orders-0", "uid": "old"}, "lastTimestamp": "2026-01-02T00:00:00Z"},
                        {"involvedObject": {"kind": "Pod", "name": "orders-0", "uid": "current"},
                         "series": {"count": 3, "lastObservedTime": "2026-01-01T00:00:00.123456Z"}},
                    ]}));
                }
                let items = vec![json!({
                    "involvedObject": {"kind": "RustQueue", "name": "orders"},
                    "lastTimestamp": "2026-01-01T00:00:00Z"
                }); 100];
                Json(json!({"kind": "EventList", "apiVersion": "v1", "metadata": {"continue": "page 2"}, "items": items}))
            },
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = kube::Client::try_from(kube::Config::new(api_url.parse().unwrap())).unwrap();
        let cluster = serde_json::from_value(json!({
            "apiVersion": "rustqueue.io/v1", "kind": "RustQueue",
            "metadata": {"name": "orders", "uid": "queue-id"}, "spec": {"image": "test"}
        }))
        .unwrap();
        let pod =
            serde_json::from_value(json!({"metadata": {"name": "orders-0", "uid": "current"}}))
                .unwrap();
        let events = event_views(Api::namespaced(client, "demo"), &cluster, &[pod], &[])
            .await
            .unwrap();
        server.abort();
        assert_eq!(events.len(), 100);
        assert_eq!(events[0].object, "orders-0");
        assert_eq!(events[0].count, 3);
        assert!(events[1..].iter().all(|event| event.object == "orders"));
    }
}
