use super::event;
use super::preview::{
    current_snapshot, ensure_owners_healthy, is_destructive, validate_request, PreviewRequest,
};
use super::resource_state;
use super::security::authorize_mutation;
use super::{ensure_enabled, ManagementError};
use crate::app::AppState;
use crate::session::{now_ms, ActionChallenge};
use axum::extract::{ConnectInfo, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::Json;
use serde::Deserialize;
use serde_json::json;
use std::net::SocketAddr;

#[derive(Clone, Debug, Deserialize)]
pub struct ApplyRequest {
    #[serde(flatten)]
    pub(super) target: PreviewRequest,
    pub(super) action_token: String,
    #[serde(default)]
    pub(super) confirmation: String,
}

impl std::ops::Deref for ApplyRequest {
    type Target = PreviewRequest;
    fn deref(&self) -> &Self::Target {
        &self.target
    }
}

impl std::ops::DerefMut for ApplyRequest {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.target
    }
}

pub async fn apply(
    State(state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(request): Json<ApplyRequest>,
) -> Result<(StatusCode, Json<serde_json::Value>), ManagementError> {
    ensure_enabled(&state)?;
    let (session_id, _) = authorize_mutation(&state, &headers)?;
    validate_request(&request)?;
    let challenge = state
        .sessions
        .take_challenge(&session_id, &request.action_token)
        .ok_or_else(|| {
            ManagementError::conflict(
                "E_ACTION_TOKEN_EXPIRED",
                "action token is expired, invalid, or already used",
            )
        })?;
    verify_request(&request, &challenge)?;
    let _guard = state.mutation_lock.lock().await;
    if challenge.expires_at_ms <= now_ms() {
        return Err(ManagementError::conflict(
            "E_ACTION_TOKEN_EXPIRED",
            "action token expired while waiting for the management lock",
        ));
    }
    let snapshot = current_snapshot(&state)?;
    resource_state::verify_subject(&state, &challenge).await?;
    verify_current_owners(&snapshot, &request, &challenge)?;
    ensure_owners_healthy(&snapshot, &challenge.owners)?;

    let action_name = format!("{}.{}", request.kind, request.action);
    let target = request
        .channel
        .as_ref()
        .map(|channel| format!("{}/{channel}", request.topic))
        .unwrap_or_else(|| request.topic.clone());
    let user_agent = headers
        .get(header::USER_AGENT)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("unknown")
        .chars()
        .take(256)
        .collect::<String>();
    let result = execute(&state, &request, &challenge).await;
    match result {
        Ok(operation) => {
            tracing::info!(
                source_ip = %peer.ip(),
                user_agent = %user_agent,
                action = %action_name,
                result = "accepted",
                "console management audit"
            );
            event::emit(
                &state,
                &action_name,
                &target,
                "accepted",
                "operation persisted for reconciliation",
            )
            .await;
            Ok((
                StatusCode::ACCEPTED,
                Json(json!({
                    "status": "accepted",
                    "operation_id": operation.id,
                    "resource_revision": operation.revision,
                    "refresh_required": true,
                })),
            ))
        }
        Err(error) => {
            tracing::warn!(
                source_ip = %peer.ip(),
                user_agent = %user_agent,
                action = %action_name,
                result = "failed",
                "console management audit"
            );
            event::emit(&state, &action_name, &target, "failed", error.detail()).await;
            Err(error)
        }
    }
}

async fn execute(
    state: &AppState,
    request: &ApplyRequest,
    challenge: &ActionChallenge,
) -> Result<resource_state::StartedOperation, ManagementError> {
    let tombstone_until_ms = matches!(request.action.as_str(), "delete" | "retry").then(|| {
        now_ms()
            .saturating_add(state.config.tombstone_ttl.as_millis() as u64)
            .min(i64::MAX as u64) as i64
    });
    if request.kind == "topic" {
        resource_state::begin_topic(state, request, challenge, tombstone_until_ms).await
    } else {
        resource_state::begin_channel(state, request, challenge, tombstone_until_ms).await
    }
}

fn verify_request(
    request: &ApplyRequest,
    challenge: &ActionChallenge,
) -> Result<(), ManagementError> {
    if request.kind != challenge.kind
        || request.action != challenge.action
        || request.topic != challenge.topic
        || request.channel != challenge.channel
        || request.delivery_mode != challenge.delivery_mode
        || request.message_ttl_seconds != challenge.message_ttl_seconds
    {
        return Err(ManagementError::conflict(
            "E_ACTION_TOKEN_MISMATCH",
            "action token is bound to a different resource or action",
        ));
    }
    if challenge
        .confirmation
        .as_ref()
        .is_some_and(|expected| request.confirmation != *expected)
    {
        return Err(ManagementError::bad_request(
            "E_CONFIRMATION_MISMATCH",
            "typed resource name does not match",
        ));
    }
    Ok(())
}

pub(super) fn verify_current_owners(
    snapshot: &crate::model::Snapshot,
    request: &ApplyRequest,
    challenge: &ActionChallenge,
) -> Result<(), ManagementError> {
    let topic = snapshot
        .topics
        .iter()
        .find(|topic| topic.name == request.topic);
    if request.kind == "topic"
        && request.action == "create"
        && challenge.subject_kind == "catalog"
        && topic.is_some()
    {
        return Err(ManagementError::conflict(
            "E_RESOURCE_CHANGED",
            "topic appeared after preview",
        ));
    }
    let mut current = if request.kind == "topic" && request.action == "create" {
        match topic {
            Some(topic) => {
                if topic.managed_phase != "TOMBSTONED" {
                    return Err(ManagementError::conflict(
                        "E_ALREADY_EXISTS",
                        "topic already exists",
                    ));
                }
                if topic.owners.len() > 1 {
                    return Err(ManagementError::conflict(
                        "E_MIGRATION_IN_PROGRESS",
                        "topic delivery policy cannot change while ownership is migrating",
                    ));
                }
                let live_owners: Vec<String> = topic
                    .owners
                    .iter()
                    .filter(|owner| snapshot.brokers.iter().any(|broker| &broker.name == *owner))
                    .cloned()
                    .collect();
                if live_owners.is_empty() {
                    // Prior tombstoned owner is absent (e.g. scaled down): accept the single
                    // healthy fallback broker chosen during preview.
                    if challenge.owners.len() != 1 {
                        return Err(ManagementError::conflict(
                            "E_RESOURCE_CHANGED",
                            "tombstoned topic fallback requires a single healthy broker",
                        ));
                    }
                    challenge.owners.clone()
                } else {
                    live_owners
                }
            }
            None => challenge.owners.clone(),
        }
    } else if request.kind == "channel" && request.action == "create" {
        topic.map(|topic| topic.owners.clone()).unwrap_or_default()
    } else if request.kind == "topic" {
        topic.map(|topic| topic.owners.clone()).unwrap_or_default()
    } else {
        topic
            .and_then(|topic| {
                topic
                    .channels
                    .iter()
                    .find(|channel| request.channel.as_deref() == Some(channel.name.as_str()))
            })
            .map(|channel| channel.owners.clone())
            .unwrap_or_default()
    };
    let mut expected = challenge.owners.clone();
    current.sort();
    expected.sort();
    if current != expected {
        return Err(ManagementError::conflict(
            "E_RESOURCE_CHANGED",
            "resource ownership changed after preview",
        ));
    }
    let topic_policy_operation = request.kind == "topic"
        && matches!(request.action.as_str(), "create" | "configure" | "retry");
    if (is_destructive(&request.action) || topic_policy_operation) && current.len() > 1 {
        return Err(ManagementError::conflict(
            "E_MIGRATION_IN_PROGRESS",
            "destructive and topic policy operations are blocked while multiple owners are visible",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multi_owner_guard_only_blocks_topic_policy_operations() {
        let mut snapshot = crate::model::Snapshot::default();
        snapshot.topics.push(crate::model::TopicView {
            name: "events".into(),
            owners: vec!["one".into(), "two".into()],
            ..Default::default()
        });
        let mut request = ApplyRequest {
            target: PreviewRequest {
                kind: "channel".into(),
                action: "create".into(),
                topic: "events".into(),
                channel: Some("workers".into()),
                delivery_mode: None,
                message_ttl_seconds: None,
            },
            action_token: "token".into(),
            confirmation: String::new(),
        };
        let mut challenge = ActionChallenge {
            token: "token".into(),
            kind: "channel".into(),
            action: "create".into(),
            topic: "events".into(),
            channel: Some("workers".into()),
            delivery_mode: None,
            message_ttl_seconds: None,
            subject_uid: "uid".into(),
            resource_version: "1".into(),
            subject_kind: "topic".into(),
            owners: vec!["one".into(), "two".into()],
            confirmation: None,
            expires_at_ms: u64::MAX,
        };

        assert!(verify_current_owners(&snapshot, &request, &challenge).is_ok());

        request.kind = "topic".into();
        request.action = "configure".into();
        request.channel = None;
        challenge.kind = "topic".into();
        challenge.action = "configure".into();
        challenge.channel = None;
        assert!(verify_current_owners(&snapshot, &request, &challenge).is_err());
    }

    #[test]
    fn recreating_tombstoned_topic_with_absent_prior_owner_passes_preview_apply_and_reconcile() {
        let mut head = crate::model::BrokerObservationHead {
            registry_revision: 3,
            ..Default::default()
        };
        head.readiness.process_ready = true;
        head.readiness.storage_healthy = true;
        head.readiness.disk_ready = true;
        head.readiness.management_fences_ready = true;
        head.disk.available_bytes = 50_000;
        head.disk.min_free_bytes = 1_000;
        let mut snapshot = crate::model::Snapshot::default();
        snapshot.brokers.push(crate::model::BrokerView {
            name: "broker-0".into(),
            ready: true,
            observation: Some(crate::model::BrokerObservation {
                head,
                ..Default::default()
            }),
            ..Default::default()
        });
        // Prior owner "broker-2" was scaled down and is absent from snapshot.brokers.
        snapshot.topics.push(crate::model::TopicView {
            name: "orders".into(),
            owners: vec!["broker-2".into()],
            managed_phase: "TOMBSTONED".into(),
            ..Default::default()
        });

        let preview_req = PreviewRequest {
            kind: "topic".into(),
            action: "create".into(),
            topic: "orders".into(),
            channel: None,
            delivery_mode: Some("RELIABLE".into()),
            message_ttl_seconds: None,
        };
        let resolved = super::super::preview::resolve_target(&snapshot, &preview_req).unwrap();
        assert_eq!(resolved.owners, vec!["broker-0"]);

        let apply_req = ApplyRequest {
            target: preview_req,
            action_token: "tok".into(),
            confirmation: String::new(),
        };
        let challenge = ActionChallenge {
            token: "tok".into(),
            kind: "topic".into(),
            action: "create".into(),
            topic: "orders".into(),
            channel: None,
            delivery_mode: Some("RELIABLE".into()),
            message_ttl_seconds: None,
            subject_uid: "uid".into(),
            resource_version: "5".into(),
            subject_kind: "topic".into(),
            owners: resolved.owners.clone(),
            confirmation: None,
            expires_at_ms: u64::MAX,
        };
        assert!(verify_current_owners(&snapshot, &apply_req, &challenge).is_ok());
        assert!(super::super::reconcile::ensure_policy_owner_stable(
            &snapshot,
            "orders",
            &resolved.owners,
            rustqueue_operator::ManagedResourceAction::Create,
        )
        .is_ok());

        // If a *different* live broker still owns the topic, Create must still be blocked.
        snapshot.brokers.push(crate::model::BrokerView {
            name: "broker-2".into(),
            ready: true,
            ..Default::default()
        });
        assert!(verify_current_owners(&snapshot, &apply_req, &challenge).is_err());
        assert!(super::super::reconcile::ensure_policy_owner_stable(
            &snapshot,
            "orders",
            &resolved.owners,
            rustqueue_operator::ManagedResourceAction::Create,
        )
        .is_err());
    }
}
