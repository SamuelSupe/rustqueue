use super::*;

pub(super) async fn authorize_command(
    authenticator: Option<&Authenticator>,
    peer: SocketAddr,
    state: &mut SessionState,
    writer: &mut ClientWriter,
    command: &str,
    topic: &str,
    channel: Option<&str>,
) -> anyhow::Result<bool> {
    let Some(authenticator) = authenticator else {
        return Ok(true);
    };
    let Some(auth) = state.auth.as_ref() else {
        write_error(
            writer,
            "E_AUTH_FIRST",
            &format!("AUTH required before {command}"),
        )
        .await?;
        return Ok(false);
    };
    if auth.is_expired() {
        let secret = state.auth_secret.clone().unwrap_or_default();
        match authenticator
            .authenticate(
                &peer.ip().to_string(),
                state.encrypted,
                &state.tls_common_name,
                &secret,
            )
            .await
        {
            Ok(session) => state.auth = Some(session),
            Err(AuthError::Unauthorized) => {
                write_error(writer, "E_UNAUTHORIZED", "AUTH no authorizations found").await?;
                return Ok(false);
            }
            Err(_) => {
                write_error(writer, "E_AUTH_FAILED", "AUTH failed").await?;
                return Ok(false);
            }
        }
    }
    let allowed = match channel {
        Some(channel) => state
            .auth
            .as_ref()
            .is_some_and(|session| session.can_subscribe(topic, channel)),
        None => state
            .auth
            .as_ref()
            .is_some_and(|session| session.can_publish(topic)),
    };
    if !allowed {
        write_error(
            writer,
            "E_UNAUTHORIZED",
            &format!("AUTH failed for {command} on {topic:?} {channel:?}"),
        )
        .await?;
    }
    Ok(allowed)
}

pub(super) async fn ensure_subscription_auth(
    authenticator: Option<&Authenticator>,
    peer: SocketAddr,
    metrics: &Metrics,
    state: &mut SessionState,
    writer: &mut ClientWriter,
    policy_changes: Option<&mut tokio::sync::watch::Receiver<rustqueue_queue::TopicPolicy>>,
) -> anyhow::Result<bool> {
    let Some(authenticator) = authenticator else {
        return Ok(true);
    };
    let Some((topic, channel)) = state
        .subscription
        .as_ref()
        .map(|sub| (sub.topic.clone(), sub.channel.clone()))
    else {
        return Ok(true);
    };
    let Some(auth) = state.auth.as_ref() else {
        flush_timed(writer, state.heartbeat, policy_changes).await?;
        write_error_timed(writer, state.heartbeat, "E_AUTH_FIRST", "AUTH required").await?;
        return Ok(false);
    };
    if !auth.is_expired() {
        if auth.can_subscribe(&topic, &channel) {
            return Ok(true);
        }
        metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
        flush_timed(writer, state.heartbeat, policy_changes).await?;
        write_error_timed(
            writer,
            state.heartbeat,
            "E_UNAUTHORIZED",
            "AUTH subscription is no longer authorized",
        )
        .await?;
        return Ok(false);
    }
    let secret = state.auth_secret.clone().unwrap_or_default();
    match authenticator
        .authenticate(
            &peer.ip().to_string(),
            state.encrypted,
            &state.tls_common_name,
            &secret,
        )
        .await
    {
        Ok(session) => {
            let allowed = session.can_subscribe(&topic, &channel);
            state.auth = Some(session);
            if !allowed {
                metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
                flush_timed(writer, state.heartbeat, policy_changes).await?;
                write_error_timed(
                    writer,
                    state.heartbeat,
                    "E_UNAUTHORIZED",
                    "AUTH subscription is no longer authorized",
                )
                .await?;
                return Ok(false);
            }
            Ok(true)
        }
        Err(error) => {
            metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
            let (code, detail) = match error {
                AuthError::Unauthorized => ("E_UNAUTHORIZED", "AUTH no authorizations found"),
                _ => ("E_AUTH_FAILED", "AUTH refresh failed"),
            };
            flush_timed(writer, state.heartbeat, policy_changes).await?;
            write_error_timed(writer, state.heartbeat, code, detail).await?;
            Ok(false)
        }
    }
}
