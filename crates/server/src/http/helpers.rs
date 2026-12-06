use super::tokens::TokenSource;
use super::*;
use std::time::Duration;

pub(super) fn producer(config: &Config) -> Producer {
    Producer {
        remote_address: format!(
            "{}:{}",
            config.node.broadcast_address, config.network.advertised_tcp_port
        ),
        hostname: config.node.broadcast_address.clone(),
        broadcast_address: config.node.broadcast_address.clone(),
        tcp_port: config.network.advertised_tcp_port,
        http_port: config.network.advertised_http_port,
        version: env!("CARGO_PKG_VERSION"),
    }
}

pub(super) async fn publish_write(
    state: &AppState,
    topic: &str,
    messages: Vec<Bytes>,
    defer_ms: u64,
    reservation: crate::admission::PublishReservation,
) -> Result<Vec<u64>, ApiError> {
    if !state.accepting.load(Ordering::Acquire) {
        return Err(ApiError::unavailable("E_DRAINING", "broker is draining"));
    }
    if !state.broker.storage_healthy() {
        state.metrics.storage_errors.fetch_add(1, Ordering::Relaxed);
        return Err(ApiError::unavailable(
            "E_STORAGE",
            "local storage is isolated; broker restart is required",
        ));
    }
    if !state.publish_admission.storage_ready() {
        return Err(ApiError::throttled(
            "local disk is above its publish watermark",
        ));
    }
    let result = state
        .broker
        .publish_guarded(
            topic,
            messages,
            Duration::from_millis(defer_ms),
            reservation,
        )
        .await;
    if result.as_ref().is_err_and(crate::tcp::broker_storage_error) {
        state.metrics.storage_errors.fetch_add(1, Ordering::Relaxed);
    }
    Ok(result?)
}

pub(super) async fn read_publish_body(
    state: &AppState,
    request: Request<Body>,
    maximum: usize,
    shape: crate::admission::PublishShape,
) -> Result<(Bytes, crate::admission::PublishReservation), ApiError> {
    let declared = request
        .headers()
        .get(header::CONTENT_LENGTH)
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .ok_or_else(|| ApiError::bad_request("E_BAD_BODY", "invalid content-length"))
        })
        .transpose()?;
    if declared.is_some_and(|length| length > maximum) {
        return Err(ApiError::bad_request(
            "E_BAD_BODY",
            "body exceeds configured limit",
        ));
    }
    let reservation = state
        .publish_admission
        .try_reserve_publish(declared.unwrap_or(maximum), shape)
        .ok_or_else(|| ApiError::throttled("publish byte budget is exhausted; retry later"))?;
    let body = tokio::time::timeout(
        Duration::from_millis(state.config.limits.http_body_timeout_ms),
        axum::body::to_bytes(request.into_body(), maximum),
    )
    .await
    .map_err(|_| ApiError::timeout("E_BODY_TIMEOUT", "request body read timed out"))?
    .map_err(|_| ApiError::bad_request("E_BAD_BODY", "body exceeds configured limit"))?;
    Ok((body, reservation))
}

pub(super) fn parse_binary_mpub(body: Bytes, max: usize) -> Result<Vec<Bytes>, ApiError> {
    rustqueue_protocol::parse_mpub_bytes(body, max)
        .map_err(|error| ApiError::bad_request(error.code(), error.to_string()))
}

pub(super) fn parse_text_mpub(body: Bytes, max: usize) -> Result<Vec<Bytes>, ApiError> {
    let mut messages = Vec::new();
    let mut start = 0;
    for end in body
        .iter()
        .enumerate()
        .filter_map(|(index, byte)| (*byte == b'\n').then_some(index))
        .chain(std::iter::once(body.len()))
    {
        if end > start {
            if end - start > max {
                return Err(ApiError::bad_request(
                    "E_BAD_MESSAGE",
                    "message exceeds configured limit",
                ));
            }
            messages.push(body.slice(start..end));
            if messages.len() > rustqueue_protocol::MAX_MPUB_MESSAGES {
                return Err(ApiError::bad_request(
                    "E_BAD_BODY",
                    "batch message count exceeds limit",
                ));
            }
        }
        start = end.saturating_add(1);
    }
    Ok(messages)
}

pub(super) fn authorize(
    headers: &HeaderMap,
    expected: &TokenSource,
    scope: &'static str,
) -> Result<(), ApiError> {
    let expected = expected.expected().map_err(|unavailable| {
        ApiError::unavailable(
            "E_AUTH_UNAVAILABLE",
            format!("{unavailable} authorization token is unavailable"),
        )
    })?;
    let Some(expected) = expected else {
        return Ok(());
    };
    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    let alternate = headers
        .get("x-rustqueue-token")
        .and_then(|v| v.to_str().ok());
    if authorization
        .or(alternate)
        .is_some_and(|provided| constant_time_eq(provided.as_bytes(), expected.as_bytes()))
    {
        return Ok(());
    }
    Err(ApiError {
        status: StatusCode::UNAUTHORIZED,
        code: "E_UNAUTHORIZED",
        detail: format!("{scope} authorization required"),
    })
}

pub(super) fn authorize_any(
    headers: &HeaderMap,
    expected: &[&TokenSource],
    scope: &'static str,
) -> Result<(), ApiError> {
    let mut configured = Vec::with_capacity(expected.len());
    let mut unavailable = None;
    for source in expected {
        match source.expected() {
            Ok(Some(token)) => configured.push(token),
            Ok(None) => {}
            Err(scope_name) => {
                if unavailable.is_none() {
                    unavailable = Some(scope_name);
                }
            }
        }
    }
    if configured.is_empty() && unavailable.is_none() {
        return Ok(());
    }
    let provided = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .or_else(|| {
            headers
                .get("x-rustqueue-token")
                .and_then(|value| value.to_str().ok())
        });
    if provided.is_some_and(|provided| {
        configured
            .iter()
            .any(|expected| constant_time_eq(provided.as_bytes(), expected.as_bytes()))
    }) {
        return Ok(());
    }
    if let Some(unavailable) = unavailable {
        return Err(ApiError::unavailable(
            "E_AUTH_UNAVAILABLE",
            format!("{unavailable} authorization token is unavailable"),
        ));
    }
    Err(ApiError {
        status: StatusCode::UNAUTHORIZED,
        code: "E_UNAUTHORIZED",
        detail: format!("{scope} authorization required"),
    })
}

use rustqueue_telemetry::constant_time_eq;

pub(super) fn validate_defer(defer: u64, config: &Config) -> Result<(), ApiError> {
    if defer > config.queue.max_defer_ms {
        return Err(ApiError::bad_request(
            "E_BAD_MESSAGE",
            "defer exceeds configured maximum",
        ));
    }
    Ok(())
}

pub(super) fn backlog(stats: &BrokerStats) -> (u64, u64, u64) {
    (
        stats.aggregate.message_count,
        stats.aggregate.channel_depth,
        stats.aggregate.channel_in_flight,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use proptest::prelude::*;

    proptest! {
        /// Server Bug #10: authorize_any must succeed whenever ANY configured token matches,
        /// even if another token source in the slice is Unavailable or Unconfigured.
        #[test]
        fn prop_authorize_any_accepts_any_matching_token(
            // 0 = Unconfigured, 1 = Unavailable, 2..=5 = Ready(tok-k)
            states in proptest::collection::vec(0u8..6, 1..6),
            provided in proptest::option::of(2u8..7),
            use_bearer in any::<bool>(),
        ) {
            let sources: Vec<TokenSource> = states
                .iter()
                .map(|&s| match s {
                    0 => TokenSource::unconfigured("scope"),
                    1 => TokenSource::unavailable("scope"),
                    k => TokenSource::fixed("scope", &format!("secret-{k}")),
                })
                .collect();
            let refs: Vec<&TokenSource> = sources.iter().collect();
            let mut headers = HeaderMap::new();
            if let Some(p) = provided {
                let tok = format!("secret-{p}");
                if use_bearer {
                    headers.insert(
                        header::AUTHORIZATION,
                        HeaderValue::from_str(&format!("Bearer {tok}")).unwrap(),
                    );
                } else {
                    headers.insert(
                        "x-rustqueue-token",
                        HeaderValue::from_str(&tok).unwrap(),
                    );
                }
            }

            let any_configured = states.iter().any(|&s| s >= 2);
            let any_unavailable = states.contains(&1);
            let matches_any = provided.is_some_and(|p| states.contains(&p));

            let res = authorize_any(&headers, &refs, "admin");
            if (!any_configured && !any_unavailable) || matches_any {
                prop_assert!(res.is_ok(), "expected Ok, got {res:?}");
            } else if any_unavailable {
                let err = res.unwrap_err();
                prop_assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);
                prop_assert_eq!(err.code, "E_AUTH_UNAVAILABLE");
            } else {
                let err = res.unwrap_err();
                prop_assert_eq!(err.status, StatusCode::UNAUTHORIZED);
                prop_assert_eq!(err.code, "E_UNAUTHORIZED");
            }
        }
    }
}
