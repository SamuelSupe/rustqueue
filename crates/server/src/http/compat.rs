use super::*;

pub(super) async fn ping(State(state): State<AppState>) -> Response {
    // The Operator uses this for liveness, including while draining.
    let readiness = not_ready_reason(&state).unwrap_or("ready");
    ([("x-rustqueue-readiness", readiness)], "OK").into_response()
}

pub(super) async fn info_handler(State(state): State<AppState>) -> Json<Value> {
    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "broadcast_address": state.config.node.broadcast_address,
        "hostname": state.config.node.broadcast_address,
        "tcp_port": state.config.network.advertised_tcp_port,
        "http_port": state.config.network.advertised_http_port,
        "node_id": state.config.node.id,
        "data_format": 7,
        "mode": "share-nothing",
    }))
}

pub(super) async fn publish(
    State(state): State<AppState>,
    conn: HttpConnectionInfo,
    Query(query): Query<PublishQuery>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Result<&'static str, ApiError> {
    authorize_publish(&state, &headers, &conn, &query.topic).await?;
    validate_defer(query.defer, &state.config)?;
    let (body, reservation) = read_publish_body(
        &state,
        request,
        state.config.queue.max_message_bytes,
        crate::admission::PublishShape::Single,
    )
    .await?;
    if body.is_empty() {
        return Err(ApiError::bad_request("E_BAD_MESSAGE", "message is empty"));
    }
    let bytes = body.len();
    let ids = publish_write(&state, &query.topic, vec![body], query.defer, reservation).await?;
    state
        .metrics
        .publish_messages
        .fetch_add(ids.len() as u64, Ordering::Relaxed);
    state
        .metrics
        .publish_bytes
        .fetch_add(bytes as u64, Ordering::Relaxed);
    Ok("OK")
}

pub(super) async fn multi_publish(
    State(state): State<AppState>,
    conn: HttpConnectionInfo,
    Query(query): Query<MultiPublishQuery>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Result<&'static str, ApiError> {
    authorize_publish(&state, &headers, &conn, &query.topic).await?;
    validate_defer(query.defer, &state.config)?;
    let (body, reservation) = read_publish_body(
        &state,
        request,
        state.config.limits.max_body_bytes,
        crate::admission::PublishShape::Multi,
    )
    .await?;
    let messages = if query.binary {
        parse_binary_mpub(body, state.config.queue.max_message_bytes)?
    } else {
        parse_text_mpub(body, state.config.queue.max_message_bytes)?
    };
    if messages.is_empty() {
        return Err(ApiError::bad_request(
            "E_BAD_BODY",
            "batch contains no messages",
        ));
    }
    let bytes = messages.iter().map(Bytes::len).sum::<usize>();
    let ids = publish_write(&state, &query.topic, messages, query.defer, reservation).await?;
    state
        .metrics
        .publish_messages
        .fetch_add(ids.len() as u64, Ordering::Relaxed);
    state
        .metrics
        .publish_bytes
        .fetch_add(bytes as u64, Ordering::Relaxed);
    Ok("OK")
}

pub(super) async fn lookup(
    State(state): State<AppState>,
    Query(query): Query<TopicQuery>,
) -> Result<Json<LookupResponse>, ApiError> {
    let channels = state.broker.channel_names(&query.topic)?;
    let producers = state
        .accepting
        .load(Ordering::Acquire)
        .then(|| producer(&state.config))
        .into_iter()
        .collect();
    Ok(Json(LookupResponse {
        channels,
        producers,
    }))
}

pub(super) async fn topics(State(state): State<AppState>) -> Json<Value> {
    Json(json!({"topics": state.broker.topic_names()}))
}

pub(super) async fn channels(
    State(state): State<AppState>,
    Query(query): Query<TopicQuery>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(
        json!({"channels": state.broker.channel_names(&query.topic)?}),
    ))
}

pub(super) async fn nodes(State(state): State<AppState>) -> Json<Value> {
    let producers: Vec<_> = state
        .accepting
        .load(Ordering::Acquire)
        .then(|| producer(&state.config))
        .into_iter()
        .collect();
    Json(json!({"producers": producers}))
}

pub(super) async fn metrics_handler(State(state): State<AppState>) -> Response {
    let mut output = state.metrics.render();
    let queue_stats = match state
        .broker
        .settled_metrics_stats(
            state.config.metrics.detailed_queue_metrics,
            state.config.metrics.max_detailed_series,
        )
        .await
    {
        Ok(stats) => stats,
        Err(error) => return ApiError::from(error).into_response(),
    };
    output.push_str(&crate::metrics::render_broker(
        &queue_stats,
        &state.config.metrics,
    ));
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        output,
    )
        .into_response()
}

macro_rules! topic_admin_handlers {
    ($($fn_name:ident => $method:ident ($($extra:expr),*)),* $(,)?) => {
        $(
            pub(super) async fn $fn_name(
                State(state): State<AppState>,
                Query(query): Query<TopicQuery>,
                headers: HeaderMap,
            ) -> Result<&'static str, ApiError> {
                authorize_admin(&state, &headers)?;
                state.broker.$method(&query.topic $(, $extra)*).await?;
                Ok("OK")
            }
        )*
    };
}

macro_rules! channel_admin_handlers {
    ($($fn_name:ident => $method:ident ($($extra:expr),*)),* $(,)?) => {
        $(
            pub(super) async fn $fn_name(
                State(state): State<AppState>,
                Query(query): Query<ChannelQuery>,
                headers: HeaderMap,
            ) -> Result<&'static str, ApiError> {
                authorize_admin(&state, &headers)?;
                state.broker.$method(&query.topic, &query.channel $(, $extra)*).await?;
                Ok("OK")
            }
        )*
    };
}

topic_admin_handlers! {
    create_topic => create_topic(),
    delete_topic => delete_topic(),
    empty_topic => empty_topic(),
    pause_topic => set_topic_paused(true),
    unpause_topic => set_topic_paused(false),
}

channel_admin_handlers! {
    create_channel => create_channel(),
    delete_channel => delete_channel(),
    empty_channel => empty_channel(),
    pause_channel => set_channel_paused(true),
    unpause_channel => set_channel_paused(false),
}
