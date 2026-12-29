use super::*;

type FetchFuture<'a> =
    Pin<Box<dyn Future<Output = Result<FetchResponse, BrokerError>> + Send + 'a>>;

struct PendingFetch<'a> {
    request: FetchRequest,
    future: FetchFuture<'a>,
}

const CHANNEL_OP_CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);

async fn poll_pending_fetch(
    pending: &mut Option<PendingFetch<'_>>,
) -> Result<FetchResponse, BrokerError> {
    pending
        .as_mut()
        .expect("disabled fetch future is never polled")
        .future
        .as_mut()
        .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_session(
    io: BoxIo,
    mut pending: Option<ParsedCommand>,
    peer: SocketAddr,
    config: &Config,
    broker: &Broker,
    metrics: &Metrics,
    authenticator: Option<Arc<Authenticator>>,
    authed: Arc<AtomicBool>,
    ephemeral_consumers: EphemeralConsumers,
    accepting: Arc<AtomicBool>,
    delivering: Arc<AtomicBool>,
    publish_admission: Arc<PublishAdmission>,
    connection_budget: Arc<ConnectionBudget>,
    subscriptions: SubscriptionRegistry,
    mut shutdown: watch::Receiver<bool>,
    mut state: SessionState,
) -> anyhow::Result<()> {
    let (read_half, write_half) = tokio::io::split(io);
    let mut writer = ClientWriter::new(write_half, state.output_buffer_size);
    let mut reader = BufReader::new(read_half);
    // A command body can arrive in several TCP reads. Keeping the read future
    // in its own task prevents heartbeat/delivery select branches from
    // cancelling it after the command line or length has already been read.
    let (command_tx, mut command_rx) = tokio::sync::mpsc::channel(1);
    let read_config = config.clone();
    let read_admission = Arc::clone(&publish_admission);
    let read_connection_budget = Arc::clone(&connection_budget);
    let auth_required = authenticator.is_some();
    let read_authed = Arc::clone(&authed);
    let read_task = tokio::spawn(async move {
        loop {
            let command = read_command(
                &mut reader,
                &read_config,
                &read_admission,
                &read_connection_budget,
                auth_required,
                &read_authed,
            )
            .await;
            let failed = command.is_err();
            if command_tx.send(command).await.is_err() || failed {
                break;
            }
        }
    });
    let _read_task = AbortOnDrop(read_task.abort_handle());
    let mut preauth_deadline = auth_required
        .then(|| Instant::now() + Duration::from_millis(config.limits.auth_timeout_ms));
    let mut heartbeat_tick = interval(state.heartbeat.unwrap_or(Duration::from_secs(3600)));
    heartbeat_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    heartbeat_tick.tick().await;
    let mut output_buffer_tick = interval(
        state
            .output_buffer_timeout
            .unwrap_or(Duration::from_secs(3600)),
    );
    output_buffer_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    output_buffer_tick.tick().await;
    let mut last_command = Instant::now();
    let mut pending_fetch: Option<PendingFetch<'_>> = None;
    let mut subscription_policy_changes = None;
    let capacity = usize::try_from(config.limits.max_rdy_count)
        .unwrap_or(usize::MAX)
        .min(config.limits.node_delivery_inflight_messages);
    let ChannelOps {
        sender: channel_ops,
        results: mut channel_op_results,
        task: channel_ops_task,
        active: active_channel_ops,
    } = start_channel_ops(broker.clone(), capacity);
    let _channel_ops_task = AbortOnDrop(channel_ops_task.abort_handle());

    let session_result: anyhow::Result<()> = async {
        loop {
            if subscription_policy_changes.is_none() {
                if let Some(subscription) = state.subscription.as_ref() {
                    subscription_policy_changes = Some(
                        broker
                            .subscribe_topic_policy(&subscription.topic)
                            .map_err(|error| anyhow::anyhow!(error.to_string()))?,
                    );
                }
            }
            let expired = expire_client_deadlines(
                &mut state.in_flight,
                &mut state.in_flight_deadlines,
                Instant::now(),
            );
            if expired {
                if let Some(subscription) = state.subscription.as_ref() {
                    broker.expire_channel_in_flight(
                        &subscription.topic,
                        &subscription.channel,
                    )
                    .await?;
                }
                state.update_subscription_flow();
            }
            if state.auth.is_some() {
                preauth_deadline = None;
            }
            if *shutdown.borrow() && !state.closing {
                if state.in_flight.is_empty() && state.pending_channel_ops.is_empty() {
                    break;
                }
                state.closing = true;
                state.rdy = 0;
                state.update_subscription_flow();
            }
            if state.closing && state.in_flight.is_empty() {
                break;
            }
            if let Some(command) = pending.take() {
                flush_timed(
                    &mut writer,
                    state.heartbeat,
                    subscription_policy_changes.as_mut(),
                )
                .await?;
                match dispatch_client_command(
                    command,
                    peer,
                    config,
                    broker,
                    metrics,
                    &accepting,
                    &publish_admission,
                    authenticator.as_deref(),
                    &authed,
                    &ephemeral_consumers,
                    &subscriptions,
                    &channel_ops,
                    &mut state,
                    &mut writer,
                )
                .await?
                {
                    DispatchOutcome::Continue => {
                        last_command = Instant::now();
                        continue;
                    }
                    DispatchOutcome::Rejected => continue,
                    DispatchOutcome::Close => break,
                }
            }

            if state.subscription.is_some()
                && authenticator.is_some()
                && state.auth.as_ref().is_some_and(AuthSession::is_expired)
                && !ensure_subscription_auth(
                    authenticator.as_deref(),
                    peer,
                    metrics,
                    &mut state,
                    &mut writer,
                    subscription_policy_changes.as_mut(),
                )
                .await?
            {
                break;
            }

            state.update_subscription_flow();
            let available = state.rdy.saturating_sub(state.in_flight.len() as u64);
            if pending_fetch.is_none()
                && !state.closing
                && delivering.load(Ordering::Acquire)
                && available > 0
            {
                if let Some(subscription) = state.subscription.as_ref() {
                    let request = FetchRequest {
                        topic: subscription.topic.clone(),
                        channel: subscription.channel.clone(),
                        timeout_ms: state.message_timeout.as_millis().min(u64::MAX as u128) as u64,
                        max_messages: available.min(u64::from(config.queue.max_fetch_messages)) as u16,
                        max_bytes: config
                            .limits
                            .connection_delivery_inflight_bytes
                            .min(u32::MAX as usize) as u32,
                        wait_ms: config.queue.fetch_wait_ms,
                    };
                    metrics.fetch_requests.fetch_add(1, Ordering::Relaxed);
                    let future = Box::pin(fetch_deliveries(broker, request.clone()));
                    pending_fetch = Some(PendingFetch { request, future });
                }
            }
            let in_flight_deadline = next_client_deadline(&state.in_flight_deadlines);
            let sub_auth_expiry = if state.subscription.is_some() && authenticator.is_some() {
                state.auth.as_ref().map(AuthSession::expires_at)
            } else {
                None
            };

            tokio::select! {
                _ = wait_for_shutdown(&mut shutdown), if !state.closing => {
                    if state.in_flight.is_empty() && state.pending_channel_ops.is_empty() {
                        break;
                    }
                    state.closing = true;
                    state.rdy = 0;
                    state.update_subscription_flow();
                }
                _ = wait_for_in_flight_deadline(preauth_deadline), if preauth_deadline.is_some() => {
                    metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
                    write_error_timed(&mut writer, state.heartbeat, "E_AUTH_TIMEOUT", "AUTH timed out").await?;
                    break;
                }
                _ = wait_for_in_flight_deadline(sub_auth_expiry), if sub_auth_expiry.is_some() => {
                    if !ensure_subscription_auth(
                        authenticator.as_deref(),
                        peer,
                        metrics,
                        &mut state,
                        &mut writer,
                        subscription_policy_changes.as_mut(),
                    )
                    .await?
                    {
                        break;
                    }
                }
                command = command_rx.recv() => {
                    let Some(command) = command else {
                        break;
                    };
                    flush_timed(
                        &mut writer,
                        state.heartbeat,
                        subscription_policy_changes.as_mut(),
                    ).await?;
                    let command = match command {
                        Ok(command) => command,
                        Err(CommandReadError::Io(_)) => break,
                        Err(CommandReadError::Protocol { code, detail }) => {
                            if disconnect_on_retriable_protocol_error(config, code) {
                                break;
                            }
                            write_error_timed(&mut writer, state.heartbeat, code, &detail).await?;
                            break;
                        }
                    };
                    match dispatch_client_command(
                        command,
                        peer,
                        config,
                        broker,
                        metrics,
                        &accepting,
                        &publish_admission,
                        authenticator.as_deref(),
                        &authed,
                        &ephemeral_consumers,
                        &subscriptions,
                        &channel_ops,
                        &mut state,
                        &mut writer,
                    )
                    .await?
                    {
                        DispatchOutcome::Continue => last_command = Instant::now(),
                        DispatchOutcome::Rejected => continue,
                        DispatchOutcome::Close => break,
                    }
                }
                completion = channel_op_results.recv(), if !state.pending_channel_ops.is_empty() => {
                    let Some(completion) = completion else {
                        anyhow::bail!("channel operation pipeline stopped");
                    };
                    if let Err((code, error)) =
                        apply_channel_op_completion(completion, &mut state, metrics)
                    {
                        flush_timed(
                            &mut writer,
                            state.heartbeat,
                            subscription_policy_changes.as_mut(),
                        ).await?;
                        write_error_timed(
                            &mut writer,
                            state.heartbeat,
                            code,
                            &error.to_string(),
                        )
                        .await?;
                    }
                }
                delivery_result = poll_pending_fetch(&mut pending_fetch), if pending_fetch.is_some() => {
                    let request = pending_fetch
                        .take()
                        .expect("completed fetch retains its request")
                        .request;
                    let delivery_topic = request.topic.clone();
                    let delivery_channel = request.channel.clone();
                    match delivery_result {
                        Ok(response) => {
                            if state.closing || !delivering.load(Ordering::Acquire) {
                                continue;
                            }
                            if authenticator.is_some()
                                && state.auth.as_ref().is_some_and(AuthSession::is_expired)
                                && !ensure_subscription_auth(
                                    authenticator.as_deref(),
                                    peer,
                                    metrics,
                                    &mut state,
                                    &mut writer,
                                    subscription_policy_changes.as_mut(),
                                )
                                .await?
                            {
                                break;
                            }
                            let mut remaining_rdy =
                                state.rdy.saturating_sub(state.in_flight.len() as u64);
                            if remaining_rdy == 0 {
                                continue;
                            }
                            let FetchResponse {
                                deliveries,
                                mut delivery_guard,
                            } = response;
                            let batch_messages = deliveries.len();
                            let batch_bytes = deliveries
                                .iter()
                                .map(|delivery| delivery.body.len())
                                .sum::<usize>();
                            metrics.fetch_batches.fetch_add(1, Ordering::Relaxed);
                            metrics
                                .fetch_messages
                                .fetch_add(batch_messages as u64, Ordering::Relaxed);
                            metrics
                                .fetch_bytes
                                .fetch_add(batch_bytes as u64, Ordering::Relaxed);
                            if deliveries.is_empty() {
                                metrics.fetch_empty.fetch_add(1, Ordering::Relaxed);
                                flush_timed(
                                    &mut writer,
                                    state.heartbeat,
                                    subscription_policy_changes.as_mut(),
                                ).await?;
                                continue;
                            }
                            let write_timeout = delivery_write_timeout(state.heartbeat);
                            let visibility_timeout = delivery_visibility_timeout(
                                state.message_timeout,
                                state.output_buffer_timeout,
                            );
                            let handoff_timeout = write_timeout
                                .saturating_mul(deliveries.len() as u32)
                                .max(visibility_timeout);
                            let handoff_deadline = Instant::now() + handoff_timeout;
                            let delivery_tokens = deliveries
                                .iter()
                                .map(|delivery| {
                                    delivery_guard
                                        .token(delivery.id)
                                        .map(|token| (delivery.id, token))
                                        .ok_or_else(|| anyhow::anyhow!("delivery token is missing"))
                                })
                                .collect::<anyhow::Result<Vec<_>>>()?;
                            let mut expired_in_batch = HashSet::new();
                            if let Err(error) = broker.touch_deliveries(
                                &delivery_topic,
                                &delivery_channel,
                                &delivery_tokens,
                                Some(handoff_timeout),
                            ) {
                                if matches!(error, BrokerError::MessageNotInFlight) {
                                    let _ = broker.expire_topic_if_due(&delivery_topic).await;
                                    for &(id, token) in &delivery_tokens {
                                        if matches!(
                                            broker.touch_delivery(
                                                &delivery_topic,
                                                &delivery_channel,
                                                id,
                                                token,
                                                Some(handoff_timeout),
                                            ),
                                            Err(BrokerError::MessageNotInFlight)
                                        ) {
                                            delivery_guard.accept(id);
                                            expired_in_batch.insert(id);
                                        }
                                    }
                                } else {
                                    return Err(anyhow::anyhow!(error.to_string()));
                                }
                            }
                            let mut policy_changes = match subscription_policy_changes.as_ref() {
                                Some(changes) => changes.clone(),
                                None => broker
                                    .subscribe_topic_policy(&delivery_topic)
                                    .map_err(|error| anyhow::anyhow!(error.to_string()))?,
                            };
                            let mut handed_off = Vec::with_capacity(deliveries.len());
                            for mut delivery in deliveries {
                                if remaining_rdy == 0 {
                                    break;
                                }
                                if expired_in_batch.contains(&delivery.id)
                                    || delivery_is_outstanding(&state.in_flight, delivery.id)
                                {
                                    continue;
                                }
                                ensure_buffered_policy_is_current(
                                    &writer,
                                    subscription_policy_changes.as_mut(),
                                )?;
                                let expiration_ns = broker
                                    .delivery_expiration_ns(
                                        &delivery_topic,
                                        delivery.timestamp_ns,
                                    )
                                    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
                                delivery.ttl_discard = expiration_ns.is_some();
                                let ttl_remaining = expiration_ns.map(remaining_until_ns);
                                if ttl_remaining.is_some_and(|remaining| remaining.is_zero()) {
                                    broker
                                        .expire_topic_if_due(&delivery_topic)
                                        .await
                                        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
                                    delivery_guard.accept(delivery.id);
                                    continue;
                                }
                                if dead_letter_if_needed(
                                    config,
                                    broker,
                                    metrics,
                                    &delivery_topic,
                                    &delivery_channel,
                                    &delivery,
                                )
                                .await
                                .map_err(|error| anyhow::anyhow!(error.to_string()))?
                                {
                                    delivery_guard.accept(delivery.id);
                                    continue;
                                }
                                if !state.accept_sample() {
                                    let token = delivery_guard
                                        .token(delivery.id)
                                        .ok_or_else(|| anyhow::anyhow!("delivery token is missing"))?;
                                    let mut deadline = renew_delivery_lease(
                                        broker,
                                        &delivery_topic,
                                        &delivery_channel,
                                        delivery.id,
                                        token,
                                        state.message_timeout,
                                    )
                                    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
                                    let ttl_deadline = ttl_remaining.map(|r| Instant::now() + r);
                                    if let Some(ttl) = ttl_deadline {
                                        deadline = deadline.min(ttl);
                                    }
                                    channel_ops
                                        .finish_sampled(
                                            delivery_topic.clone(),
                                            delivery_channel.clone(),
                                            delivery.id,
                                            token,
                                        )
                                        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
                                    state.record_delivery(
                                        delivery.id,
                                        InFlightDelivery {
                                            deadline,
                                            ttl_deadline,
                                            token,
                                            _lease: delivery_guard.accept_with_lease(delivery.id).map(|(_, lease)| lease),
                                        },
                                    );
                                    state.mark_channel_operation_pending(delivery.id);
                                    remaining_rdy = remaining_rdy.saturating_sub(1);
                                    continue;
                                }
                                let header = encode_message_header(
                                    delivery.timestamp_ns,
                                    delivery.attempts,
                                    delivery.id,
                                    delivery.body.len(),
                                );
                                let token = delivery_guard
                                    .token(delivery.id)
                                    .ok_or_else(|| anyhow::anyhow!("delivery token is missing"))?;
                                write_message_timed(
                                    &mut writer,
                                    &header,
                                    &delivery.body,
                                    write_timeout,
                                    expiration_ns,
                                    &mut policy_changes,
                                )
                                .await?;
                                let (accepted_token, lease) = delivery_guard
                                    .accept_with_lease(delivery.id)
                                    .ok_or_else(|| anyhow::anyhow!("delivery token is missing"))?;
                                debug_assert_eq!(accepted_token, token);
                                let ttl_deadline = expiration_ns
                                    .map(remaining_until_ns)
                                    .map(|remaining| Instant::now() + remaining);
                                let delivery_deadline = ttl_deadline.map_or(handoff_deadline, |ttl| handoff_deadline.min(ttl));
                                state.record_delivery(
                                    delivery.id,
                                    InFlightDelivery {
                                        deadline: delivery_deadline,
                                        ttl_deadline,
                                        token,
                                        _lease: Some(lease),
                                    },
                                );
                                remaining_rdy = remaining_rdy.saturating_sub(1);
                                handed_off.push((delivery.id, token));
                                if let Some(subscription) = &state.subscription {
                                    subscription.lease.observe_delivery();
                                }
                                metrics.delivered_messages.fetch_add(1, Ordering::Relaxed);
                            }
                            if !handed_off.is_empty() {
                                let deadline = Instant::now() + visibility_timeout;
                                if let Err(error) = broker.touch_deliveries(
                                    &delivery_topic,
                                    &delivery_channel,
                                    &handed_off,
                                    Some(visibility_timeout),
                                ) {
                                    if matches!(error, BrokerError::MessageNotInFlight) {
                                        let _ = broker.expire_topic_if_due(&delivery_topic).await;
                                        for &(id, token) in &handed_off {
                                            let _ = broker.touch_delivery(
                                                &delivery_topic,
                                                &delivery_channel,
                                                id,
                                                token,
                                                Some(visibility_timeout),
                                            );
                                        }
                                    } else {
                                        return Err(anyhow::anyhow!(error.to_string()));
                                    }
                                }
                                for (id, token) in handed_off {
                                    if let Some(delivery) = state.in_flight.get(&id).cloned() {
                                        debug_assert_eq!(delivery.token, token);
                                        state.record_delivery(
                                            id,
                                            InFlightDelivery {
                                                deadline: deadline.min(delivery.deadline),
                                                ..delivery
                                            },
                                        );
                                    }
                                }
                            }
                            state.update_subscription_flow();
                        }
                        Err(error) => {
                            if broker_storage_error(&error) {
                                metrics.storage_errors.fetch_add(1, Ordering::Relaxed);
                            }
                            flush_timed(
                                &mut writer,
                                state.heartbeat,
                                subscription_policy_changes.as_mut(),
                            ).await?;
                            write_error_timed(
                                &mut writer,
                                state.heartbeat,
                                "E_DELIVERY_FAILED",
                                &error.to_string(),
                            )
                            .await?;
                            break;
                        }
                    }
                }
                changed = wait_for_policy_change(&mut subscription_policy_changes), if subscription_policy_changes.is_some() => {
                    changed.map_err(|_| anyhow::anyhow!("subscribed Topic closed"))?;
                    if writer.has_pending() {
                        anyhow::bail!("Topic delivery policy changed with buffered consumer output");
                    }
                }
                _ = heartbeat_tick.tick(), if state.heartbeat.is_some() => {
                    let heartbeat = state.heartbeat.unwrap();
                    if last_command.elapsed() >= heartbeat.saturating_mul(2) {
                        break;
                    }
                    flush_timed(
                        &mut writer,
                        state.heartbeat,
                        subscription_policy_changes.as_mut(),
                    ).await?;
                    tokio::time::timeout(
                        connection_progress_timeout(state.heartbeat),
                        write_frame(&mut writer, FrameType::Response, HEARTBEAT),
                    )
                    .await
                    .map_err(|_| anyhow::anyhow!("heartbeat write timed out"))??;
                }
                _ = output_buffer_tick.tick(), if state.output_buffer_timeout.is_some() && writer.has_pending() => {
                    flush_timed(
                        &mut writer,
                        state.heartbeat,
                        subscription_policy_changes.as_mut(),
                    ).await?;
                }
                _ = wait_for_in_flight_deadline(in_flight_deadline) => {}
            }
        }
        Ok(())
    }
    .await;
    drop(channel_ops);
    let channel_ops_drained = tokio::time::timeout(
        CHANNEL_OP_CLEANUP_TIMEOUT,
        settle_channel_op_results(&mut channel_op_results, &mut state, metrics),
    )
    .await
    .unwrap_or(false);
    if !channel_ops_drained {
        warn!(
            pending = state.pending_channel_ops.len(),
            "channel operation cleanup did not finish before the connection deadline"
        );
        channel_ops_task.abort();
    }
    let _ = channel_ops_task.await;
    // Cancelling the fetch drops its reservation guard, which only releases
    // the matching delivery tokens.
    drop(pending_fetch.take());
    if let Some(subscription) = &state.subscription {
        // Only active futures may have reached the durable worker. Operations
        // still in the session queue cannot commit after the task is aborted.
        let deliveries =
            releaseable_in_flight_deliveries(state.in_flight, &active_channel_ops.lock());
        if !deliveries.is_empty() {
            broker.release_deliveries(&subscription.topic, &subscription.channel, &deliveries);
        }
        if subscription.channel.ends_with("#ephemeral") {
            ephemeral_consumers
                .unregister(broker, &subscription.topic, &subscription.channel)
                .await;
        }
    }
    session_result
}

async fn wait_for_policy_change(
    policy_changes: &mut Option<tokio::sync::watch::Receiver<rustqueue_queue::TopicPolicy>>,
) -> Result<(), tokio::sync::watch::error::RecvError> {
    policy_changes
        .as_mut()
        .expect("disabled policy change future is never polled")
        .changed()
        .await
}

fn ensure_buffered_policy_is_current(
    writer: &ClientWriter,
    policy_changes: Option<&mut tokio::sync::watch::Receiver<rustqueue_queue::TopicPolicy>>,
) -> anyhow::Result<()> {
    let Some(policy_changes) = policy_changes else {
        return Ok(());
    };
    match policy_changes.has_changed() {
        Ok(false) => Ok(()),
        Ok(true) if writer.has_pending() => {
            anyhow::bail!("Topic delivery policy changed with buffered consumer output")
        }
        Ok(true) => {
            policy_changes.borrow_and_update();
            Ok(())
        }
        Err(_) => anyhow::bail!("subscribed Topic closed"),
    }
}

enum DispatchOutcome {
    Continue,
    Rejected,
    Close,
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_client_command(
    command: ParsedCommand,
    peer: SocketAddr,
    config: &Config,
    broker: &Broker,
    metrics: &Metrics,
    accepting: &AtomicBool,
    publish_admission: &PublishAdmission,
    authenticator: Option<&Authenticator>,
    authed: &AtomicBool,
    ephemeral_consumers: &EphemeralConsumers,
    subscriptions: &SubscriptionRegistry,
    channel_ops: &ChannelOpSender,
    state: &mut SessionState,
    writer: &mut ClientWriter,
) -> anyhow::Result<DispatchOutcome> {
    if publish_command(&command.command) {
        if !accepting.load(Ordering::Acquire) {
            if config.limits.disconnect_on_retriable_publish_error {
                return Ok(DispatchOutcome::Close);
            }
            write_error_timed(writer, state.heartbeat, "E_DRAINING", "broker is draining").await?;
            return Ok(DispatchOutcome::Rejected);
        }
        if !publish_admission.storage_ready() {
            if config.limits.disconnect_on_retriable_publish_error {
                return Ok(DispatchOutcome::Close);
            }
            write_error_timed(
                writer,
                state.heartbeat,
                "E_THROTTLED",
                "local disk is above its publish watermark",
            )
            .await?;
            return Ok(DispatchOutcome::Rejected);
        }
        if !broker.storage_healthy() {
            metrics.storage_errors.fetch_add(1, Ordering::Relaxed);
            write_error_timed(
                writer,
                state.heartbeat,
                "E_PUB_RETRY",
                "local storage was unavailable before publish",
            )
            .await?;
            return Ok(DispatchOutcome::Rejected);
        }
    }
    if state.closing && !shutdown_command_allowed(&command.command) {
        write_error_timed(
            writer,
            state.heartbeat,
            "E_CLOSING",
            "node is shutting down",
        )
        .await?;
        return Ok(DispatchOutcome::Rejected);
    }
    let keep_open = tokio::time::timeout(
        connection_progress_timeout(state.heartbeat),
        process_command(
            command,
            peer,
            config,
            broker,
            metrics,
            authenticator,
            authed,
            ephemeral_consumers,
            subscriptions,
            channel_ops,
            state,
            writer,
        ),
    )
    .await
    .map_err(|_| anyhow::anyhow!("client command timed out"))??;
    Ok(if keep_open {
        DispatchOutcome::Continue
    } else {
        DispatchOutcome::Close
    })
}

async fn fetch_deliveries(
    broker: &Broker,
    request: FetchRequest,
) -> Result<FetchResponse, BrokerError> {
    let batch = broker
        .fetch_batch_retained(
            &request.topic,
            &request.channel,
            request.max_messages as usize,
            request.max_bytes as usize,
            Duration::from_millis(request.wait_ms as u64),
            Some(Duration::from_millis(request.timeout_ms)),
        )
        .await?;
    let (deliveries, delivery_guard) = batch.into_parts();
    let ttl_discard = broker.topic_policy(&request.topic)?.delivery_mode
        == rustqueue_queue::DeliveryMode::TtlDiscard;
    let deliveries = deliveries
        .into_iter()
        .map(|delivery| RemoteDelivery {
            id: delivery.id,
            timestamp_ns: delivery.timestamp_ns,
            attempts: delivery.attempts,
            attempts_exhausted: delivery.attempts == u16::MAX
                && delivery_guard.attempts_exhausted(delivery.id),
            body: bytes::Bytes::from_owner(delivery.body),
            ttl_discard,
        })
        .collect();
    Ok(FetchResponse {
        deliveries,
        delivery_guard,
    })
}

struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn shutdown_command_allowed(command: &Command) -> bool {
    matches!(
        command,
        Command::Finish(_)
            | Command::Requeue { .. }
            | Command::Touch(_)
            | Command::Noop
            | Command::Close
    )
}

fn publish_command(command: &Command) -> bool {
    matches!(
        command,
        Command::Publish { .. } | Command::MultiPublish { .. } | Command::DeferredPublish { .. }
    )
}

fn delivery_is_outstanding(in_flight: &HashMap<u64, InFlightDelivery>, id: u64) -> bool {
    in_flight.contains_key(&id)
}

fn expire_client_deadlines(
    in_flight: &mut HashMap<u64, InFlightDelivery>,
    deadlines: &mut BTreeSet<(Instant, u64, u64)>,
    now: Instant,
) -> bool {
    let mut expired = false;
    while let Some((deadline, id, token)) = deadlines.first().copied() {
        if deadline > now {
            break;
        }
        deadlines.remove(&(deadline, id, token));
        if in_flight
            .get(&id)
            .is_some_and(|delivery| delivery.deadline == deadline && delivery.token == token)
        {
            in_flight.remove(&id);
            expired = true;
        }
    }
    expired
}

fn next_client_deadline(deadlines: &BTreeSet<(Instant, u64, u64)>) -> Option<Instant> {
    deadlines.first().map(|(deadline, _, _)| *deadline)
}

fn apply_channel_op_completion(
    completion: ChannelOpCompletion,
    state: &mut SessionState,
    metrics: &Metrics,
) -> Result<(), (&'static str, BrokerError)> {
    state.pending_channel_ops.remove(&completion.id);
    if let Err(error) = completion.result {
        state.restore_delivery_deadline(completion.id);
        if broker_storage_error(&error) {
            metrics.storage_errors.fetch_add(1, Ordering::Relaxed);
        }
        return Err((completion.kind.error_code(), error));
    }

    state.remove_delivery(completion.id);
    if let Some(subscription) = &state.subscription {
        match completion.kind {
            ChannelOpKind::Finish => subscription.lease.observe_finish(),
            ChannelOpKind::Requeue => subscription.lease.observe_requeue(),
            ChannelOpKind::SampleFinish => {}
        }
    }
    match completion.kind {
        ChannelOpKind::Finish => {
            metrics.finished_messages.fetch_add(1, Ordering::Relaxed);
        }
        ChannelOpKind::Requeue => {
            metrics.requeued_messages.fetch_add(1, Ordering::Relaxed);
        }
        ChannelOpKind::SampleFinish => {}
    }
    state.update_subscription_flow();
    Ok(())
}

async fn settle_channel_op_results(
    results: &mut tokio::sync::mpsc::UnboundedReceiver<ChannelOpCompletion>,
    state: &mut SessionState,
    metrics: &Metrics,
) -> bool {
    while !state.pending_channel_ops.is_empty() {
        let Some(completion) = results.recv().await else {
            return false;
        };
        let _ = apply_channel_op_completion(completion, state, metrics);
    }
    true
}

fn releaseable_in_flight_deliveries(
    in_flight: HashMap<u64, InFlightDelivery>,
    pending_channel_ops: &HashSet<u64>,
) -> Vec<(u64, u64)> {
    let mut deliveries: Vec<_> = in_flight
        .into_iter()
        .filter_map(|(id, delivery)| {
            (!pending_channel_ops.contains(&id)).then_some((id, delivery.token))
        })
        .collect();
    deliveries.sort_unstable();
    deliveries
}

async fn wait_for_in_flight_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustqueue_queue::BrokerConfig;
    use tempfile::tempdir;

    fn delivery(deadline: Instant, token: u64) -> InFlightDelivery {
        InFlightDelivery {
            deadline,
            ttl_deadline: None,
            token,
            _lease: None,
        }
    }

    fn session_state() -> SessionState {
        SessionState {
            identified: false,
            encrypted: false,
            tls_common_name: String::new(),
            heartbeat: None,
            message_timeout: Duration::from_secs(60),
            output_buffer_size: 1,
            output_buffer_timeout: None,
            sample_rate: 0,
            sample_cursor: 0,
            auth: None,
            auth_secret: None,
            _auth_reservation: None,
            subscription: None,
            rdy: 0,
            in_flight: HashMap::new(),
            in_flight_deadlines: BTreeSet::new(),
            pending_channel_ops: HashSet::new(),
            closing: false,
            client_identity: ClientIdentity::default(),
            noop_window_start: Instant::now(),
            noop_count: 0,
        }
    }

    #[tokio::test]
    async fn slow_command_response_does_not_consume_the_client_heartbeat_window() {
        for initial_command in [true, false] {
            let root = tempdir().unwrap();
            let broker = Broker::open(BrokerConfig {
                data_path: root.path().into(),
                ..BrokerConfig::default()
            })
            .unwrap();
            let heartbeat = Duration::from_millis(100);
            let mut state = session_state();
            state.heartbeat = Some(heartbeat);
            let command = ParsedCommand {
                command: Command::Publish {
                    topic: "events".into(),
                },
                body: Some(Bytes::from_static(b"body")),
                publish_reservation: None,
            };
            let (mut peer, server) = tokio::io::duplex(1);
            let (_shutdown_tx, shutdown_rx) = watch::channel(false);
            let task = tokio::spawn(async move {
                run_session(
                    Box::new(server),
                    initial_command.then_some(command),
                    "127.0.0.1:10000".parse().unwrap(),
                    &Config::default(),
                    &broker,
                    &Metrics::default(),
                    None,
                    Arc::new(AtomicBool::new(false)),
                    EphemeralConsumers::default(),
                    Arc::new(AtomicBool::new(true)),
                    Arc::new(AtomicBool::new(true)),
                    Arc::new(PublishAdmission::new(1024, Arc::new(Metrics::default()))),
                    Arc::new(ConnectionBudget::new(1024)),
                    SubscriptionRegistry::default(),
                    shutdown_rx,
                    state,
                )
                .await
            });
            if !initial_command {
                peer.write_all(b"PUB events\n\0\0\0\x04body").await.unwrap();
            }
            let mut response = [0u8; 10];
            peer.read_exact(&mut response[..1]).await.unwrap();
            tokio::time::sleep(heartbeat * 3).await;
            peer.read_exact(&mut response[1..]).await.unwrap();
            assert_eq!(response.as_slice(), encode_frame(FrameType::Response, OK));

            let mut length = [0u8; 4];
            tokio::time::timeout(heartbeat * 3, peer.read_exact(&mut length))
                .await
                .unwrap()
                .expect("completed response must leave time to answer a heartbeat");
            let mut frame = vec![0u8; u32::from_be_bytes(length) as usize];
            peer.read_exact(&mut frame).await.unwrap();
            assert_eq!(&frame[4..], HEARTBEAT);

            // An unresponsive peer must still be evicted after the response.
            let drain = async {
                let mut remaining = Vec::new();
                peer.read_to_end(&mut remaining).await.unwrap();
                task.await.unwrap().unwrap();
            };
            tokio::time::timeout(Duration::from_secs(2), drain)
                .await
                .expect("heartbeat timeout must still bound an idle connection");
        }
    }

    #[tokio::test]
    async fn pending_fetch_survives_an_unrelated_ready_branch() {
        let request = FetchRequest {
            topic: "events".into(),
            channel: "workers".into(),
            timeout_ms: 1_000,
            max_messages: 1,
            max_bytes: 1024,
            wait_ms: 100,
        };
        let future = Box::pin(async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            Ok(FetchResponse {
                deliveries: Vec::new(),
                delivery_guard: DeliveryGuard::default(),
            })
        });
        let mut pending = Some(PendingFetch { request, future });

        tokio::select! {
            biased;
            _ = std::future::ready(()) => {}
            _ = poll_pending_fetch(&mut pending) => panic!("fetch unexpectedly won select"),
        }

        assert!(pending.is_some());
        let response = poll_pending_fetch(&mut pending).await.unwrap();
        assert!(response.deliveries.is_empty());
    }

    #[test]
    fn duplicate_delivery_is_suppressed_while_in_flight() {
        let mut in_flight = HashMap::new();
        in_flight.insert(7, delivery(Instant::now(), 70));
        assert!(delivery_is_outstanding(&in_flight, 7));

        in_flight.clear();
        assert!(!delivery_is_outstanding(&in_flight, 7));
        assert!(!delivery_is_outstanding(&in_flight, 8));
    }

    #[test]
    fn client_deadlines_expire_without_waiting_for_another_fetch() {
        let now = Instant::now();
        let mut in_flight = HashMap::from([
            (7, delivery(now - Duration::from_millis(1), 70)),
            (8, delivery(now + Duration::from_secs(1), 80)),
        ]);
        let mut deadlines = BTreeSet::from([
            (now - Duration::from_millis(1), 7, 70),
            (now + Duration::from_secs(1), 8, 80),
        ]);
        assert!(expire_client_deadlines(&mut in_flight, &mut deadlines, now));
        assert_eq!(in_flight.keys().copied().collect::<Vec<_>>(), vec![8]);
        assert!(!expire_client_deadlines(
            &mut in_flight,
            &mut deadlines,
            now
        ));
    }

    #[test]
    fn pending_channel_operations_unschedule_and_restore_the_delivery_deadline() {
        let now = Instant::now();
        let mut state = session_state();
        let deadline = now + Duration::from_secs(1);
        state.record_delivery(7, delivery(deadline, 70));
        assert_eq!(
            next_client_deadline(&state.in_flight_deadlines),
            Some(deadline)
        );

        state.mark_channel_operation_pending(7);
        assert_eq!(next_client_deadline(&state.in_flight_deadlines), None);

        state.pending_channel_ops.remove(&7);
        state.restore_delivery_deadline(7);
        assert_eq!(
            next_client_deadline(&state.in_flight_deadlines),
            Some(deadline)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn queued_finish_and_requeue_are_released_and_redelivered_on_disconnect() {
        let root = tempdir().unwrap();
        let broker = Broker::open(BrokerConfig {
            data_path: root.path().into(),
            ..BrokerConfig::default()
        })
        .unwrap();
        broker.create_channel("events", "workers").await.unwrap();
        broker
            .publish(
                "events",
                vec![b"first".to_vec(), b"second".to_vec()],
                Duration::ZERO,
            )
            .await
            .unwrap();

        let message_timeout = Duration::from_secs(15 * 60);
        let batch = broker
            .fetch_batch_retained(
                "events",
                "workers",
                2,
                usize::MAX,
                Duration::ZERO,
                Some(message_timeout),
            )
            .await
            .unwrap();
        let (deliveries, mut guard) = batch.into_parts();
        assert_eq!(deliveries.len(), 2);
        let expected = deliveries
            .iter()
            .map(|delivery| (delivery.id, delivery.body.clone()))
            .collect::<Vec<_>>();

        let mut state = session_state();
        state.message_timeout = message_timeout;
        let mut operations = Vec::with_capacity(deliveries.len());
        for delivery in deliveries {
            let (token, lease) = guard.accept_with_lease(delivery.id).unwrap();
            state.record_delivery(
                delivery.id,
                InFlightDelivery {
                    deadline: Instant::now() + message_timeout,
                    ttl_deadline: None,
                    token,
                    _lease: Some(lease),
                },
            );
            state.mark_channel_operation_pending(delivery.id);
            operations.push((delivery.id, token));
        }
        drop(guard);

        let ChannelOps {
            sender,
            task,
            active,
            ..
        } = start_channel_ops(broker.clone(), operations.len());
        sender
            .finish(
                "events".into(),
                "workers".into(),
                operations[0].0,
                operations[0].1,
            )
            .unwrap();
        sender
            .requeue(
                "events".into(),
                "workers".into(),
                operations[1].0,
                operations[1].1,
                Duration::ZERO,
            )
            .unwrap();
        assert!(active.lock().is_empty());
        drop(sender);
        task.abort();
        let _ = task.await;

        let active = active.lock().clone();
        let releaseable =
            releaseable_in_flight_deliveries(std::mem::take(&mut state.in_flight), &active);
        assert_eq!(
            releaseable,
            operations
                .iter()
                .map(|(id, token)| (*id, *token))
                .collect::<Vec<_>>()
        );
        broker.release_deliveries("events", "workers", &releaseable);
        drop(state);

        let redelivery = tokio::time::timeout(
            Duration::from_secs(1),
            broker.fetch_batch_retained(
                "events",
                "workers",
                2,
                usize::MAX,
                Duration::ZERO,
                Some(Duration::ZERO),
            ),
        )
        .await
        .expect("released deliveries should be immediately fetchable")
        .unwrap();
        let (redeliveries, _redelivery_guard) = redelivery.into_parts();
        let actual = redeliveries
            .iter()
            .map(|delivery| (delivery.id, delivery.body.clone()))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }

    #[test]
    fn kodo_publish_admission_pressure_forces_producer_failover() {
        let mut config = Config::default();
        assert!(!disconnect_on_retriable_protocol_error(
            &config,
            "E_THROTTLED"
        ));
        config.limits.disconnect_on_retriable_publish_error = true;
        assert!(disconnect_on_retriable_protocol_error(
            &config,
            "E_THROTTLED"
        ));
        assert!(!disconnect_on_retriable_protocol_error(
            &config,
            "E_BAD_MESSAGE"
        ));
    }

    #[tokio::test]
    async fn preauth_idle_connection_with_disabled_heartbeat_times_out() {
        let root = tempdir().unwrap();
        let broker = Broker::open(BrokerConfig {
            data_path: root.path().into(),
            ..BrokerConfig::default()
        })
        .unwrap();
        let mut config = Config::default();
        config.security.auth_http_addresses = vec!["http://127.0.0.1:1".into()];
        config.limits.auth_timeout_ms = 50;
        let authenticator = Authenticator::new(&config).unwrap().map(Arc::new);
        let state = session_state(); // heartbeat = None
        let (mut peer, server) = tokio::io::duplex(1024);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            run_session(
                Box::new(server),
                None,
                "127.0.0.1:10000".parse().unwrap(),
                &config,
                &broker,
                &Metrics::default(),
                authenticator,
                Arc::new(AtomicBool::new(false)),
                EphemeralConsumers::default(),
                Arc::new(AtomicBool::new(true)),
                Arc::new(AtomicBool::new(true)),
                Arc::new(PublishAdmission::new(1024, Arc::new(Metrics::default()))),
                Arc::new(ConnectionBudget::new(1024)),
                SubscriptionRegistry::default(),
                shutdown_rx,
                state,
            )
            .await
        });

        let mut received = Vec::new();
        tokio::time::timeout(Duration::from_secs(1), peer.read_to_end(&mut received))
            .await
            .expect("pre-auth connection must time out even with heartbeat disabled")
            .unwrap();
        assert!(String::from_utf8_lossy(&received).contains("E_AUTH_TIMEOUT"));
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn tcp_subscription_closes_when_auth_ttl_expires_and_is_revoked() {
        use axum::routing::get;
        use axum::Router;

        let allowed = Arc::new(AtomicBool::new(true));
        let auth_allowed = Arc::clone(&allowed);
        let auth_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let auth_addr = auth_listener.local_addr().unwrap();
        let auth_task = tokio::spawn(async move {
            let app = Router::new().route(
                "/auth",
                get(move || {
                    let ok = auth_allowed.load(Ordering::Acquire);
                    async move {
                        if !ok {
                            return (axum::http::StatusCode::FORBIDDEN, "revoked").into_response();
                        }
                        axum::Json(serde_json::json!({
                            "ttl": 1,
                            "identity": "sub",
                            "authorizations": [{
                                "permissions": ["subscribe"],
                                "topic": "^events$",
                                "channels": ["^workers$"]
                            }]
                        }))
                        .into_response()
                    }
                }),
            );
            use axum::response::IntoResponse;
            axum::serve(auth_listener, app).await.unwrap();
        });

        let root = tempdir().unwrap();
        let broker = Broker::open(BrokerConfig {
            data_path: root.path().into(),
            ..BrokerConfig::default()
        })
        .unwrap();
        let mut config = Config::default();
        config.security.auth_http_addresses = vec![format!("http://{auth_addr}")];
        let authenticator = Authenticator::new(&config).unwrap().map(Arc::new);
        let mut state = session_state();
        state.heartbeat = Some(Duration::from_secs(30));

        let (mut peer, server) = tokio::io::duplex(4096);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            run_session(
                Box::new(server),
                None,
                "127.0.0.1:10000".parse().unwrap(),
                &config,
                &broker,
                &Metrics::default(),
                authenticator,
                Arc::new(AtomicBool::new(false)),
                EphemeralConsumers::default(),
                Arc::new(AtomicBool::new(true)),
                Arc::new(AtomicBool::new(true)),
                Arc::new(PublishAdmission::new(
                    1024 * 1024,
                    Arc::new(Metrics::default()),
                )),
                Arc::new(ConnectionBudget::new(1024 * 1024)),
                SubscriptionRegistry::default(),
                shutdown_rx,
                state,
            )
            .await
        });

        // AUTH then SUB
        peer.write_all(b"AUTH\n\0\0\0\x06secret").await.unwrap();
        let len = peer.read_u32().await.unwrap() as usize;
        let mut resp = vec![0u8; len];
        peer.read_exact(&mut resp).await.unwrap();
        assert_eq!(i32::from_be_bytes(resp[..4].try_into().unwrap()), 0);

        peer.write_all(b"SUB events workers\n").await.unwrap();
        let len = peer.read_u32().await.unwrap() as usize;
        let mut resp = vec![0u8; len];
        peer.read_exact(&mut resp).await.unwrap();
        assert_eq!(&resp[4..], OK);

        // Revoke permission at auth service and wait for 1s TTL expiration.
        allowed.store(false, Ordering::Release);
        let mut remaining = Vec::new();
        tokio::time::timeout(Duration::from_secs(3), peer.read_to_end(&mut remaining))
            .await
            .expect("revoked TCP subscription must close after TTL expiry")
            .unwrap();
        assert!(String::from_utf8_lossy(&remaining).contains("E_UNAUTHORIZED"));
        task.await.unwrap().unwrap();
        auth_task.abort();
    }

    #[tokio::test]
    async fn tcp_session_closes_promptly_on_shutdown_signal() {
        let root = tempdir().unwrap();
        let broker = Broker::open(BrokerConfig {
            data_path: root.path().into(),
            ..BrokerConfig::default()
        })
        .unwrap();
        let state = session_state();
        let (mut peer, server) = tokio::io::duplex(1024);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            run_session(
                Box::new(server),
                None,
                "127.0.0.1:10000".parse().unwrap(),
                &Config::default(),
                &broker,
                &Metrics::default(),
                None,
                Arc::new(AtomicBool::new(false)),
                EphemeralConsumers::default(),
                Arc::new(AtomicBool::new(true)),
                Arc::new(AtomicBool::new(true)),
                Arc::new(PublishAdmission::new(1024, Arc::new(Metrics::default()))),
                Arc::new(ConnectionBudget::new(1024)),
                SubscriptionRegistry::default(),
                shutdown_rx,
                state,
            )
            .await
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        shutdown_tx.send(true).unwrap();
        let mut buf = Vec::new();
        tokio::time::timeout(Duration::from_secs(1), peer.read_to_end(&mut buf))
            .await
            .expect("idle TCP session must exit immediately on shutdown")
            .unwrap();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn rdy_zero_during_inflight_fetch_suppresses_delivery() {
        let root = tempdir().unwrap();
        let broker = Broker::open(BrokerConfig {
            data_path: root.path().into(),
            ..BrokerConfig::default()
        })
        .unwrap();
        broker.create_channel("events", "workers").await.unwrap();
        let mut state = session_state();
        state.heartbeat = Some(Duration::from_secs(30));

        let (mut peer, server) = tokio::io::duplex(4096);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task_broker = broker.clone();
        let task = tokio::spawn(async move {
            run_session(
                Box::new(server),
                None,
                "127.0.0.1:10000".parse().unwrap(),
                &Config::default(),
                &task_broker,
                &Metrics::default(),
                None,
                Arc::new(AtomicBool::new(false)),
                EphemeralConsumers::default(),
                Arc::new(AtomicBool::new(true)),
                Arc::new(AtomicBool::new(true)),
                Arc::new(PublishAdmission::new(
                    1024 * 1024,
                    Arc::new(Metrics::default()),
                )),
                Arc::new(ConnectionBudget::new(1024 * 1024)),
                SubscriptionRegistry::default(),
                shutdown_rx,
                state,
            )
            .await
        });

        peer.write_all(b"SUB events workers\n").await.unwrap();
        let len = peer.read_u32().await.unwrap() as usize;
        let mut resp = vec![0u8; len];
        peer.read_exact(&mut resp).await.unwrap();
        assert_eq!(&resp[4..], OK);

        // Request RDY 10 (starts 100ms pending_fetch), then immediately pause with RDY 0.
        peer.write_all(b"RDY 10\nRDY 0\n").await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        broker
            .publish(
                "events",
                vec![b"msg1".to_vec(), b"msg2".to_vec()],
                Duration::ZERO,
            )
            .await
            .unwrap();

        // No message may be delivered while RDY is 0.
        let mut probe = [0u8; 4];
        assert!(
            tokio::time::timeout(Duration::from_millis(200), peer.read(&mut probe))
                .await
                .is_err(),
            "message delivered despite RDY 0"
        );
        shutdown_tx.send(true).unwrap();
        task.await.unwrap().unwrap();
    }

    #[test]
    fn noop_rate_limit_blocks_floods() {
        let mut state = session_state();
        for _ in 0..MAX_NOOPS_PER_SECOND {
            assert!(state.observe_noop());
        }
        assert!(!state.observe_noop());
    }

    #[tokio::test]
    async fn handshake_write_timeout_bounds_stalled_peer() {
        let (mut writer, _stalled) = tokio::io::duplex(1);
        let result = write_frame_handshake(
            &mut writer,
            FrameType::Response,
            &vec![b'x'; 4096],
            Duration::from_millis(20),
        )
        .await;
        assert!(result.is_err());
    }
}
