use super::*;
use crate::management::{
    ChannelManagementAction, ChannelManagementCommand, ManagementFenceSnapshot, ManagementResult,
    TopicManagementAction,
};
use crate::management_ops::OperationLookup;
use crate::model::TopicPolicy;

impl Broker {
    pub fn management_fences_ready(&self) -> bool {
        self.inner.management_fences_ready.load(Ordering::Acquire)
    }

    pub async fn sync_management_fences(
        &self,
        snapshot: ManagementFenceSnapshot,
    ) -> Result<(), BrokerError> {
        let broker = self.clone();
        self.storage_task(move || {
            let _lifecycle = broker.inner.topic_lifecycle.lock();
            let mut fences = broker.inner.fences.lock();
            fences.replace(snapshot);
            fences.store(&broker.inner.fences_path)?;
            broker
                .inner
                .management_fences_ready
                .store(true, Ordering::Release);
            Ok(())
        })
        .await
    }

    pub async fn manage_topic(
        &self,
        operation_id: &str,
        topic: &str,
        action: TopicManagementAction,
        expected_revision: u64,
        tombstone_until_ms: Option<i64>,
        policy: Option<TopicPolicy>,
    ) -> Result<ManagementResult, BrokerError> {
        validate_name(topic).map_err(|_| BrokerError::InvalidTopic)?;
        let policy = match action {
            TopicManagementAction::Create => policy
                .map(|value| {
                    value
                        .validate()
                        .map_err(|error| BrokerError::InvalidTopicPolicy(error.into()))
                })
                .transpose()?,
            TopicManagementAction::Configure => Some(
                policy
                    .ok_or_else(|| {
                        BrokerError::InvalidTopicPolicy(
                            "CONFIGURE requires a complete topic policy".into(),
                        )
                    })?
                    .validate()
                    .map_err(|error| BrokerError::InvalidTopicPolicy(error.into()))?,
            ),
            _ if policy.is_some() => {
                return Err(BrokerError::InvalidTopicPolicy(
                    "topic policy is only accepted for CREATE or CONFIGURE".into(),
                ));
            }
            _ => None,
        };
        let _outbox_guard = if matches!(
            action,
            TopicManagementAction::Create | TopicManagementAction::Configure
        ) {
            Some(self.inner.outbox_moves.lock().await)
        } else {
            None
        };
        let broker = self.clone();
        let operation_id = operation_id.to_owned();
        let topic = topic.to_owned();
        let topic_after = topic.clone();
        let result = self
            .storage_task(move || {
                let _lifecycle = broker.inner.topic_lifecycle.lock();
                let fingerprint = serde_json::to_string(&("topic", &topic, action, policy))
                    .map_err(|error| BrokerError::InvalidRecord(error.to_string()))?;
                let pending_operation =
                    match broker.lookup_pending_operation(&operation_id, &fingerprint, &topic)? {
                        PendingLookup::Completed(result) => return Ok(result),
                        PendingLookup::Pending(id) => Some(id),
                        PendingLookup::New => None,
                    };
                if pending_operation.is_none()
                    && matches!(
                        action,
                        TopicManagementAction::Delete | TopicManagementAction::Tombstone
                    )
                {
                    valid_tombstone(tombstone_until_ms, false)?;
                }
                if pending_operation.is_none()
                    && matches!(
                        action,
                        TopicManagementAction::Pause
                            | TopicManagementAction::Unpause
                            | TopicManagementAction::Empty
                            | TopicManagementAction::Configure
                    )
                {
                    broker.topic(&topic)?;
                }
                let (replayed, operation_id) = match broker.prepare_or_resume_operation(
                    pending_operation,
                    &operation_id,
                    &fingerprint,
                    &topic,
                    expected_revision,
                )? {
                    PreparedOperation::Completed(result) => return Ok(result),
                    PreparedOperation::New(id) => (false, id),
                    PreparedOperation::Pending(id) => (true, id),
                };
                let mut changed = false;
                let action_result: Result<(), BrokerError> = (|| {
                    match action {
                        TopicManagementAction::Create => {
                            let existed = broker.inner.topics.read().contains_key(&topic);
                            let create_policy = (!existed).then(|| policy.unwrap_or_default());
                            let handle = broker
                                .get_or_create_topic_locked_with_policy(&topic, create_policy)?;
                            changed = !existed;
                            let _commit_gate = handle.commit_gate.lock();
                            let _channel_commit_gate = handle.channel_commit_gate.lock();
                            let mut state = handle.state.lock();
                            if let Some(explicit_policy) = policy {
                                changed |= handle.set_policy(&mut state, explicit_policy)?;
                            }
                            broker.replace_expiration_schedule_locked(&topic, &state)?;
                            drop(state);
                            let mut fences = broker.inner.fences.lock();
                            let pruned = fences.prune_expired(now_ms());
                            let cleared = fences.clear_topic(&topic);
                            if pruned || cleared {
                                fences.store(&broker.inner.fences_path)?;
                            }
                            changed |= cleared;
                        }
                        TopicManagementAction::Configure => {
                            let handle = broker.topic(&topic)?;
                            let _commit_gate = handle.commit_gate.lock();
                            let _channel_commit_gate = handle.channel_commit_gate.lock();
                            let mut state = handle.state.lock();
                            changed = handle.set_policy(
                                &mut state,
                                policy.expect("configure policy validated"),
                            )?;
                            broker.replace_expiration_schedule_locked(&topic, &state)?;
                        }
                        TopicManagementAction::Pause | TopicManagementAction::Unpause => {
                            let handle = broker.topic(&topic)?;
                            let _commit_gate = handle.commit_gate.lock();
                            let paused = action == TopicManagementAction::Pause;
                            handle.state.lock().set_paused(paused)?;
                            if !paused {
                                handle.signal();
                            }
                            changed = true;
                        }
                        TopicManagementAction::Empty => {
                            let handle = broker.topic(&topic)?;
                            let _commit_gate = handle.commit_gate.lock();
                            let _channel_commit_gate = handle.channel_commit_gate.lock();
                            handle.state.lock().empty_topic()?;
                            changed = true;
                        }
                        TopicManagementAction::Delete | TopicManagementAction::Tombstone => {
                            let until = valid_tombstone(tombstone_until_ms, replayed)?;
                            let mut fences = broker.inner.fences.lock();
                            let pruned = fences.prune_expired(now_ms());
                            let set = fences.set_topic(&topic, until);
                            if pruned || set {
                                fences.store(&broker.inner.fences_path)?;
                            }
                            changed |= set;
                            drop(fences);
                            if action == TopicManagementAction::Delete {
                                changed |= broker.delete_topic_locked(&topic)?;
                            }
                        }
                    }
                    Ok(())
                })();
                broker.finalize_management_operation(
                    &operation_id,
                    replayed,
                    changed,
                    action_result,
                )
            })
            .await?;
        if self
            .topic_policy(&topic_after)
            .is_ok_and(|value| value.delivery_mode == crate::model::DeliveryMode::TtlDiscard)
        {
            let directory = self.inner.config.data_path.join("dlq-outbox");
            let source_topic = topic_after.clone();
            self.storage_task(move || {
                crate::outbox::remove_source_topic(&directory, &source_topic)
            })
            .await?;
        }
        if matches!(
            action,
            TopicManagementAction::Create | TopicManagementAction::Configure
        ) {
            let _ = self.expire_topic_if_due(&topic_after).await?;
        }
        Ok(result)
    }

    pub async fn manage_channel(
        &self,
        command: ChannelManagementCommand<'_>,
    ) -> Result<ManagementResult, BrokerError> {
        let ChannelManagementCommand {
            operation_id,
            topic,
            channel,
            action,
            expected_revision,
            tombstone_until_ms,
            require_idle,
        } = command;
        validate_name(topic).map_err(|_| BrokerError::InvalidTopic)?;
        validate_channel(channel)?;
        let broker = self.clone();
        let operation_id = operation_id.to_owned();
        let topic = topic.to_owned();
        let channel = channel.to_owned();
        self.storage_task(move || {
            let _lifecycle = broker.inner.topic_lifecycle.lock();
            let fingerprint =
                serde_json::to_string(&("channel", &topic, &channel, action, require_idle))
                    .map_err(|error| BrokerError::InvalidRecord(error.to_string()))?;
            let pending_operation =
                match broker.lookup_pending_operation(&operation_id, &fingerprint, &topic)? {
                    PendingLookup::Completed(result) => return Ok(result),
                    PendingLookup::Pending(id) => Some(id),
                    PendingLookup::New => None,
                };
            if pending_operation.is_none()
                && matches!(
                    action,
                    ChannelManagementAction::Delete | ChannelManagementAction::Tombstone
                )
            {
                valid_tombstone(tombstone_until_ms, false)?;
            }
            if pending_operation.is_none()
                && matches!(
                    action,
                    ChannelManagementAction::Pause
                        | ChannelManagementAction::Unpause
                        | ChannelManagementAction::Empty
                )
            {
                let handle = broker.topic(&topic)?;
                if !handle
                    .state
                    .lock()
                    .channel_names()
                    .iter()
                    .any(|name| name == &channel)
                {
                    return Err(BrokerError::ChannelNotFound);
                }
            }
            let idle_handle = if action == ChannelManagementAction::Delete && require_idle {
                match broker.topic(&topic) {
                    Ok(handle) => Some(handle),
                    Err(BrokerError::TopicNotFound) if pending_operation.is_some() => None,
                    Err(error) => return Err(error),
                }
            } else {
                None
            };
            let _idle_commit_gate = idle_handle.as_ref().map(|handle| handle.commit_gate.lock());
            let _idle_channel_commit_gate = idle_handle
                .as_ref()
                .map(|handle| handle.channel_commit_gate.lock());
            let mut idle_state = idle_handle.as_ref().map(|handle| handle.state.lock());
            if let Some(topic_state) = idle_state.as_mut() {
                let channel_exists = topic_state
                    .channel_names()
                    .iter()
                    .any(|name| name == &channel);
                if !channel_exists && pending_operation.is_none() {
                    return Err(BrokerError::ChannelNotFound);
                }
                if channel_exists {
                    let (depth, in_flight, deferred) = topic_state.channel_counts(&channel)?;
                    if depth != 0 || in_flight != 0 || deferred != 0 {
                        return Err(BrokerError::ChannelNotIdle {
                            depth,
                            in_flight,
                            deferred,
                        });
                    }
                }
            }
            let (replayed, operation_id) = match broker.prepare_or_resume_operation(
                pending_operation,
                &operation_id,
                &fingerprint,
                &topic,
                expected_revision,
            )? {
                PreparedOperation::Completed(result) => return Ok(result),
                PreparedOperation::New(id) => (false, id),
                PreparedOperation::Pending(id) => (true, id),
            };
            if !replayed
                && action == ChannelManagementAction::Create
                && broker.inner.fences.lock().topic_blocked(&topic, now_ms())
            {
                broker.abort_management_operation(&operation_id)?;
                return Err(BrokerError::TopicTombstoned);
            }
            let mut changed = false;
            let action_result: Result<(), BrokerError> = (|| {
                match action {
                    ChannelManagementAction::Create => {
                        let handle = broker.get_or_create_topic_locked(&topic)?;
                        let _commit_gate = handle.commit_gate.lock();
                        let _channel_commit_gate = handle.channel_commit_gate.lock();
                        changed = handle
                            .state
                            .lock()
                            .create_channel(&channel, broker.inner.config.bootstrap_retention)?;
                        let mut fences = broker.inner.fences.lock();
                        let pruned = fences.prune_expired(now_ms());
                        let cleared = fences.clear_channel(&topic, &channel);
                        if pruned || cleared {
                            fences.store(&broker.inner.fences_path)?;
                        }
                        changed |= cleared;
                        handle.signal();
                    }
                    ChannelManagementAction::Pause | ChannelManagementAction::Unpause => {
                        let handle = broker.topic(&topic)?;
                        let _commit_gate = handle.commit_gate.lock();
                        let _channel_commit_gate = handle.channel_commit_gate.lock();
                        let paused = action == ChannelManagementAction::Pause;
                        handle.state.lock().set_channel_paused(&channel, paused)?;
                        if !paused {
                            handle.signal();
                        }
                        changed = true;
                    }
                    ChannelManagementAction::Empty => {
                        let handle = broker.topic(&topic)?;
                        let _commit_gate = handle.commit_gate.lock();
                        let _channel_commit_gate = handle.channel_commit_gate.lock();
                        handle.state.lock().empty_channel(&channel)?;
                        changed = true;
                    }
                    ChannelManagementAction::Delete | ChannelManagementAction::Tombstone => {
                        let until = valid_tombstone(tombstone_until_ms, replayed)?;
                        let apply_fence = |fences: &mut crate::management::FenceCatalog| -> Result<bool, BrokerError> {
                            let pruned = fences.prune_expired(now_ms());
                            let set = set_channel_fence(fences, &topic, &channel, until, require_idle);
                            if pruned || set {
                                fences.store(&broker.inner.fences_path)?;
                            }
                            Ok(set)
                        };
                        let delete_from_state = |topic_state: &mut crate::topic::Topic| -> Result<bool, BrokerError> {
                            if action == ChannelManagementAction::Delete
                                && topic_state.channel_names().iter().any(|name| name == &channel)
                            {
                                topic_state.delete_channel(&channel)?;
                                Ok(true)
                            } else {
                                Ok(false)
                            }
                        };
                        if let Some(mut topic_state) = idle_state.take() {
                            changed |= apply_fence(&mut broker.inner.fences.lock())?;
                            changed |= delete_from_state(&mut topic_state)?;
                        } else if let Ok(handle) = broker.topic(&topic) {
                            let _commit_gate = handle.commit_gate.lock();
                            let _channel_commit_gate = handle.channel_commit_gate.lock();
                            let mut topic_state = handle.state.lock();
                            changed |= apply_fence(&mut broker.inner.fences.lock())?;
                            changed |= delete_from_state(&mut topic_state)?;
                        } else {
                            changed |= apply_fence(&mut broker.inner.fences.lock())?;
                        }
                    }
                }
                Ok(())
            })();
            broker.finalize_management_operation(&operation_id, replayed, changed, action_result)
        })
        .await
    }

    pub(crate) fn ensure_management_access(
        &self,
        topic: &str,
        channel: Option<&str>,
    ) -> Result<(), BrokerError> {
        if !self.management_fences_ready() {
            return Err(BrokerError::ManagementUnavailable);
        }
        if self.inner.pending_management_ops.load(Ordering::Acquire) > 0
            && self.inner.management_ops.lock().blocks_topic(topic)
        {
            return Err(BrokerError::ManagementUnavailable);
        }
        if self.inner.active_fences.load(Ordering::Acquire) {
            let mut fences = self.inner.fences.lock();
            let now = now_ms();
            if fences.topic_blocked(topic, now) {
                return Err(BrokerError::TopicTombstoned);
            }
            if channel.is_some_and(|channel| fences.channel_blocked(topic, channel, now)) {
                return Err(BrokerError::ChannelTombstoned);
            }
            if !fences.has_active(now) {
                fences.prune_expired(now);
            }
        }
        Ok(())
    }

    fn lookup_pending_operation(
        &self,
        operation_id: &str,
        fingerprint: &str,
        topic: &str,
    ) -> Result<PendingLookup, BrokerError> {
        let operations = self.inner.management_ops.lock();
        match operations
            .lookup(operation_id, fingerprint)
            .map_err(operation_catalog_error)?
        {
            OperationLookup::Completed(result) => Ok(PendingLookup::Completed(result)),
            OperationLookup::Pending => Ok(PendingLookup::Pending(operation_id.to_owned())),
            OperationLookup::New => Ok(match operations.pending_id(topic, fingerprint) {
                Some(id) => PendingLookup::Pending(id),
                None => PendingLookup::New,
            }),
        }
    }

    fn prepare_or_resume_operation(
        &self,
        pending: Option<String>,
        operation_id: &str,
        fingerprint: &str,
        topic: &str,
        expected_revision: u64,
    ) -> Result<PreparedOperation, BrokerError> {
        match pending {
            Some(id) => {
                if id != operation_id {
                    // A recovering caller may adopt the same pending action with
                    // a new ID. Record both before execution so either can retry.
                    let mut operations = self.inner.management_ops.lock();
                    operations
                        .prepare(
                            &self.inner.management_ops_path,
                            operation_id,
                            fingerprint.to_owned(),
                            topic.to_owned(),
                        )
                        .map_err(operation_catalog_error)?;
                    self.inner
                        .pending_management_ops
                        .store(operations.pending_count(), Ordering::Release);
                }
                Ok(PreparedOperation::Pending(id))
            }
            None => self.prepare_management_operation(
                operation_id,
                fingerprint,
                topic,
                expected_revision,
            ),
        }
    }

    fn finalize_management_operation(
        &self,
        operation_id: &str,
        replayed: bool,
        changed: bool,
        action_result: Result<(), BrokerError>,
    ) -> Result<ManagementResult, BrokerError> {
        if let Err(error) = action_result {
            if !replayed && is_abortable_management_error(&error) {
                self.abort_management_operation(operation_id)?;
            }
            return Err(error);
        }
        if changed || replayed {
            self.bump_registry()?;
        }
        let result = ManagementResult {
            revision: self.registry_revision(),
            changed,
        };
        rustqueue_storage::crash_failpoint("management_after_action_before_complete");
        self.complete_management_operation(operation_id, result.clone())?;
        Ok(result)
    }

    fn check_revision(&self, expected: u64) -> Result<(), BrokerError> {
        let actual = self.registry_revision();
        if expected == actual {
            Ok(())
        } else {
            Err(BrokerError::RevisionConflict { expected, actual })
        }
    }

    fn prepare_management_operation(
        &self,
        operation_id: &str,
        fingerprint: &str,
        topic: &str,
        expected_revision: u64,
    ) -> Result<PreparedOperation, BrokerError> {
        let mut operations = self.inner.management_ops.lock();
        match operations
            .lookup(operation_id, fingerprint)
            .map_err(operation_catalog_error)?
        {
            OperationLookup::Completed(result) => Ok(PreparedOperation::Completed(result)),
            OperationLookup::Pending => Ok(PreparedOperation::Pending(operation_id.to_owned())),
            OperationLookup::New => {
                if let Some(pending_id) = operations.pending_id(topic, fingerprint) {
                    return Ok(PreparedOperation::Pending(pending_id));
                }
                if operations.blocks_topic(topic) {
                    return Err(BrokerError::OperationConflict);
                }
                self.check_revision(expected_revision)?;
                operations
                    .prepare(
                        &self.inner.management_ops_path,
                        operation_id,
                        fingerprint.to_owned(),
                        topic.to_owned(),
                    )
                    .map_err(operation_catalog_error)?;
                self.inner
                    .pending_management_ops
                    .store(operations.pending_count(), Ordering::Release);
                Ok(PreparedOperation::New(operation_id.to_owned()))
            }
        }
    }

    fn complete_management_operation(
        &self,
        operation_id: &str,
        result: ManagementResult,
    ) -> Result<(), BrokerError> {
        let mut operations = self.inner.management_ops.lock();
        operations.complete(&self.inner.management_ops_path, operation_id, result)?;
        self.inner
            .pending_management_ops
            .store(operations.pending_count(), Ordering::Release);
        Ok(())
    }

    fn abort_management_operation(&self, operation_id: &str) -> Result<(), BrokerError> {
        let mut operations = self.inner.management_ops.lock();
        operations.abort(&self.inner.management_ops_path, operation_id)?;
        self.inner
            .pending_management_ops
            .store(operations.pending_count(), Ordering::Release);
        Ok(())
    }
}

fn is_abortable_management_error(error: &BrokerError) -> bool {
    matches!(
        error,
        BrokerError::TopicLimit
            | BrokerError::TopicRetiring
            | BrokerError::ChannelLimit
            | BrokerError::TopicNotFound
            | BrokerError::ChannelNotFound
            | BrokerError::TopicTombstoned
            | BrokerError::ChannelTombstoned
            | BrokerError::ChannelNotIdle { .. }
            | BrokerError::InvalidTopicPolicy(_)
            | BrokerError::InvalidTombstone
    )
}

enum PendingLookup {
    Completed(ManagementResult),
    Pending(String),
    New,
}

enum PreparedOperation {
    New(String),
    Pending(String),
    Completed(ManagementResult),
}

fn valid_tombstone(value: Option<i64>, replayed: bool) -> Result<i64, BrokerError> {
    value
        .filter(|until| replayed || *until > now_ms())
        .ok_or(BrokerError::InvalidTombstone)
}

fn set_channel_fence(
    fences: &mut crate::management::FenceCatalog,
    topic: &str,
    channel: &str,
    until_ms: i64,
    local: bool,
) -> bool {
    if local {
        fences.set_local_channel(topic, channel, until_ms)
    } else {
        fences.set_channel(topic, channel, until_ms)
    }
}

fn operation_catalog_error(error: std::io::Error) -> BrokerError {
    if error.kind() == std::io::ErrorKind::InvalidInput {
        BrokerError::OperationConflict
    } else {
        BrokerError::Io(error)
    }
}
