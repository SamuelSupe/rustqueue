use crate::batch;
use crate::channel::{ChannelCommand, ChannelState, MessageAvailability, NextCandidate};
use crate::channel_store::ChannelStore;
use crate::management::ManagementResult;
use crate::management_ops::{OperationCatalog, OperationLookup};
use crate::model::MessageMeta;
use crate::outbox::{self, OutboxEntry};
use crate::topic::index::MessageIndex;
use crate::topic::index_cache::MessageIndexCache;
use bytes::Bytes;
use proptest::prelude::*;
use rustqueue_storage::PayloadRef;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;

#[derive(Clone, Debug)]
enum ChanOp {
    Publish {
        delay_ms: i64,
    },
    Reserve {
        now_delta_ms: i64,
    },
    Finish {
        idx: usize,
        stale_token: bool,
    },
    Requeue {
        idx: usize,
        delay_ms: i64,
        stale_token: bool,
    },
    Touch {
        idx: usize,
        stale_token: bool,
    },
    Release {
        idx: usize,
    },
    Cancel {
        idx: usize,
    },
    Empty {
        through_offset: u64,
    },
    Evict {
        through_offset: u64,
    },
    SetPaused(bool),
    SetAbsentGap {
        start_offset: u64,
        len: u64,
    },
    CheckpointReload,
    ReplayStaleRequeue {
        pos: u64,
        available_at_ms: i64,
        attempts: u16,
    },
    ClockStep {
        delta_ms: i64,
    },
}

fn chan_op_strategy() -> impl Strategy<Value = ChanOp> {
    prop_oneof![
        4 => prop_oneof![Just(0i64), 1i64..500].prop_map(|delay_ms| ChanOp::Publish { delay_ms }),
        5 => (-100i64..300).prop_map(|now_delta_ms| ChanOp::Reserve { now_delta_ms }),
        4 => (0usize..16, any::<bool>()).prop_map(|(idx, stale_token)| ChanOp::Finish { idx, stale_token }),
        3 => (0usize..16, 0i64..400, any::<bool>()).prop_map(|(idx, delay_ms, stale_token)| ChanOp::Requeue { idx, delay_ms, stale_token }),
        2 => (0usize..16, any::<bool>()).prop_map(|(idx, stale_token)| ChanOp::Touch { idx, stale_token }),
        2 => (0usize..16).prop_map(|idx| ChanOp::Release { idx }),
        1 => (0usize..16).prop_map(|idx| ChanOp::Cancel { idx }),
        2 => (0u64..12).prop_map(|through_offset| ChanOp::Empty { through_offset }),
        2 => (0u64..12).prop_map(|through_offset| ChanOp::Evict { through_offset }),
        1 => any::<bool>().prop_map(ChanOp::SetPaused),
        1 => (1u64..8, 1u64..3).prop_map(|(start_offset, len)| ChanOp::SetAbsentGap { start_offset, len }),
        2 => Just(ChanOp::CheckpointReload),
        2 => (1u64..20, 0i64..2000, 1u16..10).prop_map(|(pos, available_at_ms, attempts)| {
            ChanOp::ReplayStaleRequeue { pos, available_at_ms, attempts }
        }),
        2 => (-50i64..200).prop_map(|delta_ms| ChanOp::ClockStep { delta_ms }),
    ]
}

fn assert_channel_invariants(
    state: &ChannelState,
    absent_ranges: &[(u64, u64)],
    last_position: u64,
    now_ms: i64,
    live: &[(u64, u64, u64)],
) {
    let floor = state.ack_floor_position;
    let next = floor.saturating_add(1);

    // BUG-4 & v0.10.1: ack_floor is maximally compacted; ack_floor + 1 is never in acknowledged
    // and never covered by absent_ranges (unless u64::MAX).
    assert!(
        !state.acknowledged.contains(&next),
        "ack_floor+1 ({next}) must be compacted out of acknowledged"
    );
    assert!(
        !absent_ranges.iter().any(|&(s, e)| next >= s && next <= e),
        "ack_floor+1 ({next}) must be compacted across absent_ranges {absent_ranges:?}"
    );
    for &ack_pos in &state.acknowledged {
        assert!(
            ack_pos > floor,
            "acknowledged {ack_pos} must exceed ack_floor {floor}"
        );
        assert!(
            !state.requeued_until.contains_key(&ack_pos),
            "acknowledged {ack_pos} must not remain in requeued_until"
        );
    }
    for &req_pos in state.requeued_until.keys() {
        assert!(
            req_pos > floor && !state.acknowledged.contains(&req_pos),
            "requeued_until {req_pos} must not be acknowledged (floor={floor})"
        );
    }

    // Stats must stay bounded and never underflow even with backwards clock jumps
    let stats = state.stats(last_position, 0, now_ms);
    assert!(stats.ack_cursor == floor);
    assert!(stats.depth <= last_position.saturating_sub(floor));
    assert!(stats.in_flight_count <= last_position.saturating_sub(floor));
    assert_eq!(stats.in_flight_count, live.len() as u64);
    for &(position, id, token) in live {
        assert_eq!(
            state.in_flight_position_with_token(id, token),
            Some(position)
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    /// Comprehensive ChannelState state-machine property test covering:
    /// - BUG-4: Empty/Evict advance_ack_floor compaction + stale deferred_scan clearing
    /// - BUG-5: Requeue WAL replay idempotence (never resurrects acked pos, monotonic attempts/requeue_count)
    /// - BUG-18: set_absent_ranges with non-overlapping in_flight
    /// - v0.8.1: Per-delivery generation tokens reject stale FIN/REQ/TOUCH
    /// - v0.8.3: Ordered deadline index consistency
    /// - v0.10.1/v0.11.1: DPUB deferred_scan & future REQ handling across backwards clock jumps
    #[test]
    fn prop_channel_state_machine_all_invariants(
        ops in proptest::collection::vec(chan_op_strategy(), 1..60),
        max_ack_gap in 4usize..32,
    ) {
        let mut state = ChannelState::new("workers".into(), 0, false, max_ack_gap);
        let mut now_ms = 1_000i64;
        let mut last_position = 0u64;
        let mut msg_available: BTreeMap<u64, i64> = BTreeMap::new();
        let mut absent: Vec<(u64, u64)> = Vec::new();
        // Track (position, id, token) for live and historical deliveries (to test stale tokens!)
        let mut live: Vec<(u64, u64, u64)> = Vec::new();
        let mut stale_tokens: Vec<(u64, u64, u64)> = Vec::new();

        for op in ops {
            match op {
                ChanOp::Publish { delay_ms } => {
                    last_position += 1;
                    msg_available.insert(last_position, now_ms.saturating_add(delay_ms));
                }
                ChanOp::Reserve { now_delta_ms } => {
                    now_ms = now_ms.saturating_add(now_delta_ms).max(0);
                    if let NextCandidate::Ready(pos) = state.next_candidate::<u64, ()>(now_ms, last_position, |p| {
                        if absent.iter().any(|&(s, e)| p >= s && p <= e) {
                            MessageAvailability::Absent
                        } else if let Some(&avail) = msg_available.get(&p) {
                            MessageAvailability::Ready(avail, p)
                        } else {
                            MessageAvailability::Absent
                        }
                    }) {
                        let id = pos * 10;
                        let (token, _attempts) = state.reserve(pos, id, Duration::from_secs(30));
                        // All generation tokens must be globally unique
                        prop_assert!(!live.iter().any(|&(_, _, t)| t == token));
                        prop_assert!(!stale_tokens.iter().any(|&(_, _, t)| t == token));
                        live.push((pos, id, token));
                    }
                }
                ChanOp::Finish { idx, stale_token } => {
                    if stale_token {
                        if !stale_tokens.is_empty() {
                            let (_, id, old_token) = stale_tokens[idx % stale_tokens.len()];
                            // v0.8.1: stale token must NEVER match an active delivery
                            prop_assert_eq!(state.in_flight_position_with_token(id, old_token), None);
                        }
                    } else if !live.is_empty() {
                        let slot = idx % live.len();
                        let (pos, id, token) = live.remove(slot);
                        prop_assert_eq!(state.in_flight_position_with_token(id, token), Some(pos));
                        state.apply(&ChannelCommand::Finish { position: pos, message_id: id });
                        stale_tokens.push((pos, id, token));
                    }
                }
                ChanOp::Requeue { idx, delay_ms, stale_token } => {
                    if stale_token {
                        if !stale_tokens.is_empty() {
                            let (_, id, old_token) = stale_tokens[idx % stale_tokens.len()];
                            prop_assert_eq!(state.in_flight_position_with_token(id, old_token), None);
                        }
                    } else if !live.is_empty() {
                        let slot = idx % live.len();
                        let (pos, id, token) = live.remove(slot);
                        let attempts = state.delivery_attempts(pos);
                        let count = state.next_requeue_count();
                        state.apply(&ChannelCommand::Requeue {
                            position: pos,
                            message_id: id,
                            available_at_ms: now_ms.saturating_add(delay_ms),
                            attempts,
                            cumulative_count: Some(count),
                        });
                        stale_tokens.push((pos, id, token));
                    }
                }
                ChanOp::Touch { idx, stale_token } => {
                    if stale_token {
                        if !stale_tokens.is_empty() {
                            let (_, id, old_token) = stale_tokens[idx % stale_tokens.len()];
                            prop_assert_eq!(state.in_flight_position_with_token(id, old_token), None);
                        }
                    } else if !live.is_empty() {
                        let (pos, _, _) = live[idx % live.len()];
                        prop_assert!(state.touch(pos, Duration::from_secs(60)));
                    }
                }
                ChanOp::Release { idx } => {
                    if !live.is_empty() {
                        let (pos, id, token) = live.remove(idx % live.len());
                        state.release(pos);
                        stale_tokens.push((pos, id, token));
                    }
                }
                ChanOp::Cancel { idx } => {
                    if !live.is_empty() {
                        let (pos, id, token) = live.remove(idx % live.len());
                        state.cancel(pos, token);
                        stale_tokens.push((pos, id, token));
                    }
                }
                ChanOp::Empty { through_offset } => {
                    let through = state.ack_floor_position.saturating_add(through_offset).min(last_position);
                    state.apply(&ChannelCommand::Empty { through_position: through });
                    stale_tokens.extend(live.extract_if(.., |entry| entry.0 <= through));
                }
                ChanOp::Evict { through_offset } => {
                    let through = state.ack_floor_position.saturating_add(through_offset).min(last_position);
                    state.apply(&ChannelCommand::Evict { through_position: through });
                    stale_tokens.extend(live.extract_if(.., |entry| entry.0 <= through));
                }
                ChanOp::SetPaused(paused) => {
                    state.apply(&ChannelCommand::Pause { paused });
                }
                ChanOp::SetAbsentGap { start_offset, len } => {
                    // Insert a non-overlapping absent range strictly outside in_flight (BUG-18!)
                    let start = state.ack_floor_position.saturating_add(start_offset);
                    let end = start.saturating_add(len - 1);
                    let overlaps_in_flight = live.iter().any(|&(p, _, _)| p >= start && p <= end);
                    let overlaps_existing = absent.iter().any(|&(s, e)| start <= e.saturating_add(1) && end.saturating_add(1) >= s);
                    if !overlaps_in_flight && !overlaps_existing && end <= last_position {
                        for p in start..=end {
                            msg_available.remove(&p);
                        }
                        absent.push((start, end));
                        absent.sort_unstable();
                        state.set_absent_ranges(Arc::from(absent.clone()));
                    }
                }
                ChanOp::CheckpointReload => {
                    let before_floor = state.ack_floor_position;
                    let before_acks = state.acknowledged.clone();
                    let before_req = state.requeued_until.clone();
                    let before_paused = state.paused;
                    let before_live_attempts: Vec<_> = live
                        .iter()
                        .map(|&(pos, _, _)| (pos, state.delivery_attempts(pos)))
                        .collect();
                    let cp = state.checkpoint();
                    for &(pos, attempts) in &before_live_attempts {
                        prop_assert_eq!(
                            cp.attempts.get(&pos).copied().unwrap_or(0),
                            attempts.saturating_sub(1)
                        );
                    }
                    state = ChannelState::from_checkpoint(cp, max_ack_gap).unwrap();
                    state.set_absent_ranges(Arc::from(absent.clone()));
                    stale_tokens.append(&mut live); // restart releases volatile in-flight leases
                    prop_assert!(state.ack_floor_position >= before_floor);
                    if state.ack_floor_position == before_floor {
                        prop_assert_eq!(&state.acknowledged, &before_acks);
                        prop_assert_eq!(&state.requeued_until, &before_req);
                    }
                    prop_assert_eq!(state.paused, before_paused);
                }
                ChanOp::ReplayStaleRequeue { pos, available_at_ms, attempts } => {
                    // BUG-5: Replaying a Requeue WAL record on an already-acknowledged position
                    // must NEVER resurrect it or regress attempts/requeue_count.
                    let already_acked = pos <= state.ack_floor_position || state.acknowledged.contains(&pos);
                    let attempts_before = state.delivery_attempts(pos);
                    let count_before = state.next_requeue_count();
                    state.apply(&ChannelCommand::Requeue {
                        position: pos,
                        message_id: pos * 10,
                        available_at_ms,
                        attempts,
                        cumulative_count: Some(count_before.saturating_sub(1)),
                    });
                    // An absolute REQ ends the current delivery even when its
                    // cumulative counter has already been applied.
                    stale_tokens.extend(live.extract_if(.., |entry| entry.0 == pos));
                    if already_acked {
                        prop_assert!(!state.is_unacknowledged(pos));
                        prop_assert!(!state.requeued_until.contains_key(&pos));
                    } else {
                        prop_assert!(state.delivery_attempts(pos) >= attempts_before);
                    }
                    prop_assert!(state.next_requeue_count() >= count_before);
                    // Topic recovery installs known gaps after replaying the WAL.
                    // A record for a missing position cannot survive that step.
                    if absent.iter().any(|&(start, end)| (start..=end).contains(&pos)) {
                        state.set_absent_ranges(Arc::from(absent.clone()));
                        prop_assert!(!state.requeued_until.contains_key(&pos));
                        prop_assert_eq!(state.delivery_attempts(pos), 0);
                    }
                }
                ChanOp::ClockStep { delta_ms } => {
                    now_ms = now_ms.saturating_add(delta_ms).max(0);
                }
            }
            assert_channel_invariants(&state, &absent, last_position, now_ms, &live);
        }

        // Q-1 liveness invariant: once unpaused, all in-flight leases released, and time
        // advanced past every deferred/requeued deadline, every surviving message up to
        // last_position must be deliverable and drainable to ack_floor >= last_position.
        state.apply(&ChannelCommand::Pause { paused: false });
        state.release_all();
        live.clear();
        let mut drain_now = now_ms;
        if let Some(&max_avail) = msg_available.values().max() {
            drain_now = drain_now.max(max_avail);
        }
        if let Some(&max_req) = state.requeued_until.values().max() {
            drain_now = drain_now.max(max_req);
        }
        for _ in 0..last_position.saturating_add(64) {
            match state.next_candidate::<u64, ()>(drain_now, last_position, |p| {
                if absent.iter().any(|&(s, e)| p >= s && p <= e) {
                    MessageAvailability::Absent
                } else if let Some(&avail) = msg_available.get(&p) {
                    MessageAvailability::Ready(avail, p)
                } else {
                    MessageAvailability::Absent
                }
            }) {
                NextCandidate::Ready(pos) => {
                    let id = pos * 10;
                    state.reserve(pos, id, Duration::from_secs(30));
                    state.apply(&ChannelCommand::Finish {
                        position: pos,
                        message_id: id,
                    });
                }
                NextCandidate::None | NextCandidate::Load(()) => break,
            }
        }
        prop_assert!(state.ack_floor_position >= last_position);
        prop_assert_eq!(state.stats(last_position, 0, drain_now).depth, 0);
    }

    /// BUG-6 & v0.10.1: Streaming WAL recovery handles arbitrarily large WAL histories past
    /// CHECKPOINT_INTERVAL without tripping a hard command-count wall.
    #[test]
    fn prop_channel_store_streaming_wal_recovery(
        extra_commands in 1usize..64,
        pause_flips in proptest::collection::vec(any::<bool>(), 1..16),
    ) {
        let dir = tempdir().unwrap();
        let mut state = ChannelState::new("workers".into(), 0, false, 64);
        let mut store = ChannelStore::create(dir.path(), &state).unwrap();
        // Write > 8,192 commands (CHECKPOINT_INTERVAL) directly via append_buffered without checkpointing
        let total = 8_192 + extra_commands;
        for pos in 1..=total as u64 {
            let cmd = ChannelCommand::Finish { position: pos, message_id: pos };
            state.apply(&cmd);
            store.append_buffered(&cmd).unwrap();
        }
        for paused in pause_flips {
            let cmd = ChannelCommand::Pause { paused };
            state.apply(&cmd);
            store.append_buffered(&cmd).unwrap();
        }
        store.sync().unwrap();
        let cp_path = dir.path().join(format!("{}.checkpoint", hex::encode(b"workers")));
        drop(store);

        let (recovered, _) = ChannelStore::open(&cp_path, 64).unwrap();
        prop_assert_eq!(recovered.ack_floor_position, state.ack_floor_position);
        prop_assert_eq!(recovered.paused, state.paused);
    }

    /// BUG-21 & Performance proof: EncodedBatch payload_crc32c() via crc32c_combine is bit-exact
    /// with full materialized CRC, and position/ID overflow is cleanly rejected.
    #[test]
    fn prop_batch_encode_crc_and_overflow_safety(
        first_position in 1u64..10_000,
        first_id in 1u64..10_000,
        bodies in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 1..64), 1..16),
    ) {
        let bytes_bodies: Vec<Bytes> = bodies.into_iter().map(Bytes::from).collect();
        let encoded = batch::encode(first_position, first_id, &bytes_bodies).unwrap();
        let mut flat = Vec::new();
        for part in encoded.parts() {
            flat.extend_from_slice(part);
        }
        prop_assert_eq!(encoded.payload_crc32c(), crc32c::crc32c(&flat));

        // Overflow at u64::MAX must return InvalidRecord rather than wrap/panic
        if bytes_bodies.len() >= 2 {
            prop_assert!(batch::encode(u64::MAX, 1, &bytes_bodies).is_err());
            prop_assert!(batch::encode(1, u64::MAX, &bytes_bodies).is_err());
        }
    }

    /// v0.8.1: Fan-out outbox filenames never collide on delimiter boundaries and roundtrip cleanly.
    #[test]
    fn prop_outbox_fanout_isolation_and_roundtrip(
        topic_a in "[a-z0-9_.-]{1,16}",
        chan_a in "[a-z0-9_.-]{1,16}",
        topic_b in "[a-z0-9_.-]{1,16}",
        chan_b in "[a-z0-9_.-]{1,16}",
        msg_id in 1u64..10_000,
        body in proptest::collection::vec(any::<u8>(), 1..256),
    ) {
        prop_assume!((&topic_a, &chan_a) != (&topic_b, &chan_b));
        let dir = tempdir().unwrap();
        let e1 = OutboxEntry {
            source_topic: topic_a.clone(),
            source_channel: chan_a.clone(),
            message_id: msg_id,
            target_topic: format!("{topic_a}.DLQ"),
            body: Bytes::from(body.clone()),
        };
        let e2 = OutboxEntry {
            source_topic: topic_b.clone(),
            source_channel: chan_b.clone(),
            message_id: msg_id,
            target_topic: format!("{topic_b}.DLQ"),
            body: Bytes::from(body.clone()),
        };
        let p1 = outbox::store(dir.path(), &e1).unwrap();
        let p2 = outbox::store(dir.path(), &e2).unwrap();
        prop_assert_ne!(&p1, &p2);

        let l1 = outbox::load(&p1).unwrap();
        let l2 = outbox::load(&p2).unwrap();
        prop_assert_eq!(l1.source_topic, e1.source_topic);
        prop_assert_eq!(l1.source_channel, e1.source_channel);
        prop_assert_eq!(l1.body, e1.body);
        prop_assert_eq!(l2.source_topic, e2.source_topic);
        prop_assert_eq!(l2.source_channel, e2.source_channel);
        prop_assert_eq!(l2.body, e2.body);
    }

    /// BUG-3: OperationCatalog pending_count & blocks_topic stay conserved across
    /// prepare/complete/abort/reopen, and aborted ops never wedge a topic.
    #[test]
    fn prop_operation_catalog_pending_conservation(
        ops in proptest::collection::vec((0u8..3, 0usize..4, 0usize..6), 1..30),
    ) {
        let dir = tempdir().unwrap();
        let (path, mut catalog) = OperationCatalog::load(dir.path()).unwrap();
        let mut oracle_pending: BTreeMap<String, String> = BTreeMap::new(); // op_id -> topic
        let mut oracle_completed: BTreeSet<String> = BTreeSet::new();

        for (kind, topic_idx, op_idx) in ops {
            let topic = format!("topic-{topic_idx}");
            let op_id = format!("operation-{topic_idx:02}-{op_idx:08}");
            let fp = format!("fp-{topic}-{op_id}");
            match kind {
                0 => {
                    // Prepare if new
                    if !oracle_pending.contains_key(&op_id) && !oracle_completed.contains(&op_id) {
                        catalog.prepare(&path, &op_id, fp, topic.clone()).unwrap();
                        oracle_pending.insert(op_id, topic);
                    }
                }
                1 => {
                    // Complete if pending
                    if oracle_pending.remove(&op_id).is_some() {
                        catalog
                            .complete(&path, &op_id, ManagementResult { revision: 1, changed: true })
                            .unwrap();
                        oracle_completed.insert(op_id);
                    }
                }
                _ => {
                    // Abort if pending (BUG-3 rollback!)
                    if oracle_pending.remove(&op_id).is_some() {
                        catalog.abort(&path, &op_id).unwrap();
                        prop_assert!(matches!(catalog.lookup(&op_id, &fp).unwrap(), OperationLookup::New));
                    }
                }
            }
            prop_assert_eq!(catalog.pending_count(), oracle_pending.len());
            for t in 0..4 {
                let name = format!("topic-{t}");
                let expected_blocked = oracle_pending.values().any(|v| v == &name);
                prop_assert_eq!(catalog.blocks_topic(&name), expected_blocked);
            }
        }

        // Reopen from disk and verify exact conservation
        let (_, reopened) = OperationCatalog::load(dir.path()).unwrap();
        prop_assert_eq!(reopened.pending_count(), oracle_pending.len());
        for t in 0..4 {
            let name = format!("topic-{t}");
            let expected_blocked = oracle_pending.values().any(|v| v == &name);
            prop_assert_eq!(reopened.blocks_topic(&name), expected_blocked);
        }
    }

    /// BUG-10 & BUG-21: MessageIndex::recover_active enforces contiguous positions,
    /// and retain_from_ids respects exact ID presence across active records.
    #[test]
    fn prop_message_index_retain_from_ids_and_gaps(
        id_base in 100u64..1000,
        count in 2usize..32,
        gap in 0u64..10,
        query_id in 0u64..1200,
    ) {
        let cache = MessageIndexCache::new(
            1024 * 1024,
            1,
            16,
            Arc::new(std::sync::atomic::AtomicBool::new(true)),
        ).unwrap();
        let seg = Arc::new(PathBuf::from("00000000000000000001.seg"));
        let make_meta = |i: u64, pos: u64| MessageMeta {
            position: pos,
            id: id_base + i * 2,
            timestamp_ns: (i + 1) as i64 * 1_000,
            available_at_ms: 0,
            log_index: i + 1,
            payload: PayloadRef {
                path: Arc::clone(&seg),
                offset: i * 16,
                len: 8,
                crc32c: 0,
            },
        };

        if gap > 0 {
            let mut bad_index = MessageIndex::new(Arc::clone(&cache));
            let bad_metas: Vec<_> = (0..count as u64)
                .map(|i| {
                    let pos = if i < (count as u64) / 2 { i + 1 } else { i + 1 + gap };
                    make_meta(i, pos)
                })
                .collect();
            prop_assert!(bad_index.recover_active(bad_metas).is_err());
        }

        let mut index = MessageIndex::new(cache);
        let metas: Vec<_> = (0..count as u64).map(|i| make_meta(i, i + 1)).collect();
        let next_pos = count as u64 + 1;
        index.recover_active(metas.clone()).unwrap();

        let ids = BTreeSet::from([query_id]);
        let retain = index.retain_from_ids(&ids, next_pos);
        if let Some(found) = metas.iter().find(|m| m.id == query_id) {
            prop_assert_eq!(retain, found.position);
        } else {
            prop_assert_eq!(retain, next_pos);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]

    /// BUG-10 & BUG-21 across real sealed segments with a middle-segment gap:
    /// - retain_from_ids must check `id >= segment.first_id` so an ID in a purged gap
    ///   never falsely pins the next sealed segment.
    /// - eviction_range must return exact retained count (n1 + n3), NOT (last - first + 1).
    /// - position_gaps must report the exact missing middle range.
    #[test]
    fn prop_message_index_sealed_gap_retain_and_eviction(
        n1 in 1u64..5,
        n2 in 1u64..5,
        n3 in 1u64..5,
        id_base in 100u64..500,
    ) {
        let dir = tempdir().unwrap();
        let mut log = rustqueue_storage::SegmentLog::open(dir.path(), 1).unwrap();
        let cache = MessageIndexCache::new(
            1024 * 1024,
            1,
            16,
            Arc::new(std::sync::atomic::AtomicBool::new(true)),
        ).unwrap();
        let mut index = MessageIndex::new(cache);

        let mut seg_paths = Vec::new();
        let mut pos = 0u64;
        let mut id = id_base;
        let mut log_idx = 0u64;
        let mut seg_ranges = Vec::new();

        for cnt in [n1, n2, n3] {
            log_idx += 1;
            let rec = rustqueue_storage::Record {
                kind: rustqueue_storage::RecordKind::PublishBatch,
                flags: 0,
                index: log_idx,
                timestamp_ns: (log_idx as i64) * 1_000,
                message_id: 0,
                available_at_ms: 0,
                payload: vec![b'x'; 8],
            };
            let _ = log.append(rec, true).unwrap();
            let path = log.current_segment_path().to_path_buf();
            let seg_arc = Arc::new(path.clone());
            seg_paths.push(path);
            let mut metas = Vec::new();
            let first_pos = pos + 1;
            let first_id = id;
            for j in 0..cnt {
                pos += 1;
                let this_id = id;
                id += 2;
                metas.push(MessageMeta {
                    position: pos,
                    id: this_id,
                    timestamp_ns: (pos as i64) * 1_000,
                    available_at_ms: 0,
                    log_index: log_idx,
                    payload: PayloadRef {
                        path: Arc::clone(&seg_arc),
                        offset: j * 8,
                        len: 8,
                        crc32c: 0,
                    },
                });
            }
            seg_ranges.push((first_pos, pos, first_id, id - 2, log_idx));
            index.recover_active(metas).unwrap();
        }
        // Append one more record so seg_paths[2] rotates out of current_path
        log_idx += 1;
        let tail_rec = rustqueue_storage::Record {
            kind: rustqueue_storage::RecordKind::PublishBatch,
            flags: 0,
            index: log_idx,
            timestamp_ns: (log_idx as i64) * 1_000,
            message_id: 0,
            available_at_ms: 0,
            payload: vec![b'y'; 8],
        };
        let _ = log.append(tail_rec, true).unwrap();

        for path in &seg_paths {
            log.persist_recovery_index(path, Vec::new()).unwrap();
            let meta_ref = log.recovery_metadata_ref(path).unwrap();
            index.seal_path(path, meta_ref).unwrap();
        }

        // Remove the middle segment to create a real position + ID gap
        let existing: BTreeSet<PathBuf> = [seg_paths[0].clone(), seg_paths[2].clone()].into();
        index.remove_missing_paths(&existing);

        let next_pos = pos + 1;
        let (s1_first, _, s1_first_id, s1_last_id, _) = seg_ranges[0];
        let (s2_first, s2_last, s2_first_id, s2_last_id, _) = seg_ranges[1];
        let (s3_first, s3_last, s3_first_id, _, s3_log_idx) = seg_ranges[2];

        // BUG-10: IDs strictly inside the deleted gap or below s1_first_id must NOT match seg3 or seg1
        for gap_id in [s1_first_id - 1, s2_first_id, s2_last_id] {
            let ids = BTreeSet::from([gap_id]);
            prop_assert_eq!(index.retain_from_ids(&ids, next_pos), next_pos);
        }
        prop_assert_eq!(index.retain_from_ids(&BTreeSet::from([s1_last_id]), next_pos), s1_first);
        prop_assert_eq!(index.retain_from_ids(&BTreeSet::from([s3_first_id]), next_pos), s3_first);

        // BUG-21: eviction_range across gap returns exact retained count (n1 + n3), NOT (s3_last - s1_first + 1)
        let evict = index.eviction_range(s3_log_idx).unwrap();
        prop_assert_eq!(evict, (s1_first, s3_last, n1 + n3));

        // position_gaps must report the exact deleted middle segment
        prop_assert_eq!(index.position_gaps(s3_last), vec![(s2_first, s2_last)]);
    }
}
