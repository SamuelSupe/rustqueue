use proptest::prelude::*;
use rustqueue_storage::{Record, RecordHeader, RecordKind, SegmentLog, HEADER_LEN};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use tempfile::tempdir;

#[derive(Clone, Debug)]
enum LogOp {
    Append {
        payload: Vec<u8>,
        multipart: bool,
    },
    Seal {
        persist_index: bool,
    },
    Purge {
        through_offset: u64,
        retain_oldest: bool,
    },
    Truncate {
        drop_count: u64,
    },
    Reopen,
    Scrub,
}

fn log_op_strategy() -> impl Strategy<Value = LogOp> {
    prop_oneof![
        4 => (proptest::collection::vec(any::<u8>(), 1..128), any::<bool>())
            .prop_map(|(payload, multipart)| LogOp::Append { payload, multipart }),
        2 => any::<bool>().prop_map(|persist_index| LogOp::Seal { persist_index }),
        2 => (0u64..20, any::<bool>()).prop_map(|(through_offset, retain_oldest)| LogOp::Purge {
            through_offset,
            retain_oldest,
        }),
        1 => (1u64..6).prop_map(|drop_count| LogOp::Truncate { drop_count }),
        1 => Just(LogOp::Reopen),
        1 => Just(LogOp::Scrub),
    ]
}

fn record_kind_strategy() -> impl Strategy<Value = RecordKind> {
    prop_oneof![
        Just(RecordKind::PublishBatch),
        Just(RecordKind::EvictionGap),
        Just(RecordKind::Noop),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// Performance proof: crc32c_combine-based encode_with_payload_crc is bit-exact
    /// with full-payload encode across arbitrary multipart splits.
    #[test]
    fn prop_record_header_crc_combine_bit_exact(
        kind in record_kind_strategy(),
        flags in any::<u16>(),
        index in 1u64..1_000_000,
        timestamp_ns in any::<i64>(),
        message_id in any::<u64>(),
        available_at_ms in any::<i64>(),
        parts in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..96), 0..8),
    ) {
        let header = RecordHeader {
            kind,
            flags,
            index,
            timestamp_ns,
            message_id,
            available_at_ms,
        };
        let slices: Vec<&[u8]> = parts.iter().map(Vec::as_slice).collect();
        let expected = header.encode(&slices).unwrap();

        let mut combined_crc = 0u32;
        let mut total_len = 0usize;
        for part in &parts {
            let part_crc = crc32c::crc32c(part);
            combined_crc = if total_len == 0 {
                part_crc
            } else {
                crc32c::crc32c_combine(combined_crc, part_crc, part.len())
            };
            total_len += part.len();
        }
        let fast = header.encode_with_payload_crc(total_len, combined_crc).unwrap();
        prop_assert_eq!(fast, expected);
    }

    /// BUG-13, BUG-14, v0.8.1, v0.10.1: Randomized SegmentLog state machine checked against
    /// an exact BTreeMap<u64, Vec<u8>> oracle across append/seal/sidecar/purge/truncate/reopen/scrub.
    #[test]
    fn prop_segment_log_state_machine_oracle(ops in proptest::collection::vec(log_op_strategy(), 1..28)) {
        let dir = tempdir().unwrap();
        let mut log = SegmentLog::open(dir.path(), 512).unwrap();
        let mut oracle: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
        let mut next_index = 1u64;

        for op in ops {
            match op {
                LogOp::Append { payload, multipart } => {
                    let record = Record {
                        kind: RecordKind::Noop,
                        flags: 0,
                        index: next_index,
                        timestamp_ns: next_index as i64,
                        message_id: next_index,
                        available_at_ms: 0,
                        payload: payload.clone(),
                    };
                    let idx = if multipart && payload.len() >= 2 {
                        let split = payload.len() / 2;
                        let header = record.header();
                        let crc = crc32c::crc32c(&payload);
                        log.append_parts_with_crc(
                            header,
                            &[&payload[..split], &payload[split..]],
                            crc,
                            false,
                        )
                        .unwrap()
                        .index
                    } else {
                        log.append(record, false).unwrap()
                    };
                    prop_assert_eq!(idx, next_index);
                    oracle.insert(next_index, payload);
                    next_index += 1;
                }
                LogOp::Seal { persist_index } => {
                    let prev_path = log.current_segment_path().to_path_buf();
                    log.seal().unwrap();
                    if persist_index && log.record_index_range(&prev_path).is_some() {
                        log.persist_recovery_index(&prev_path, b"meta".to_vec()).unwrap();
                    }
                }
                LogOp::Purge { through_offset, retain_oldest } => {
                    let min_idx = oracle.keys().next().copied().unwrap_or(1);
                    let through = min_idx.saturating_add(through_offset);
                    let mut retained = BTreeSet::new();
                    if retain_oldest {
                        if let Some(first) = log.segment_paths().unwrap().into_iter().next() {
                            retained.insert(first);
                        }
                    }
                    let removed = log.purge_prefix_retaining(through, &retained).unwrap();
                    if removed > 0 {
                        // BUG-14 invariant: if records remain, first_index must advance strictly
                        // to the first remaining segment's start, never past retained records.
                        if let Some(first_remaining) = log.first_index() {
                            prop_assert!(first_remaining <= through.saturating_add(1));
                            oracle.retain(|&idx, _| idx >= first_remaining);
                        } else {
                            oracle.clear();
                        }
                    }
                    // Verify log.next_index() never skips or regresses past live records!
                    if let Some(&last_live) = oracle.keys().next_back() {
                        prop_assert_eq!(log.next_index(), last_live + 1);
                    } else {
                        next_index = log.next_index();
                    }
                }
                LogOp::Truncate { drop_count } => {
                    if let (Some(&first_live), Some(&last_live)) = (oracle.keys().next(), oracle.keys().next_back()) {
                        let from = last_live.saturating_add(1).saturating_sub(drop_count).max(first_live);
                        log.truncate_suffix(from).unwrap();
                        oracle.retain(|&idx, _| idx < from);
                        next_index = log.next_index();
                        if let Some(&new_last) = oracle.keys().next_back() {
                            prop_assert_eq!(next_index, new_last + 1);
                        }
                    }
                }
                LogOp::Reopen => {
                    let expected_next = log.next_index();
                    drop(log);
                    log = SegmentLog::open_with_start_index(dir.path(), 512, expected_next).unwrap();
                    let mut recovered = BTreeMap::new();
                    let mut last_idx = None;
                    for path in log.segment_paths().unwrap() {
                        log.visit_segment_records(&path, |loc, _header, _len, payload| {
                            if let Some(prev) = last_idx {
                                assert_eq!(loc.index, prev + 1, "record indices must be contiguous");
                            }
                            last_idx = Some(loc.index);
                            let mut buf = Vec::new();
                            payload.read_to_end(&mut buf).unwrap();
                            recovered.insert(loc.index, buf);
                            Ok(())
                        })
                        .unwrap();
                    }
                    prop_assert_eq!(&recovered, &oracle);
                    prop_assert_eq!(log.first_index(), oracle.keys().next().copied());
                    prop_assert_eq!(log.last_index(), oracle.keys().next_back().copied());
                }
                LogOp::Scrub => {
                    let checked = log.scrub().unwrap();
                    prop_assert_eq!(checked, oracle.len());
                }
            }

            // O(log N) location() lookup matches oracle on every live index
            for (&idx, expected_payload) in &oracle {
                let loc = log.location(idx).unwrap().expect("live index has location");
                prop_assert_eq!(loc.index, idx);
                let rec = log.read_location(&loc).unwrap();
                prop_assert_eq!(&rec.payload, expected_payload);
            }
        }
    }

    /// v0.8.1 & BUG-21: Partial tail truncation always repairs cleanly to prefix, while
    /// corrupting ANY byte of `.rqidx` 64-byte header always fails closed on scrub.
    #[test]
    fn prop_tail_truncation_repairs_and_sidecar_header_corruption_fails_closed(
        payloads in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 8..64), 3..8),
        cut_in_last in 1usize..HEADER_LEN + 8,
        corrupt_header_byte in 0usize..64,
    ) {
        // Part A: partial tail truncation repairs cleanly
        let dir = tempdir().unwrap();
        let mut log = SegmentLog::open(dir.path(), 64 * 1024).unwrap();
        for (i, payload) in payloads.iter().enumerate() {
            log.append(
                Record {
                    kind: RecordKind::Noop,
                    flags: 0,
                    index: 0,
                    timestamp_ns: (i + 1) as i64,
                    message_id: (i + 1) as u64,
                    available_at_ms: 0,
                    payload: payload.clone(),
                },
                false,
            )
            .unwrap();
        }
        let seg_path = log.current_segment_path().to_path_buf();
        drop(log);

        let full_len = fs::metadata(&seg_path).unwrap().len();
        let last_len = (HEADER_LEN + payloads.last().unwrap().len()) as u64;
        let cut = (cut_in_last as u64).min(last_len - 1).max(1);
        OpenOptions::new()
            .write(true)
            .open(&seg_path)
            .unwrap()
            .set_len(full_len - cut)
            .unwrap();

        let reopened = SegmentLog::open(dir.path(), 64 * 1024).unwrap();
        prop_assert_eq!(reopened.last_index(), Some((payloads.len() - 1) as u64));
        prop_assert!(reopened.recovery_report().truncated_bytes > 0);

        // Part B (BUG-21): corrupting ANY byte in `.rqidx` 64-byte header fails scrub!
        let dir2 = tempdir().unwrap();
        let mut log2 = SegmentLog::open(dir2.path(), 64 * 1024).unwrap();
        for (i, payload) in payloads.iter().enumerate() {
            log2.append(
                Record {
                    kind: RecordKind::Noop,
                    flags: 0,
                    index: 0,
                    timestamp_ns: (i + 1) as i64,
                    message_id: (i + 1) as u64,
                    available_at_ms: 0,
                    payload: payload.clone(),
                },
                false,
            )
            .unwrap();
        }
        let seg2 = log2.current_segment_path().to_path_buf();
        log2.seal().unwrap();
        log2.persist_recovery_index(&seg2, b"metadata".to_vec()).unwrap();
        let idx_path = seg2.with_extension("rqidx");
        let mut idx_bytes = fs::read(&idx_path).unwrap();
        idx_bytes[corrupt_header_byte] ^= 0x01;
        fs::write(&idx_path, idx_bytes).unwrap();
        prop_assert!(log2.scrub().is_err());
    }

    /// BUG-13: Non-contiguous record indices inside a segment are rejected even if CRC matches.
    #[test]
    fn prop_non_contiguous_record_index_rejected(
        gap in 1u64..1000,
        payload in proptest::collection::vec(any::<u8>(), 4..32),
    ) {
        let dir = tempdir().unwrap();
        let mut log = SegmentLog::open(dir.path(), 64 * 1024).unwrap();
        log.append(
            Record {
                kind: RecordKind::Noop,
                flags: 0,
                index: 0,
                timestamp_ns: 1,
                message_id: 1,
                available_at_ms: 0,
                payload: payload.clone(),
            },
            true,
        )
        .unwrap();
        let second_loc = log
            .append_at_with_location(
                Record {
                    kind: RecordKind::Noop,
                    flags: 0,
                    index: 2,
                    timestamp_ns: 2,
                    message_id: 2,
                    available_at_ms: 0,
                    payload: payload.clone(),
                },
                true,
            )
            .unwrap();
        let seg_path = log.current_segment_path().to_path_buf();
        drop(log);

        let bad_record = Record {
            kind: RecordKind::Noop,
            flags: 0,
            index: 2 + gap,
            timestamp_ns: 2,
            message_id: 2,
            available_at_ms: 0,
            payload,
        };
        let encoded = bad_record.encode().unwrap();
        let mut file = OpenOptions::new().write(true).open(&seg_path).unwrap();
        file.seek(SeekFrom::Start(second_loc.offset)).unwrap();
        file.write_all(&encoded).unwrap();
        file.sync_all().unwrap();

        prop_assert!(SegmentLog::open(dir.path(), 64 * 1024).is_err());
    }
}
