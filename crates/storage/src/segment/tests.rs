use super::*;
use crate::RecordKind;
use std::io::{Seek, SeekFrom, Write};
use tempfile::tempdir;

fn record(index: u64, payload: &[u8]) -> Record {
    Record {
        kind: RecordKind::PublishBatch,
        flags: 0,
        index,
        timestamp_ns: 1,
        message_id: index,
        available_at_ms: 0,
        payload: payload.to_vec(),
    }
}

#[test]
fn appends_rotates_and_recovers() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    log.append(record(0, &[1; 20]), true).unwrap();
    log.append(record(0, &[2; 20]), true).unwrap();
    assert_eq!(log.segment_paths().unwrap().len(), 2);
    drop(log);

    let log = SegmentLog::open(directory.path(), 100).unwrap();
    assert_eq!(log.last_index(), Some(2));
    assert_eq!(log.read(2).unwrap().unwrap().payload, vec![2; 20]);
}

#[test]
fn multipart_append_preserves_the_record_wire_format() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 4096).unwrap();
    let header = RecordHeader {
        kind: RecordKind::PublishBatch,
        flags: 0,
        index: 1,
        timestamp_ns: 7,
        message_id: 9,
        available_at_ms: 11,
    };
    let location = log
        .append_parts_at_with_location(header, &[b"one", b"two"], true)
        .unwrap();
    let record = log.read_location(&location).unwrap();
    assert_eq!(record.payload, b"onetwo");
    assert_eq!(record.timestamp_ns, 7);
    assert_eq!(record.message_id, 9);
}

#[test]
fn sealed_segments_recover_from_the_sidecar_index() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 128 * 1024).unwrap();
    for _ in 0..1024 {
        log.append(record(0, &[1; 20]), false).unwrap();
    }
    log.seal().unwrap();
    log.append(record(0, &[2; 20]), true).unwrap();
    let sealed = log.segment_paths().unwrap()[0].clone();
    log.persist_recovery_index(&sealed, b"queue-metadata".to_vec())
        .unwrap();
    assert!(
        log.resident_records.capacity() <= 4,
        "sealed records retain capacity for {} locations with only {} active location(s)",
        log.resident_records.capacity(),
        log.resident_records.len(),
    );
    drop(log);

    let log = SegmentLog::open(directory.path(), 128 * 1024).unwrap();
    assert_eq!(log.recovery_report().indexed_records, 1024);
    assert_eq!(log.recovery_report().scanned_records, 1);
    assert_eq!(
        log.load_recovery_metadata(&sealed).unwrap(),
        Some(b"queue-metadata".to_vec())
    );
    assert_eq!(log.read(1).unwrap().unwrap().payload, vec![1; 20]);
    assert_eq!(log.read(1024).unwrap().unwrap().payload, vec![1; 20]);
    assert_eq!(log.read(1025).unwrap().unwrap().payload, vec![2; 20]);
}

#[test]
fn storage_usage_includes_recovery_sidecars() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    log.append(record(0, &[1; 20]), true).unwrap();
    log.append(record(0, &[2; 20]), true).unwrap();
    let sealed = log.segment_paths().unwrap()[0].clone();
    let before = log.storage_usage().1;
    log.persist_recovery_index(&sealed, vec![0x5a; 4096])
        .unwrap();
    assert!(log.storage_usage().1 >= before.saturating_add(4096));
}

#[test]
fn corrupt_sidecar_falls_back_to_a_full_segment_scan() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    log.append(record(0, &[1; 20]), true).unwrap();
    log.append(record(0, &[2; 20]), true).unwrap();
    let sealed = log.segment_paths().unwrap()[0].clone();
    log.persist_recovery_index(&sealed, Vec::new()).unwrap();
    drop(log);
    std::fs::write(sealed.with_extension("rqidx"), b"corrupt").unwrap();

    let log = SegmentLog::open(directory.path(), 100).unwrap();
    assert_eq!(log.recovery_report().indexed_records, 0);
    assert_eq!(log.recovery_report().scanned_records, 2);
    assert_eq!(log.read(1).unwrap().unwrap().payload, vec![1; 20]);
}

#[test]
fn sidecar_body_is_verified_by_background_scrub_not_startup() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    log.append(record(0, &[1; 20]), true).unwrap();
    log.append(record(0, &[2; 20]), true).unwrap();
    let sealed = log.segment_paths().unwrap()[0].clone();
    log.persist_recovery_index(&sealed, vec![0x5a; 4096])
        .unwrap();
    drop(log);

    let sidecar = sealed.with_extension("rqidx");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&sidecar)
        .unwrap();
    file.seek(SeekFrom::Start(recovery_index::HEADER_LEN + 24 + 2048))
        .unwrap();
    file.write_all(b"X").unwrap();
    file.sync_all().unwrap();
    drop(file);

    let log = SegmentLog::open(directory.path(), 100).unwrap();
    assert_eq!(log.recovery_report().indexed_records, 1);
    assert!(matches!(log.scrub(), Err(StorageError::Corrupt { path, .. }) if path == sidecar));
}

#[test]
fn indexed_cold_corruption_is_isolated_by_scrub() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    log.append(record(0, &[1; 20]), true).unwrap();
    log.append(record(0, &[2; 20]), true).unwrap();
    let sealed = log.segment_paths().unwrap()[0].clone();
    log.persist_recovery_index(&sealed, Vec::new()).unwrap();
    drop(log);

    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&sealed)
        .unwrap();
    file.seek(SeekFrom::Start(HEADER_LEN as u64)).unwrap();
    file.write_all(b"X").unwrap();
    file.sync_all().unwrap();
    drop(file);

    let log = SegmentLog::open(directory.path(), 100).unwrap();
    assert_eq!(log.recovery_report().indexed_records, 1);
    assert!(matches!(log.scrub(), Err(StorageError::Corrupt { .. })));
    let mut log = log;
    assert!(matches!(
        log.append(record(0, b"blocked"), true),
        Err(StorageError::Isolated)
    ));
}

#[test]
fn repairs_partial_tail_only() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 1024).unwrap();
    log.append(record(0, b"complete"), true).unwrap();
    let path = log.current_path.clone();
    drop(log);
    let mut file = OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(b"RQW1partial").unwrap();
    drop(file);

    let log = SegmentLog::open(directory.path(), 1024).unwrap();
    assert_eq!(log.recovery_report().records, 1);
    assert!(log.recovery_report().truncated_bytes > 0);
}

#[test]
fn truncates_uncommitted_suffix() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 1024).unwrap();
    for _ in 0..3 {
        log.append(record(0, b"entry"), true).unwrap();
    }
    log.truncate_suffix(2).unwrap();
    assert_eq!(log.last_index(), Some(1));
    log.append(record(0, b"replacement"), true).unwrap();
    assert_eq!(log.last_index(), Some(2));
}

#[test]
fn multi_segment_suffix_truncation_reopens_and_accepts_replacement() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    for value in 1..=5 {
        log.append(record(0, &[value; 20]), true).unwrap();
    }
    assert_eq!(log.segment_paths().unwrap().len(), 5);

    log.truncate_suffix(3).unwrap();
    drop(log);

    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    assert_eq!((log.first_index(), log.last_index()), (Some(1), Some(2)));
    assert_eq!(log.read(2).unwrap().unwrap().payload, vec![2; 20]);
    assert!(log.read(3).unwrap().is_none());
    log.append(record(0, b"replacement"), true).unwrap();
    assert_eq!(log.last_index(), Some(3));
}

#[test]
fn refuses_middle_corruption() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 4096).unwrap();
    log.append(record(0, b"first"), true).unwrap();
    log.append(record(0, b"second"), true).unwrap();
    let path = log.current_path.clone();
    drop(log);

    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    file.seek(SeekFrom::Start(HEADER_LEN as u64)).unwrap();
    file.write_all(b"X").unwrap();
    file.sync_all().unwrap();
    drop(file);

    assert!(matches!(
        SegmentLog::open(directory.path(), 4096),
        Err(StorageError::Corrupt { offset: 0, .. })
    ));
}

#[test]
fn refuses_a_checksum_corrupt_complete_tail() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 4096).unwrap();
    log.append(record(0, b"confirmed"), true).unwrap();
    let path = log.current_path.clone();
    drop(log);

    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    file.seek(SeekFrom::Start(HEADER_LEN as u64)).unwrap();
    file.write_all(b"X").unwrap();
    file.sync_all().unwrap();
    drop(file);

    assert!(matches!(
        SegmentLog::open(directory.path(), 4096),
        Err(StorageError::Corrupt { offset: 0, .. })
    ));
}

#[test]
fn purges_only_complete_inactive_segments() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    for value in 1..=4 {
        log.append(record(0, &[value; 20]), true).unwrap();
    }
    assert_eq!(log.segment_paths().unwrap().len(), 4);
    let bytes_before = log.storage_usage().1;
    assert_eq!(log.purge_prefix(2).unwrap(), 2);
    assert_eq!(log.first_index(), Some(3));
    assert_eq!(log.segment_paths().unwrap().len(), 2);
    assert!(log.storage_usage().1 < bytes_before);
    assert!(log.read(2).unwrap().is_none());
    assert_eq!(log.read(3).unwrap().unwrap().payload, vec![3; 20]);
}

#[test]
fn cached_log_bounds_survive_empty_reopen_and_truncation() {
    let directory = tempdir().unwrap();
    let log = SegmentLog::open_with_start_index(directory.path(), 1024, 17).unwrap();
    assert_eq!(log.first_index(), None);
    assert_eq!(log.last_index(), None);
    assert_eq!(log.next_index(), 17);
    drop(log);

    let mut log = SegmentLog::open_with_start_index(directory.path(), 1024, 17).unwrap();
    assert_eq!(log.last_index(), None);
    log.append(record(0, b"one"), true).unwrap();
    log.append(record(0, b"two"), true).unwrap();
    assert_eq!((log.first_index(), log.last_index()), (Some(17), Some(18)));
    log.truncate_suffix(18).unwrap();
    assert_eq!((log.first_index(), log.last_index()), (Some(17), Some(17)));
    assert_eq!(log.next_index(), 18);
}

#[test]
fn retained_oldest_segment_blocks_non_contiguous_gc() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    for value in 1..=4 {
        log.append(record(0, &[value; 20]), true).unwrap();
    }
    let paths = log.segment_paths().unwrap();
    let retained = [paths[0].clone()].into_iter().collect();
    assert!(log
        .oldest_inactive_boundary_retaining(&retained)
        .unwrap()
        .is_none());
    assert_eq!(log.purge_prefix_retaining(3, &retained).unwrap(), 0);
    assert_eq!(log.segment_paths().unwrap().len(), 4);
    assert_eq!(log.purge_prefix(3).unwrap(), 3);
    assert_eq!(log.first_index(), Some(4));
}

#[test]
fn malformed_segment_filename_is_rejected() {
    let directory = tempdir().unwrap();
    drop(SegmentLog::open(directory.path(), 1024).unwrap());
    std::fs::write(directory.path().join("segment-invalid.rqlog"), b"").unwrap();

    assert!(matches!(
        SegmentLog::open(directory.path(), 1024),
        Err(StorageError::Io(error)) if error.kind() == std::io::ErrorKind::InvalidData
    ));
}

#[cfg(unix)]
#[test]
fn isolates_log_after_a_mutating_io_failure() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 1024).unwrap();
    log.append(record(0, b"entry"), true).unwrap();
    std::fs::remove_file(&log.current_path).unwrap();

    assert!(matches!(log.truncate_suffix(1), Err(StorageError::Io(_))));
    assert!(matches!(
        log.append(record(0, b"must-not-write"), true),
        Err(StorageError::Isolated)
    ));
    assert!(matches!(log.read(1), Err(StorageError::Isolated)));
    assert!(matches!(log.location(1), Err(StorageError::Isolated)));
    assert!(matches!(log.read_all(), Err(StorageError::Isolated)));
    assert!(matches!(
        log.locations_for_segment(&log.current_path),
        Err(StorageError::Isolated)
    ));
    assert!(matches!(
        log.visit_segment_records(&log.current_path, |_, _, _, _| Ok(())),
        Err(StorageError::Isolated)
    ));
    assert!(matches!(
        log.load_recovery_metadata(&log.current_path),
        Err(StorageError::Isolated)
    ));
}

#[test]
fn corrupt_sidecar_locations_fallback_to_segment_scan_and_rebuild() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 200).unwrap();
    log.append(record(0, &[1; 20]), true).unwrap();
    log.append(record(0, &[2; 20]), true).unwrap();
    log.seal().unwrap();
    log.append(record(0, &[3; 20]), true).unwrap();
    let sealed = log.segment_paths().unwrap()[0].clone();
    log.persist_recovery_index(&sealed, b"good-meta".to_vec())
        .unwrap();
    drop(log);

    // Corrupt both the locations table (offset 64..) and metadata in `.rqidx`
    // while keeping the 64-byte header CRC valid and `.rqlog` completely intact.
    let sidecar = sealed.with_extension("rqidx");
    let mut bytes = std::fs::read(&sidecar).unwrap();
    bytes[recovery_index::HEADER_LEN as usize] ^= 0xff;
    let last_byte = bytes.len() - 1;
    bytes[last_byte] ^= 0xff;
    std::fs::write(&sidecar, &bytes).unwrap();

    // Scrub still detects the corrupted sidecar body.
    let scrub_log = SegmentLog::open(directory.path(), 200).unwrap();
    assert!(matches!(
        scrub_log.scrub(),
        Err(StorageError::Corrupt { path, .. }) if path == sidecar
    ));
    drop(scrub_log);

    // Recovery fallback (`visit_segment_records` + `persist_recovery_index`)
    // and direct reads recover cleanly from `.rqlog` and heal the sidecar.
    let mut log = SegmentLog::open(directory.path(), 200).unwrap();
    assert_eq!(log.read(1).unwrap().unwrap().payload, vec![1; 20]);
    assert_eq!(log.read(2).unwrap().unwrap().payload, vec![2; 20]);
    let visited = log
        .visit_segment_records(&sealed, |loc, _hdr, _len, reader| {
            let mut body = Vec::new();
            std::io::Read::read_to_end(reader, &mut body)?;
            Ok((loc.index, body))
        })
        .unwrap();
    assert_eq!(visited, vec![(1, vec![1; 20]), (2, vec![2; 20])]);

    log.persist_recovery_index(&sealed, b"rebuilt-meta".to_vec())
        .unwrap();
    assert_eq!(
        log.load_recovery_metadata(&sealed).unwrap(),
        Some(b"rebuilt-meta".to_vec())
    );
    assert_eq!(log.scrub().unwrap(), 3);
}

#[test]
fn stray_active_sidecar_is_swept_on_open_preventing_stale_poisoning() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    log.append(record(0, &[1; 20]), true).unwrap();
    log.append(record(0, &[2; 20]), true).unwrap();
    let seg1 = log.segment_paths().unwrap()[0].clone();
    log.persist_recovery_index(&seg1, b"stale-pre-truncate".to_vec())
        .unwrap();
    let stale_sidecar_bytes = std::fs::read(seg1.with_extension("rqidx")).unwrap();

    // Truncate back to empty segment-1 and simulate a crash before sidecar removal
    // by putting the stale `.rqidx` back next to the active segment.
    log.truncate_suffix(1).unwrap();
    drop(log);
    std::fs::write(seg1.with_extension("rqidx"), &stale_sidecar_bytes).unwrap();

    // Opening must sweep the stray `.rqidx` on the active segment.
    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    assert!(!seg1.with_extension("rqidx").exists());
    // Grow segment-1 back to the exact old byte length with different payload and rotate.
    log.append(record(0, &[9; 20]), true).unwrap();
    log.append(record(0, &[8; 20]), true).unwrap();
    drop(log);

    // Reopening must read the new payload, never the stale pre-truncation sidecar.
    let log = SegmentLog::open(directory.path(), 100).unwrap();
    assert_eq!(log.read(1).unwrap().unwrap().payload, vec![9; 20]);
    assert_eq!(log.read(2).unwrap().unwrap().payload, vec![8; 20]);
    assert!(log.load_recovery_metadata(&seg1).unwrap().is_none());
}

#[test]
fn recovery_index_bounds_support_large_segment_metadata_and_reject_absurd_counts() {
    // 256 MiB segment holding ~12.8M small MPUB messages needs ~750 MiB metadata.
    let large_meta_len: usize = 750 * 1024 * 1024;
    let (_, meta_u32, body_len) =
        recovery_index::validate_store_bounds(200, large_meta_len).unwrap();
    assert_eq!(meta_u32 as usize, large_meta_len);
    assert_eq!(body_len, 200 * 24 + large_meta_len as u64);

    // Header parser must accept that valid >512 MiB sidecar summary.
    let mut header = [0u8; recovery_index::HEADER_LEN as usize];
    header[0..4].copy_from_slice(b"RQI7");
    header[4] = 2;
    header[8..16].copy_from_slice(&(256u64 * 1024 * 1024).to_be_bytes());
    header[20..24].copy_from_slice(&200u32.to_be_bytes());
    header[24..28].copy_from_slice(&meta_u32.to_be_bytes());
    header[32..40].copy_from_slice(&1u64.to_be_bytes());
    header[40..48].copy_from_slice(&200u64.to_be_bytes());
    header[48..56].copy_from_slice(&body_len.to_be_bytes());
    let crc = crc32c::crc32c(&header[..56]);
    header[56..60].copy_from_slice(&crc.to_be_bytes());
    let summary =
        recovery_index::parse_summary_header(&header, recovery_index::HEADER_LEN + body_len)
            .unwrap();
    assert_eq!(summary.metadata_len, large_meta_len as u64);

    // Header claiming more locations than can fit in `segment_len` must be rejected.
    let mut bogus = [0u8; recovery_index::HEADER_LEN as usize];
    bogus[0..4].copy_from_slice(b"RQI7");
    bogus[4] = 2;
    bogus[8..16].copy_from_slice(&100u64.to_be_bytes()); // fits at most 2 records of 48 bytes
    bogus[20..24].copy_from_slice(&10u32.to_be_bytes());
    bogus[32..40].copy_from_slice(&1u64.to_be_bytes());
    bogus[40..48].copy_from_slice(&10u64.to_be_bytes());
    bogus[48..56].copy_from_slice(&(10u64 * 24).to_be_bytes());
    let bogus_crc = crc32c::crc32c(&bogus[..56]);
    bogus[56..60].copy_from_slice(&bogus_crc.to_be_bytes());
    assert!(
        recovery_index::parse_summary_header(&bogus, recovery_index::HEADER_LEN + 10 * 24).is_err()
    );
}

#[test]
fn truncate_suffix_rejects_index_before_purged_prefix_without_isolating() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    for value in 1..=4 {
        log.append(record(0, &[value; 20]), true).unwrap();
    }
    assert_eq!(log.purge_prefix(2).unwrap(), 2);
    assert_eq!(log.first_index(), Some(3));

    let error = log.truncate_suffix(1).unwrap_err();
    assert!(
        matches!(error, StorageError::Io(io_err) if io_err.kind() == io::ErrorKind::InvalidInput)
    );
    // Log must remain available and intact.
    assert_eq!(log.first_index(), Some(3));
    assert_eq!(log.last_index(), Some(4));
    assert_eq!(log.read(3).unwrap().unwrap().payload, vec![3; 20]);
    log.append(record(0, &[5; 20]), true).unwrap();
    assert_eq!(log.last_index(), Some(5));
}

#[test]
fn sweeps_orphaned_sidecar_and_temp_files_on_open() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    log.append(record(0, &[1; 20]), true).unwrap();
    log.append(record(0, &[2; 20]), true).unwrap();
    let seg1 = log.segment_paths().unwrap()[0].clone();
    log.persist_recovery_index(&seg1, b"meta".to_vec()).unwrap();
    drop(log);

    let orphan_idx = directory.path().join("segment-00000000000000009999.rqidx");
    let orphan_tmp = directory
        .path()
        .join("segment-00000000000000000001.rqidx.tmp");
    std::fs::write(&orphan_idx, b"orphan").unwrap();
    std::fs::write(&orphan_tmp, b"partial-temp").unwrap();

    let log = SegmentLog::open(directory.path(), 100).unwrap();
    assert!(!orphan_idx.exists());
    assert!(!orphan_tmp.exists());
    assert!(seg1.with_extension("rqidx").exists());
    assert_eq!(log.read(1).unwrap().unwrap().payload, vec![1; 20]);
}

#[test]
fn rejects_u64_max_record_index_and_reopens_u64_max_minus_one() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open_with_start_index(directory.path(), 1024, u64::MAX - 1).unwrap();
    assert_eq!(
        log.append(record(0, b"near-max"), true).unwrap(),
        u64::MAX - 1
    );
    let err = log.append(record(0, b"overflow"), true).unwrap_err();
    assert!(
        matches!(err, StorageError::Io(io_err) if io_err.kind() == io::ErrorKind::InvalidInput)
    );
    drop(log);

    let reopened = SegmentLog::open(directory.path(), 1024).unwrap();
    assert_eq!(reopened.last_index(), Some(u64::MAX - 1));
    assert_eq!(
        reopened.read(u64::MAX - 1).unwrap().unwrap().payload,
        b"near-max"
    );
}

#[test]
fn empty_sealed_index_does_not_shadow_record_at_index_zero() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open_with_start_index(directory.path(), 100, 0).unwrap();
    log.append(record(0, &[7; 20]), true).unwrap();
    log.seal().unwrap();
    let seg0 = log.segment_paths().unwrap()[0].clone();
    log.persist_recovery_index(&seg0, Vec::new()).unwrap();

    // Inject an empty sealed index sorting earlier in BTreeMap to ensure
    // `location(0)` skips entries with `location_count == 0`.
    let earlier = directory.path().join("segment-00000000000000000000.empty");
    log.sealed_indexes.insert(
        earlier,
        recovery_index::RecoveryIndexSummary {
            segment_len: 0,
            segment_crc32c: 0,
            body_crc32c: 0,
            location_count: 0,
            first_index: 0,
            last_index: 0,
            metadata_offset: recovery_index::HEADER_LEN,
            metadata_len: 0,
        },
    );
    let located = log.location(0).unwrap().expect("index 0 must be found");
    assert_eq!(located.index, 0);
    assert_eq!(log.read(0).unwrap().unwrap().payload, vec![7; 20]);
}

#[test]
fn visit_record_retries_interrupted_reads_while_draining_payload() {
    struct InterruptingReader<'a> {
        data: &'a [u8],
        pos: usize,
        interrupted_once: bool,
    }

    impl io::Read for InterruptingReader<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.pos >= HEADER_LEN && !self.interrupted_once {
                self.interrupted_once = true;
                return Err(io::Error::new(io::ErrorKind::Interrupted, "EINTR"));
            }
            let remaining = &self.data[self.pos..];
            let n = remaining.len().min(buf.len());
            buf[..n].copy_from_slice(&remaining[..n]);
            self.pos += n;
            Ok(n)
        }
    }

    let rec = record(1, b"payload-bytes");
    let encoded = rec.encode().unwrap();
    let loc = RecordLocation {
        index: 1,
        segment: Arc::new(PathBuf::from("segment-00000000000000000001.rqlog")),
        offset: 0,
        encoded_len: encoded.len() as u64,
    };
    let mut reader = InterruptingReader {
        data: &encoded,
        pos: 0,
        interrupted_once: false,
    };
    // Visitor reads 0 bytes, forcing the drain loop to consume the full payload across EINTR.
    files::visit_record_from_reader_for_test(&mut reader, &loc, |hdr, len, _r| {
        Ok((hdr.index, len))
    })
    .unwrap();
    assert!(reader.interrupted_once);
}

#[test]
fn failed_recovery_index_store_cleans_up_temp_file() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 100).unwrap();
    log.append(record(0, &[1; 20]), true).unwrap();
    log.append(record(0, &[2; 20]), true).unwrap();
    let seg1 = log.segment_paths().unwrap()[0].clone();
    // Create a directory at the `.rqidx` path so atomic rename fails.
    std::fs::create_dir(seg1.with_extension("rqidx")).unwrap();
    assert!(log.persist_recovery_index(&seg1, b"meta".to_vec()).is_err());
    assert!(!seg1.with_extension("rqidx.tmp").exists());
}

#[test]
fn persist_recovery_index_bounds_failure_preserves_corrupt_sidecar_fallback() {
    let directory = tempdir().unwrap();
    let mut log = SegmentLog::open(directory.path(), 200).unwrap();
    log.append(record(0, &[1; 20]), true).unwrap();
    log.append(record(0, &[2; 20]), true).unwrap();
    log.seal().unwrap();
    log.append(record(0, &[3; 20]), true).unwrap();
    let sealed = log.segment_paths().unwrap()[0].clone();
    log.persist_recovery_index(&sealed, b"meta".to_vec())
        .unwrap();
    drop(log);

    // Corrupt sidecar body while keeping header CRC valid.
    let sidecar = sealed.with_extension("rqidx");
    let mut bytes = std::fs::read(&sidecar).unwrap();
    bytes[recovery_index::HEADER_LEN as usize] ^= 0xff;
    std::fs::write(&sidecar, &bytes).unwrap();

    let mut log = SegmentLog::open(directory.path(), 200).unwrap();
    let err = log
        .persist_recovery_index_with_limit(&sealed, vec![0u8; 32], recovery_index::HEADER_LEN)
        .unwrap_err();
    assert!(
        matches!(err, StorageError::Io(io_err) if io_err.kind() == io::ErrorKind::InvalidInput)
    );
    // Log must remain non-isolated and every record in `sealed` must remain readable.
    assert!(log.sealed_indexes.contains_key(&sealed));
    assert_eq!(log.locations_for_segment(&sealed).unwrap().len(), 2);
    assert_eq!(log.location(1).unwrap().unwrap().index, 1);
    assert_eq!(log.read(1).unwrap().unwrap().payload, vec![1; 20]);
    assert_eq!(log.read(2).unwrap().unwrap().payload, vec![2; 20]);
}
