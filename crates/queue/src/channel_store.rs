use crate::channel::{ChannelCheckpoint, ChannelCommand, ChannelState};
use crate::metadata::store_bytes_atomic_with_failpoint;
use crate::BrokerError;
use rustqueue_protocol::validate_name;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const WAL_MAGIC: &[u8; 4] = b"RCW7";
const CHECKPOINT_MAGIC: &[u8; 4] = b"RCC7";
const HEADER_LEN: usize = 12;
const MAX_COMMAND_BYTES: usize = 1024 * 1024;
const ENCODED_COMMAND_BYTES: usize = 35;
const MAX_CHECKPOINT_BYTES: u64 = 64 * 1024 * 1024;
const CHECKPOINT_INTERVAL: usize = 8 * 1024;

pub(crate) struct ChannelStore {
    directory: PathBuf,
    checkpoint_path: PathBuf,
    wal_path: PathBuf,
    wal: File,
    pending_wal: Vec<u8>,
    commands_since_checkpoint: usize,
    isolated: bool,
}

impl ChannelStore {
    pub fn create(directory: &Path, state: &ChannelState) -> Result<Self, BrokerError> {
        fs::create_dir_all(directory)?;
        let stem = hex::encode(state.name.as_bytes());
        let checkpoint_path = directory.join(format!("{stem}.checkpoint"));
        let wal_path = directory.join(format!("{stem}.wal"));
        // A channel name may be reused after a crash interrupted deletion.
        // Make the empty WAL durable before publishing the new checkpoint so
        // stale pause/empty commands can never be replayed into the new life.
        let wal = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&wal_path)?;
        wal.sync_all()?;
        drop(wal);
        File::open(directory)?.sync_all()?;
        write_checkpoint(&checkpoint_path, &state.checkpoint())?;
        let wal = OpenOptions::new().read(true).append(true).open(&wal_path)?;
        Ok(Self {
            directory: directory.into(),
            checkpoint_path,
            wal_path,
            wal,
            pending_wal: Vec::new(),
            commands_since_checkpoint: 0,
            isolated: false,
        })
    }

    pub fn open(
        checkpoint_path: &Path,
        max_ack_gap: usize,
    ) -> Result<(ChannelState, Self), BrokerError> {
        let checkpoint = read_checkpoint(checkpoint_path)?;
        let directory = checkpoint_path
            .parent()
            .expect("checkpoint has parent")
            .to_path_buf();
        let stem = checkpoint_path.file_stem().expect("checkpoint has stem");
        let expected_stem = hex::encode(checkpoint.name.as_bytes());
        if validate_name(&checkpoint.name).is_err() || stem.to_str() != Some(expected_stem.as_str())
        {
            return Err(BrokerError::InvalidRecord(
                "channel checkpoint name does not match its file".into(),
            ));
        }
        let wal_path = directory.join(format!("{}.wal", stem.to_string_lossy()));
        let mut state = ChannelState::from_checkpoint(checkpoint, max_ack_gap)?;
        let replayed = recover_wal(&wal_path, |command| state.apply(&command))?;
        let wal = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&wal_path)?;
        Ok((
            state,
            Self {
                directory,
                checkpoint_path: checkpoint_path.into(),
                wal_path,
                wal,
                pending_wal: Vec::new(),
                commands_since_checkpoint: replayed,
                isolated: false,
            },
        ))
    }

    pub fn append(&mut self, command: &ChannelCommand) -> Result<(), BrokerError> {
        self.append_buffered(command)?;
        rustqueue_storage::crash_failpoint("channel_after_wal_append_before_fsync");
        self.sync()?;
        rustqueue_storage::crash_failpoint("channel_after_wal_fsync_before_return");
        Ok(())
    }

    pub fn append_buffered(&mut self, command: &ChannelCommand) -> Result<(), BrokerError> {
        self.ensure_available()?;
        let mut body = [0u8; ENCODED_COMMAND_BYTES];
        let body_len = encode_command(command, &mut body);
        let body = &body[..body_len];
        let mut header = [0u8; HEADER_LEN];
        header[0..4].copy_from_slice(WAL_MAGIC);
        header[4..8].copy_from_slice(&(body.len() as u32).to_be_bytes());
        header[8..12].copy_from_slice(&crc32c::crc32c(body).to_be_bytes());
        self.pending_wal.reserve(HEADER_LEN + body.len());
        self.pending_wal.extend_from_slice(&header);
        self.pending_wal.extend_from_slice(body);
        self.commands_since_checkpoint += 1;
        Ok(())
    }

    pub fn sync(&mut self) -> Result<(), BrokerError> {
        self.ensure_available()?;
        self.flush_pending()?;
        if let Err(error) = self.wal.sync_data() {
            self.isolated = true;
            return Err(error.into());
        }
        Ok(())
    }

    pub fn prepare_sync(&mut self) -> Result<File, BrokerError> {
        self.ensure_available()?;
        self.flush_pending()?;
        self.wal.try_clone().map_err(|error| {
            self.isolated = true;
            error.into()
        })
    }

    pub fn mark_sync_failed(&mut self) {
        self.isolated = true;
    }

    pub fn needs_checkpoint(&self) -> bool {
        self.commands_since_checkpoint >= CHECKPOINT_INTERVAL
    }

    pub fn checkpoint_path(&self) -> &Path {
        &self.checkpoint_path
    }

    pub fn reset_wal_after_checkpoint(&mut self) -> Result<(), BrokerError> {
        self.ensure_available()?;
        debug_assert!(self.pending_wal.is_empty());
        let result = (|| -> Result<(), BrokerError> {
            self.wal = OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(&self.wal_path)?;
            self.wal.sync_all()?;
            self.wal = OpenOptions::new()
                .read(true)
                .append(true)
                .open(&self.wal_path)?;
            File::open(&self.directory)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            self.isolated = true;
        } else {
            self.commands_since_checkpoint = 0;
        }
        result
    }

    pub fn checkpoint_if_needed(&mut self, state: &ChannelState) -> Result<(), BrokerError> {
        if self.commands_since_checkpoint < CHECKPOINT_INTERVAL {
            return Ok(());
        }
        self.checkpoint(state)
    }

    pub fn checkpoint(&mut self, state: &ChannelState) -> Result<(), BrokerError> {
        self.ensure_available()?;
        if let Err(error) = self.write_checkpoint_and_reset(state) {
            self.isolated = true;
            return Err(error);
        }
        self.commands_since_checkpoint = 0;
        Ok(())
    }

    fn flush_pending(&mut self) -> Result<(), BrokerError> {
        if self.pending_wal.is_empty() {
            return Ok(());
        }
        if let Err(error) = self.wal.write_all(&self.pending_wal) {
            self.isolated = true;
            return Err(error.into());
        }
        self.pending_wal.clear();
        Ok(())
    }

    fn write_checkpoint_and_reset(&mut self, state: &ChannelState) -> Result<(), BrokerError> {
        debug_assert!(self.pending_wal.is_empty());
        write_checkpoint(&self.checkpoint_path, &state.checkpoint())?;
        self.wal = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&self.wal_path)?;
        self.wal.sync_all()?;
        self.wal = OpenOptions::new()
            .read(true)
            .append(true)
            .open(&self.wal_path)?;
        File::open(&self.directory)?.sync_all()?;
        Ok(())
    }

    fn ensure_available(&self) -> Result<(), BrokerError> {
        if self.isolated {
            Err(BrokerError::StorageUnavailable)
        } else {
            Ok(())
        }
    }

    pub fn remove(self) -> Result<(), BrokerError> {
        self.wal.sync_all()?;
        drop(self.wal);
        // Removing the WAL first means an interrupted delete can at worst
        // resurrect the checkpoint with an empty WAL, never leave stale
        // commands behind a successfully removed checkpoint.
        for path in [&self.wal_path, &self.checkpoint_path] {
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        File::open(&self.directory)?.sync_all()?;
        Ok(())
    }
}

pub(crate) fn checkpoint_paths(directory: &Path) -> Result<Vec<PathBuf>, BrokerError> {
    if !directory.exists() {
        return Ok(Vec::new());
    }
    let mut paths = Vec::new();
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        if path
            .extension()
            .is_some_and(|extension| extension == "checkpoint")
        {
            paths.push(path);
        }
    }
    paths.sort();
    Ok(paths)
}

pub(crate) fn write_checkpoint(
    path: &Path,
    checkpoint: &ChannelCheckpoint,
) -> Result<(), BrokerError> {
    let body = serde_json::to_vec(checkpoint)
        .map_err(|error| BrokerError::InvalidRecord(error.to_string()))?;
    if body.len() as u64 > MAX_CHECKPOINT_BYTES {
        return Err(BrokerError::InvalidRecord(
            "channel checkpoint exceeds the maximum size".into(),
        ));
    }
    let mut bytes = Vec::with_capacity(HEADER_LEN + body.len());
    bytes.extend_from_slice(CHECKPOINT_MAGIC);
    bytes.extend_from_slice(&(body.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&crc32c::crc32c(&body).to_be_bytes());
    bytes.extend_from_slice(&body);
    store_bytes_atomic_with_failpoint(
        path,
        &bytes,
        Some("checkpoint_after_file_fsync_before_rename"),
    )
    .map_err(Into::into)
}

fn read_checkpoint(path: &Path) -> Result<ChannelCheckpoint, BrokerError> {
    if fs::metadata(path)?.len() > MAX_CHECKPOINT_BYTES + HEADER_LEN as u64 {
        return Err(BrokerError::InvalidRecord(
            "channel checkpoint exceeds the maximum size".into(),
        ));
    }
    let bytes = fs::read(path)?;
    parse_checkpoint(&bytes)
}

fn parse_checkpoint(bytes: &[u8]) -> Result<ChannelCheckpoint, BrokerError> {
    if bytes.len() < HEADER_LEN || &bytes[0..4] != CHECKPOINT_MAGIC {
        return Err(BrokerError::InvalidRecord(
            "channel checkpoint header is invalid".into(),
        ));
    }
    let len = u32::from_be_bytes(bytes[4..8].try_into().unwrap()) as usize;
    if len as u64 > MAX_CHECKPOINT_BYTES
        || len != bytes.len() - HEADER_LEN
        || crc32c::crc32c(&bytes[HEADER_LEN..])
            != u32::from_be_bytes(bytes[8..12].try_into().unwrap())
    {
        return Err(BrokerError::InvalidRecord(
            "channel checkpoint checksum is invalid".into(),
        ));
    }
    serde_json::from_slice(&bytes[HEADER_LEN..])
        .map_err(|error| BrokerError::InvalidRecord(error.to_string()))
}

pub(crate) fn fuzz_channel_state(checkpoint: &[u8], wal: &[u8]) {
    let Ok(checkpoint) = parse_checkpoint(checkpoint) else {
        return;
    };
    let Ok(mut state) = ChannelState::from_checkpoint(checkpoint, 65_536) else {
        return;
    };
    let mut offset = 0usize;
    while wal.len().saturating_sub(offset) >= HEADER_LEN {
        let header = &wal[offset..offset + HEADER_LEN];
        if &header[0..4] != WAL_MAGIC {
            return;
        }
        let len = u32::from_be_bytes(header[4..8].try_into().unwrap()) as usize;
        if len > MAX_COMMAND_BYTES {
            return;
        }
        let Some(end) = offset
            .checked_add(HEADER_LEN)
            .and_then(|value| value.checked_add(len))
        else {
            return;
        };
        if end > wal.len() {
            return;
        }
        let body = &wal[offset + HEADER_LEN..end];
        if crc32c::crc32c(body) != u32::from_be_bytes(header[8..12].try_into().unwrap()) {
            return;
        }
        let Ok(command) = decode_command(body) else {
            return;
        };
        state.apply(&command);
        offset = end;
    }
    let _ = state.checkpoint();
}

fn recover_wal(path: &Path, mut apply: impl FnMut(ChannelCommand)) -> Result<usize, BrokerError> {
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    let length = file.metadata()?.len();
    let mut offset = 0u64;
    let mut count = 0usize;
    let mut body = Vec::new();
    while offset < length {
        if length - offset < HEADER_LEN as u64 {
            file.set_len(offset)?;
            file.sync_all()?;
            break;
        }
        file.seek(SeekFrom::Start(offset))?;
        let mut header = [0u8; HEADER_LEN];
        file.read_exact(&mut header)?;
        if &header[0..4] != WAL_MAGIC {
            return Err(BrokerError::InvalidRecord(format!(
                "channel WAL corruption at byte {offset}"
            )));
        }
        let body_len = u32::from_be_bytes(header[4..8].try_into().unwrap()) as usize;
        if body_len > MAX_COMMAND_BYTES {
            return Err(BrokerError::InvalidRecord(
                "channel WAL command is too large".into(),
            ));
        }
        let end = offset + HEADER_LEN as u64 + body_len as u64;
        if end > length {
            file.set_len(offset)?;
            file.sync_all()?;
            break;
        }
        body.resize(body_len, 0);
        file.read_exact(&mut body)?;
        let expected = u32::from_be_bytes(header[8..12].try_into().unwrap());
        if crc32c::crc32c(&body) != expected {
            return Err(BrokerError::InvalidRecord(format!(
                "channel WAL checksum failure at byte {offset}"
            )));
        }
        apply(decode_command(&body)?);
        count = count.saturating_add(1);
        offset = end;
    }
    Ok(count)
}

fn encode_command(command: &ChannelCommand, body: &mut [u8; ENCODED_COMMAND_BYTES]) -> usize {
    match *command {
        ChannelCommand::Finish {
            position,
            message_id,
        } => {
            body[0] = 1;
            body[1..9].copy_from_slice(&position.to_be_bytes());
            body[9..17].copy_from_slice(&message_id.to_be_bytes());
            17
        }
        ChannelCommand::Requeue {
            position,
            message_id,
            available_at_ms,
            attempts,
            cumulative_count,
        } => {
            body[0] = if cumulative_count.is_some() { 7 } else { 2 };
            body[1..9].copy_from_slice(&position.to_be_bytes());
            body[9..17].copy_from_slice(&message_id.to_be_bytes());
            body[17..25].copy_from_slice(&available_at_ms.to_be_bytes());
            body[25..27].copy_from_slice(&attempts.to_be_bytes());
            if let Some(count) = cumulative_count {
                body[27..35].copy_from_slice(&count.to_be_bytes());
                35
            } else {
                27
            }
        }
        ChannelCommand::Pause { paused } => {
            body[..2].copy_from_slice(&[3, paused as u8]);
            2
        }
        ChannelCommand::Empty { through_position } => {
            body[0] = 4;
            body[1..9].copy_from_slice(&through_position.to_be_bytes());
            9
        }
        ChannelCommand::Evict { through_position } => {
            body[0] = 5;
            body[1..9].copy_from_slice(&through_position.to_be_bytes());
            9
        }
        ChannelCommand::Timeout { cumulative_count } => {
            body[0] = 6;
            body[1..9].copy_from_slice(&cumulative_count.to_be_bytes());
            9
        }
    }
}

fn decode_command(body: &[u8]) -> Result<ChannelCommand, BrokerError> {
    let invalid = || BrokerError::InvalidRecord("channel WAL command is invalid".into());
    match body.first().copied() {
        Some(1) if body.len() == 17 => Ok(ChannelCommand::Finish {
            position: u64::from_be_bytes(body[1..9].try_into().unwrap()),
            message_id: u64::from_be_bytes(body[9..17].try_into().unwrap()),
        }),
        Some(2) if body.len() == 27 => Ok(ChannelCommand::Requeue {
            position: u64::from_be_bytes(body[1..9].try_into().unwrap()),
            message_id: u64::from_be_bytes(body[9..17].try_into().unwrap()),
            available_at_ms: i64::from_be_bytes(body[17..25].try_into().unwrap()),
            attempts: u16::from_be_bytes(body[25..27].try_into().unwrap()),
            cumulative_count: None,
        }),
        Some(3) if body.len() == 2 && body[1] <= 1 => Ok(ChannelCommand::Pause {
            paused: body[1] == 1,
        }),
        Some(4) if body.len() == 9 => Ok(ChannelCommand::Empty {
            through_position: u64::from_be_bytes(body[1..9].try_into().unwrap()),
        }),
        Some(5) if body.len() == 9 => Ok(ChannelCommand::Evict {
            through_position: u64::from_be_bytes(body[1..9].try_into().unwrap()),
        }),
        Some(6) if body.len() == 9 => Ok(ChannelCommand::Timeout {
            cumulative_count: u64::from_be_bytes(body[1..9].try_into().unwrap()),
        }),
        Some(7) if body.len() == 35 => Ok(ChannelCommand::Requeue {
            position: u64::from_be_bytes(body[1..9].try_into().unwrap()),
            message_id: u64::from_be_bytes(body[9..17].try_into().unwrap()),
            available_at_ms: i64::from_be_bytes(body[17..25].try_into().unwrap()),
            attempts: u16::from_be_bytes(body[25..27].try_into().unwrap()),
            cumulative_count: Some(u64::from_be_bytes(body[27..35].try_into().unwrap())),
        }),
        _ => Err(invalid()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn recovers_durable_finish_and_truncates_a_partial_tail() {
        let root = tempdir().unwrap();
        let state = ChannelState::new("workers".into(), 0, false, 65_536);
        let mut store = ChannelStore::create(root.path(), &state).unwrap();
        store
            .append(&ChannelCommand::Finish {
                position: 1,
                message_id: 7,
            })
            .unwrap();
        drop(store);
        let wal = root.path().join(format!("{}.wal", hex::encode("workers")));
        OpenOptions::new()
            .append(true)
            .open(&wal)
            .unwrap()
            .write_all(b"torn")
            .unwrap();
        let checkpoint = root
            .path()
            .join(format!("{}.checkpoint", hex::encode("workers")));
        let (state, _) = ChannelStore::open(&checkpoint, 65_536).unwrap();
        assert_eq!(state.ack_floor_position, 1);
        assert_eq!(fs::metadata(wal).unwrap().len(), (HEADER_LEN + 17) as u64);
    }

    #[test]
    fn requeue_and_timeout_counters_survive_wal_recovery() {
        let root = tempdir().unwrap();
        let state = ChannelState::new("workers".into(), 0, false, 65_536);
        let mut store = ChannelStore::create(root.path(), &state).unwrap();
        store
            .append(&ChannelCommand::Requeue {
                position: 1,
                message_id: 7,
                available_at_ms: 0,
                attempts: 1,
                cumulative_count: Some(1),
            })
            .unwrap();
        store
            .append(&ChannelCommand::Timeout {
                cumulative_count: 2,
            })
            .unwrap();
        drop(store);

        let checkpoint = root
            .path()
            .join(format!("{}.checkpoint", hex::encode("workers")));
        let (state, _) = ChannelStore::open(&checkpoint, 65_536).unwrap();
        let stats = state.stats(1, 0, i64::MAX);
        assert_eq!(stats.requeue_count, 1);
        assert_eq!(stats.timeout_count, 2);
    }

    #[test]
    fn checkpoint_before_wal_reset_does_not_double_absolute_counters() {
        let root = tempdir().unwrap();
        let mut state = ChannelState::new("workers".into(), 0, false, 65_536);
        let mut store = ChannelStore::create(root.path(), &state).unwrap();
        let requeue = ChannelCommand::Requeue {
            position: 1,
            message_id: 7,
            available_at_ms: 1_000,
            attempts: 1,
            cumulative_count: Some(1),
        };
        store.append(&requeue).unwrap();
        state.apply(&requeue);
        let timeout = ChannelCommand::Timeout {
            cumulative_count: 2,
        };
        store.append(&timeout).unwrap();
        state.apply(&timeout);

        // Simulate a crash after the checkpoint rename but before the old WAL
        // is reset. Recovery must tolerate replaying both absolute commands.
        write_checkpoint(&store.checkpoint_path, &state.checkpoint()).unwrap();
        drop(store);

        let checkpoint = root
            .path()
            .join(format!("{}.checkpoint", hex::encode("workers")));
        let (mut recovered, _) = ChannelStore::open(&checkpoint, 65_536).unwrap();
        let stats = recovered.stats(1, 0, 0);
        assert_eq!(stats.requeue_count, 1);
        assert_eq!(stats.timeout_count, 2);
        let available = |position| crate::channel::MessageAvailability::<_, ()>::Ready(0, position);
        assert!(matches!(
            recovered.next_candidate(0, 1, available),
            crate::channel::NextCandidate::None
        ));
        assert!(matches!(
            recovered.next_candidate(1_000, 1, available),
            crate::channel::NextCandidate::Ready(1)
        ));
    }

    #[test]
    fn recovery_accepts_a_commit_group_past_the_checkpoint_interval() {
        let root = tempdir().unwrap();
        let state = ChannelState::new("workers".into(), 0, false, CHECKPOINT_INTERVAL * 2);
        let mut store = ChannelStore::create(root.path(), &state).unwrap();
        for position in 1..=(CHECKPOINT_INTERVAL as u64 + 1) {
            store
                .append_buffered(&ChannelCommand::Finish {
                    position,
                    message_id: position,
                })
                .unwrap();
        }
        store.sync().unwrap();
        drop(store);

        let checkpoint = root
            .path()
            .join(format!("{}.checkpoint", hex::encode("workers")));
        let (recovered, _) = ChannelStore::open(&checkpoint, CHECKPOINT_INTERVAL * 2).unwrap();
        assert_eq!(recovered.ack_floor_position, CHECKPOINT_INTERVAL as u64 + 1);
    }

    #[test]
    fn refuses_a_checksum_corrupt_complete_wal_tail() {
        let root = tempdir().unwrap();
        let state = ChannelState::new("workers".into(), 0, false, 65_536);
        let mut store = ChannelStore::create(root.path(), &state).unwrap();
        store
            .append(&ChannelCommand::Finish {
                position: 1,
                message_id: 7,
            })
            .unwrap();
        drop(store);
        let wal = root.path().join(format!("{}.wal", hex::encode("workers")));
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&wal)
            .unwrap();
        file.seek(SeekFrom::Start(HEADER_LEN as u64)).unwrap();
        file.write_all(b"X").unwrap();
        file.sync_all().unwrap();
        drop(file);
        let checkpoint = root
            .path()
            .join(format!("{}.checkpoint", hex::encode("workers")));
        assert!(matches!(
            ChannelStore::open(&checkpoint, 65_536),
            Err(BrokerError::InvalidRecord(message)) if message.contains("checksum")
        ));
    }

    #[test]
    fn command_decoder_rejects_trailing_bytes() {
        let command = ChannelCommand::Finish {
            position: 1,
            message_id: 7,
        };
        let mut buffer = [0u8; ENCODED_COMMAND_BYTES];
        let len = encode_command(&command, &mut buffer);
        let mut encoded = buffer[..len].to_vec();
        encoded.push(0);
        assert!(decode_command(&encoded).is_err());
    }

    #[test]
    fn feature_one_requeue_keeps_the_legacy_wal_encoding() {
        let legacy = ChannelCommand::Requeue {
            position: 1,
            message_id: 7,
            available_at_ms: 10,
            attempts: 1,
            cumulative_count: None,
        };
        let mut encoded = [0u8; ENCODED_COMMAND_BYTES];
        let len = encode_command(&legacy, &mut encoded);
        let encoded = &encoded[..len];
        assert_eq!(encoded[0], 2);
        assert_eq!(encoded.len(), 27);
        assert!(matches!(
            decode_command(encoded).unwrap(),
            ChannelCommand::Requeue {
                cumulative_count: None,
                ..
            }
        ));

        let durable = ChannelCommand::Requeue {
            position: 1,
            message_id: 7,
            available_at_ms: 10,
            attempts: 1,
            cumulative_count: Some(1),
        };
        let mut encoded = [0u8; ENCODED_COMMAND_BYTES];
        let len = encode_command(&durable, &mut encoded);
        let encoded = &encoded[..len];
        assert_eq!(encoded[0], 7);
        assert_eq!(encoded.len(), 35);
    }

    #[test]
    fn recreating_a_channel_discards_an_orphaned_old_wal() {
        let root = tempdir().unwrap();
        let original = ChannelState::new("workers".into(), 0, false, 65_536);
        let mut store = ChannelStore::create(root.path(), &original).unwrap();
        store
            .append(&ChannelCommand::Pause { paused: true })
            .unwrap();
        drop(store);

        let checkpoint = root
            .path()
            .join(format!("{}.checkpoint", hex::encode("workers")));
        fs::remove_file(&checkpoint).unwrap();
        File::open(root.path()).unwrap().sync_all().unwrap();

        let replacement = ChannelState::new("workers".into(), 10, false, 65_536);
        drop(ChannelStore::create(root.path(), &replacement).unwrap());
        let (recovered, _) = ChannelStore::open(&checkpoint, 65_536).unwrap();
        assert!(!recovered.paused);
        assert_eq!(recovered.ack_floor_position, 10);
    }

    #[test]
    fn rejects_a_checkpoint_renamed_to_another_channel_identity() {
        let root = tempdir().unwrap();
        let state = ChannelState::new("workers".into(), 0, false, 65_536);
        drop(ChannelStore::create(root.path(), &state).unwrap());
        let original = root
            .path()
            .join(format!("{}.checkpoint", hex::encode("workers")));
        let renamed = root
            .path()
            .join(format!("{}.checkpoint", hex::encode("other")));
        fs::rename(original, &renamed).unwrap();

        assert!(matches!(
            ChannelStore::open(&renamed, 65_536),
            Err(BrokerError::InvalidRecord(message)) if message.contains("does not match")
        ));
    }
}
