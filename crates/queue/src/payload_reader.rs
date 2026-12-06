use crate::delivery_budget::DeliveryHold;
use parking_lot::Mutex;
use rustqueue_storage::PayloadRef;
use rustqueue_telemetry::LatencyHistogram;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fs::File;
use std::io;
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender, TrySendError};
use std::sync::Arc;
use tokio::sync::oneshot;

#[cfg(target_os = "linux")]
mod uring;

type ReadFailure = (io::ErrorKind, String);
type ReadResult = Result<Vec<Arc<[u8]>>, ReadFailure>;
type ReadResponse = (ReadResult, Option<DeliveryHold>, PayloadLease);

struct ReadJob {
    missing_payloads: Option<Vec<PayloadRef>>,
    lease: PayloadLease,
    hold: Option<DeliveryHold>,
    response: oneshot::Sender<ReadResponse>,
}

impl ReadJob {
    fn payloads(&self) -> &[PayloadRef] {
        self.missing_payloads
            .as_deref()
            .unwrap_or(&self.lease.payloads)
    }
}

pub(crate) struct PayloadLease {
    active_paths: Arc<Mutex<HashMap<PathBuf, usize>>>,
    payloads: Vec<PayloadRef>,
}

pub(crate) struct PathLease {
    active_paths: Arc<Mutex<HashMap<PathBuf, usize>>>,
    paths: Vec<PathBuf>,
}

const MAX_COALESCED_READ: u64 = 2 * 1024 * 1024;
const MAX_COALESCE_GAP: u64 = 64 * 1024;

struct PayloadCache {
    values: HashMap<PayloadRef, Arc<[u8]>>,
    order: VecDeque<PayloadRef>,
    bytes: usize,
    max_bytes: usize,
}

struct FileCache {
    values: HashMap<PathBuf, Arc<File>>,
    order: VecDeque<PathBuf>,
    max_files: usize,
}

pub(crate) struct PayloadReader {
    cache: Mutex<PayloadCache>,
    files: Arc<Mutex<FileCache>>,
    sender: SyncSender<ReadJob>,
    active_paths: Arc<Mutex<HashMap<std::path::PathBuf, usize>>>,
    latency: Arc<LatencyHistogram>,
}

impl PayloadReader {
    pub fn new(
        cache_bytes: usize,
        workers: usize,
        queue_depth: usize,
        latency: Arc<LatencyHistogram>,
        storage_healthy: Arc<AtomicBool>,
        io_uring_enabled: bool,
    ) -> io::Result<Arc<Self>> {
        #[cfg(not(target_os = "linux"))]
        if io_uring_enabled {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "io_uring requires Linux",
            ));
        }
        let (sender, receiver) = sync_channel(queue_depth.max(1));
        let receiver = Arc::new(Mutex::new(receiver));
        let active_paths = Arc::new(Mutex::new(HashMap::new()));
        let files = Arc::new(Mutex::new(FileCache {
            values: HashMap::new(),
            order: VecDeque::new(),
            max_files: 256,
        }));
        let workers = if workers == 0 {
            std::thread::available_parallelism()
                .map_or(1, usize::from)
                .min(16)
        } else {
            workers.min(16)
        }
        .max(1);
        for index in 0..workers {
            let receiver = Arc::clone(&receiver);
            let files = Arc::clone(&files);
            let storage_healthy = Arc::clone(&storage_healthy);
            let (ready, started) = sync_channel::<io::Result<()>>(1);
            std::thread::Builder::new()
                .name(format!("rustqueue-payload-{index}"))
                .spawn(move || {
                    #[cfg(target_os = "linux")]
                    if io_uring_enabled {
                        uring::worker(receiver, files, storage_healthy, ready);
                        return;
                    }
                    if ready.send(Ok(())).is_ok() {
                        worker(receiver, files, storage_healthy);
                    }
                })?;
            started
                .recv()
                .map_err(|_| io::Error::other("payload reader failed to start"))??;
        }
        Ok(Arc::new(Self {
            cache: Mutex::new(PayloadCache {
                values: HashMap::new(),
                order: VecDeque::new(),
                bytes: 0,
                max_bytes: cache_bytes.max(1),
            }),
            files,
            sender,
            active_paths,
            latency,
        }))
    }

    #[cfg(test)]
    pub async fn read_many(&self, payloads: &[PayloadRef]) -> io::Result<Vec<Arc<[u8]>>> {
        let lease = self.retain(payloads.to_vec());
        self.read_retained(lease, None)
            .await
            .map(|(bodies, _)| bodies)
    }

    pub fn retain(&self, payloads: Vec<PayloadRef>) -> PayloadLease {
        if !payloads.is_empty() {
            let mut active = self.active_paths.lock();
            let mut i = 0;
            while i < payloads.len() {
                let path = &payloads[i].path;
                let mut count = 1usize;
                while i + count < payloads.len() && Arc::ptr_eq(&payloads[i + count].path, path) {
                    count += 1;
                }
                if let Some(entry) = active.get_mut(path.as_ref()) {
                    *entry += count;
                } else {
                    active.insert(path.as_ref().clone(), count);
                }
                i += count;
            }
        }
        PayloadLease {
            active_paths: Arc::clone(&self.active_paths),
            payloads,
        }
    }

    pub fn retain_paths(&self, paths: Vec<PathBuf>) -> PathLease {
        {
            let mut active = self.active_paths.lock();
            for path in &paths {
                *active.entry(path.clone()).or_default() += 1;
            }
        }
        PathLease {
            active_paths: Arc::clone(&self.active_paths),
            paths,
        }
    }

    pub async fn read_retained(
        &self,
        lease: PayloadLease,
        hold: Option<DeliveryHold>,
    ) -> io::Result<(Vec<Arc<[u8]>>, Option<DeliveryHold>)> {
        let _timer = self.latency.timer();
        let total = lease.payloads.len();
        let mut output: Vec<Option<Arc<[u8]>>> = Vec::new();
        let mut missing: Vec<usize> = Vec::new();
        let all_missing = {
            let cache = self.cache.lock();
            if cache.values.is_empty() {
                true
            } else {
                output.resize(total, None);
                for (index, payload) in lease.payloads.iter().enumerate() {
                    if let Some(body) = cache.values.get(payload).cloned() {
                        output[index] = Some(body);
                    } else {
                        missing.push(index);
                    }
                }
                missing.len() == total
            }
        };
        if !all_missing && missing.is_empty() {
            return Ok((output.into_iter().flatten().collect(), hold));
        }
        let missing_payloads = if all_missing {
            None
        } else {
            Some(
                missing
                    .iter()
                    .map(|index| lease.payloads[*index].clone())
                    .collect(),
            )
        };
        let (sender, receiver) = oneshot::channel();
        let job = ReadJob {
            missing_payloads,
            lease,
            hold,
            response: sender,
        };
        match self.sender.try_send(job) {
            Ok(()) => {}
            Err(TrySendError::Full(_job)) => {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "payload read queue is full",
                ));
            }
            Err(TrySendError::Disconnected(_job)) => {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "payload readers stopped",
                ));
            }
        }
        let (bodies, hold, lease) = receiver
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "payload reader stopped"))?;
        let bodies = bodies.map_err(|(kind, message)| io::Error::new(kind, message))?;
        if all_missing {
            let mut cache = self.cache.lock();
            if cache.max_bytes > PayloadCache::entry_bytes(0) {
                for (payload, body) in lease.payloads.iter().zip(&bodies) {
                    cache.insert(payload, Arc::clone(body));
                }
            }
            return Ok((bodies, hold));
        }
        {
            let mut cache = self.cache.lock();
            let cacheable = cache.max_bytes > PayloadCache::entry_bytes(0);
            for (index, body) in missing.into_iter().zip(bodies) {
                if cacheable {
                    cache.insert(&lease.payloads[index], Arc::clone(&body));
                }
                output[index] = Some(body);
            }
        }
        Ok((
            output
                .into_iter()
                .map(|body| body.expect("every payload read produced a body"))
                .collect(),
            hold,
        ))
    }

    pub fn retained_paths(&self) -> BTreeSet<std::path::PathBuf> {
        self.active_paths.lock().keys().cloned().collect()
    }

    pub fn has_active_under(&self, directory: &Path) -> bool {
        self.active_paths
            .lock()
            .keys()
            .any(|path| path.starts_with(directory))
    }

    pub fn prune_deleted_files(&self) {
        let mut files = self.files.lock();
        files.values.retain(|path, _| path.exists());
        let live: BTreeSet<_> = files.values.keys().cloned().collect();
        files.order.retain(|path| live.contains(path));
    }

    pub fn invalidate_under(&self, directory: &Path) {
        let mut cache = self.cache.lock();
        let removed: Vec<_> = cache
            .values
            .keys()
            .filter(|payload| payload.path.starts_with(directory))
            .cloned()
            .collect();
        for payload in removed {
            if let Some(body) = cache.values.remove(&payload) {
                cache.bytes -= PayloadCache::entry_bytes(body.len());
            }
        }
        cache
            .order
            .retain(|payload| !payload.path.starts_with(directory));
        drop(cache);

        let mut files = self.files.lock();
        files.values.retain(|path, _| !path.starts_with(directory));
        files.order.retain(|path| !path.starts_with(directory));
    }
}

impl Drop for PayloadLease {
    fn drop(&mut self) {
        release_paths(&self.active_paths, &self.payloads);
    }
}

impl Drop for PathLease {
    fn drop(&mut self) {
        let mut active = self.active_paths.lock();
        for path in &self.paths {
            let Some(count) = active.get_mut(path) else {
                continue;
            };
            *count -= 1;
            if *count == 0 {
                active.remove(path);
            }
        }
    }
}

impl PayloadCache {
    fn entry_bytes(body_len: usize) -> usize {
        // Charge both keys (map and FIFO), the value, and the body's Arc counters.
        let metadata = 2 * std::mem::size_of::<PayloadRef>()
            + std::mem::size_of::<Arc<[u8]>>()
            + 2 * std::mem::size_of::<usize>();
        body_len.saturating_add(metadata)
    }

    fn insert(&mut self, payload: &PayloadRef, body: Arc<[u8]>) {
        let bytes = Self::entry_bytes(body.len());
        if bytes > self.max_bytes || self.values.contains_key(payload) {
            return;
        }
        while self.bytes.saturating_add(bytes) > self.max_bytes {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(removed) = self.values.remove(&oldest) {
                self.bytes -= Self::entry_bytes(removed.len());
            }
        }
        self.bytes += bytes;
        self.order.push_back(payload.clone());
        self.values.insert(payload.clone(), body);
    }
}

fn worker(
    receiver: Arc<Mutex<Receiver<ReadJob>>>,
    files: Arc<Mutex<FileCache>>,
    storage_healthy: Arc<AtomicBool>,
) {
    let mut scratch = Vec::new();
    loop {
        let job = receiver.lock().recv();
        let Ok(job) = job else { return };
        let result = read_payloads(&files, job.payloads(), &mut scratch);
        complete_job(job, result, &storage_healthy);
    }
}

fn complete_job(job: ReadJob, result: io::Result<Vec<Arc<[u8]>>>, storage_healthy: &AtomicBool) {
    if result.is_err() {
        storage_healthy.store(false, Ordering::Release);
    }
    if job.response.is_closed() {
        return;
    }
    let result = result.map_err(|error| (error.kind(), error.to_string()));
    let _ = job.response.send((result, job.hold, job.lease));
}

fn read_payloads(
    files: &Mutex<FileCache>,
    payloads: &[PayloadRef],
    scratch: &mut Vec<u8>,
) -> io::Result<Vec<Arc<[u8]>>> {
    if payloads.is_empty() {
        return Ok(Vec::new());
    }
    let mut output: Vec<Option<Arc<[u8]>>> = vec![None; payloads.len()];
    let first_path = &payloads[0].path;
    if payloads.iter().all(|p| Arc::ptr_eq(&p.path, first_path)) {
        let mut indices: Vec<usize> = (0..payloads.len()).collect();
        if !payloads.windows(2).all(|w| w[0].offset <= w[1].offset) {
            indices.sort_by_key(|index| payloads[*index].offset);
        }
        let file = cached_file(files, first_path)?;
        read_file_group(&file, payloads, &indices, &mut output, scratch)?;
    } else {
        let mut groups = HashMap::<Arc<PathBuf>, Vec<usize>>::new();
        for (index, payload) in payloads.iter().enumerate() {
            groups
                .entry(Arc::clone(&payload.path))
                .or_default()
                .push(index);
        }
        for (path, mut indices) in groups {
            indices.sort_by_key(|index| payloads[*index].offset);
            let file = cached_file(files, &path)?;
            read_file_group(&file, payloads, &indices, &mut output, scratch)?;
        }
    }
    output
        .into_iter()
        .map(|body| body.ok_or_else(|| io::Error::other("payload batch result missing")))
        .collect()
}

#[cfg(unix)]
fn read_file_group(
    file: &File,
    payloads: &[PayloadRef],
    indices: &[usize],
    output: &mut [Option<Arc<[u8]>>],
    scratch: &mut Vec<u8>,
) -> io::Result<()> {
    for range in read_ranges(payloads, indices)? {
        if range.indices.len() > 1 && range.len <= MAX_COALESCED_READ as usize {
            if scratch.len() < range.len {
                scratch.resize(range.len, 0);
            }
            let buf = &mut scratch[..range.len];
            file.read_exact_at(buf, range.offset)?;
            collect_payloads_slice(&range, buf, payloads, output)?;
        } else {
            let mut bytes = vec![0; range.len];
            file.read_exact_at(&mut bytes, range.offset)?;
            collect_payloads(&range, bytes, payloads, output)?;
        }
    }
    Ok(())
}

#[cfg(unix)]
struct ReadRange {
    offset: u64,
    len: usize,
    indices: Vec<usize>,
}

#[cfg(unix)]
fn read_ranges(payloads: &[PayloadRef], indices: &[usize]) -> io::Result<Vec<ReadRange>> {
    let mut ranges = Vec::new();
    let mut cursor = 0;
    while cursor < indices.len() {
        let start_cursor = cursor;
        let start = payloads[indices[cursor]].offset;
        let mut end = payload_end(&payloads[indices[cursor]])?;
        cursor += 1;
        while cursor < indices.len() {
            let payload = &payloads[indices[cursor]];
            let candidate_end = payload_end(payload)?;
            if payload.offset > end.saturating_add(MAX_COALESCE_GAP)
                || candidate_end.saturating_sub(start) > MAX_COALESCED_READ
            {
                break;
            }
            end = end.max(candidate_end);
            cursor += 1;
        }
        ranges.push(ReadRange {
            offset: start,
            len: usize::try_from(end - start).map_err(io::Error::other)?,
            indices: indices[start_cursor..cursor].to_vec(),
        });
    }
    Ok(ranges)
}

#[cfg(unix)]
fn collect_payloads_slice(
    range: &ReadRange,
    bytes: &[u8],
    payloads: &[PayloadRef],
    output: &mut [Option<Arc<[u8]>>],
) -> io::Result<()> {
    for index in &range.indices {
        let payload = &payloads[*index];
        let from = usize::try_from(payload.offset - range.offset).map_err(io::Error::other)?;
        let slice = &bytes[from..from + payload.len as usize];
        verify_payload(payload, slice)?;
        output[*index] = Some(Arc::from(slice));
    }
    Ok(())
}

#[cfg(unix)]
fn collect_payloads(
    range: &ReadRange,
    bytes: Vec<u8>,
    payloads: &[PayloadRef],
    output: &mut [Option<Arc<[u8]>>],
) -> io::Result<()> {
    if range.indices.len() == 1 {
        let index = range.indices[0];
        verify_payload(&payloads[index], &bytes)?;
        output[index] = Some(Arc::from(bytes));
        return Ok(());
    }
    collect_payloads_slice(range, &bytes, payloads, output)
}

#[cfg(not(unix))]
fn read_file_group(
    file: &File,
    payloads: &[PayloadRef],
    indices: &[usize],
    output: &mut [Option<Arc<[u8]>>],
    _scratch: &mut Vec<u8>,
) -> io::Result<()> {
    for index in indices {
        output[*index] = Some(Arc::from(payloads[*index].read_verified_from(file)?));
    }
    Ok(())
}

fn payload_end(payload: &PayloadRef) -> io::Result<u64> {
    payload
        .offset
        .checked_add(payload.len as u64)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "payload offset overflow"))
}

fn verify_payload(payload: &PayloadRef, body: &[u8]) -> io::Result<()> {
    if crc32c::crc32c(body) == payload.crc32c {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!("payload checksum mismatch at {}", payload.path.display()),
    ))
}

fn cached_file(files: &Mutex<FileCache>, path: &Path) -> io::Result<Arc<File>> {
    if let Some(file) = files.lock().values.get(path).cloned() {
        return Ok(file);
    }
    let opened = Arc::new(File::open(path)?);
    let mut files = files.lock();
    if let Some(file) = files.values.get(path).cloned() {
        return Ok(file);
    }
    while files.values.len() >= files.max_files {
        let Some(oldest) = files.order.pop_front() else {
            break;
        };
        files.values.remove(&oldest);
    }
    let path = path.to_path_buf();
    files.order.push_back(path.clone());
    files.values.insert(path, Arc::clone(&opened));
    Ok(opened)
}

fn release_paths(
    active_paths: &Mutex<HashMap<std::path::PathBuf, usize>>,
    payloads: &[PayloadRef],
) {
    if payloads.is_empty() {
        return;
    }
    let mut active = active_paths.lock();
    let mut i = 0;
    while i < payloads.len() {
        let path = &payloads[i].path;
        let mut count = 1usize;
        while i + count < payloads.len() && Arc::ptr_eq(&payloads[i + count].path, path) {
            count += 1;
        }
        if let Some(entry) = active.get_mut(path.as_ref()) {
            *entry = entry.saturating_sub(count);
            if *entry == 0 {
                active.remove(path.as_ref());
            }
        }
        i += count;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::delivery_budget::DeliveryBudget;
    use rustqueue_telemetry::LatencyHistogram;
    use tempfile::tempdir;

    fn reader(cache_bytes: usize, queue_depth: usize) -> (Arc<PayloadReader>, Arc<AtomicBool>) {
        let storage_healthy = Arc::new(AtomicBool::new(true));
        (
            PayloadReader::new(
                cache_bytes,
                1,
                queue_depth,
                Arc::new(LatencyHistogram::default()),
                Arc::clone(&storage_healthy),
                std::env::var_os("RUSTQUEUE_TEST_IO_URING").is_some(),
            )
            .unwrap(),
            storage_healthy,
        )
    }

    #[test]
    fn payload_lease_keeps_segment_visible_to_gc_until_drop() {
        let root = tempdir().unwrap();
        let path = root.path().join("payload");
        let payload = PayloadRef {
            path: Arc::new(path.clone()),
            offset: 0,
            len: 1,
            crc32c: 0,
        };
        let (reader, _) = reader(1, 1);
        let lease = reader.retain(vec![payload]);
        assert!(reader.retained_paths().contains(&path));
        assert!(reader.has_active_under(root.path()));
        drop(lease);
        assert!(!reader.retained_paths().contains(&path));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn segment_fd_cache_avoids_opening_each_payload() {
        let root = tempdir().unwrap();
        let path = root.path().join("payload");
        std::fs::write(&path, b"payload").unwrap();
        let payload = PayloadRef {
            path: Arc::new(path.clone()),
            offset: 0,
            len: 7,
            crc32c: crc32c::crc32c(b"payload"),
        };
        let (reader, _) = reader(1, 4);
        assert_eq!(
            &*reader
                .read_many(std::slice::from_ref(&payload))
                .await
                .unwrap()[0],
            b"payload"
        );
        std::fs::remove_file(path).unwrap();
        assert_eq!(
            &*reader
                .read_many(std::slice::from_ref(&payload))
                .await
                .unwrap()[0],
            b"payload"
        );
    }

    #[tokio::test]
    async fn tiny_payloads_cannot_fill_the_cache_with_uncharged_entries() {
        let root = tempdir().unwrap();
        let path = Arc::new(root.path().join("payload"));
        std::fs::write(&*path, [1; 256]).unwrap();
        let payloads: Vec<_> = (0..256)
            .map(|offset| PayloadRef {
                path: Arc::clone(&path),
                offset,
                len: 1,
                crc32c: crc32c::crc32c(&[1]),
            })
            .collect();
        let (reader, _) = reader(1024, 1);
        for chunk in payloads.chunks(64) {
            assert_eq!(reader.read_many(chunk).await.unwrap().len(), chunk.len());
        }
        {
            let cache = reader.cache.lock();
            assert!(cache.values.contains_key(payloads.last().unwrap()));
            assert!(cache.values.len() * std::mem::size_of::<PayloadRef>() <= 1024);
        }
        reader.invalidate_under(root.path());
        assert_eq!(reader.cache.lock().bytes, 0);
    }

    #[tokio::test]
    async fn invalidation_drops_stale_payloads_and_file_descriptors() {
        let root = tempdir().unwrap();
        let path = root.path().join("payload");
        std::fs::write(&path, b"old").unwrap();
        let old = PayloadRef {
            path: Arc::new(path.clone()),
            offset: 0,
            len: 3,
            crc32c: crc32c::crc32c(b"old"),
        };
        let (reader, _) = reader(1024, 4);
        assert_eq!(&*reader.read_many(&[old]).await.unwrap()[0], b"old");

        std::fs::remove_file(&path).unwrap();
        std::fs::write(&path, b"new").unwrap();
        reader.invalidate_under(root.path());
        let new = PayloadRef {
            path: Arc::new(path),
            offset: 0,
            len: 3,
            crc32c: crc32c::crc32c(b"new"),
        };
        assert_eq!(&*reader.read_many(&[new]).await.unwrap()[0], b"new");
    }

    #[tokio::test]
    async fn corrupt_payload_marks_the_reader_unhealthy_before_replying() {
        let root = tempdir().unwrap();
        let path = root.path().join("payload");
        std::fs::write(&path, b"bad").unwrap();
        let payload = PayloadRef {
            path: Arc::new(path),
            offset: 0,
            len: 3,
            crc32c: crc32c::crc32c(b"good"),
        };
        let good_path = root.path().join("good");
        std::fs::write(&good_path, b"good").unwrap();
        let good = PayloadRef {
            path: Arc::new(good_path),
            offset: 0,
            len: 4,
            crc32c: crc32c::crc32c(b"good"),
        };
        let large_path = root.path().join("large");
        let large_body = vec![0x5a; MAX_COALESCED_READ as usize + 17];
        std::fs::write(&large_path, &large_body).unwrap();
        let large = PayloadRef {
            path: Arc::new(large_path),
            offset: 0,
            len: large_body.len() as u32,
            crc32c: crc32c::crc32c(&large_body) ^ 1,
        };
        for batch in [vec![payload.clone()], vec![good, payload], vec![large]] {
            let (reader, storage_healthy) = reader(1024, 4);
            let error = reader.read_many(&batch).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert!(!storage_healthy.load(Ordering::Acquire));
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn sparse_multi_file_reads_preserve_order_across_batches_and_large_payloads() {
        let root = tempdir().unwrap();
        let paths: Vec<_> = (0..2)
            .map(|index| Arc::new(root.path().join(index.to_string())))
            .collect();
        let files: Vec<_> = paths
            .iter()
            .map(|path| File::create(path.as_ref()).unwrap())
            .collect();
        let mut payloads = Vec::new();
        let mut expected = Vec::new();
        for index in 0..150 {
            let body = format!("payload-{index}").into_bytes();
            let offset = (index / 2 * 131_072) as u64;
            files[index % 2].write_all_at(&body, offset).unwrap();
            payloads.push(PayloadRef {
                path: Arc::clone(&paths[index % 2]),
                offset,
                len: body.len() as u32,
                crc32c: crc32c::crc32c(&body),
            });
            expected.push(body);
        }
        let large = vec![0x5a; MAX_COALESCED_READ as usize + 17];
        let offset = 32 * 1024 * 1024;
        files[0].write_all_at(&large, offset).unwrap();
        payloads.push(PayloadRef {
            path: Arc::clone(&paths[0]),
            offset,
            len: large.len() as u32,
            crc32c: crc32c::crc32c(&large),
        });
        expected.push(large);
        payloads.reverse();
        expected.reverse();
        let (reader, healthy) = reader(1, 4);
        let actual = reader.read_many(&payloads).await.unwrap();
        for (actual, expected) in actual.iter().zip(expected) {
            assert_eq!(actual.as_ref(), expected);
        }
        assert!(healthy.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn truncated_payload_fails_closed_instead_of_returning_a_partial_body() {
        let root = tempdir().unwrap();
        let path = root.path().join("payload");
        std::fs::write(&path, b"short").unwrap();
        let payload = PayloadRef {
            path: Arc::new(path),
            offset: 0,
            len: 10,
            crc32c: 0,
        };
        let good_path = root.path().join("good");
        std::fs::write(&good_path, b"good").unwrap();
        let good = PayloadRef {
            path: Arc::new(good_path),
            offset: 0,
            len: 4,
            crc32c: crc32c::crc32c(b"good"),
        };
        for batch in [vec![payload.clone()], vec![good, payload]] {
            let (reader, healthy) = reader(1, 4);
            let error = reader.read_many(&batch).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
            assert!(!healthy.load(Ordering::Acquire));
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancelled_payload_read_keeps_its_byte_budget_until_the_worker_finishes() {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let root = tempdir().unwrap();
        let path = root.path().join("payload");
        let fifo = CString::new(path.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        let payload = PayloadRef {
            path: Arc::new(path.clone()),
            offset: 0,
            len: 1,
            crc32c: 0,
        };
        let (reader, _) = reader(1, 1);
        let lease = reader.retain(vec![payload]);
        let budget = DeliveryBudget::new(2, 1);
        let hold = budget.acquire(1).await.unwrap();
        assert_eq!(budget.snapshot().in_flight_bytes, 2);

        let mut reading = Box::pin(reader.read_retained(lease, Some(hold)));
        std::future::poll_fn(|context| {
            assert!(
                std::future::Future::poll(reading.as_mut(), context).is_pending(),
                "the FIFO-backed payload read must remain pending"
            );
            std::task::Poll::Ready(())
        })
        .await;
        drop(reading);
        assert_eq!(budget.snapshot().in_flight_bytes, 2);

        drop(std::fs::OpenOptions::new().write(true).open(path).unwrap());
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while budget.snapshot().in_flight_bytes != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}
