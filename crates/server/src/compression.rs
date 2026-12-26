use async_compression::tokio::write::DeflateEncoder;
use async_compression::Level;
use flate2::{Decompress, FlushDecompress, Status};
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf, ReadHalf, WriteHalf};

/// Grace window of decompressed bytes before expansion-ratio limits are enforced.
const DECOMPRESS_GRACE_BYTES: u64 = 64 * 1024;
/// Maximum allowed decompressed-to-compressed expansion ratio after the grace window.
const MAX_DECOMPRESS_EXPANSION_RATIO: u64 = 64;
/// Maximum Snappy framing chunk payload length permitted before rejecting malformed frames.
const MAX_SNAPPY_CHUNK_LEN: usize = 128 * 1024;

pub trait ClientIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T> ClientIo for T where T: AsyncRead + AsyncWrite + Unpin + Send {}
pub type BoxIo = Box<dyn ClientIo>;

pub fn snappy(io: BoxIo) -> BoxIo {
    let compressed_in = Arc::new(AtomicU64::new(0));
    let guarded_inner = SnappyFrameGuard::new(io, Arc::clone(&compressed_in));
    let snappy_io = tokio_snappy::SnappyIO::new(guarded_inner);
    Box::new(RatioGuardedIo {
        inner: snappy_io,
        compressed_in,
        decompressed_out: 0,
    })
}

pub fn deflate(io: BoxIo, level: i32) -> BoxIo {
    let (read, write) = tokio::io::split(io);
    let read = DeflateReader::new(read);
    let write = DeflateEncoder::with_quality(write, Level::Precise(level));
    Box::new(SplitIo { read, write })
}

fn check_expansion_ratio(compressed_in: u64, decompressed_out: u64) -> io::Result<()> {
    if decompressed_out > DECOMPRESS_GRACE_BYTES
        && decompressed_out
            > compressed_in
                .max(1)
                .saturating_mul(MAX_DECOMPRESS_EXPANSION_RATIO)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "decompression expansion ratio exceeded limit",
        ));
    }
    Ok(())
}

/// Validates Snappy framing chunk lengths and tracks raw compressed bytes read
/// before handing data to `tokio_snappy::SnappyIO`.
struct SnappyFrameGuard<T> {
    inner: T,
    compressed_in: Arc<AtomicU64>,
    header_buf: [u8; 4],
    header_len: usize,
    chunk_remaining: usize,
}

impl<T> SnappyFrameGuard<T> {
    fn new(inner: T, compressed_in: Arc<AtomicU64>) -> Self {
        Self {
            inner,
            compressed_in,
            header_buf: [0; 4],
            header_len: 0,
            chunk_remaining: 0,
        }
    }

    fn inspect_bytes(&mut self, bytes: &[u8]) -> io::Result<()> {
        let mut idx = 0;
        while idx < bytes.len() {
            if self.chunk_remaining > 0 {
                let take = self.chunk_remaining.min(bytes.len() - idx);
                self.chunk_remaining -= take;
                idx += take;
                continue;
            }
            let need = 4 - self.header_len;
            let take = need.min(bytes.len() - idx);
            self.header_buf[self.header_len..self.header_len + take]
                .copy_from_slice(&bytes[idx..idx + take]);
            self.header_len += take;
            idx += take;
            if self.header_len == 4 {
                let chunk_len = usize::from(self.header_buf[1])
                    | (usize::from(self.header_buf[2]) << 8)
                    | (usize::from(self.header_buf[3]) << 16);
                if chunk_len > MAX_SNAPPY_CHUNK_LEN {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "Snappy framing chunk length exceeds limit",
                    ));
                }
                self.chunk_remaining = chunk_len;
                self.header_len = 0;
            }
        }
        Ok(())
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for SnappyFrameGuard<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        let before = buf.filled().len();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(())) => {
                let newly_read = &buf.filled()[before..];
                if !newly_read.is_empty() {
                    this.compressed_in
                        .fetch_add(newly_read.len() as u64, Ordering::Relaxed);
                    if let Err(error) = this.inspect_bytes(newly_read) {
                        buf.set_filled(before);
                        return Poll::Ready(Err(error));
                    }
                }
                Poll::Ready(Ok(()))
            }
        }
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for SnappyFrameGuard<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.as_mut().get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.as_mut().get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.as_mut().get_mut().inner).poll_shutdown(cx)
    }
}

struct RatioGuardedIo<T> {
    inner: T,
    compressed_in: Arc<AtomicU64>,
    decompressed_out: u64,
}

impl<T: AsyncRead + Unpin> AsyncRead for RatioGuardedIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        let before = buf.filled().len();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(())) => {
                let produced = buf.filled().len().saturating_sub(before) as u64;
                this.decompressed_out = this.decompressed_out.saturating_add(produced);
                let compressed = this.compressed_in.load(Ordering::Relaxed);
                if let Err(error) = check_expansion_ratio(compressed, this.decompressed_out) {
                    buf.set_filled(before);
                    return Poll::Ready(Err(error));
                }
                Poll::Ready(Ok(()))
            }
        }
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for RatioGuardedIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.as_mut().get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.as_mut().get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.as_mut().get_mut().inner).poll_shutdown(cx)
    }
}

struct SplitIo {
    read: DeflateReader<ReadHalf<BoxIo>>,
    write: DeflateEncoder<WriteHalf<BoxIo>>,
}

/// Reads the raw, indefinitely sync-flushed DEFLATE stream used by NSQ.
/// `pynsq` legitimately produces `BufError` when zlib needs another input
/// chunk, so that status is treated as backpressure instead of corruption.
struct DeflateReader<R> {
    inner: R,
    decoder: Decompress,
    compressed: Box<[u8; 16 * 1024]>,
    start: usize,
    end: usize,
}

impl<R> DeflateReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            decoder: Decompress::new(false),
            compressed: Box::new([0; 16 * 1024]),
            start: 0,
            end: 0,
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for DeflateReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        output: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        if output.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        loop {
            if this.start < this.end {
                let before_in = this.decoder.total_in();
                let before_out = this.decoder.total_out();
                let status = this.decoder.decompress(
                    &this.compressed[this.start..this.end],
                    output.initialize_unfilled(),
                    FlushDecompress::None,
                )?;
                let consumed = (this.decoder.total_in() - before_in) as usize;
                let produced = (this.decoder.total_out() - before_out) as usize;
                this.start += consumed;

                if let Err(error) =
                    check_expansion_ratio(this.decoder.total_in(), this.decoder.total_out())
                {
                    return Poll::Ready(Err(error));
                }
                output.advance(produced);

                if produced > 0 || status == Status::StreamEnd {
                    return Poll::Ready(Ok(()));
                }
                if consumed > 0 {
                    continue;
                }
            }

            if this.start > 0 {
                this.compressed.copy_within(this.start..this.end, 0);
                this.end -= this.start;
                this.start = 0;
            }
            if this.end == this.compressed.len() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "DEFLATE decoder made no progress",
                )));
            }

            let mut incoming = ReadBuf::new(&mut this.compressed[this.end..]);
            match Pin::new(&mut this.inner).poll_read(context, &mut incoming) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {
                    let read = incoming.filled().len();
                    if read == 0 {
                        return Poll::Ready(Ok(()));
                    }
                    this.end += read;
                }
            }
        }
    }
}

impl AsyncRead for SplitIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.read).poll_read(context, buffer)
    }
}

impl AsyncWrite for SplitIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.write).poll_write(context, buffer)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.write).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.write).poll_shutdown(context)
    }
}

#[cfg(test)]
mod tests {
    use super::{snappy, DeflateReader};
    use flate2::write::DeflateEncoder as SyncDeflateEncoder;
    use flate2::Compression;
    use std::io::{ErrorKind, Write};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn reads_python_style_sync_flushed_stream() {
        let mut encoder = SyncDeflateEncoder::new(Vec::new(), Compression::new(6));
        encoder.write_all(b"SUB events workers\n").unwrap();
        encoder.flush().unwrap();
        encoder.write_all(b"RDY 1\n").unwrap();
        encoder.flush().unwrap();
        let compressed = encoder.get_ref().clone();

        let (mut sender, receiver) = tokio::io::duplex(64);
        let send = tokio::spawn(async move {
            for chunk in compressed.chunks(3) {
                sender.write_all(chunk).await.unwrap();
            }
        });
        let mut reader = DeflateReader::new(receiver);
        let mut decoded = Vec::new();
        reader.read_to_end(&mut decoded).await.unwrap();
        send.await.unwrap();
        assert_eq!(decoded, b"SUB events workers\nRDY 1\n");
    }

    #[tokio::test]
    async fn rejects_deflate_compression_bomb() {
        let mut encoder = SyncDeflateEncoder::new(Vec::new(), Compression::best());
        // 512 KiB of zeros compresses to < 1 KiB (>500:1 expansion ratio).
        encoder.write_all(&vec![0u8; 512 * 1024]).unwrap();
        let compressed = encoder.finish().unwrap();
        assert!(compressed.len() < 4096);

        let (mut sender, receiver) = tokio::io::duplex(4096);
        let send = tokio::spawn(async move {
            let _ = sender.write_all(&compressed).await;
        });
        let mut reader = DeflateReader::new(receiver);
        let mut decoded = Vec::new();
        let error = reader.read_to_end(&mut decoded).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        send.await.unwrap();
    }

    #[tokio::test]
    async fn rejects_oversized_snappy_framing_chunk_header() {
        let (mut sender, receiver) = tokio::io::duplex(64);
        let send = tokio::spawn(async move {
            // Chunk type 0x00 with 24-bit little-endian length = 0xFFFFFF (~16 MiB).
            let _ = sender.write_all(&[0x00, 0xff, 0xff, 0xff]).await;
        });
        let mut reader = snappy(Box::new(receiver));
        let mut buf = [0u8; 64];
        let error = reader.read(&mut buf).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        send.await.unwrap();
    }

    #[tokio::test]
    async fn allows_legitimate_snappy_roundtrip() {
        let payload = b"SUB events workers\nRDY 10\n".repeat(128);
        let expected = payload.clone();
        let (sender, receiver) = tokio::io::duplex(4096);
        let send = tokio::spawn(async move {
            let mut encoder = tokio_snappy::SnappyIO::new(sender);
            encoder.write_all(&payload).await.unwrap();
            encoder.flush().await.unwrap();
            encoder.shutdown().await.unwrap();
        });
        let mut reader = snappy(Box::new(receiver));
        let mut decoded = vec![0u8; expected.len()];
        reader.read_exact(&mut decoded).await.unwrap();
        assert_eq!(decoded, expected);
        send.await.unwrap();
    }

    #[tokio::test]
    async fn ratio_guarded_io_rejects_excessive_expansion_without_panicking() {
        use super::RatioGuardedIo;
        use std::sync::atomic::AtomicU64;
        use std::sync::Arc;

        let compressed_in = Arc::new(AtomicU64::new(16));
        let expanded = vec![0u8; 128 * 1024];
        let (mut sender, receiver) = tokio::io::duplex(4096);
        let send = tokio::spawn(async move {
            let _ = sender.write_all(&expanded).await;
        });
        let mut guarded = RatioGuardedIo {
            inner: receiver,
            compressed_in,
            decompressed_out: 0,
        };
        let mut decoded = Vec::new();
        let error = guarded.read_to_end(&mut decoded).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        drop(guarded);
        send.await.unwrap();
    }
}
