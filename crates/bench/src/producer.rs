use super::{read_frame, Args};
use anyhow::Context;
use hdrhistogram::Histogram;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::Mutex;

#[derive(Clone, Copy)]
struct MessageShape {
    bytes: usize,
    batch_size: usize,
}

pub(crate) async fn run_workers(
    args: &Args,
    topic: &str,
    total_messages: Option<u64>,
    duration: Option<Duration>,
    histogram: Arc<Mutex<Histogram<u64>>>,
) -> anyhow::Result<u64> {
    let base = total_messages.map(|messages| messages / args.producers as u64);
    let remainder = total_messages.map(|messages| messages % args.producers as u64);
    let deadline = duration.map(|duration| Instant::now() + duration);
    let mut tasks = tokio::task::JoinSet::new();
    for producer in 0..args.producers {
        let count = base.map(|base| {
            base + u64::from((producer as u64) < remainder.expect("count has remainder"))
        });
        let address = args.address.clone();
        let topic = topic.to_owned();
        let histogram = Arc::clone(&histogram);
        let producer_rate = args.rate.map(|rate| {
            let base = rate / args.producers as u64;
            base + u64::from((producer as u64) < rate % args.producers as u64)
        });
        let shape = MessageShape {
            bytes: args.message_bytes,
            batch_size: args.batch_size,
        };
        tasks.spawn(async move {
            publish_worker(
                &address,
                &topic,
                count,
                deadline,
                shape,
                producer_rate,
                histogram,
            )
            .await
        });
    }
    let mut messages = 0u64;
    while let Some(result) = tasks.join_next().await {
        messages = messages.saturating_add(result.context("benchmark worker panicked")??);
    }
    Ok(messages)
}

async fn publish_worker(
    address: &str,
    topic: &str,
    count: Option<u64>,
    deadline: Option<Instant>,
    shape: MessageShape,
    rate: Option<u64>,
    histogram: Arc<Mutex<Histogram<u64>>>,
) -> anyhow::Result<u64> {
    let MessageShape {
        bytes: message_bytes,
        batch_size,
    } = shape;
    let mut stream = TcpStream::connect(address)
        .await
        .with_context(|| format!("connect to {address}"))?;
    stream.set_nodelay(true)?;
    // A slow first batch can fall outside the broker's initial command window.
    if rate.is_some() {
        stream.write_all(b"  V2NOP\n").await?;
    } else {
        stream.write_all(b"  V2").await?;
    }
    let command = format!("{} {topic}\n", if batch_size == 1 { "PUB" } else { "MPUB" });
    let body = vec![b'x'; message_bytes];
    let max_batch_body = 4usize
        .checked_add(
            batch_size
                .checked_mul(4usize.saturating_add(message_bytes))
                .context("batch body length overflow")?,
        )
        .context("batch body length overflow")?;
    if max_batch_body > u32::MAX as usize {
        anyhow::bail!("batch body exceeds the NSQ 32-bit frame limit");
    }
    let mut wire = Vec::with_capacity(command.len() + 4 + max_batch_body);
    let mut cached_wire_count = 0usize;
    let mut local = Histogram::<u64>::new_with_max(60_000_000, 3)?;
    let period = match rate {
        Some(0) => anyhow::bail!("fixed rate is lower than producer count"),
        Some(rate) => {
            let period_ns = 1_000_000_000u64 / rate.max(1);
            Some(Duration::from_nanos(period_ns.max(1)))
        }
        None => None,
    };
    let mut scheduled = Instant::now();

    let mut sent = 0u64;
    loop {
        if count.is_some_and(|count| sent >= count)
            || deadline.is_some_and(|deadline| Instant::now() >= deadline)
        {
            break;
        }
        let send_messages = count
            .map(|count| count.saturating_sub(sent).min(batch_size as u64))
            .unwrap_or(batch_size as u64) as usize;
        let started = if let Some(period) = period {
            scheduled += period
                .checked_mul(u32::try_from(send_messages).context("batch-size is too large")?)
                .context("fixed-rate schedule overflow")?;
            scheduled
        } else {
            Instant::now()
        };
        if cached_wire_count != send_messages {
            wire.clear();
            wire.extend_from_slice(command.as_bytes());
            if batch_size == 1 {
                wire.extend_from_slice(&(message_bytes as u32).to_be_bytes());
                wire.extend_from_slice(&body);
            } else {
                let batch_body = 4usize + send_messages * (4 + message_bytes);
                wire.extend_from_slice(&(batch_body as u32).to_be_bytes());
                wire.extend_from_slice(&(send_messages as u32).to_be_bytes());
                for _ in 0..send_messages {
                    wire.extend_from_slice(&(message_bytes as u32).to_be_bytes());
                    wire.extend_from_slice(&body);
                }
            }
            cached_wire_count = send_messages;
        }
        if !publish_batch(&mut stream, &wire, period.map(|_| scheduled), deadline).await? {
            break;
        }
        let latency = started.elapsed().as_micros().min(u64::MAX as u128) as u64;
        local.record(latency.max(1))?;
        sent += send_messages as u64;
    }
    histogram.lock().await.add(&local)?;
    Ok(sent)
}

async fn publish_batch(
    stream: &mut TcpStream,
    wire: &[u8],
    mut send_at: Option<Instant>,
    deadline: Option<Instant>,
) -> anyhow::Result<bool> {
    let (mut reader, mut writer) = stream.split();
    if send_at.is_none() {
        writer.write_all(wire).await?;
    }
    loop {
        let frame = read_frame(&mut reader, 1024);
        tokio::pin!(frame);
        let (kind, body) = if let Some(at) = send_at {
            let wake = deadline.map_or(at, |end| at.min(end));
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(wake.into()) => {
                    if deadline.is_some_and(|end| Instant::now() >= end) {
                        return Ok(false);
                    }
                    writer.write_all(wire).await?;
                    send_at = None;
                    // The timer can fire partway through a heartbeat header or body.
                    frame.await?
                }
                result = &mut frame => result?,
            }
        } else {
            frame.await?
        };
        if kind == 0 && body == b"_heartbeat_" {
            writer.write_all(b"NOP\n").await?;
        } else if send_at.is_none() && kind == 0 && body == b"OK" {
            return Ok(true);
        } else {
            anyhow::bail!("publish failed: {}", String::from_utf8_lossy(&body));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_frame;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    #[tokio::test]
    async fn paced_producer_answers_heartbeats_across_the_send_boundary() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let histogram = Arc::new(Mutex::new(Histogram::new(3)?));
        let worker = publish_worker(
            &address,
            "events",
            Some(1),
            None,
            MessageShape {
                bytes: 1,
                batch_size: 1,
            },
            Some(1),
            Arc::clone(&histogram),
        );
        let broker = async {
            let (mut peer, _) = listener.accept().await?;
            let mut handshake = [0; 8];
            peer.read_exact(&mut handshake).await?;
            assert_eq!(&handshake, b"  V2NOP\n");

            let heartbeat = test_frame(0, b"_heartbeat_");
            peer.write_all(&heartbeat).await?;
            let mut nop = [0; 4];
            peer.read_exact(&mut nop).await?;
            assert_eq!(&nop, b"NOP\n");

            // Finish the next heartbeat only after the scheduled PUB arrives.
            peer.write_all(&heartbeat[..3]).await?;
            let mut publish = [0; 16];
            peer.read_exact(&mut publish).await?;
            assert_eq!(&publish, b"PUB events\n\0\0\0\x01x");
            peer.write_all(&heartbeat[3..]).await?;
            peer.write_all(&test_frame(0, b"OK")).await?;
            peer.read_exact(&mut nop).await?;
            assert_eq!(&nop, b"NOP\n");
            anyhow::Ok(())
        };
        let (sent, ()) = timeout(Duration::from_secs(4), async {
            tokio::try_join!(worker, broker)
        })
        .await??;
        assert_eq!(sent, 1);
        assert_eq!(histogram.lock().await.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn paced_producer_stops_at_deadline_before_next_batch() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let deadline = Instant::now() + Duration::from_millis(200);
        let worker = publish_worker(
            &address,
            "events",
            None,
            Some(deadline),
            MessageShape {
                bytes: 1,
                batch_size: 8,
            },
            Some(1),
            Arc::new(Mutex::new(Histogram::new(3)?)),
        );
        let sent = timeout(Duration::from_secs(2), worker).await??;
        assert!(Instant::now() >= deadline);
        assert_eq!(sent, 0);
        Ok(())
    }
}
