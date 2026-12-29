pub mod broker_response;
pub mod routing;

use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const LATENCY_BUCKETS_US: [u64; 16] = [
    100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000,
    1_000_000, 2_500_000, 5_000_000, 10_000_000,
];

pub fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let mut diff = std::hint::black_box(left.len() ^ right.len());
    let max_len = left.len().max(right.len());
    for index in 0..max_len {
        let a = left.get(index).copied().unwrap_or(0);
        let b = right.get(index).copied().unwrap_or(0);
        diff |= usize::from(std::hint::black_box(a) ^ std::hint::black_box(b));
    }
    std::hint::black_box(diff) == 0
}

pub fn has_invalid_allowed_origin(origins: &[String]) -> bool {
    origins
        .iter()
        .any(|origin| !is_valid_allowed_origin(origin))
}

fn is_valid_allowed_origin(origin: &str) -> bool {
    let Some(authority) = origin
        .strip_prefix("http://")
        .or_else(|| origin.strip_prefix("https://"))
    else {
        return false;
    };
    if authority.is_empty()
        || !authority.is_ascii()
        || authority.bytes().any(|byte| {
            byte.is_ascii_control()
                || byte.is_ascii_whitespace()
                || matches!(byte, b'/' | b'?' | b'#' | b',' | b'@' | b'*' | b'\\')
        })
    {
        return false;
    }

    let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
        let Some((ipv6, suffix)) = rest.split_once(']') else {
            return false;
        };
        if ipv6.parse::<std::net::Ipv6Addr>().is_err() {
            return false;
        }
        let port = if suffix.is_empty() {
            None
        } else if let Some(port) = suffix.strip_prefix(':') {
            Some(port)
        } else {
            return false;
        };
        (None, port)
    } else {
        if authority.contains('[') || authority.contains(']') {
            return false;
        }
        match authority.split_once(':') {
            Some((host, port)) => {
                if port.contains(':') {
                    return false;
                }
                (Some(host), Some(port))
            }
            None => (Some(authority), None),
        }
    };

    if let Some(port) = port {
        if port.is_empty()
            || !port.bytes().all(|byte| byte.is_ascii_digit())
            || port.parse::<u16>().is_err_and(|_| true)
            || port.parse::<u16>().ok() == Some(0)
        {
            return false;
        }
    }

    if let Some(host) = host {
        return is_valid_origin_host(host);
    }

    true
}

fn is_valid_origin_host(host: &str) -> bool {
    if host.is_empty() || host.len() > 253 || host.starts_with('.') || host.ends_with('.') {
        return false;
    }
    let labels: Vec<&str> = host.split('.').collect();
    if labels.iter().any(|label| {
        label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    }) {
        return false;
    }
    if labels
        .iter()
        .all(|label| label.bytes().all(|byte| byte.is_ascii_digit()))
    {
        return host.parse::<std::net::Ipv4Addr>().is_ok();
    }
    true
}

pub fn format_host_port(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

pub fn http_origin(host: &str, port: u16) -> String {
    format!("http://{}", format_host_port(host, port))
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

pub fn now_ms_u64() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

pub fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(i64::MAX as u128) as i64
}

pub fn unix_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .min(i64::MAX as u64) as i64
}

#[cfg(feature = "http")]
#[derive(Debug)]
pub enum BoundedBodyError {
    TooLarge,
    Transport(reqwest::Error),
}

#[cfg(feature = "http")]
pub async fn read_body_bounded(
    mut response: reqwest::Response,
    maximum: usize,
) -> Result<bytes::Bytes, BoundedBodyError> {
    if response
        .content_length()
        .is_some_and(|length| length > maximum as u64)
    {
        return Err(BoundedBodyError::TooLarge);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(BoundedBodyError::Transport)?
    {
        if body.len().saturating_add(chunk.len()) > maximum {
            return Err(BoundedBodyError::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(bytes::Bytes::from(body))
}

#[cfg(feature = "http")]
pub async fn read_json_bounded_with_size<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
    maximum: usize,
) -> anyhow::Result<(T, usize)> {
    let body = match read_body_bounded(response, maximum).await {
        Ok(body) => body,
        Err(BoundedBodyError::TooLarge) => {
            anyhow::bail!("response body exceeds {maximum}-byte limit");
        }
        Err(BoundedBodyError::Transport(error)) => return Err(error.into()),
    };
    let len = body.len();
    Ok((serde_json::from_slice(&body)?, len))
}

#[cfg(feature = "http")]
pub async fn read_json_bounded<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
    maximum: usize,
) -> anyhow::Result<T> {
    Ok(read_json_bounded_with_size(response, maximum).await?.0)
}

pub struct LatencyHistogram {
    buckets: [AtomicU64; LATENCY_BUCKETS_US.len() + 1],
    sum_us: AtomicU64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct HistogramSnapshot {
    pub buckets: Vec<u64>,
    pub count: u64,
    pub sum_us: u64,
}

pub struct LatencyTimer {
    histogram: Arc<LatencyHistogram>,
    started: Instant,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_us: AtomicU64::new(0),
        }
    }
}

impl LatencyHistogram {
    pub fn observe(&self, duration: Duration) {
        let micros = duration.as_micros().min(u64::MAX as u128) as u64;
        let bucket = LATENCY_BUCKETS_US
            .iter()
            .position(|limit| micros <= *limit)
            .unwrap_or(LATENCY_BUCKETS_US.len());
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
        self.sum_us.fetch_add(micros, Ordering::Relaxed);
    }

    pub fn timer(self: &Arc<Self>) -> LatencyTimer {
        LatencyTimer {
            histogram: Arc::clone(self),
            started: Instant::now(),
        }
    }

    pub fn snapshot(&self) -> HistogramSnapshot {
        let buckets: Vec<u64> = self
            .buckets
            .iter()
            .map(|bucket| bucket.load(Ordering::Relaxed))
            .collect();
        let count = buckets.iter().copied().fold(0u64, u64::saturating_add);
        HistogramSnapshot {
            buckets,
            count,
            sum_us: self.sum_us.load(Ordering::Relaxed),
        }
    }
}

impl Drop for LatencyTimer {
    fn drop(&mut self) {
        self.histogram.observe(self.started.elapsed());
    }
}

pub fn render_prometheus(name: &str, help: &str, snapshot: &HistogramSnapshot) -> String {
    let mut output = format!("# HELP {name} {help}\n# TYPE {name} histogram\n");
    let mut cumulative = 0u64;
    for (index, limit) in LATENCY_BUCKETS_US.iter().enumerate() {
        let count = snapshot.buckets.get(index).copied().unwrap_or(0);
        cumulative = cumulative.saturating_add(count);
        output.push_str(&format!(
            "{name}_bucket{{le=\"{}\"}} {cumulative}\n",
            *limit as f64 / 1_000_000.0
        ));
    }
    cumulative = cumulative.saturating_add(
        snapshot
            .buckets
            .get(LATENCY_BUCKETS_US.len())
            .copied()
            .unwrap_or_default(),
    );
    output.push_str(&format!(
        "{name}_bucket{{le=\"+Inf\"}} {cumulative}\n{name}_sum {}\n{name}_count {cumulative}\n",
        snapshot.sum_us as f64 / 1_000_000.0,
    ));
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_cumulative_prometheus_buckets() {
        let histogram = LatencyHistogram::default();
        histogram.observe(Duration::from_micros(90));
        histogram.observe(Duration::from_micros(300));
        histogram.observe(Duration::from_secs(20));
        let rendered = render_prometheus("work_seconds", "work", &histogram.snapshot());
        assert!(rendered.contains("work_seconds_bucket{le=\"0.0001\"} 1"));
        assert!(rendered.contains("work_seconds_bucket{le=\"0.0005\"} 2"));
        assert!(rendered.contains("work_seconds_bucket{le=\"+Inf\"} 3"));
        assert!(rendered.contains("work_seconds_count 3"));
    }

    #[test]
    fn renders_short_snapshot_with_all_buckets_and_matching_inf_count() {
        let snapshot = HistogramSnapshot {
            buckets: vec![2, 1],
            count: 99,
            sum_us: 500,
        };
        let rendered = render_prometheus("short_seconds", "short", &snapshot);
        let bucket_lines = rendered
            .lines()
            .filter(|line| line.starts_with("short_seconds_bucket{"))
            .count();
        assert_eq!(bucket_lines, LATENCY_BUCKETS_US.len() + 1);
        assert!(rendered.contains("short_seconds_bucket{le=\"10\"} 3\n"));
        assert!(rendered.contains("short_seconds_bucket{le=\"+Inf\"} 3\n"));
        assert!(rendered.contains("short_seconds_count 3\n"));
    }

    #[test]
    fn concurrent_histogram_snapshots_always_keep_inf_equal_to_count() {
        let histogram = Arc::new(LatencyHistogram::default());
        let writer_hist = Arc::clone(&histogram);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer_stop = Arc::clone(&stop);
        let writer = std::thread::spawn(move || {
            let mut n = 0u64;
            while !writer_stop.load(Ordering::Relaxed) {
                writer_hist.observe(Duration::from_micros((n % 15_000_000) + 1));
                n = n.wrapping_add(1);
            }
        });
        for _ in 0..2_000 {
            let snapshot = histogram.snapshot();
            let sum: u64 = snapshot.buckets.iter().copied().sum();
            assert_eq!(snapshot.count, sum);
            let rendered = render_prometheus("conc_seconds", "conc", &snapshot);
            assert!(rendered.contains(&format!("conc_seconds_bucket{{le=\"+Inf\"}} {sum}\n")));
            assert!(rendered.contains(&format!("conc_seconds_count {sum}\n")));
        }
        stop.store(true, Ordering::Relaxed);
        writer.join().unwrap();
    }

    #[test]
    fn allowed_origin_validation_enforces_exact_origins() {
        for valid in [
            "http://localhost",
            "https://console.example.test",
            "http://127.0.0.1:14151",
            "https://[::1]:8443",
            "http://[2001:db8::1]",
        ] {
            assert!(
                !has_invalid_allowed_origin(&[valid.to_owned()]),
                "expected valid origin: {valid}"
            );
        }
        for invalid in [
            "",
            "*",
            "https://*",
            "https://*.example.com",
            "http://user@example.com",
            "http://example.com/path",
            "http://example.com?q=1",
            "http://example.com#frag",
            "http://a b",
            "http://example.com\r\nX-Test: 1",
            "http://example.com\0",
            "http://example.com:0",
            "http://example.com:70000",
            "http://example.com:abc",
            "http://example.com:",
            "http://999.999.999.999",
            "http://[::1]:0",
            "http://[not-ipv6]:8080",
            "http://-bad.example.com",
            "http://bad-.example.com",
            "ftp://example.com",
        ] {
            assert!(
                has_invalid_allowed_origin(&[invalid.to_owned()]),
                "expected invalid origin: {invalid:?}"
            );
        }
    }

    #[test]
    fn constant_time_eq_handles_equal_unequal_and_different_lengths() {
        assert!(constant_time_eq(b"", b""));
        assert!(constant_time_eq(b"secret-token", b"secret-token"));
        assert!(!constant_time_eq(b"secret-token", b"secret-tokeN"));
        assert!(!constant_time_eq(b"secret", b"secret-token"));
        assert!(!constant_time_eq(b"secret-token", b"secret"));
        assert!(!constant_time_eq(b"", b"\0"));
        assert!(!constant_time_eq(b"abc", b"abc\0"));
    }
}
