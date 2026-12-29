use std::fmt;
use std::str::FromStr;

pub const LIMIT_ENV: &str = "RUSTQUEUE_MAX_BROKER_RESPONSE_BYTES";

/// Per-broker body budget for full catalog reads by Console and rustqueuectl.
#[derive(Clone, Copy, Debug)]
pub struct BrokerResponseLimit(usize);

impl Default for BrokerResponseLimit {
    fn default() -> Self {
        Self(32 * 1024 * 1024)
    }
}

impl FromStr for BrokerResponseLimit {
    type Err = std::io::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value
            .parse::<usize>()
            .ok()
            .filter(|bytes| (1024 * 1024..=256 * 1024 * 1024).contains(bytes))
            .map(Self)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "expected a response limit in bytes between 1048576 and 268435456 (1–256 MiB)",
                )
            })
    }
}

impl fmt::Display for BrokerResponseLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl BrokerResponseLimit {
    /// A single response larger than the aggregate buffer budget still needs one slot.
    pub fn concurrency(self, buffer_budget_bytes: usize, max_requests: usize) -> usize {
        (buffer_budget_bytes / self.0).clamp(1, max_requests.max(1))
    }

    #[cfg(feature = "http")]
    pub async fn read_json<T: serde::de::DeserializeOwned>(
        self,
        response: reqwest::Response,
    ) -> anyhow::Result<T> {
        let body = match crate::read_body_bounded(response, self.0).await {
            Ok(body) => body,
            Err(crate::BoundedBodyError::TooLarge) => {
                anyhow::bail!("broker response exceeded the {self} byte limit. Increase {LIMIT_ENV} if memory permits")
            }
            Err(crate::BoundedBodyError::Transport(error)) => return Err(error.into()),
        };
        Ok(serde_json::from_slice(&body)?)
    }
}
