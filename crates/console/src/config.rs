use anyhow::{bail, Context};
use rustqueue_telemetry::broker_response::{BrokerResponseLimit, LIMIT_ENV};
use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Config {
    pub address: SocketAddr,
    pub namespace: String,
    pub queue_name: String,
    pub console_token_file: PathBuf,
    pub static_dir: PathBuf,
    pub poll_interval: Duration,
    pub catalog_refresh_interval: Duration,
    pub history_minutes: usize,
    pub broker_http_port: u16,
    pub discovery_http_port: u16,
    pub max_broker_response_bytes: BrokerResponseLimit,
    pub management_enabled: bool,
    pub management_unlock: Duration,
    pub tombstone_ttl: Duration,
    pub secure_cookie: bool,
    pub auth_token_file: Option<PathBuf>,
    pub require_auth_for_reads: bool,
    pub allow_unauthenticated_proxy: bool,
}

impl Config {
    pub fn from_environment() -> anyhow::Result<Self> {
        let poll_seconds = parse("RUSTQUEUE_CONSOLE_POLL_SECONDS", 2u64)?;
        if !(1..=5).contains(&poll_seconds) {
            bail!("RUSTQUEUE_CONSOLE_POLL_SECONDS must be in 1..=5");
        }
        let history_minutes = parse("RUSTQUEUE_CONSOLE_HISTORY_MINUTES", 15usize)?;
        if !(1..=60).contains(&history_minutes) {
            bail!("RUSTQUEUE_CONSOLE_HISTORY_MINUTES must be in 1..=60");
        }
        let catalog_refresh_seconds = parse("RUSTQUEUE_CONSOLE_CATALOG_REFRESH_SECONDS", 30u64)?;
        if catalog_refresh_seconds < poll_seconds || catalog_refresh_seconds > 300 {
            bail!("RUSTQUEUE_CONSOLE_CATALOG_REFRESH_SECONDS must be in poll_seconds..=300");
        }
        let management_unlock_seconds =
            parse("RUSTQUEUE_CONSOLE_MANAGEMENT_UNLOCK_SECONDS", 1800u64)?;
        if !(60..=1800).contains(&management_unlock_seconds) {
            bail!("RUSTQUEUE_CONSOLE_MANAGEMENT_UNLOCK_SECONDS must be in 60..=1800");
        }
        let tombstone_seconds = parse("RUSTQUEUE_CONSOLE_TOMBSTONE_SECONDS", 600u64)?;
        if !(60..=86_400).contains(&tombstone_seconds) {
            bail!("RUSTQUEUE_CONSOLE_TOMBSTONE_SECONDS must be in 60..=86400");
        }
        let auth_token_file = env::var("RUSTQUEUE_CONSOLE_AUTH_TOKEN_FILE")
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from);
        let config = Self {
            address: env::var("RUSTQUEUE_CONSOLE_ADDRESS")
                .unwrap_or_else(|_| "0.0.0.0:4180".into())
                .parse()
                .context("parse RUSTQUEUE_CONSOLE_ADDRESS")?,
            namespace: env::var("POD_NAMESPACE").unwrap_or_else(|_| "default".into()),
            queue_name: env::var("RUSTQUEUE_NAME").unwrap_or_else(|_| "rustqueue".into()),
            console_token_file: env::var("RUSTQUEUE_CONSOLE_TOKEN_FILE")
                .unwrap_or_else(|_| "/run/secrets/rustqueue/console-token".into())
                .into(),
            static_dir: env::var("RUSTQUEUE_CONSOLE_STATIC_DIR")
                .unwrap_or_else(|_| "/usr/share/rustqueue-console".into())
                .into(),
            poll_interval: Duration::from_secs(poll_seconds),
            catalog_refresh_interval: Duration::from_secs(catalog_refresh_seconds),
            history_minutes,
            broker_http_port: parse("RUSTQUEUE_BROKER_HTTP_PORT", 4151u16)?,
            discovery_http_port: parse("RUSTQUEUE_DISCOVERY_HTTP_PORT", 4161u16)?,
            max_broker_response_bytes: parse(LIMIT_ENV, BrokerResponseLimit::default())?,
            management_enabled: parse("RUSTQUEUE_CONSOLE_MANAGEMENT_ENABLED", false)?,
            management_unlock: Duration::from_secs(management_unlock_seconds),
            tombstone_ttl: Duration::from_secs(tombstone_seconds),
            secure_cookie: parse("RUSTQUEUE_CONSOLE_SECURE_COOKIE", false)?,
            auth_token_file,
            require_auth_for_reads: parse("RUSTQUEUE_CONSOLE_REQUIRE_AUTH_FOR_READS", false)?,
            allow_unauthenticated_proxy: parse(
                "RUSTQUEUE_CONSOLE_ALLOW_UNAUTHENTICATED_PROXY",
                false,
            )?,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        if self.broker_http_port == 0 || self.discovery_http_port == 0 {
            bail!("RUSTQUEUE_BROKER_HTTP_PORT and RUSTQUEUE_DISCOVERY_HTTP_PORT must be nonzero");
        }
        if self.require_auth_for_reads && self.auth_token_file.is_none() {
            bail!(
                "RUSTQUEUE_CONSOLE_REQUIRE_AUTH_FOR_READS=true requires RUSTQUEUE_CONSOLE_AUTH_TOKEN_FILE"
            );
        }
        if self.management_enabled
            && self.auth_token_file.is_none()
            && !self.allow_unauthenticated_proxy
        {
            bail!(
                "RUSTQUEUE_CONSOLE_MANAGEMENT_ENABLED=true requires RUSTQUEUE_CONSOLE_AUTH_TOKEN_FILE \
                 unless RUSTQUEUE_CONSOLE_ALLOW_UNAUTHENTICATED_PROXY=true is explicitly set for an authenticating proxy"
            );
        }
        Ok(())
    }
}

fn parse<T>(name: &str, default: T) -> anyhow::Result<T>
where
    T: std::str::FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match env::var(name) {
        Ok(value) => value.parse().with_context(|| format!("parse {name}")),
        Err(_) => Ok(default),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_config() -> Config {
        Config {
            address: "127.0.0.1:4180".parse().unwrap(),
            namespace: "default".into(),
            queue_name: "rustqueue".into(),
            console_token_file: "/run/secrets/rustqueue/console-token".into(),
            static_dir: "/usr/share/rustqueue-console".into(),
            poll_interval: Duration::from_secs(2),
            catalog_refresh_interval: Duration::from_secs(30),
            history_minutes: 15,
            broker_http_port: 4151,
            discovery_http_port: 4161,
            max_broker_response_bytes: Default::default(),
            management_enabled: false,
            management_unlock: Duration::from_secs(1800),
            tombstone_ttl: Duration::from_secs(600),
            secure_cookie: false,
            auth_token_file: None,
            require_auth_for_reads: false,
            allow_unauthenticated_proxy: false,
        }
    }

    #[test]
    fn management_enabled_fails_closed_without_auth_or_explicit_proxy_opt_out() {
        let mut config = sample_config();
        assert!(config.validate().is_ok());

        config.management_enabled = true;
        assert!(config.validate().is_err());

        config.auth_token_file = Some("/run/secrets/console-auth".into());
        assert!(config.validate().is_ok());

        config.auth_token_file = None;
        config.allow_unauthenticated_proxy = true;
        assert!(config.validate().is_ok());

        config.require_auth_for_reads = true;
        assert!(config.validate().is_err());
    }
}
