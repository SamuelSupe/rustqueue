use rustqueue_telemetry::routing::kodo::{STATS_HTTP_PORTS, TCP_PORTS};
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, Ipv4Addr};

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct BrokerEndpoint {
    pub address: IpAddr,
    pub http_port: u16,
}

impl BrokerEndpoint {
    pub fn registry_url(&self) -> String {
        format!(
            "{}/v1/registry",
            rustqueue_telemetry::http_origin(&self.address.to_string(), self.http_port)
        )
    }

    pub fn registry_head_url(&self) -> String {
        format!(
            "{}/v1/registry/head",
            rustqueue_telemetry::http_origin(&self.address.to_string(), self.http_port)
        )
    }
}

pub fn is_valid_broadcast_address(address: &str) -> bool {
    if address.is_empty()
        || address.len() > 253
        || !address.is_ascii()
        || address.bytes().any(|byte| {
            byte.is_ascii_control()
                || byte.is_ascii_whitespace()
                || matches!(
                    byte,
                    b'/' | b'?' | b'#' | b'@' | b'*' | b'\\' | b',' | b'[' | b']'
                )
        })
    {
        return false;
    }
    if address.parse::<IpAddr>().is_ok() {
        return true;
    }
    if address.contains(':') || address.starts_with('.') || address.ends_with('.') {
        return false;
    }
    let labels: Vec<&str> = address.split('.').collect();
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
        return address.parse::<Ipv4Addr>().is_ok();
    }
    true
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct BrokerRegistry {
    pub format: u8,
    pub revision: u64,
    pub node_id: u64,
    pub ready: bool,
    #[serde(default)]
    pub publish_ready: bool,
    #[serde(default)]
    pub consume_ready: bool,
    pub broadcast_address: String,
    pub tcp_port: u16,
    pub http_port: u16,
    #[serde(default)]
    pub stored_messages: u64,
    #[serde(default)]
    pub depth: u64,
    #[serde(default)]
    pub in_flight: u64,
    pub topics: Vec<RegistryTopic>,
    #[serde(default)]
    pub compatibility: Option<CompatibilityReport>,
}

impl BrokerRegistry {
    pub fn is_valid_for_endpoint(&self, endpoint: &BrokerEndpoint) -> bool {
        if self.format != 7
            || self.node_id == 0
            || self.tcp_port == 0
            || self.http_port == 0
            || self.http_port != endpoint.http_port
            || !is_valid_broadcast_address(&self.broadcast_address)
        {
            return false;
        }
        if let Ok(ip) = self.broadcast_address.parse::<IpAddr>() {
            if ip != endpoint.address {
                return false;
            }
        } else if !endpoint.address.is_loopback()
            && (self.broadcast_address.eq_ignore_ascii_case("localhost")
                || self
                    .broadcast_address
                    .eq_ignore_ascii_case("metadata.google.internal")
                || self.broadcast_address.eq_ignore_ascii_case("instance-data"))
        {
            return false;
        }
        true
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct BrokerRegistryHead {
    pub format: u8,
    pub revision: u64,
    pub node_id: u64,
    pub ready: bool,
    pub publish_ready: bool,
    pub consume_ready: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct CompatibilityReport {
    pub binary: BinaryCapabilities,
    pub storage: CompatibilityState,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct BinaryCapabilities {
    pub binary_version: String,
    pub data_format: u32,
    pub minimum_reader_feature_level: u32,
    pub maximum_reader_feature_level: u32,
    pub maximum_writer_feature_level: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct CompatibilityState {
    pub data_format: u32,
    pub active_writer_feature_level: u32,
    pub minimum_reader_feature_level: u32,
    pub generation: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct RegistryTopic {
    pub name: String,
    #[serde(default)]
    pub paused: bool,
    #[serde(default)]
    pub channels: Vec<String>,
    #[serde(default)]
    pub stored_messages: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Producer {
    pub remote_address: String,
    pub hostname: String,
    pub broadcast_address: String,
    pub tcp_port: u16,
    pub http_port: u16,
    pub version: String,
    pub node_id: u64,
}

impl Producer {
    pub fn from_registry(registry: &BrokerRegistry) -> Self {
        Self {
            remote_address: rustqueue_telemetry::format_host_port(
                &registry.broadcast_address,
                registry.tcp_port,
            ),
            hostname: registry.broadcast_address.clone(),
            broadcast_address: registry.broadcast_address.clone(),
            tcp_port: registry.tcp_port,
            http_port: registry.http_port,
            version: env!("CARGO_PKG_VERSION").into(),
            node_id: registry.node_id,
        }
    }

    pub fn gateway(address: String, ordinal: usize) -> Self {
        let tcp_port = TCP_PORTS.get(ordinal).copied().unwrap_or(TCP_PORTS[0]);
        let http_port = STATS_HTTP_PORTS
            .get(ordinal)
            .copied()
            .unwrap_or(STATS_HTTP_PORTS[0]);
        Self {
            remote_address: rustqueue_telemetry::format_host_port(&address, tcp_port),
            hostname: address.clone(),
            broadcast_address: address,
            tcp_port,
            http_port,
            version: env!("CARGO_PKG_VERSION").into(),
            node_id: 1_000_000u64.saturating_add(ordinal as u64),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broadcast_address_validation_blocks_injection_and_allows_hosts_and_ips() {
        for valid in [
            "127.0.0.1",
            "10.0.0.1",
            "::1",
            "2001:db8::1",
            "broker-0",
            "broker-0.rustqueue-brokers.default.svc.cluster.local",
        ] {
            assert!(is_valid_broadcast_address(valid), "expected valid: {valid}");
        }
        for invalid in [
            "",
            "169.254.169.254/latest/meta-data/#",
            "evil.com@127.0.0.1",
            "broker-1?x=1",
            "broker-1#frag",
            "broker-1:4150",
            "broker 1",
            "broker-1\r\n",
            "[2001:db8::1]",
            "-bad.example",
            "bad-.example",
            "999.999.999.999",
        ] {
            assert!(
                !is_valid_broadcast_address(invalid),
                "expected invalid: {invalid:?}"
            );
        }
    }

    #[test]
    fn producer_brackets_ipv6_remote_address() {
        let producer = Producer::gateway("2001:db8::1".into(), 0);
        assert_eq!(producer.remote_address, "[2001:db8::1]:4150");
    }
}
