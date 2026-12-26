use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const MAX_IDENTIFY_FIELD_BYTES: usize = 256;
pub const MAX_IDENTIFY_BODY_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum IdentifyError {
    #[error("{field} exceeds maximum length of {MAX_IDENTIFY_FIELD_BYTES} bytes")]
    FieldTooLong { field: &'static str },
    #[error("{field} contains unsupported control characters")]
    ControlCharacter { field: &'static str },
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct IdentifyRequest {
    #[serde(default)]
    pub client_id: String,
    #[serde(default)]
    pub hostname: String,
    #[serde(default)]
    pub feature_negotiation: bool,
    pub heartbeat_interval: Option<i64>,
    pub output_buffer_size: Option<i64>,
    pub output_buffer_timeout: Option<i64>,
    #[serde(default)]
    pub tls_v1: bool,
    #[serde(default)]
    pub snappy: bool,
    #[serde(default)]
    pub deflate: bool,
    pub deflate_level: Option<i32>,
    pub sample_rate: Option<i32>,
    #[serde(default)]
    pub user_agent: String,
    pub msg_timeout: Option<i64>,
}

impl IdentifyRequest {
    pub fn validate(&self) -> Result<(), IdentifyError> {
        validate_identify_field("client_id", &self.client_id)?;
        validate_identify_field("hostname", &self.hostname)?;
        validate_identify_field("user_agent", &self.user_agent)?;
        Ok(())
    }
}

fn validate_identify_field(field: &'static str, value: &str) -> Result<(), IdentifyError> {
    if value.len() > MAX_IDENTIFY_FIELD_BYTES {
        return Err(IdentifyError::FieldTooLong { field });
    }
    if value.bytes().any(|byte| byte.is_ascii_control()) {
        return Err(IdentifyError::ControlCharacter { field });
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize)]
pub struct IdentifyResponse {
    pub max_rdy_count: u64,
    pub version: String,
    pub max_msg_timeout: i64,
    pub msg_timeout: i64,
    pub tls_v1: bool,
    pub deflate: bool,
    pub deflate_level: i32,
    pub max_deflate_level: i32,
    pub snappy: bool,
    pub sample_rate: i32,
    pub auth_required: bool,
    pub output_buffer_size: i64,
    pub output_buffer_timeout: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_bounded_printable_identify_fields() {
        let request = IdentifyRequest {
            client_id: "a".repeat(MAX_IDENTIFY_FIELD_BYTES),
            hostname: "node-01.internal".into(),
            user_agent: "rustqueue-client/0.12".into(),
            ..IdentifyRequest::default()
        };
        assert_eq!(request.validate(), Ok(()));
    }

    #[test]
    fn rejects_oversized_identify_fields() {
        let oversized = "x".repeat(MAX_IDENTIFY_FIELD_BYTES + 1);
        for (field, request) in [
            (
                "client_id",
                IdentifyRequest {
                    client_id: oversized.clone(),
                    ..IdentifyRequest::default()
                },
            ),
            (
                "hostname",
                IdentifyRequest {
                    hostname: oversized.clone(),
                    ..IdentifyRequest::default()
                },
            ),
            (
                "user_agent",
                IdentifyRequest {
                    user_agent: oversized,
                    ..IdentifyRequest::default()
                },
            ),
        ] {
            assert_eq!(
                request.validate(),
                Err(IdentifyError::FieldTooLong { field })
            );
        }
    }

    #[test]
    fn rejects_control_characters_in_identify_fields() {
        for bad in [
            "bad\nline",
            "bad\rline",
            "bad\0nul",
            "bad\x1besc",
            "bad\x7f",
        ] {
            let request = IdentifyRequest {
                client_id: bad.into(),
                ..IdentifyRequest::default()
            };
            assert_eq!(
                request.validate(),
                Err(IdentifyError::ControlCharacter { field: "client_id" })
            );
        }
    }
}
