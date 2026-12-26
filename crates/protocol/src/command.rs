use crate::validate_name;
use thiserror::Error;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    Identify,
    Auth,
    Subscribe { topic: String, channel: String },
    Publish { topic: String },
    MultiPublish { topic: String },
    DeferredPublish { topic: String, delay_ms: u64 },
    Ready(u64),
    Finish(u64),
    Requeue { id: u64, delay_ms: i64 },
    Touch(u64),
    Close,
    Noop,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CommandError {
    #[error("E_INVALID {0}")]
    Invalid(&'static str),
    #[error("E_BAD_TOPIC invalid topic")]
    BadTopic,
    #[error("E_BAD_CHANNEL invalid channel")]
    BadChannel,
}

impl Command {
    pub fn parse(line: &[u8]) -> Result<Self, CommandError> {
        let line =
            std::str::from_utf8(line).map_err(|_| CommandError::Invalid("command is not UTF-8"))?;
        let line = line.strip_suffix('\n').unwrap_or(line);
        let line = line.strip_suffix('\r').unwrap_or(line);
        if line.is_empty() {
            return Err(CommandError::Invalid("empty command"));
        }
        if line
            .bytes()
            .any(|byte| byte.is_ascii_control() || (byte.is_ascii_whitespace() && byte != b' '))
        {
            return Err(CommandError::Invalid(
                "command contains unsupported whitespace or control characters",
            ));
        }
        let mut parts = line.split(' ');
        let command = parts.next().ok_or(CommandError::Invalid("empty command"))?;
        let arg1 = parts.next();
        let arg2 = parts.next();
        let extra = parts.next();

        match (command, arg1, arg2, extra) {
            ("IDENTIFY", None, None, None) => Ok(Self::Identify),
            ("AUTH", None, None, None) => Ok(Self::Auth),
            ("SUB", Some(topic), Some(channel), None) => {
                validate_name(topic).map_err(|_| CommandError::BadTopic)?;
                validate_name(channel).map_err(|_| CommandError::BadChannel)?;
                Ok(Self::Subscribe {
                    topic: topic.to_owned(),
                    channel: channel.to_owned(),
                })
            }
            ("PUB", Some(topic), None, None) => {
                validate_name(topic).map_err(|_| CommandError::BadTopic)?;
                Ok(Self::Publish {
                    topic: topic.to_owned(),
                })
            }
            ("MPUB", Some(topic), None, None) => {
                validate_name(topic).map_err(|_| CommandError::BadTopic)?;
                Ok(Self::MultiPublish {
                    topic: topic.to_owned(),
                })
            }
            ("DPUB", Some(topic), Some(delay), None) => {
                validate_name(topic).map_err(|_| CommandError::BadTopic)?;
                Ok(Self::DeferredPublish {
                    topic: topic.to_owned(),
                    delay_ms: parse_u64(delay)?,
                })
            }
            ("RDY", None, None, None) => Ok(Self::Ready(1)),
            ("RDY", Some(count), None, None) => Ok(Self::Ready(parse_u64(count)?)),
            ("FIN", Some(id), None, None) => Ok(Self::Finish(parse_id(id)?)),
            ("REQ", Some(id), Some(delay), None) => Ok(Self::Requeue {
                id: parse_id(id)?,
                delay_ms: parse_i64(delay)?,
            }),
            ("TOUCH", Some(id), None, None) => Ok(Self::Touch(parse_id(id)?)),
            ("CLS", None, None, None) => Ok(Self::Close),
            ("NOP", None, None, None) => Ok(Self::Noop),
            _ => Err(CommandError::Invalid("unsupported command or arguments")),
        }
    }
}

fn parse_u64(value: &str) -> Result<u64, CommandError> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(CommandError::Invalid("expected unsigned integer"));
    }
    value
        .parse()
        .map_err(|_| CommandError::Invalid("expected unsigned integer"))
}

fn parse_i64(value: &str) -> Result<i64, CommandError> {
    let digits = value.strip_prefix('-').unwrap_or(value);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(CommandError::Invalid("expected integer"));
    }
    value
        .parse()
        .map_err(|_| CommandError::Invalid("expected integer"))
}

fn parse_id(value: &str) -> Result<u64, CommandError> {
    if value.len() != 16 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(CommandError::Invalid(
            "message ID must contain 16 hex bytes",
        ));
    }
    u64::from_str_radix(value, 16)
        .map_err(|_| CommandError::Invalid("message ID must contain 16 hex bytes"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_core_commands() {
        assert_eq!(
            Command::parse(b"SUB orders workers\n").unwrap(),
            Command::Subscribe {
                topic: "orders".into(),
                channel: "workers".into()
            }
        );
        assert_eq!(Command::parse(b"RDY 100\n").unwrap(), Command::Ready(100));
        assert_eq!(Command::parse(b"RDY\n").unwrap(), Command::Ready(1));
        assert_eq!(
            Command::parse(b"REQ 00000000000000ff 42\n").unwrap(),
            Command::Requeue {
                id: 255,
                delay_ms: 42
            }
        );
        assert_eq!(
            Command::parse(b"REQ 00000000000000ff -1\n").unwrap(),
            Command::Requeue {
                id: 255,
                delay_ms: -1
            }
        );
        assert_eq!(
            Command::parse(b"PUB orders\r\n").unwrap(),
            Command::Publish {
                topic: "orders".into()
            }
        );
    }

    #[test]
    fn rejects_non_nsq_whitespace_and_control_characters() {
        for malformed in [
            &b"PUB\torders\n"[..],
            &b"PUB  orders\n"[..],
            &b" PUB orders\n"[..],
            &b"PUB orders \n"[..],
            &b"PUB orders\x0c\n"[..],
            &b"PUB orders\r\r\n"[..],
            &b"PUB\norders\n"[..],
            &b"RDY \n"[..],
            &b"\r\n"[..],
        ] {
            assert!(
                Command::parse(malformed).is_err(),
                "expected error for {:?}",
                String::from_utf8_lossy(malformed)
            );
        }
    }
}
