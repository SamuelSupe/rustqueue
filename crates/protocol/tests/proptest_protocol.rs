use bytes::Bytes;
use proptest::prelude::*;
use rustqueue_protocol::{
    encode_frame, parse_mpub_bytes, validate_name, Command, FrameType, MAX_MESSAGE_BYTES,
};

fn valid_base_name() -> impl Strategy<Value = String> {
    "[A-Za-z0-9_.-]{1,50}".prop_map(|s| s)
}

fn valid_nsq_name() -> impl Strategy<Value = String> {
    (valid_base_name(), any::<bool>()).prop_map(|(base, ephemeral)| {
        if ephemeral {
            let max_base = 64 - "#ephemeral".len();
            format!("{}#ephemeral", &base[..base.len().min(max_base)])
        } else {
            base
        }
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn prop_valid_names_and_ephemeral_contract(name in valid_nsq_name()) {
        prop_assert!(validate_name(&name).is_ok());
        prop_assert!(name.len() <= 64);
    }

    #[test]
    fn prop_invalid_names_rejected(prefix in "[A-Za-z0-9_.-]{0,65}", bad_char in prop_oneof![Just(' '), Just('/'), Just(':'), Just('#'), Just('\n'), Just('\0')]) {
        let malformed = format!("{prefix}{bad_char}x");
        if malformed != format!("{prefix}#ephemeral") || prefix.is_empty() || malformed.len() > 64 {
            prop_assert!(validate_name(&malformed).is_err());
        }
    }

    /// Bug #1: Reject leading '+' in numeric/hex command fields while roundtripping canonical forms.
    #[test]
    fn prop_command_parse_rejects_leading_plus_and_roundtrips(
        topic in valid_nsq_name(),
        channel in valid_nsq_name(),
        id in any::<u64>(),
        delay in 0u64..1_000_000,
        rdy in 0u64..100_000,
    ) {
        let fin_ok = format!("FIN {id:016x}\n");
        prop_assert_eq!(Command::parse(fin_ok.as_bytes()).unwrap(), Command::Finish(id));

        let fin_plus = format!("FIN +{:015x}\n", id & 0x0fff_ffff_ffff_ffff);
        prop_assert!(Command::parse(fin_plus.as_bytes()).is_err());

        let touch_ok = format!("TOUCH {id:016x}\n");
        prop_assert_eq!(Command::parse(touch_ok.as_bytes()).unwrap(), Command::Touch(id));
        let touch_plus = format!("TOUCH +{:015x}\n", id & 0x0fff_ffff_ffff_ffff);
        prop_assert!(Command::parse(touch_plus.as_bytes()).is_err());

        let rdy_ok = format!("RDY {rdy}\n");
        prop_assert_eq!(Command::parse(rdy_ok.as_bytes()).unwrap(), Command::Ready(rdy));
        let rdy_plus = format!("RDY +{rdy}\n");
        prop_assert!(Command::parse(rdy_plus.as_bytes()).is_err());

        let req_ok = format!("REQ {id:016x} {delay}\n");
        prop_assert_eq!(
            Command::parse(req_ok.as_bytes()).unwrap(),
            Command::Requeue { id, delay_ms: delay as i64 }
        );
        let req_plus_delay = format!("REQ {id:016x} +{delay}\n");
        prop_assert!(Command::parse(req_plus_delay.as_bytes()).is_err());

        let dpub_ok = format!("DPUB {topic} {delay}\n");
        prop_assert_eq!(
            Command::parse(dpub_ok.as_bytes()).unwrap(),
            Command::DeferredPublish { topic: topic.clone(), delay_ms: delay }
        );
        let dpub_plus = format!("DPUB {topic} +{delay}\n");
        prop_assert!(Command::parse(dpub_plus.as_bytes()).is_err());

        let sub_ok = format!("SUB {topic} {channel}\n");
        prop_assert_eq!(
            Command::parse(sub_ok.as_bytes()).unwrap(),
            Command::Subscribe { topic, channel }
        );
    }

    #[test]
    fn prop_command_parse_never_panics_and_preserves_name_invariants(raw in proptest::collection::vec(any::<u8>(), 0..256)) {
        if let Ok(cmd) = Command::parse(&raw) {
            match cmd {
                Command::Subscribe { topic, channel } => {
                    prop_assert!(validate_name(&topic).is_ok());
                    prop_assert!(validate_name(&channel).is_ok());
                }
                Command::Publish { topic }
                | Command::MultiPublish { topic }
                | Command::DeferredPublish { topic, .. } => {
                    prop_assert!(validate_name(&topic).is_ok());
                }
                _ => {}
            }
        }
    }

    /// Bug #2 & v0.8.1: MPUB roundtrips valid batches, rejects truncated/trailing bytes,
    /// and never over-allocates on adversarial counts.
    #[test]
    fn prop_mpub_roundtrip_and_bounded_allocation(
        messages in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 1..128), 1..32),
        trailing in proptest::collection::vec(any::<u8>(), 1..16),
    ) {
        let mut encoded = Vec::new();
        encoded.extend_from_slice(&(messages.len() as u32).to_be_bytes());
        for message in &messages {
            encoded.extend_from_slice(&(message.len() as u32).to_be_bytes());
            encoded.extend_from_slice(message);
        }
        let parsed = parse_mpub_bytes(Bytes::from(encoded.clone()), MAX_MESSAGE_BYTES).unwrap();
        let expected: Vec<Bytes> = messages.into_iter().map(Bytes::from).collect();
        prop_assert_eq!(parsed, expected);

        // Truncated body must fail atomically
        let truncated = Bytes::from(encoded[..encoded.len() - 1].to_vec());
        prop_assert!(parse_mpub_bytes(truncated, MAX_MESSAGE_BYTES).is_err());

        // Trailing bytes must fail atomically
        let mut with_trailing = encoded;
        with_trailing.extend_from_slice(&trailing);
        prop_assert!(parse_mpub_bytes(Bytes::from(with_trailing), MAX_MESSAGE_BYTES).is_err());
    }

    #[test]
    fn prop_mpub_adversarial_count_fails_without_oom(
        claimed_count in 1u32..=u32::MAX,
        rest in proptest::collection::vec(any::<u8>(), 0..64),
    ) {
        let mut body = Vec::with_capacity(4 + rest.len());
        body.extend_from_slice(&claimed_count.to_be_bytes());
        body.extend_from_slice(&rest);
        if claimed_count as usize > rest.len() / 5 {
            prop_assert!(parse_mpub_bytes(Bytes::from(body), MAX_MESSAGE_BYTES).is_err());
        }
    }

    #[test]
    fn prop_encode_frame_header_roundtrip(
        kind_idx in 0u8..3,
        payload in proptest::collection::vec(any::<u8>(), 0..512),
    ) {
        let frame_type = match kind_idx {
            0 => FrameType::Response,
            1 => FrameType::Error,
            _ => FrameType::Message,
        };
        let encoded = encode_frame(frame_type, &payload);
        prop_assert_eq!(encoded.len(), 8 + payload.len());
        let size = u32::from_be_bytes(encoded[0..4].try_into().unwrap()) as usize;
        let ty = i32::from_be_bytes(encoded[4..8].try_into().unwrap());
        prop_assert_eq!(size, 4 + payload.len());
        prop_assert_eq!(ty, frame_type as i32);
        prop_assert_eq!(&encoded[8..], payload.as_slice());
    }
}
