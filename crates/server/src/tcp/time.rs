use std::time::Duration;

pub(super) use rustqueue_telemetry::now_ns;

pub(super) fn remaining_until_ns(deadline_ns: i64) -> Duration {
    let remaining = deadline_ns.saturating_sub(now_ns()).max(0) as u64;
    Duration::from_nanos(remaining)
}
