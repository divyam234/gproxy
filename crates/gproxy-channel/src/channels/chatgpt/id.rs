//! Identifiers, clock and randomness (v2 `crate::util::rand` / `time`,
//! now over `getrandom` + `web-time` so the channel builds on wasm32).

use std::sync::atomic::{AtomicU64, Ordering};

use gproxy_upstream::UpstreamError;

/// Wall-clock unix millis; 0 only if the clock is before the epoch.
pub(super) fn now_ms() -> i64 {
    web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Wall-clock unix seconds.
pub(super) fn now_secs() -> i64 {
    now_ms() / 1000
}

/// A random version-4 UUID in its canonical lowercase form.
pub(super) fn uuid() -> Result<String, UpstreamError> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(|error| {
        UpstreamError::Host(format!(
            "operating-system randomness is unavailable: {error}"
        ))
    })?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(format!(
        "{}-{}-{}-{}-{}",
        hex(&bytes[..4]),
        hex(&bytes[4..6]),
        hex(&bytes[6..8]),
        hex(&bytes[8..10]),
        hex(&bytes[10..])
    ))
}

/// [`uuid`] for synchronous call sites (chunk ids, message ids) where a
/// failure can degrade to a unique-enough placeholder instead of aborting
/// the turn.
pub(super) fn uuid_string() -> String {
    uuid().unwrap_or_else(|_| {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        format!(
            "00000000-0000-4000-8000-{:012x}",
            (now_ms() as u64) ^ n.wrapping_mul(0x9e37_79b9)
        )
    })
}

/// A uniform `f64` in `[0, 1)`, matching JS `Math.random()`'s 53-bit mantissa.
pub(super) fn rand_f64() -> f64 {
    let mut bytes = [0_u8; 8];
    match getrandom::fill(&mut bytes) {
        Ok(()) => (u64::from_le_bytes(bytes) >> 11) as f64 / (1u64 << 53) as f64,
        Err(_) => 0.5,
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut output, "{byte:02x}").expect("writing to String succeeds");
    }
    output
}
