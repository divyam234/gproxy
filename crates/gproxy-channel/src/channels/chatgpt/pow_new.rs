//! Latest sentinel challenge solver (gpt4free `openai/new.py` +
//! `openai/proofofwork.py`, Dec 2026): an 18-slot browser config,
//! SHA3-512(seed + base64(json(config))) difficulty checks, attempt
//! spliced into slots 3 (and 9 = attempt >> 1) for the prepare token,
//! and a Python-`json.dumps`-style encoding for the proof token.
//!
//! [`super::pow`] keeps the earlier v2 algorithm (25 slots, FNV-1a hash,
//! `~S` suffix) as a fallback if this one is refused.

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::Value;
use sha3::{Digest, Sha3_512};

use super::browser_date::unix_to_ymd;
use super::challenge_keys::{NAVIGATOR_KEYS, WINDOW_KEYS};
use super::id;

const CORES: [u64; 3] = [16, 24, 32];
const SCREENS: [u64; 3] = [3000, 4000, 6000];
const PREPARE_MAX_ATTEMPTS: u64 = 500_000;
const PROOF_MAX_ATTEMPTS: u64 = 100_000;
/// The fixed prepare-token difficulty (`0fffff`) gpt4free solves against.
const PREPARE_DIFFICULTY: &str = "0fffff";

fn pick<'a>(options: &[&'a str]) -> &'a str {
    let index = (id::rand_f64() * options.len() as f64) as usize;
    options[index.min(options.len() - 1)]
}

fn pick_num(options: &[u64; 3]) -> u64 {
    let index = (id::rand_f64() * 3.0) as usize;
    options[index.min(2)]
}

/// The JS-style parse time gpt4free builds: civil time five hours west of
/// UTC, but labelled GMT+0200 (Central European Summer Time) — replicated
/// byte-for-byte, the server parses the shape, not the zone sanity.
fn parse_time(now_secs: i64) -> String {
    let (y, m, d, hh, mm, ss, wd) = unix_to_ymd(now_secs - 5 * 3600);
    const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    format!(
        "{wday} {mon} {day:02} {year} {hh:02}:{mm:02}:{ss:02} GMT+0200 (Central European Summer Time)",
        wday = WEEKDAYS[(wd % 7) as usize],
        mon = MONTHS[(m - 1) as usize],
        day = d,
        year = y,
    )
}

/// Build a fresh 18-slot sentinel config (gpt4free `get_config`).
pub(super) fn build_config(build_id: &str, user_agent: &str) -> Vec<Value> {
    vec![
        Value::from(pick_num(&CORES) + pick_num(&SCREENS)),
        Value::String(parse_time(id::now_secs())),
        Value::Null,
        Value::from(id::rand_f64()),
        Value::String(user_agent.to_string()),
        Value::Null,
        Value::String(build_id.to_string()),
        Value::String("en-US".into()),
        Value::String("en-US,es-US,en,es".into()),
        Value::from(0),
        Value::String(pick(NAVIGATOR_KEYS).to_string()),
        Value::String("location".into()),
        Value::String(pick(WINDOW_KEYS).to_string()),
        Value::from(id::rand_f64() * 100_000.0),
        Value::String(id::uuid_string()),
        Value::String(String::new()),
        Value::from(8),
        Value::from(id::now_secs()),
    ]
}

#[cfg(test)]
fn fixed_config() -> Vec<Value> {
    vec![
        Value::from(4032),
        Value::String(
            "Tue Apr 21 2026 17:25:57 GMT+0200 (Central European Summer Time)".into(),
        ),
        Value::Null,
        Value::from(0.5),
        Value::String("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36 Edg/147.0.0.0".into()),
        Value::Null,
        Value::String("prod-testbuild".into()),
        Value::String("en-US".into()),
        Value::String("en-US,es-US,en,es".into()),
        Value::from(0),
        Value::String("vendor\u{2212}Google Inc.".into()),
        Value::String("location".into()),
        Value::String("outerWidth".into()),
        Value::from(30412.5),
        Value::String("ee7b3426-19ed-4541-868a-ae24e57837ba".into()),
        Value::String(String::new()),
        Value::from(8),
        Value::from(1776763524),
    ]
}

fn sha3_512(parts: &[&[u8]]) -> [u8; 64] {
    let mut hasher = Sha3_512::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Solve the prepare token (`gAAAAAC…`): seed is a fresh random float
/// string, difficulty fixed at `0fffff`, attempt spliced into slots 3
/// and 9 (`attempt >> 1`), compact JSON.
pub(super) fn solve_prepare_token(config: &[Value]) -> Result<String, String> {
    let seed = format!("{}", id::rand_f64());
    solve_prepare_with_seed(config, &seed)
}

fn solve_prepare_with_seed(config: &[Value], seed: &str) -> Result<String, String> {
    let target = hex_bytes(PREPARE_DIFFICULTY);
    for attempt in 0..PREPARE_MAX_ATTEMPTS {
        let mut spliced = config.to_vec();
        spliced[3] = Value::from(attempt);
        spliced[9] = Value::from(attempt >> 1);
        let json = serde_json::to_string(&Value::Array(spliced))
            .map_err(|e| format!("prepare config encode: {e}"))?;
        let encoded = STANDARD.encode(json.as_bytes());
        let digest = sha3_512(&[seed.as_bytes(), encoded.as_bytes()]);
        // Python compares `digest[:len(difficulty)] <= bytes.fromhex(diff)`
        // — byte-wise lexicographic with the length tiebreak, as here.
        if &digest[..PREPARE_DIFFICULTY.len()] <= target.as_slice() {
            return Ok(format!("gAAAAAC{encoded}"));
        }
    }
    Err("failed to solve gAAAAAC challenge".into())
}

fn hex_bytes(diff: &str) -> Vec<u8> {
    (0..diff.len() / 2)
        .map(|i| u8::from_str_radix(&diff[2 * i..2 * i + 2], 16).unwrap_or(0))
        .collect()
}

/// Solve the proof token (`gAAAAAB…`): attempt in slot 3 only, JSON in
/// Python `json.dumps` default style, SHA3-512 hex-prefix difficulty.
/// Falls back to the JS error token when unsolved, as gpt4free does.
pub(super) fn solve_proof_token(config: &[Value], seed: &str, difficulty: &str) -> String {
    for attempt in 0..PROOF_MAX_ATTEMPTS {
        let mut trial = config.to_vec();
        trial[3] = Value::from(attempt);
        let json = py_json_dumps(&Value::Array(trial));
        let encoded = STANDARD.encode(json.as_bytes());
        let digest = sha3_512(&[seed.as_bytes(), encoded.as_bytes()]);
        if hex(&digest)[..difficulty.len()] <= *difficulty {
            return format!("gAAAAAB{encoded}");
        }
    }
    let fallback = STANDARD.encode(format!("\"{seed}\"").as_bytes());
    format!("gAAAAABwQ8Lk5FbGpA2NcR9dShT6gYjU7VxZ4D{fallback}")
}

/// Python `json.dumps(value)` with default separators and
/// `ensure_ascii=True`: `", "` / `": "` separators, non-ASCII escaped as
/// `\uXXXX` (surrogate pairs above the BMP).
pub(super) fn py_json_dumps(value: &Value) -> String {
    let mut out = String::new();
    write_py(value, &mut out);
    out
}

fn write_py(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => out.push_str(&n.to_string()),
        Value::String(s) => write_py_string(s, out),
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_py(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            out.push('{');
            for (i, (key, val)) in map.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_py_string(key, out);
                out.push_str(": ");
                write_py(val, out);
            }
            out.push('}');
        }
    }
}

fn write_py_string(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 || (c as u32) == 0x7f => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c if (c as u32) > 0x7e => {
                let mut buf = [0u16; 2];
                for unit in c.encode_utf16(&mut buf) {
                    out.push_str(&format!("\\u{unit:04x}"));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    // Vectors generated with gpt4free's own Python (new.py generate_answer
    // / proofofwork.py generate_proof_token) on fixed_config above.
    const PREPARE_VECTOR: &str = "gAAAAACWzQwMzIsIlR1ZSBBcHIgMjEgMjAyNiAxNzoyNTo1NyBHTVQrMDIwMCAoQ2VudHJhbCBFdXJvcGVhbiBTdW1tZXIgVGltZSkiLG51bGwsMTYsIk1vemlsbGEvNS4wIChXaW5kb3dzIE5UIDEwLjA7IFdpbjY0OyB4NjQpIEFwcGxlV2ViS2l0LzUzNy4zNiAoS0hUTUwsIGxpa2UgR2Vja28pIENocm9tZS8xNDcuMC4wLjAgU2FmYXJpLzUzNy4zNiBFZGcvMTQ3LjAuMC4wIixudWxsLCJwcm9kLXRlc3RidWlsZCIsImVuLVVTIiwiZW4tVVMsZXMtVVMsZW4sZXMiLDgsInZlbmRvcuKIkkdvb2dsZSBJbmMuIiwibG9jYXRpb24iLCJvdXRlcldpZHRoIiwzMDQxMi41LCJlZTdiMzQyNi0xOWVkLTQ1NDEtODY4YS1hZTI0ZTU3ODM3YmEiLCIiLDgsMTc3Njc2MzUyNF0=";
    const PROOF_VECTOR: &str = "gAAAAABWzQwMzIsICJUdWUgQXByIDIxIDIwMjYgMTc6MjU6NTcgR01UKzAyMDAgKENlbnRyYWwgRXVyb3BlYW4gU3VtbWVyIFRpbWUpIiwgbnVsbCwgMTksICJNb3ppbGxhLzUuMCAoV2luZG93cyBOVCAxMC4wOyBXaW42NDsgeDY0KSBBcHBsZVdlYktpdC81MzcuMzYgKEtIVE1MLCBsaWtlIEdlY2tvKSBDaHJvbWUvMTQ3LjAuMC4wIFNhZmFyaS81MzcuMzYgRWRnLzE0Ny4wLjAuMCIsIG51bGwsICJwcm9kLXRlc3RidWlsZCIsICJlbi1VUyIsICJlbi1VUyxlcy1VUyxlbixlcyIsIDAsICJ2ZW5kb3JcdTIyMTJHb29nbGUgSW5jLiIsICJsb2NhdGlvbiIsICJvdXRlcldpZHRoIiwgMzA0MTIuNSwgImVlN2IzNDI2LTE5ZWQtNDU0MS04NjhhLWFlMjRlNTc4MzdiYSIsICIiLCA4LCAxNzc2NzYzNTI0XQ==";

    #[test]
    fn prepare_token_matches_gpt4free_python() {
        let token = solve_prepare_with_seed(&fixed_config(), "0.123456789").unwrap();
        assert_eq!(token, PREPARE_VECTOR);
    }

    #[test]
    fn proof_token_matches_gpt4free_python() {
        let token = solve_proof_token(&fixed_config(), "0.987654321", "00ff");
        assert_eq!(token, PROOF_VECTOR);
    }

    #[test]
    fn config_has_18_slots() {
        assert_eq!(build_config("prod-x", "UA").len(), 18);
        assert_eq!(fixed_config().len(), 18);
    }
}
