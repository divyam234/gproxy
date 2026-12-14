//! SSE v1 delta decoder for `/backend-api/f/conversation`.
//!
//! * `event: delta_encoding / data: "v1"` — version banner, consumed once.
//! * `data: {type: "...", ...}` — typed side events; informational only.
//! * `data: {p, o, v, c}` — initial "add" of a new state slot (channel `c`).
//! * `data: {p, o, v}` — single patch on the most-recently-added channel.
//! * `data: {o: "patch", v: [{p,o,v}, ...]}` — batch of patches.
//! * `data: {v: [{p,o,v}, ...]}` — batch without explicit `o: "patch"`.
//! * `data: {v: "more"}` — bare path-elided append to the previous path.
//!
//! Pure, no I/O. Ported from the v2 channel.

use std::collections::VecDeque;

use serde::Deserialize;
use serde_json::Value;

/// One decoded SSE event.
#[derive(Debug, Clone)]
pub(super) enum Event {
    /// `event: delta_encoding` banner ("v1"). Consumed once; informational.
    Encoding,
    /// Typed side event (`data: {type, ...}` — resume token, message marker,
    /// async status, …). Informational only; the converter skips these.
    Typed,
    ConversationId(String),
    /// Authoritative end of the logical message stream, not just one message.
    Complete(Option<String>),
    /// A delta patch. `channel` is `Some(c)` when the event was an "add"
    /// that declared a new channel; `None` for follow-up patches on the
    /// current channel.
    Delta(Delta),
    /// Stream finished cleanly (`data: [DONE]`).
    Done,
}

/// One or more JSON-Patch-like operations against channel state.
#[derive(Debug, Clone)]
pub(super) struct Delta {
    /// Channel index declared by an "add" event, if any.
    pub channel: Option<u64>,
    /// Patch operations in application order.
    pub patches: Vec<PatchOp>,
}

#[derive(Debug, Clone)]
pub(super) struct PatchOp {
    pub path: String,
    pub op: PatchKind,
    pub value: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PatchKind {
    Add,
    Replace,
    Append,
    Patch,
    Unknown,
}

impl PatchKind {
    pub(super) fn parse(s: &str) -> Self {
        match s {
            "add" => Self::Add,
            "replace" => Self::Replace,
            "append" => Self::Append,
            "patch" => Self::Patch,
            _ => Self::Unknown,
        }
    }
}

/// Incremental UTF-8 decoding that reassembles multi-byte characters split
/// across chunks and replaces genuinely invalid bytes.
#[derive(Debug, Default)]
struct Utf8Stream {
    pending: Vec<u8>,
}

impl Utf8Stream {
    fn push(&mut self, bytes: &[u8]) -> String {
        self.pending.extend_from_slice(bytes);
        let mut out = String::new();
        loop {
            match std::str::from_utf8(&self.pending) {
                Ok(text) => {
                    out.push_str(text);
                    self.pending.clear();
                    return out;
                }
                Err(error) => {
                    let valid = error.valid_up_to();
                    out.push_str(
                        std::str::from_utf8(&self.pending[..valid]).expect("validated prefix"),
                    );
                    match error.error_len() {
                        Some(len) => {
                            out.push(char::REPLACEMENT_CHARACTER);
                            self.pending.drain(..valid + len);
                        }
                        None => {
                            self.pending.drain(..valid);
                            return out;
                        }
                    }
                }
            }
        }
    }
}

/// Streaming byte-level decoder. Feed `feed()` with chunks from the HTTP
/// response body; pop fully-parsed events with `next_event()`.
#[derive(Debug, Default)]
pub(super) struct SseDecoder {
    current_event: Option<String>,
    data_buf: String,
    line_buf: String,
    utf8: Utf8Stream,
    events: VecDeque<Event>,
    next_channel: u64,
}

impl SseDecoder {
    pub(super) fn new() -> Self {
        Self::default()
    }

    /// Feed a chunk of response bytes. Genuinely invalid UTF-8 is replaced;
    /// a multi-byte character split across chunks is reassembled.
    pub(super) fn feed(&mut self, bytes: &[u8]) {
        let text = self.utf8.push(bytes);
        self.line_buf.push_str(&text);
        while let Some(idx) = self.line_buf.find('\n') {
            let line = self.line_buf[..idx].to_string();
            self.line_buf.drain(..=idx);
            self.handle_line(line.trim_end_matches('\r'));
        }
    }

    fn handle_line(&mut self, line: &str) {
        if line.is_empty() {
            self.dispatch_block();
            return;
        }
        if let Some(rest) = line.strip_prefix("event:") {
            self.current_event = Some(rest.trim().to_string());
        } else if let Some(rest) = line.strip_prefix("data:") {
            if !self.data_buf.is_empty() {
                self.data_buf.push('\n');
            }
            self.data_buf.push_str(rest.trim_start());
        }
        // Comments (`:foo`) and unknown fields are skipped.
    }

    fn dispatch_block(&mut self) {
        let event_name = self.current_event.take();
        let data = std::mem::take(&mut self.data_buf);
        if data.is_empty() {
            return;
        }
        if let Some(mut parsed) = parse_block(event_name.as_deref(), &data) {
            if let Event::Delta(delta) = &mut parsed {
                let snapshot = delta.patches.iter().any(|patch| {
                    patch.path.is_empty()
                        && patch.op == PatchKind::Add
                        && patch.value.get("message").is_some()
                });
                if snapshot && delta.channel.is_none() {
                    delta.channel = Some(self.next_channel);
                }
                if let Some(channel) = delta.channel {
                    self.next_channel = self.next_channel.max(channel.saturating_add(1));
                }
            }
            self.events.push_back(parsed);
        }
    }

    /// Pop the next fully-parsed event, if any.
    pub(super) fn next_event(&mut self) -> Option<Event> {
        self.events.pop_front()
    }
}

#[cfg(test)]
mod implicit_channel_tests {
    use super::*;

    #[test]
    fn snapshots_allocate_channels_without_resetting_at_encoding_banners() {
        let mut decoder = SseDecoder::new();
        decoder.feed(b"data: {\"v\":{\"message\":{\"id\":\"system\"}}}\n\ndata: {\"v\":{\"message\":{\"id\":\"answer\"}}}\n\nevent: delta_encoding\ndata: \"v1\"\n\ndata: {\"v\":\"tail\"}\n\ndata: {\"c\":7,\"v\":{\"message\":{\"id\":\"explicit\"}}}\n\ndata: {\"v\":{\"message\":{\"id\":\"next\"}}}\n\n");
        let mut channels = Vec::new();
        while let Some(event) = decoder.next_event() {
            if let Event::Delta(delta) = event {
                channels.push(delta.channel);
            }
        }
        assert_eq!(channels, vec![Some(0), Some(1), None, Some(7), Some(8)]);
    }
}

fn parse_block(event: Option<&str>, data: &str) -> Option<Event> {
    if data.trim() == "[DONE]" {
        return Some(Event::Done);
    }

    // `event: delta_encoding` banner. Body is a JSON string "v1".
    if matches!(event, Some("delta_encoding")) {
        return Some(Event::Encoding);
    }

    let parsed: Value = serde_json::from_str(data).ok()?;

    // Typed event: `data: {"type": "...", ...}` (no `v` / `p` / `o` fields).
    if parsed.get("type").and_then(|v| v.as_str()).is_some()
        && parsed.get("v").is_none()
        && parsed.get("p").is_none()
    {
        if parsed.get("type").and_then(Value::as_str) == Some("message_stream_complete") {
            return Some(Event::Complete(
                parsed
                    .get("conversation_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            ));
        }
        if let Some(id) = parsed
            .get("conversation_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            return Some(Event::ConversationId(id.to_owned()));
        }
        return Some(Event::Typed);
    }

    Some(Event::Delta(parse_delta(&parsed)))
}

fn parse_delta(v: &Value) -> Delta {
    let channel = v.get("c").and_then(|c| c.as_u64());

    // Case A: batch patch operation. `o` is "patch" and `v` is an array.
    let op = v.get("o").and_then(|x| x.as_str()).unwrap_or("");
    if op == "patch"
        && let Some(arr) = v.get("v").and_then(|x| x.as_array())
    {
        return Delta {
            channel,
            patches: arr.iter().filter_map(parse_one_patch).collect(),
        };
    }

    // Case B: shorthand batch — no `o`/`p`, `v` is an array of patches.
    if v.get("o").is_none() && v.get("p").is_none() {
        if let Some(arr) = v.get("v").and_then(|x| x.as_array()) {
            return Delta {
                channel,
                patches: arr.iter().filter_map(parse_one_patch).collect(),
            };
        }

        // Case B': implicit "add" — no `o`/`p`, `v` is an object wrapper,
        // typically with a `c` channel marker.
        if let Some(obj_value) = v.get("v")
            && obj_value.is_object()
        {
            return Delta {
                channel,
                patches: vec![PatchOp {
                    path: String::new(),
                    op: PatchKind::Add,
                    value: obj_value.clone(),
                }],
            };
        }
    }

    // Case C: single patch (incl. the bare path-elided append `{"v":"more"}`).
    let patch = PatchOp {
        path: v
            .get("p")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        op: PatchKind::parse(op),
        value: v.get("v").cloned().unwrap_or(Value::Null),
    };
    Delta {
        channel,
        patches: vec![patch],
    }
}

fn parse_one_patch(v: &Value) -> Option<PatchOp> {
    let obj = v.as_object()?;
    Some(PatchOp {
        path: obj
            .get("p")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        op: PatchKind::parse(obj.get("o").and_then(|x| x.as_str()).unwrap_or("")),
        value: obj.get("v").cloned().unwrap_or(Value::Null),
    })
}

/// The "initial add" event body: a full wrapper `{message, conversation_id,
/// error, ...}`. We only need the `message` to decide which channel is the
/// assistant's final answer.
#[derive(Debug, Clone, Deserialize, Default)]
pub(super) struct InitialAddValue {
    #[serde(default)]
    pub message: Option<Value>,
    #[serde(default)]
    pub conversation_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_version_banner() {
        let mut d = SseDecoder::new();
        d.feed(b"event: delta_encoding\ndata: \"v1\"\n\n");
        assert!(matches!(d.next_event(), Some(Event::Encoding)));
    }

    #[test]
    fn decodes_initial_add() {
        let mut d = SseDecoder::new();
        d.feed(
            b"event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"m1\"},\"conversation_id\":\"c1\"},\"c\":0}\n\n",
        );
        let ev = d.next_event().unwrap();
        if let Event::Delta(delta) = ev {
            assert_eq!(delta.channel, Some(0));
            assert_eq!(delta.patches.len(), 1);
            assert_eq!(delta.patches[0].op, PatchKind::Add);
        } else {
            panic!("expected delta");
        }
    }

    #[test]
    fn decodes_shorthand_batch_append() {
        let mut d = SseDecoder::new();
        d.feed(
            b"event: delta\ndata: {\"v\":[{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"hello\"},{\"p\":\"/message/metadata/token_count\",\"o\":\"replace\",\"v\":7}]}\n\n",
        );
        let ev = d.next_event().unwrap();
        if let Event::Delta(delta) = ev {
            assert_eq!(delta.patches.len(), 2);
            assert_eq!(delta.patches[0].op, PatchKind::Append);
            assert_eq!(delta.patches[0].path, "/message/content/parts/0");
            assert_eq!(delta.patches[0].value, serde_json::json!("hello"));
        } else {
            panic!();
        }
    }

    #[test]
    fn decodes_typed_event() {
        let mut d = SseDecoder::new();
        d.feed(b"data: {\"type\":\"message_marker\",\"marker\":\"first\"}\n\n");
        assert!(matches!(d.next_event(), Some(Event::Typed)));
    }

    #[test]
    fn decodes_done() {
        let mut d = SseDecoder::new();
        d.feed(b"data: [DONE]\n\n");
        assert!(matches!(d.next_event(), Some(Event::Done)));
    }

    #[test]
    fn handles_multiple_chunks_split_mid_event() {
        let mut d = SseDecoder::new();
        d.feed(b"data: {\"v\":[{\"p\":\"/x\",\"o\":\"append\",\"");
        d.feed(b"v\":\"hi\"}]}\n\n");
        let ev = d.next_event().unwrap();
        if let Event::Delta(delta) = ev {
            assert_eq!(delta.patches[0].value, serde_json::json!("hi"));
        } else {
            panic!();
        }
    }

    #[test]
    fn handles_explicit_patch_operation() {
        let mut d = SseDecoder::new();
        d.feed(
            b"event: delta\ndata: {\"o\":\"patch\",\"v\":[{\"p\":\"/a\",\"o\":\"append\",\"v\":\"x\"},{\"p\":\"/b\",\"o\":\"replace\",\"v\":1}]}\n\n",
        );
        let ev = d.next_event().unwrap();
        if let Event::Delta(delta) = ev {
            assert_eq!(delta.patches.len(), 2);
        } else {
            panic!();
        }
    }
}
