//! Convert the `/f/conversation` SSE v1 stream into OpenAI
//! `chat.completion.chunk` events.
//!
//! Channels surfaced downstream (calibrated against live chatgpt.com
//! captures, June 2026):
//!
//! * visible assistant text messages, including commentary and the later
//!   final answer. Completed snapshots are valid; text addressed to tools is
//!   excluded. New messages are separated in `delta.content`.
//! * the assistant's **reasoning** (chain-of-thought) channel — an "add" whose
//!   message is `author.role == "assistant"` with `content.content_type` in
//!   `{thoughts, reasoning_recap}`. Surfaced as `delta.reasoning_content`.
//!   Two real shapes:
//!     - `thoughts`: `content.thoughts` is an array of `{summary, content}`
//!       (populated for deep-research; standard thinking models WITHHOLD it
//!       and leave the array empty).
//!     - `reasoning_recap`: `content.content` is a short string (e.g.
//!       "已思考 5s" / "Thought for 5s") present already in the add event.
//!
//! **Path elision (v1 delta encoding).** After an `append` to a path, the
//! server elides repeated metadata: a follow-up event of just `{"v": "more"}`
//! (no `p`, no `o`) means "append `more` to the same path as the previous op".
//! These bare appends carry the bulk of a streamed answer.
//!
//! A message's `finished_successfully` status is not a turn terminator.
//! Complete on `message_stream_complete`, or a legacy `[DONE]` unless the
//! latest message explicitly says `end_turn:false`.

use serde_json::{Value, json};

use super::id;
use super::sse::{Delta, Event, InitialAddValue, PatchKind};

mod encoding;

pub(super) use encoding::{OpenAiChunk, OpenAiChunkChoice};
use encoding::{reasoning_text, thoughts_array_text};

/// State machine that consumes SSE v1 events and emits OpenAI chat chunks.
#[derive(Debug, Default)]
pub(super) struct SseToOpenAi {
    /// Channel id of the current visible assistant text message.
    final_channel: Option<u64>,
    /// Channel id that carries the assistant's reasoning / chain-of-thought.
    reasoning_channel: Option<u64>,
    /// Channel id of the most-recently-added delta event (for follow-up
    /// patches that omit the `c` field).
    current_channel: Option<u64>,
    /// Latest visible assistant message ID, independent of client chunk IDs.
    message_id: Option<String>,
    /// Chunk identity (`id`/`created`/`model`) pinned at the first emitted
    /// chunk. Reasoning chunks precede the final add (no message id yet),
    /// and long turns (e.g. MCP tool waits) cross second boundaries —
    /// downstream collectors reject any mid-stream identity change, so the
    /// first chunk's identity is reused for the whole turn.
    chunk_id: Option<String>,
    chunk_created: Option<i64>,
    chunk_model: Option<String>,
    /// Server conversation id from add wrappers (threading state).
    conversation_id: Option<String>,
    /// Citation-stripped text emitted on this client leg (what clients receive and
    /// resend — used to fingerprint threaded history).
    cleaned_text: String,
    /// Target upstream model slug (seeded from initial metadata).
    model: String,
    /// Did we already emit the role delta?
    emitted_role: bool,
    /// Are we done streaming?
    finished: bool,
    /// Accumulated final-answer text (for replace-delta diffing).
    accumulated_text: String,
    /// Accumulated reasoning text (for replace-delta diffing).
    accumulated_reasoning: String,
    /// Message completion and turn completion are different. An explicit
    /// nonterminal message cannot turn a transport-only DONE into success.
    end_turn: Option<bool>,
    message_boundary: bool,
    /// Inside a web-search citation marker run (`U+E200 … U+E201`) — tracked
    /// across deltas because a marker can split across chunks.
    in_citation: bool,
}

impl SseToOpenAi {
    pub(super) fn with_model(model: impl Into<String>) -> Self {
        Self {
            model: model.into(),
            ..Default::default()
        }
    }

    pub(super) fn finished(&self) -> bool {
        self.finished
    }

    pub(super) fn message_id(&self) -> Option<&str> {
        self.message_id.as_deref()
    }

    pub(super) fn conversation_id(&self) -> Option<&str> {
        self.conversation_id.as_deref()
    }

    pub(super) fn cleaned_text(&self) -> &str {
        &self.cleaned_text
    }

    /// Preserve Web message/delta state but allocate fresh downstream chunk
    /// identity and collect only this client leg's newly emitted text.
    pub(super) fn begin_leg(&mut self) {
        self.chunk_id = Some(format!("chatcmpl-{}", id::uuid_string()));
        self.chunk_created = None;
        self.chunk_model = None;
        self.emitted_role = false;
        self.cleaned_text.clear();
        self.message_boundary = false;
    }

    fn finish_turn(&mut self) -> Option<OpenAiChunk> {
        if self.finished || (!self.emitted_role && self.message_id.is_none()) {
            return None;
        }
        self.finished = true;
        let mut delta = serde_json::Map::new();
        if !self.emitted_role {
            delta.insert("role".into(), json!("assistant"));
            self.emitted_role = true;
        }
        Some(self.build_chunk(delta, Some("stop")))
    }

    /// Feed one SSE event and return at most one OpenAI chunk.
    ///
    /// Collapses all of the event's patch effects (role/content/finish)
    /// into a single `chat.completion.chunk`. Returns `None` for events
    /// that don't carry anything the client needs — version banner,
    /// typed side events, patches against non-final channels, etc.
    pub(super) fn on_event(&mut self, event: Event) -> Option<OpenAiChunk> {
        match event {
            Event::ConversationId(id) => {
                self.conversation_id.get_or_insert(id);
                None
            }
            Event::Delta(delta) if !self.finished => self.on_delta(delta),
            Event::Complete(id) => {
                if self.conversation_id.is_none() {
                    self.conversation_id = id;
                }
                self.finish_turn()
            }
            Event::Done if self.end_turn != Some(false) => self.finish_turn(),
            _ => None,
        }
    }

    fn on_delta(&mut self, delta: Delta) -> Option<OpenAiChunk> {
        // "add" event declares a new channel and provides the initial
        // message state.
        let is_add = delta
            .patches
            .first()
            .is_some_and(|p| p.op == PatchKind::Add && p.path.is_empty());
        if let Some(c) = delta.channel {
            self.current_channel = Some(c);
        }

        if is_add {
            let first = &delta.patches[0];
            return self.handle_add(delta.channel, &first.value);
        }

        // Determine which assistant channel these patches target.
        let channel = delta.channel.or(self.current_channel);
        let is_final = matches!((channel, self.final_channel), (Some(c), Some(t)) if c == t);
        let is_reasoning =
            matches!((channel, self.reasoning_channel), (Some(c), Some(t)) if c == t);
        if !is_final && !is_reasoning {
            return None;
        }

        if is_reasoning {
            self.on_reasoning_delta(delta)
        } else {
            self.on_final_delta(delta)
        }
    }

    /// Patches on the final-answer channel → `delta.content` (+ finish).
    fn on_final_delta(&mut self, delta: Delta) -> Option<OpenAiChunk> {
        let mut delta_map = serde_json::Map::new();
        let mut appended_content = String::new();

        for patch in delta.patches {
            // Path-elided bare append: `{"v": "more"}` (empty path, no
            // explicit op) continues the previous append on this channel.
            let is_bare_append = patch.path.is_empty()
                && matches!(patch.op, PatchKind::Append | PatchKind::Unknown)
                && patch.value.is_string();
            if is_bare_append {
                if let Some(text) = patch.value.as_str() {
                    appended_content.push_str(text);
                }
                continue;
            }
            match (patch.op, patch.path.as_str()) {
                (PatchKind::Append, "/message/content/parts/0") => {
                    if let Some(text) = patch.value.as_str() {
                        appended_content.push_str(text);
                    }
                }
                (PatchKind::Replace, "/message/content/parts/0") => {
                    if let Some(text) = patch.value.as_str() {
                        // Emit only the new portion relative to what we have.
                        let new_part = if text.starts_with(&self.accumulated_text) {
                            text[self.accumulated_text.len()..].to_string()
                        } else {
                            text.to_string()
                        };
                        appended_content.push_str(&new_part);
                    }
                }
                (PatchKind::Replace | PatchKind::Add, "/message/end_turn") => {
                    self.end_turn = patch.value.as_bool();
                }
                _ => {}
            }
        }

        if !appended_content.is_empty() {
            self.accumulated_text.push_str(&appended_content);
            // Strip web-search citation markers (`U+E200 cite U+E202 … U+E201`)
            // — raw they reach the client as garbage PUA codepoints.
            let cleaned = self.strip_citations(&appended_content);
            let cleaned = if self.message_boundary && !cleaned.is_empty() {
                self.message_boundary = false;
                format!("\n\n{cleaned}")
            } else {
                cleaned
            };
            self.cleaned_text.push_str(&cleaned);
            if !cleaned.is_empty() {
                if !self.emitted_role {
                    delta_map.insert("role".to_string(), json!("assistant"));
                    self.emitted_role = true;
                }
                delta_map.insert("content".to_string(), json!(cleaned));
            }
        }
        if delta_map.is_empty() {
            return None;
        }

        Some(self.build_chunk(delta_map, None))
    }

    /// Patches on the reasoning channel → `delta.reasoning_content`.
    fn on_reasoning_delta(&mut self, delta: Delta) -> Option<OpenAiChunk> {
        let mut appended = String::new();

        for patch in delta.patches {
            // Bare path-elided append (`{"v": "more"}`) continues the
            // previous reasoning append.
            if patch.path.is_empty()
                && matches!(patch.op, PatchKind::Append | PatchKind::Unknown)
                && let Some(text) = reasoning_text(&patch.value)
            {
                appended.push_str(&text);
                continue;
            }
            let is_reasoning_path = patch.path == "/message/content/parts/0"
                || patch.path.starts_with("/message/content/thoughts")
                || patch.path == "/message/content/content";
            if !is_reasoning_path {
                continue;
            }
            match patch.op {
                PatchKind::Append | PatchKind::Add => {
                    if let Some(text) = reasoning_text(&patch.value) {
                        appended.push_str(&text);
                    }
                }
                PatchKind::Replace => {
                    if let Some(text) = reasoning_text(&patch.value) {
                        let new_part = if text.starts_with(&self.accumulated_reasoning) {
                            text[self.accumulated_reasoning.len()..].to_string()
                        } else {
                            text
                        };
                        appended.push_str(&new_part);
                    }
                }
                _ => {}
            }
        }

        if appended.is_empty() {
            return None;
        }

        self.accumulated_reasoning.push_str(&appended);
        Some(self.build_reasoning_chunk(&appended))
    }

    /// Build a chunk carrying `reasoning_content` (emits the role delta once).
    fn build_reasoning_chunk(&mut self, text: &str) -> OpenAiChunk {
        let mut delta_map = serde_json::Map::new();
        if !self.emitted_role {
            delta_map.insert("role".to_string(), json!("assistant"));
            self.emitted_role = true;
        }
        delta_map.insert("reasoning_content".to_string(), json!(text));
        self.build_chunk(delta_map, None)
    }

    /// Remove ChatGPT web-search citation markers from streamed text.
    /// Citations are wrapped in a Private-Use run: `U+E200` (start) `cite`
    /// `U+E202` (sep) `turn0search0` … `U+E201` (end).
    fn strip_citations(&mut self, text: &str) -> String {
        const CITE_START: u32 = 0xE200;
        const CITE_END: u32 = 0xE201;
        let mut out = String::with_capacity(text.len());
        for ch in text.chars() {
            let cp = ch as u32;
            if self.in_citation {
                if cp == CITE_END {
                    self.in_citation = false;
                }
                continue;
            }
            if cp == CITE_START {
                self.in_citation = true;
                continue;
            }
            if (0xE200..=0xE20F).contains(&cp) {
                continue; // stray citation control
            }
            out.push(ch);
        }
        out
    }

    /// Handle an "add" event declaring a new channel. Returns a reasoning
    /// chunk when the added channel already carries reasoning text.
    fn handle_add(&mut self, channel: Option<u64>, value: &Value) -> Option<OpenAiChunk> {
        let wrap: InitialAddValue = serde_json::from_value(value.clone()).unwrap_or_default();
        if self.conversation_id.is_none() {
            self.conversation_id = wrap.conversation_id.clone();
        }
        let msg = wrap.message?;

        let role = msg
            .get("author")
            .and_then(|a| a.get("role"))
            .and_then(|v| v.as_str());
        let content = msg.get("content");
        let content_type = content
            .and_then(|c| c.get("content_type"))
            .and_then(|v| v.as_str());
        let hidden = msg
            .get("metadata")
            .and_then(|m| m.get("is_visually_hidden_from_conversation"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        if role != Some("assistant") {
            return None;
        }

        // Reasoning channel: chain-of-thought content types.
        if matches!(content_type, Some("thoughts") | Some("reasoning_recap")) {
            if self.reasoning_channel != channel {
                self.accumulated_reasoning.clear();
            }
            self.reasoning_channel = channel;
            if content_type == Some("reasoning_recap")
                && let Some(text) = content
                    .and_then(|c| c.get("content"))
                    .and_then(Value::as_str)
                    .filter(|text| !text.is_empty())
            {
                self.accumulated_reasoning.push_str(text);
                return Some(self.build_reasoning_chunk(text));
            }
            // A pre-populated `thoughts` array (deep-research) carries real CoT.
            if let Some(text) = thoughts_array_text(content) {
                self.accumulated_reasoning.push_str(&text);
                return Some(self.build_reasoning_chunk(&text));
            }
            return None;
        }

        // Final-answer channel: visible assistant text.
        let recipient = msg.get("recipient").and_then(Value::as_str);
        let is_assistant_text = content_type == Some("text")
            && !hidden
            && recipient.is_none_or(|recipient| recipient == "all");
        if is_assistant_text {
            let message_id = msg.get("id").and_then(Value::as_str).map(String::from);
            let new_message = match (&message_id, &self.message_id) {
                (Some(next), Some(current)) => next != current,
                _ => self.final_channel != channel,
            };
            if new_message {
                self.accumulated_text.clear();
                self.in_citation = false;
                self.message_boundary = !self.cleaned_text.is_empty();
            }
            self.final_channel = channel;
            self.message_id = message_id;
            if new_message || msg.get("end_turn").is_some() {
                self.end_turn = msg.get("end_turn").and_then(Value::as_bool);
            }
            if let Some(model) = msg
                .get("metadata")
                .and_then(|m| m.get("model_slug"))
                .and_then(|v| v.as_str())
            {
                self.model = model.to_string();
            }
            // The add snapshot often carries the first text fragment in
            // parts[0] (later patches only append) — emit it instead of
            // dropping the opening words.
            if let Some(first) = content
                .and_then(|c| c.pointer("/parts/0"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                let new_part = first
                    .strip_prefix(&self.accumulated_text)
                    .unwrap_or(first)
                    .to_owned();
                return self.on_final_delta(Delta {
                    channel,
                    patches: vec![super::sse::PatchOp {
                        path: "/message/content/parts/0".into(),
                        op: PatchKind::Append,
                        value: json!(new_part),
                    }],
                });
            }
        }
        None
    }

    pub(super) fn build_chunk(
        &mut self,
        delta: serde_json::Map<String, Value>,
        finish_reason: Option<&str>,
    ) -> OpenAiChunk {
        if self.chunk_id.is_none() {
            self.chunk_id = Some(
                self.message_id
                    .clone()
                    .unwrap_or_else(|| format!("chatcmpl-{}", id::uuid_string())),
            );
        }
        self.chunk_created
            .get_or_insert_with(|| id::now_secs().max(0));
        self.chunk_model.get_or_insert_with(|| self.model.clone());
        OpenAiChunk {
            id: self.chunk_id.clone().unwrap_or_default(),
            object: "chat.completion.chunk",
            created: self.chunk_created.unwrap_or_default().max(0) as u64,
            model: self.chunk_model.clone().unwrap_or_default(),
            choices: vec![OpenAiChunkChoice {
                index: 0,
                delta,
                finish_reason: finish_reason.map(String::from),
            }],
        }
    }
}

/// Convenience: buffer an entire SSE response and collect all emitted
/// OpenAI chunks in order. Used by tests.
#[cfg(test)]
pub(super) fn collect_all(model: &str, body: &[u8]) -> Vec<OpenAiChunk> {
    use super::sse::SseDecoder;
    let mut decoder = SseDecoder::new();
    let mut converter = SseToOpenAi::with_model(model);
    let mut out = Vec::new();
    decoder.feed(body);
    while let Some(event) = decoder.next_event() {
        if let Some(chunk) = converter.on_event(event) {
            out.push(chunk);
        }
    }
    // Legacy fixtures omit the transport marker. Exercise the same terminal
    // handling rather than manufacturing a per-message stop chunk.
    out.extend(converter.on_event(Event::Done));
    out
}

#[cfg(test)]
mod tests;
