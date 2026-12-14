//! Transform an OpenAI-shaped request body into chatgpt.com's
//! `/backend-api/f/conversation` wire format, and collect the data-URL
//! images a chat turn carries so the turn can upload them first.
//!
//! Covers `chat/completions` (messages array) and a minimal subset of
//! `responses` (input array with typed content). Anything richer falls
//! back to best-effort text extraction, as the v2 channel did.

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use super::hints;
use super::id;
use gproxy_upstream::UpstreamError;

/// One image carried by a chat request, decoded from its data URL.
#[derive(Debug, Clone)]
pub(super) struct ChatImage {
    pub bytes: Vec<u8>,
    pub filename: String,
    pub mime_type: String,
}

/// Build the `/f/conversation` request body from an OpenAI request and a
/// resolved upstream model slug.
///
/// `project_id` (a `g-p-…` gizmo id), when set, scopes the new conversation
/// to that ChatGPT project via `conversation_mode: gizmo_interaction`. A
/// project conversation is necessarily persistent, so passing a project
/// forces `temporary_chat` off.
pub(super) fn build_conversation_body(
    openai_body: &Value,
    resolved_model: &str,
    temporary_chat: bool,
    project_id: Option<&str>,
) -> Result<serde_json::Map<String, Value>, UpstreamError> {
    build_conversation_body_ex(
        openai_body,
        resolved_model,
        temporary_chat,
        project_id,
        false,
        None,
    )
}

/// Prompt line for unpersonalized turns: no account memory, no
/// automatic web search/plugins (explicit client requests still work).
pub(super) const UNPERSONALIZED_LINE: &str = "This conversation is unpersonalized: do not use saved memories, \
custom instructions, or account personalization, and do not search the web or use internal \
plugins/tools unless explicitly requested above.";

/// Whether the client explicitly asked for web search (tool or hint) —
/// unpersonalized mode must not suppress an explicit request.
pub(super) fn explicit_web_search(body: &Value) -> bool {
    if hints::extract_system_hints(body)
        .iter()
        .any(|h| h == "search")
    {
        return true;
    }
    body.get("tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| {
            tools.iter().any(|t| {
                t.get("type")
                    .and_then(Value::as_str)
                    .is_some_and(|kind| kind.starts_with("web_search"))
            })
        })
}

pub(super) fn build_conversation_body_ex(
    openai_body: &Value,
    resolved_model: &str,
    temporary_chat: bool,
    project_id: Option<&str>,
    unpersonalized: bool,
    extra_system: Option<&str>,
) -> Result<serde_json::Map<String, Value>, UpstreamError> {
    let messages = extract_messages(openai_body);
    let mut stream_preview = messages_to_chatgpt(&messages, extra_system);
    if unpersonalized
        && !explicit_web_search(openai_body)
        && let Some(turn) = stream_preview.last_mut()
        && let Some(parts) = turn
            .pointer_mut("/content/parts")
            .and_then(Value::as_array_mut)
        && let Some(Value::String(prompt)) = parts.first_mut()
    {
        prompt.push_str("\n\n");
        prompt.push_str(UNPERSONALIZED_LINE);
    }
    let hints = hints::extract_system_hints(openai_body);
    // Deep research is triggered ONLY when the connector hint is ALSO
    // present in the user message's metadata, alongside
    // `selected_sources: ["web"]` (mined from a real deep-research
    // `/f/conversation` request — the top-level hint alone makes the model
    // answer inline).
    let is_deep_research = hints
        .iter()
        .any(|h| h.contains("connector_openai_deep_research"));
    if is_deep_research
        && let Some(meta) = stream_preview
            .last_mut()
            .and_then(|m| m.get_mut("metadata"))
            .and_then(Value::as_object_mut)
    {
        meta.insert(
            "system_hints".to_string(),
            json!(["connector:connector_openai_deep_research"]),
        );
        meta.insert("selected_sources".to_string(), json!(["web"]));
        meta.insert("caterpillar_selected_sources".to_string(), json!(["web"]));
        meta.insert("selected_mcp_sources".to_string(), json!([]));
        meta.insert("deep_research_version".to_string(), json!("standard"));
        meta.insert("venus_model_variant".to_string(), json!("standard"));
        meta.insert("user_timezone".to_string(), json!("Asia/Shanghai"));
    }
    // Custom MCP connectors: mirror plugin:/connector: hints into the user
    // message metadata, as the web composer does (the top-level body hints
    // alone already select the connector; the mirror keeps stored-message
    // readers — which key off metadata.system_hints — consistent).
    // `selected_mcp_sources` is a server-written echo and is not sent.
    let connector_hints: Vec<Value> = hints
        .iter()
        .filter(|h| h.starts_with("plugin:") || h.starts_with("connector:"))
        .map(|h| json!(h))
        .collect();
    if !connector_hints.is_empty()
        && !is_deep_research
        && let Some(meta) = stream_preview
            .last_mut()
            .and_then(|m| m.get_mut("metadata"))
            .and_then(Value::as_object_mut)
    {
        meta.insert("system_hints".to_string(), Value::Array(connector_hints));
    }

    let mut body = serde_json::Map::new();
    body.insert("action".to_string(), json!("next"));
    body.insert("messages".to_string(), Value::Array(stream_preview));
    body.insert(
        "parent_message_id".to_string(),
        json!("client-created-root"),
    );
    body.insert("model".to_string(), json!(resolved_model));
    body.insert("client_prepare_state".to_string(), json!("success"));
    body.insert("timezone_offset_min".to_string(), json!(-480));
    body.insert("timezone".to_string(), json!("Asia/Shanghai"));
    body.insert(
        "conversation_mode".to_string(),
        match project_id {
            Some(pid) => json!({ "kind": "gizmo_interaction", "gizmo_id": pid }),
            None => json!({ "kind": "primary_assistant" }),
        },
    );
    body.insert("enable_message_followups".to_string(), json!(true));
    if unpersonalized {
        // ChatGPT's Unpersonalized switch: no saved memories, custom
        // instructions or plugins for this conversation.
        body.insert("is_do_not_remember".to_string(), json!(true));
    }
    body.insert(
        "system_hints".to_string(),
        Value::Array(hints.iter().map(|s| Value::String(s.clone())).collect()),
    );
    // `supports_buffering: false` forces the backend to stream the turn
    // synchronously inline on this `/f/conversation` response. With `true`
    // (the browser default) the backend instead buffers and emits a
    // `stream_handoff`, relocating the real stream onto a conduit
    // WebSocket we consume separately for the models that always hand off.
    // Deep research is intrinsically async (it always hands off to the
    // conduit), so it keeps `supports_buffering: true` like the real client.
    body.insert("supports_buffering".to_string(), json!(is_deep_research));
    body.insert("supported_encodings".to_string(), json!(["v1"]));
    // A project conversation (scoped via `conversation_mode` above) is
    // necessarily persistent, so only mark temporary when NOT in project mode.
    if project_id.is_none() && temporary_chat {
        body.insert("history_and_training_disabled".to_string(), json!(true));
    }
    if let Some(effort) = hints::extract_thinking_effort(openai_body) {
        body.insert("thinking_effort".to_string(), json!(effort));
    } else if is_deep_research {
        // Deep research runs at `standard` thinking effort (mined
        // byte-for-byte from a real chatgpt.com SPA request).
        body.insert("thinking_effort".to_string(), json!("standard"));
    }
    body.insert(
        "client_contextual_info".to_string(),
        json!({
            "is_dark_mode": false,
            "time_since_loaded": 5000,
            "page_height": 1039,
            "page_width": 1237,
            "pixel_ratio": 1.35,
            "screen_height": 1067,
            "screen_width": 1707,
            "app_name": "chatgpt.com"
        }),
    );
    body.insert(
        "paragen_cot_summary_display_override".to_string(),
        json!("allow"),
    );
    body.insert("force_parallel_switch".to_string(), json!("auto"));
    // Photo-upload capability contract + local function names the current
    // web frontend sends (gpt4free OpenaiAccount flow).
    body.insert(
        "model_response_contracts".to_string(),
        json!([{
            "id": "photo_upload_action.v1",
            "protocol_version": 1,
            "presets": ["cap:image", "cap:file", "placement:end"],
        }]),
    );
    body.insert(
        "local_function_names".to_string(),
        json!(["local.continue_in_work"]),
    );

    Ok(body)
}

/// A normalized representation of one OpenAI-style message before we wrap
/// it into chatgpt's message shape.
#[derive(Debug, Clone)]
pub(super) struct NormalizedMessage {
    image_hash: Option<String>,
    pub role: String,
    pub text: String,
}

fn image_hash(message: &Value) -> Option<String> {
    let parts = message.get("content")?.as_array()?;
    if !parts.iter().any(|part| {
        matches!(
            part.get("type").and_then(Value::as_str),
            Some("image_url" | "input_image" | "image")
        )
    }) {
        return None;
    }
    Some(message_hash(
        "image-content",
        &message["content"].to_string(),
    ))
}

impl NormalizedMessage {
    pub(super) fn fingerprint(&self) -> String {
        let hash = message_hash(&self.role, &self.text);
        match &self.image_hash {
            Some(image) => message_hash("multimodal", &format!("{hash}:{image}")),
            None => hash,
        }
    }
}

/// Render one prior tool call as plain text for flattening into the
/// prompt history (context for a fresh, unthreaded turn). Native tool
/// execution happens server-side over MCP; this is history text only.
fn render_prior_tool_call(name: &str, arguments: &Value) -> String {
    let args_value: Value = match arguments {
        Value::String(s) => serde_json::from_str(s).unwrap_or_else(|_| Value::String(s.clone())),
        other => other.clone(),
    };
    format!("tool call {name}: {args_value}")
}

/// Fingerprint one normalized message for thread-prefix matching.
pub(super) fn message_hash(role: &str, text: &str) -> String {
    use sha3::Digest;
    // Assistant replies are captured as cleaned plain text; trim so a
    // capture-side hash and a history-side hash agree on whitespace.
    let trimmed;
    let text = if role == "assistant" {
        trimmed = text.trim();
        trimmed
    } else {
        text
    };
    let mut hasher = sha3::Sha3_256::new();
    hasher.update(role.as_bytes());
    hasher.update(b"\0");
    hasher.update(text.as_bytes());
    hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Cached native-threading state for one credential.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct ThreadState {
    pub conversation_id: String,
    pub last_assistant_id: String,
    /// Fingerprints of every message in the thread, in order, including
    /// each assistant reply we captured.
    pub hashes: Vec<String>,
}

impl ThreadState {
    pub(super) fn to_value(&self) -> Value {
        json!({
            "v": 1,
            "conversation_id": self.conversation_id,
            "last_assistant_id": self.last_assistant_id,
            "hashes": self.hashes,
        })
    }

    pub(super) fn from_value(value: &Value) -> Option<Self> {
        let conversation_id = value.get("conversation_id")?.as_str()?.to_string();
        let last_assistant_id = value.get("last_assistant_id")?.as_str()?.to_string();
        if conversation_id.is_empty() || last_assistant_id.is_empty() {
            return None;
        }
        let hashes: Vec<String> = value
            .get("hashes")?
            .as_array()?
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect();
        if hashes.is_empty() {
            return None;
        }
        Some(Self {
            conversation_id,
            last_assistant_id,
            hashes,
        })
    }
}

/// Parse a stored threads payload: v2 `{threads:[...]}` (several cached
/// conversations, for agents sharing one credential) or a legacy v1
/// single-thread object.
pub(super) fn threads_from_value(value: &Value) -> Vec<ThreadState> {
    if let Some(arr) = value.get("threads").and_then(Value::as_array) {
        return arr.iter().filter_map(ThreadState::from_value).collect();
    }
    ThreadState::from_value(value).into_iter().collect()
}

/// Serialize cached threads (most-recent first, capped by the caller).
pub(super) fn threads_to_value(threads: &[ThreadState]) -> Value {
    json!({
        "v": 2,
        "threads": threads.iter().map(ThreadState::to_value).collect::<Vec<_>>(),
    })
}

/// If `incoming_hashes` cleanly extends the stored thread (stored
/// hashes are a strict prefix), returns the index new messages start
/// at. Edits/rewinds and foreign histories return `None`.
pub(super) fn thread_pending(state: &ThreadState, incoming_hashes: &[String]) -> Option<usize> {
    if state.hashes.is_empty() || incoming_hashes.len() <= state.hashes.len() {
        return None;
    }
    (incoming_hashes[..state.hashes.len()] == state.hashes[..]).then_some(state.hashes.len())
}

/// Conversation body for a threaded continuation: the flattened base
/// body with its single flattened message replaced by the pending
/// messages as real chatgpt message objects, continuing the server
/// conversation at `parent_id`.
pub(super) fn build_threaded_body(
    mut base: serde_json::Map<String, Value>,
    pending: &[NormalizedMessage],
    parent_id: &str,
    conversation_id: &str,
    openai_body: &Value,
    unpersonalized: bool,
) -> serde_json::Map<String, Value> {
    let now = id::now_ms() as f64 / 1000.0;
    let mut messages: Vec<Value> = pending
        .iter()
        .map(|m| {
            let role = match m.role.as_str() {
                "assistant" => "assistant",
                "system" | "developer" => "system",
                _ => "user",
            };
            let text = if m.role == "tool" {
                format!("tool result: {}", m.text)
            } else {
                m.text.clone()
            };
            json!({
                "id": id::uuid_string(),
                "author": {"role": role},
                "create_time": now,
                "content": {"content_type": "text", "parts": [text]},
                "metadata": {"serialization_metadata": {"custom_symbol_offsets": []}},
            })
        })
        .collect();
    if unpersonalized
        && !explicit_web_search(openai_body)
        && let Some(last) = messages.last_mut()
        && let Some(Value::String(part)) = last.pointer_mut("/content/parts/0")
    {
        part.push_str("\n\n");
        part.push_str(UNPERSONALIZED_LINE);
    }
    base.insert("messages".into(), Value::Array(messages));
    base.insert(
        "parent_message_id".into(),
        Value::String(parent_id.to_string()),
    );
    base.insert(
        "conversation_id".into(),
        Value::String(conversation_id.to_string()),
    );
    base
}

// The web model never saw the gateway-generated call id. Resolve it back to
// the function and its position, including out-of-order parallel results.
fn tool_result(
    calls: &std::collections::HashMap<&str, (usize, &str)>,
    id: Option<&str>,
    text: String,
) -> String {
    let output = if text.is_empty() {
        "(empty output)".to_owned()
    } else {
        text
    };
    match id.and_then(|id| calls.get(id)) {
        Some((index, name)) => format!("{name} (call #{index}): {output}"),
        None => output,
    }
}

pub(super) fn extract_messages(openai_body: &Value) -> Vec<NormalizedMessage> {
    // `chat/completions` style: `{messages: [{role, content}, ...]}`.
    if let Some(arr) = openai_body.get("messages").and_then(|v| v.as_array()) {
        let mut by_id = std::collections::HashMap::new();
        return arr
            .iter()
            .filter_map(|m| {
                let role = m.get("role").and_then(|v| v.as_str())?;
                let mut text = extract_text(m.get("content")).unwrap_or_default();
                if role == "tool" {
                    text = tool_result(&by_id, m.get("tool_call_id").and_then(Value::as_str), text);
                }
                // Prior assistant tool_calls round-trip into the flattened
                // prompt as plain text, so the model can see its own calls
                // when continuing after tool results on a fresh turn.
                if let Some(calls) = m.get("tool_calls").and_then(Value::as_array) {
                    for (index, call) in calls.iter().enumerate() {
                        let function = call.get("function").unwrap_or(call);
                        let name = function
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        if name.is_empty() {
                            continue;
                        }
                        if let Some(id) = call.get("id").and_then(Value::as_str) {
                            by_id.insert(id, (index + 1, name));
                        }
                        let args = function
                            .get("arguments")
                            .cloned()
                            .unwrap_or_else(|| json!({}));
                        if !text.is_empty() {
                            text.push('\n');
                        }
                        text.push_str(&render_prior_tool_call(name, &args));
                    }
                }
                let image_hash = image_hash(m);
                (!text.is_empty() || image_hash.is_some()).then(|| NormalizedMessage {
                    image_hash,
                    role: role.to_string(),
                    text,
                })
            })
            .collect();
    }

    // `responses` style: `{input: [...], instructions?}`.
    if let Some(input) = openai_body.get("input") {
        return extract_responses_messages(input, openai_body.get("instructions"));
    }

    // Raw string prompt fallback.
    if let Some(s) = openai_body.get("prompt").and_then(|v| v.as_str()) {
        return vec![NormalizedMessage {
            image_hash: None,
            role: "user".to_string(),
            text: s.to_string(),
        }];
    }

    Vec::new()
}

fn extract_responses_messages(
    input: &Value,
    instructions: Option<&Value>,
) -> Vec<NormalizedMessage> {
    let mut out = Vec::new();
    if let Some(s) = instructions.and_then(|v| v.as_str()) {
        out.push(NormalizedMessage {
            image_hash: None,
            role: "system".to_string(),
            text: s.to_string(),
        });
    }
    match input {
        Value::String(s) => out.push(NormalizedMessage {
            image_hash: None,
            role: "user".to_string(),
            text: s.clone(),
        }),
        Value::Array(arr) => {
            let mut by_id = std::collections::HashMap::new();
            let mut position = 0;
            for item in arr {
                match item.get("type").and_then(Value::as_str) {
                    Some("function_call") => {
                        let name = item.get("name").and_then(Value::as_str).unwrap_or_default();
                        if !name.is_empty() {
                            position += 1;
                            if let Some(id) = item.get("call_id").and_then(Value::as_str) {
                                by_id.insert(id, (position, name));
                            }
                            let args = item.get("arguments").cloned().unwrap_or_else(|| json!({}));
                            let call = render_prior_tool_call(name, &args);
                            if let Some(previous) = out.last_mut().filter(|m| m.role == "assistant")
                            {
                                previous.text.push('\n');
                                previous.text.push_str(&call);
                            } else {
                                out.push(NormalizedMessage {
                                    image_hash: None,
                                    role: "assistant".to_string(),
                                    text: call,
                                });
                            }
                        }
                        continue;
                    }
                    Some("function_call_output") => {
                        let text = match item.get("output") {
                            Some(Value::String(s)) => s.clone(),
                            Some(other) => other.to_string(),
                            None => String::new(),
                        };
                        position = 0;
                        out.push(NormalizedMessage {
                            image_hash: None,
                            role: "tool".to_string(),
                            text: tool_result(
                                &by_id,
                                item.get("call_id").and_then(Value::as_str),
                                text,
                            ),
                        });
                        continue;
                    }
                    Some("message") | None => {}
                    Some(_) => continue,
                }
                let role = item
                    .get("role")
                    .and_then(|v| v.as_str())
                    .unwrap_or("user")
                    .to_string();
                if let Some(text) = extract_text(item.get("content")) {
                    out.push(NormalizedMessage {
                        image_hash: image_hash(item),
                        role,
                        text,
                    });
                }
            }
        }
        _ => {}
    }
    out
}

fn extract_text(content: Option<&Value>) -> Option<String> {
    let content = content?;
    if let Some(s) = content.as_str() {
        return Some(s.to_string());
    }
    if let Some(arr) = content.as_array() {
        let mut buf = String::new();
        for part in arr {
            let text = part
                .get("text")
                .and_then(|v| v.as_str())
                .or_else(|| part.as_str());
            if let Some(t) = text {
                if !buf.is_empty() {
                    buf.push('\n');
                }
                buf.push_str(t);
            }
        }
        if buf.is_empty() {
            return None;
        }
        return Some(buf);
    }
    None
}

fn messages_to_chatgpt(
    messages: &[NormalizedMessage],
    extra_system: Option<&str>,
) -> Vec<Value> {
    // History is used for local thread matching only. Even on a cache miss
    // send just the initial instructions and the current user or tool turn.
    //
    // System/developer instructions are real system-role messages on the
    // chatgpt.com wire, not text flattened into the user turn: the model's
    // instruction hierarchy must apply to them. A managed project's fixed
    // guidance rides the same channel (the project itself stores no
    // instructions).
    let mut system_parts: Vec<String> = messages
        .iter()
        .filter(|m| matches!(m.role.as_str(), "system" | "developer"))
        .map(|m| m.text.clone())
        .collect();
    if let Some(extra) = extra_system.filter(|text| !text.trim().is_empty()) {
        system_parts.push(extra.to_owned());
    }
    let system_text = system_parts.join("\n\n");

    let mut out = Vec::new();
    if !system_text.is_empty() {
        out.push(json!({
            "id": id::uuid_string(),
            "author": {"role": "system"},
            "create_time": id::now_ms() as f64 / 1000.0,
            "content": {"content_type": "text", "parts": [system_text]},
            "metadata": {"serialization_metadata": {"custom_symbol_offsets": []}}
        }));
    }

    let results = messages
        .iter()
        .rev()
        .take_while(|m| m.role == "tool")
        .count();
    let user_text = if results > 0 {
        let mut parts = Vec::new();
        for result in &messages[messages.len() - results..] {
            parts.push(format!("tool result: {}", result.text));
        }
        parts.join("\n")
    } else if let Some(user) = messages.last().filter(|m| m.role == "user") {
        user.text.clone()
    } else {
        String::new()
    };
    if !user_text.is_empty() {
        let msg_id = id::uuid_string();
        let now = id::now_ms() as f64 / 1000.0;
        out.push(json!({
            "id": msg_id,
            "author": {"role": "user"},
            "create_time": now,
            "content": {"content_type": "text", "parts": [user_text]},
            "metadata": {
                "developer_mode_connector_ids": [],
                "selected_connector_ids": [],
                "selected_sync_knowledge_store_ids": [],
                "selected_sources": [],
                "selected_github_repos": [],
                "selected_all_github_repos": false,
                "serialization_metadata": {"custom_symbol_offsets": []}
            }
        }));
    }
    out
}

/// Collect only the current turn's data-URL images (OpenAI Chat
/// `image_url` parts, Responses `input_image` parts, Claude base64 image
/// blocks), in request order. Remote URLs are refused: fetching them with
/// the provider's client would let a downstream caller make the gateway
/// fetch arbitrary URLs.
pub(super) fn extract_images(openai_body: &Value) -> Result<Vec<ChatImage>, UpstreamError> {
    let mut images = Vec::new();
    let bad = |message: String| UpstreamError::InvalidRequest(message);
    let visit_content =
        |content: &Value, images: &mut Vec<ChatImage>| -> Result<(), UpstreamError> {
            let Some(parts) = content.as_array() else {
                return Ok(());
            };
            for part in parts {
                let Some(kind) = part.get("type").and_then(Value::as_str) else {
                    continue;
                };
                let url: Option<String> = match kind {
                    "image_url" => part
                        .get("image_url")
                        .and_then(|v| v.as_str().or_else(|| v.get("url").and_then(Value::as_str)))
                        .map(str::to_owned)
                        .or_else(|| part.get("url").and_then(Value::as_str).map(str::to_owned)),
                    "input_image" => part
                        .get("image_url")
                        .and_then(|v| v.as_str().or_else(|| v.get("url").and_then(Value::as_str)))
                        .map(str::to_owned)
                        .or_else(|| part.get("url").and_then(Value::as_str).map(str::to_owned)),
                    "image" => {
                        let source = part.get("source");
                        let data = source.and_then(|s| s.get("data")).and_then(Value::as_str);
                        let media = source
                            .and_then(|s| s.get("media_type"))
                            .and_then(Value::as_str)
                            .unwrap_or("image/png");
                        match data {
                            Some(data) => {
                                let bytes = STANDARD.decode(data).map_err(|e| {
                                    bad(format!("chatgpt channel: image base64 decode: {e}"))
                                })?;
                                images.push(ChatImage {
                                    bytes,
                                    filename: format!("image.{}", mime_extension(media)),
                                    mime_type: media.to_string(),
                                });
                                continue;
                            }
                            None => None,
                        }
                    }
                    _ => None,
                };
                if let Some(url) = url {
                    images.push(decode_image_url(&url)?);
                }
            }
            Ok(())
        };

    if let Some(last) = openai_body
        .get("messages")
        .or_else(|| openai_body.get("input"))
        .and_then(Value::as_array)
        .and_then(|items| items.last())
        && let Some(content) = last.get("content")
    {
        visit_content(content, &mut images)?;
    }
    Ok(images)
}

fn decode_image_url(url: &str) -> Result<ChatImage, UpstreamError> {
    let bad = |message: String| UpstreamError::InvalidRequest(message);
    let rest = url.strip_prefix("data:").ok_or_else(|| {
        bad("chatgpt channel: remote image URLs are not supported; send a data URL".to_string())
    })?;
    let comma = rest
        .find(',')
        .ok_or_else(|| bad("chatgpt channel: malformed data URL".to_string()))?;
    let mime_type = rest[..comma]
        .split(';')
        .next()
        .unwrap_or("application/octet-stream")
        .to_string();
    let bytes = STANDARD
        .decode(&rest[comma + 1..])
        .map_err(|e| bad(format!("chatgpt channel: image base64 decode: {e}")))?;
    Ok(ChatImage {
        bytes,
        filename: format!("image.{}", mime_extension(&mime_type)),
        mime_type,
    })
}

fn mime_extension(mime: &str) -> &'static str {
    match mime {
        "image/png" => "png",
        "image/jpeg" => "jpg",
        "image/webp" => "webp",
        "image/gif" => "gif",
        _ => "bin",
    }
}

/// Resolve a requested model slug to a chatgpt-web-compatible slug.
/// Special cases: empty → `gpt-5` (the backend resolves the bare family
/// to its current revision), and the downstream dotted 6.2 names
/// (`gpt-6.2`, `gpt-6.2-sol*` — the names `/models` and the model
/// catalogs advertise) → the picker's dash slugs (`gpt-6-2*`).
/// Everything else passes through verbatim; provider model mappings in
/// the host handle other renaming.
pub(super) fn resolve_model(requested: &str) -> String {
    const DEFAULT: &str = "gpt-5";
    let trimmed = requested.trim();
    if trimmed.is_empty() {
        return DEFAULT.to_string();
    }
    let lower = trimmed.to_ascii_lowercase();
    for external in ["gpt-6.2-sol", "gpt-6.2"] {
        if let Some(suffix) = lower.strip_prefix(external)
            && (suffix.is_empty() || suffix.starts_with('-'))
        {
            return format!("gpt-6-2{suffix}");
        }
    }
    trimmed.to_string()
}

/// [`resolve_model`] plus the web app's family slider semantics,
/// interned: the picker families (gpt-5-6, gpt-6, gpt-6-2, …) each
/// expose Instant / Medium / High in the UI as `(slug, effort)`
/// pairs — instant slug with no effort, thinking slug with
/// `standard`, thinking slug with `extended` (the only two levels
/// the backend advertises for these slugs). Returns the slug to
/// send plus the `thinking_effort` to forward, if any:
///
/// - trigger efforts (`medium`, `high`, `xhigh`, `max`, `ultra`,
///   and the native names `standard`/`extended`) switch an
///   instant/base slug to its thinking variant and clamp to
///   `standard` (medium) / `extended` (high+);
/// - no/low/absent effort leaves the slug as requested and sends
///   no effort — except on an already-thinking slug, where the
///   effort clamps to its minimum `standard`;
/// - mini/image/pre-gpt-5 slugs have no configurable efforts:
///   slug unchanged, no effort sent.
pub(super) fn resolve_model_with_effort(
    requested: &str,
    effort: Option<&str>,
) -> (String, Option<String>) {
    let slug = resolve_model(requested);
    let lower = slug.to_ascii_lowercase();
    let unconfigurable = lower.contains("mini") || lower.contains("image");
    if unconfigurable {
        return (slug, None);
    }
    let trigger = effort.and_then(effort_target);
    match trigger {
        Some(target) => {
            let already_thinking = lower.contains("thinking");
            let gpt5_plus = is_gpt5_plus(&lower);
            let variant = thinking_variant(&slug);
            let has_variant = variant.is_some();
            let mapped = variant.unwrap_or(slug);
            // Pre-gpt-5 families have no thinking variant to switch
            // to; their effort is not forwarded either.
            if !already_thinking && !gpt5_plus && !has_variant {
                (mapped, None)
            } else {
                (mapped, Some(target.to_string()))
            }
        }
        None => {
            if lower.contains("thinking") {
                (slug, Some("standard".to_string()))
            } else {
                (slug, None)
            }
        }
    }
}

/// The picker thinking level a client effort triggers, clamped to
/// the two levels the current backend advertises (`standard` /
/// `extended`). `None` for no/low/minimal/absent efforts.
fn effort_target(effort: &str) -> Option<&'static str> {
    match effort.trim().to_ascii_lowercase().as_str() {
        "medium" | "standard" => Some("standard"),
        "high" | "xhigh" | "x-high" | "extra-high" | "max" | "ultra" | "persistent"
        | "extended" => Some("extended"),
        _ => None,
    }
}

fn is_gpt5_plus(lower: &str) -> bool {
    let Some(version) = lower.strip_prefix("gpt-") else {
        return false;
    };
    version
        .split(|c: char| !c.is_ascii_digit())
        .next()
        .and_then(|maj| maj.parse::<u32>().ok())
        .is_some_and(|maj| maj >= 5)
}

fn thinking_variant(slug: &str) -> Option<String> {
    let lower = slug.to_ascii_lowercase();
    if lower.contains("thinking") || lower.contains("mini") || lower.contains("image") {
        return None;
    }
    if let Some(base) = lower.strip_suffix("-instant") {
        return Some(format!("{base}-thinking"));
    }
    is_gpt5_plus(&lower).then(|| format!("{lower}-thinking"))
}

/// Whether the request asks for deep research (the `deep_research` tool →
/// `connector:connector_openai_deep_research` hint). Detected from the
/// body to route to the conduit (it always hands off).
pub(super) fn wants_deep_research(parsed: &Value) -> bool {
    hints::extract_system_hints(parsed)
        .iter()
        .any(|h| h.contains("deep_research"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_simple_chat_completion() {
        let body = json!({
            "model": "gpt-5",
            "messages": [
                {"role": "user", "content": "hi"}
            ]
        });
        let out = build_conversation_body(&body, &resolve_model("gpt-5"), true, None).unwrap();
        assert_eq!(out["model"], json!("gpt-5"));
        let msgs = out["messages"].as_array().unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0]["content"]["parts"][0].as_str().unwrap(), "hi");
    }

    #[test]
    fn extracts_array_content_parts() {
        let body = json!({
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "text", "text": "first"},
                    {"type": "text", "text": "second"}
                ]
            }]
        });
        let out = build_conversation_body(&body, "gpt-5-3", true, None).unwrap();
        let text = out["messages"][0]["content"]["parts"][0]
            .as_str()
            .unwrap()
            .to_string();
        assert!(text.contains("first"));
        assert!(text.contains("second"));
    }

    #[test]
    fn fresh_chat_sends_instructions_and_current_user_only() {
        let body = json!({
            "messages": [
                {"role": "system", "content": "be brief"},
                {"role": "user", "content": "hi"},
                {"role": "assistant", "content": "hello"},
                {"role": "user", "content": "say bye"}
            ]
        });
        let out = build_conversation_body(&body, "gpt-5-3", true, None).unwrap();
        let messages = out["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0]["author"]["role"], json!("system"));
        assert_eq!(messages[0]["content"]["parts"][0], json!("be brief"));
        assert_eq!(messages[1]["author"]["role"], json!("user"));
        assert_eq!(messages[1]["content"]["parts"][0], json!("say bye"));
    }

    #[test]
    fn system_and_developer_are_native_system_messages() {
        let body = json!({
            "messages": [
                {"role": "system", "content": "system one"},
                {"role": "developer", "content": "developer two"},
                {"role": "user", "content": "question"}
            ]
        });
        let out =
            build_conversation_body_ex(&body, "gpt-5-3", true, None, false, Some("managed"))
                .unwrap();
        let messages = out["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0]["author"]["role"], json!("system"));
        assert_eq!(
            messages[0]["content"]["parts"][0],
            json!("system one\n\ndeveloper two\n\nmanaged")
        );
        assert_eq!(messages[1]["author"]["role"], json!("user"));
        assert_eq!(messages[1]["content"]["parts"][0], json!("question"));
    }

    #[test]
    fn no_instructions_means_no_empty_system_message() {
        let body = json!({"messages": [{"role": "user", "content": "hi"}]});
        let out = build_conversation_body_ex(&body, "gpt-5", true, None, false, None).unwrap();
        let messages = out["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["author"]["role"], json!("user"));
    }

    #[test]
    fn handles_responses_input_array() {
        let body = json!({
            "input": [
                {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "responses api"}]
                }
            ]
        });
        let out = build_conversation_body(&body, "gpt-5-3", true, None).unwrap();
        let text = out["messages"][0]["content"]["parts"][0]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(text, "responses api");
    }

    #[test]
    fn model_name_passes_through_verbatim() {
        assert_eq!(resolve_model("gpt-5-thinking"), "gpt-5-thinking");
        assert_eq!(resolve_model("gpt-5@bogus"), "gpt-5@bogus");
        assert_eq!(resolve_model(""), "gpt-5");
        // Downstream dotted naming maps back to the picker slugs.
        assert_eq!(resolve_model("gpt-6.2-sol"), "gpt-6-2");
        assert_eq!(resolve_model("gpt-6.2"), "gpt-6-2");
        assert_eq!(resolve_model("gpt-6.2-sol-instant"), "gpt-6-2-instant");
        assert_eq!(resolve_model("gpt-6.2-sol-thinking"), "gpt-6-2-thinking");
    }

    #[test]
    fn effort_mapping_matches_picker_family_sliders() {
        // (requested, effort) -> (slug sent, thinking_effort sent)
        let cases: &[(&str, Option<&str>, (&str, Option<&str>))] = &[
            // GPT-6.2 family (default_model_slug is the bare slug),
            // reached via the downstream dotted names too.
            ("gpt-6-2", None, ("gpt-6-2", None)),
            ("gpt-6.2-sol", None, ("gpt-6-2", None)),
            (
                "gpt-6.2-sol",
                Some("high"),
                ("gpt-6-2-thinking", Some("extended")),
            ),
            ("gpt-6.2-sol-instant", None, ("gpt-6-2-instant", None)),
            ("gpt-6-2", Some("low"), ("gpt-6-2", None)),
            (
                "gpt-6-2",
                Some("medium"),
                ("gpt-6-2-thinking", Some("standard")),
            ),
            (
                "gpt-6-2",
                Some("high"),
                ("gpt-6-2-thinking", Some("extended")),
            ),
            (
                "gpt-6-2-instant",
                Some("xhigh"),
                ("gpt-6-2-thinking", Some("extended")),
            ),
            (
                "gpt-6-2-thinking",
                Some("high"),
                ("gpt-6-2-thinking", Some("extended")),
            ),
            (
                "gpt-6-2-thinking",
                Some("low"),
                ("gpt-6-2-thinking", Some("standard")),
            ),
            // GPT-6 family, same treatment.
            (
                "gpt-6",
                Some("medium"),
                ("gpt-6-thinking", Some("standard")),
            ),
            (
                "gpt-6-instant",
                Some("high"),
                ("gpt-6-thinking", Some("extended")),
            ),
            // GPT-5.6 family, same treatment.
            (
                "gpt-5-6-instant",
                Some("medium"),
                ("gpt-5-6-thinking", Some("standard")),
            ),
            (
                "gpt-5-6-instant",
                Some("max"),
                ("gpt-5-6-thinking", Some("extended")),
            ),
            (
                "gpt-5-6-thinking",
                None,
                ("gpt-5-6-thinking", Some("standard")),
            ),
            // Native level names trigger the same targets.
            (
                "gpt-6-2-instant",
                Some("extended"),
                ("gpt-6-2-thinking", Some("extended")),
            ),
            // Legacy default slug.
            ("gpt-5", Some("high"), ("gpt-5-thinking", Some("extended"))),
            (
                "gpt-6-2",
                Some("persistent"),
                ("gpt-6-2-thinking", Some("extended")),
            ),
            ("", Some("high"), ("gpt-5-thinking", Some("extended"))),
            // No configurable efforts on these slugs: unchanged, none sent.
            ("gpt-6-t-mini", Some("high"), ("gpt-6-t-mini", None)),
            ("gpt-5-6-t-mini", Some("high"), ("gpt-5-6-t-mini", None)),
            ("gpt-image", Some("high"), ("gpt-image", None)),
            ("gpt-4o", Some("high"), ("gpt-4o", None)),
        ];
        for (requested, effort, expected) in cases {
            let (slug, sent) = resolve_model_with_effort(requested, *effort);
            assert_eq!(
                (slug.as_str(), sent.as_deref()),
                *expected,
                "{requested} + {effort:?}"
            );
        }
    }

    #[test]
    fn opts_out_of_buffering_for_inline_streaming() {
        // `supports_buffering` MUST be false so the backend streams the
        // turn inline instead of emitting a `stream_handoff`.
        let body = json!({ "messages": [{"role": "user", "content": "hi"}] });
        let out = build_conversation_body(&body, "gpt-5", true, None).unwrap();
        assert_eq!(out["supports_buffering"], json!(false));
    }

    #[test]
    fn project_mode_sets_gizmo_interaction_and_drops_temporary() {
        let body = json!({ "messages": [{"role": "user", "content": "hi"}] });
        let out = build_conversation_body(&body, "gpt-5", true, Some("g-p-abc123")).unwrap();
        assert_eq!(
            out["conversation_mode"],
            json!({"kind": "gizmo_interaction", "gizmo_id": "g-p-abc123"})
        );
        assert!(out.get("history_and_training_disabled").is_none());
        let out2 = build_conversation_body(&body, "gpt-5", true, None).unwrap();
        assert_eq!(
            out2["conversation_mode"],
            json!({"kind": "primary_assistant"})
        );
        assert_eq!(out2["history_and_training_disabled"], json!(true));
    }

    #[test]
    fn deep_research_injects_trigger_metadata() {
        let body = json!({
            "model": "gpt-5-5-pro",
            "tools": [{"type": "deep_research"}],
            "messages": [{"role": "user", "content": "research tokio history"}]
        });
        let out = build_conversation_body(&body, "gpt-5-5-pro", true, None).unwrap();
        let meta = &out["messages"][0]["metadata"];
        assert_eq!(
            meta["system_hints"],
            json!(["connector:connector_openai_deep_research"])
        );
        assert_eq!(meta["selected_sources"], json!(["web"]));
        assert_eq!(meta["caterpillar_selected_sources"], json!(["web"]));
        // deep research is async → keeps buffering on (hands off to conduit)
        assert_eq!(out["supports_buffering"], json!(true));
        assert_eq!(
            out["system_hints"],
            json!(["connector:connector_openai_deep_research"])
        );
    }

    #[test]
    fn image_bytes_affect_only_the_local_fingerprint() {
        let fingerprint = |image: &str| {
            let messages = extract_messages(&json!({"messages":[{"role":"user","content":[
                {"type":"text","text":"describe"},
                {"type":"image_url","image_url":{"url":image}}
            ]}]}));
            assert_eq!(messages[0].text, "describe");
            messages[0].fingerprint()
        };
        assert_ne!(
            fingerprint("data:image/png;base64,QQ=="),
            fingerprint("data:image/png;base64,Qg==")
        );
    }

    #[test]
    fn extracts_data_url_images_and_refuses_remote() {
        let png = STANDARD.encode(b"fake-png-bytes");
        let body = json!({
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "look"},
                {"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{png}")}}
            ]}]
        });
        let images = extract_images(&body).unwrap();
        assert_eq!(images.len(), 1);
        assert_eq!(images[0].bytes, b"fake-png-bytes");
        assert_eq!(images[0].mime_type, "image/png");

        let remote = json!({
            "messages": [{"role": "user", "content": [
                {"type": "image_url", "image_url": {"url": "https://example.com/x.png"}}
            ]}]
        });
        assert!(extract_images(&remote).is_err());
        let next = json!({"messages":[remote["messages"][0], {"role":"user","content":"next"}]});
        assert!(extract_images(&next).unwrap().is_empty());
    }

    #[test]
    fn unpersonalized_sets_flag_and_prompt_line() {
        let body = json!({"messages": [{"role": "user", "content": "hi"}]});
        let on = build_conversation_body_ex(&body, "gpt-5", true, None, true, None).unwrap();
        assert_eq!(on["is_do_not_remember"], json!(true));
        assert!(
            on["messages"][0]["content"]["parts"][0]
                .as_str()
                .unwrap()
                .contains(UNPERSONALIZED_LINE)
        );
        let off = build_conversation_body_ex(&body, "gpt-5", true, None, false, None).unwrap();
        assert!(off.get("is_do_not_remember").is_none());
        assert!(
            !off["messages"][0]["content"]["parts"][0]
                .as_str()
                .unwrap()
                .contains(UNPERSONALIZED_LINE)
        );
        // Explicit web-search request: flag stays, prompt line (which
        // would suppress search) is omitted, search hint is honoured.
        let searching = json!({
            "messages": [{"role": "user", "content": "search the web for todays news"}],
            "tools": [{"type": "web_search_preview"}],
        });
        let explicit = build_conversation_body_ex(&searching, "gpt-5", true, None, true, None).unwrap();
        assert_eq!(explicit["is_do_not_remember"], json!(true));
        assert!(
            !explicit["messages"][0]["content"]["parts"][0]
                .as_str()
                .unwrap()
                .contains(UNPERSONALIZED_LINE)
        );
        assert!(
            explicit["system_hints"]
                .as_array()
                .unwrap()
                .iter()
                .any(|h| h == "search")
        );
    }

    #[test]
    fn parallel_results_keep_call_order_and_empty_output() {
        let messages = extract_messages(&json!({"messages":[
            {"role":"assistant","tool_calls":[
                {"id":"a","function":{"name":"lookup","arguments":"{}"}},
                {"id":"b","function":{"name":"lookup","arguments":"{}"}}
            ]},
            {"role":"tool","tool_call_id":"b","content":""},
            {"role":"tool","tool_call_id":"a","content":"first"}
        ]}));
        assert_eq!(messages[1].text, "lookup (call #2): (empty output)");
        assert_eq!(messages[2].text, "lookup (call #1): first");
    }

    #[test]
    fn tool_result_history_flattens_with_result_label() {
        let body = json!({
            "messages": [
                {"role": "user", "content": "weather?"},
                {"role": "assistant", "content": "checking"},
                {"role": "tool", "content": "sunny in Paris"},
            ]
        });
        let out = build_conversation_body(&body, "gpt-5", true, None).unwrap();
        let text = out["messages"][0]["content"]["parts"][0].as_str().unwrap();
        assert!(text.contains("tool result: sunny in Paris"), "{text}");
    }

    #[test]
    fn thread_pending_matches_only_clean_continuations() {
        let h = |role: &str, text: &str| message_hash(role, text);
        let state = ThreadState {
            conversation_id: "c1".into(),
            last_assistant_id: "a1".into(),
            hashes: vec![h("user", "hi"), h("assistant", "hello")],
        };
        // Clean continuation: stored is a strict prefix.
        let incoming = vec![h("user", "hi"), h("assistant", "hello"), h("user", "again")];
        assert_eq!(thread_pending(&state, &incoming), Some(2));
        // Edited earlier message (rewind): no longer a prefix.
        let edited = vec![
            h("user", "edited"),
            h("assistant", "hello"),
            h("user", "again"),
        ];
        assert_eq!(thread_pending(&state, &edited), None);
        // No new messages / shorter history: nothing to continue with.
        assert_eq!(thread_pending(&state, &state.hashes), None);
        assert_eq!(thread_pending(&state, &state.hashes[..1]), None);
    }

    #[test]
    fn assistant_hash_trims_whitespace() {
        // Capture side hashes cleaned reply text; history extraction may
        // carry surrounding whitespace. Both must fingerprint identically.
        assert_eq!(
            message_hash("assistant", "hello"),
            message_hash("assistant", "  hello  ")
        );
        assert_ne!(
            message_hash("assistant", "hello"),
            message_hash("assistant", "goodbye")
        );
    }
    #[test]
    fn threaded_body_replaces_flattened_message() {
        let base = build_conversation_body(
            &json!({"messages": [{"role": "user", "content": "hi"}]}),
            "gpt-5",
            false,
            None,
        )
        .unwrap();
        let pending = vec![NormalizedMessage {
            image_hash: None,
            role: "user".to_string(),
            text: "again".to_string(),
        }];
        let request = json!({});
        let body = build_threaded_body(base, &pending, "a1", "c1", &request, false);
        assert_eq!(body["parent_message_id"], json!("a1"));
        assert_eq!(body["conversation_id"], json!("c1"));
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["author"]["role"], json!("user"));
        assert_eq!(messages[0]["content"]["parts"][0], json!("again"));
    }

    #[test]
    fn threaded_body_preserves_native_system_role() {
        let base = build_conversation_body(
            &json!({"messages": [{"role": "user", "content": "hi"}]}),
            "gpt-5",
            false,
            None,
        )
        .unwrap();
        let pending = vec![
            NormalizedMessage {
                image_hash: None,
                role: "system".to_string(),
                text: "updated rules".to_string(),
            },
            NormalizedMessage {
                image_hash: None,
                role: "user".to_string(),
                text: "again".to_string(),
            },
        ];
        let body = build_threaded_body(base, &pending, "a1", "c1", &json!({}), false);
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages[0]["author"]["role"], json!("system"));
        assert_eq!(messages[1]["author"]["role"], json!("user"));
    }
}
