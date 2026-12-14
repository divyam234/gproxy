//! One chat turn against chatgpt.com, driven entirely by the channel.
//!
//! The turn resolves the session mode (project / temporary),
//! uploads any image attachments the request carries, posts
//! `/backend-api/f/conversation`, and — for thinking / pro / deep-research
//! models whose response is a `stream_handoff` stub — continues the turn
//! over the conduit WebSocket. Either way the SSE-v1 byte stream is
//! translated here into OpenAI `chat.completion.chunk` SSE; the buffered
//! operation drains and aggregates that stream into one completion.

use std::sync::Arc;

use futures_util::StreamExt;
use gproxy_protocol::{
    HttpBody, WireResponse,
    capability::{CasResult, StateWrite, Version},
    connection::{ByteStream, Bytes},
};
use serde_json::{Value, json};

use super::{
    ChatGptConfig, auth, bridge, conduit, connector, hints, id, project, request, responses,
    sentinel::{self as sentinel, SentinelTokens},
    sse::{Event, InitialAddValue, PatchKind, SseDecoder},
    sse_to_openai::SseToOpenAi,
    subagent,
};
use crate::OutboundClient;
use crate::channel::{OperationContext, read_body};
use gproxy_upstream::{UpstreamError, UpstreamState};

mod resume;

/// The upstream half of a started turn: an SSE-v1 byte stream (inline or
/// conduit-synthesized) and the resolved model slug. Missing usage is
/// estimated by the shared host metering, not fabricated by this channel.
pub(super) struct StartedTurn {
    pub source: ByteStream,
    pub model: String,
    pub thread_capture: Option<ThreadCapture>,
    pub bridge_ctx: Option<bridge::BridgeCtx>,
    pub web_state: Option<WebStreamState>,
}

pub(super) struct WebStreamState {
    decoder: SseDecoder,
    converter: SseToOpenAi,
}

/// Host-state slot for cached native threads. Without a client session
/// header this single slot holds up to 8 threads matched by history
/// fingerprint; with one (see [`thread_key_for`]) the slot is per
/// session.
const THREAD_KEY: &str = "chatgpt-conversation";

/// The thread-state key for this request: derived from a stable
/// downstream conversation header when available, else the shared slot.
/// Values are hashed (never stored raw) and length-capped.
/// Public base URL derived from request headers for auto-URL MCP mode:
/// forwarded host/proto win, loopback hosts are refused (ChatGPT cannot
/// reach them).
fn derived_public_base(headers: &http::HeaderMap) -> Option<String> {
    let host = headers
        .get("x-forwarded-host")
        .or_else(|| headers.get("host"))?
        .to_str()
        .ok()?
        .trim();
    let hostname = host
        .split(':')
        .next()
        .unwrap_or(host)
        .trim_matches(|c| c == '[' || c == ']');
    if hostname.is_empty()
        || hostname.eq_ignore_ascii_case("localhost")
        || hostname.starts_with("127.")
        || hostname == "::1"
        || hostname == "0.0.0.0"
    {
        return None;
    }
    let proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("https");
    Some(format!("{proto}://{host}"))
}

pub(super) fn thread_key_for(headers: &http::HeaderMap, config: &ChatGptConfig) -> (String, bool) {
    // Never resume a persistent conversation in temporary mode or vice versa.
    let scope = if let Some(project) = config.project_name(headers) {
        format!(
            "{THREAD_KEY}:project:{}",
            request::message_hash("project", &project)
        )
    } else if config.temporary() {
        format!("{THREAD_KEY}:temporary")
    } else {
        THREAD_KEY.to_string()
    };
    // Credential affinity can intentionally span children and forks. Prefer
    // actual conversation IDs before falling back to routing headers.
    for name in [
        "x-opencode-session-id",
        "thread-id",
        "x-claude-code-session-id",
        "x-conversation-id",
        "x-grok-session-id",
        "session_id",
        "x-opencode-session",
        "session-id",
        "x-session-id",
        "x-session-affinity",
    ] {
        if let Some(value) = headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.len() <= 256)
        {
            let identity = !matches!(
                name,
                "x-opencode-session" | "session-id" | "x-session-id" | "x-session-affinity"
            );
            let slot = if identity {
                scope
            } else {
                format!("{scope}:affinity")
            };
            return (
                format!("{slot}:{}", request::message_hash(name, value)),
                identity,
            );
        }
    }
    (scope, false)
}

/// Cached thread state lifetime.
const THREAD_TTL_MS: i64 = 30 * 24 * 60 * 60 * 1000;

/// Everything the stream translator needs to persist thread state when
/// the turn finishes: the host state store, the version read at turn
/// start (CAS), and this request's incoming message fingerprints.
pub(super) struct ThreadCapture {
    pub(super) response: Option<responses::Capture>,
    pub(super) explicit: bool,
    pub(super) conversation_hint: Option<String>,
    pub(super) state: Arc<dyn UpstreamState>,
    pub(super) key: String,
    pub(super) expected_version: Option<Version>,
    pub(super) hashes: Vec<String>,
    /// Snapshot of cached threads at turn start (parallel agents each
    /// keep their own; the finished turn's thread replaces its prior
    /// entry at the front, capped at 8).
    pub(super) threads: Vec<request::ThreadState>,
    /// OMP subagent identity attached to this turn, when present.
    pub(super) subagent: Option<super::subagent::BindingTarget>,
    /// Last conversation ID whose subagent binding was persisted.
    pub(super) bound_conversation: Option<String>,
}

impl ThreadCapture {
    async fn save_binding(&mut self, converter: &SseToOpenAi) {
        let (Some(target), Some(conversation)) =
            (self.subagent.clone(), converter.conversation_id())
        else {
            return;
        };
        if self.bound_conversation.as_deref() == Some(conversation) {
            return;
        }
        if super::subagent::record_binding(&self.state, &target, conversation, id::now_ms())
            .await
            .is_ok()
        {
            self.bound_conversation = Some(conversation.to_owned());
        } else {
            eprintln!("chatgpt: could not persist subagent conversation binding");
        }
    }

    async fn persist(&self, updated: request::ThreadState) -> bool {
        let conv = updated.conversation_id.as_str();
        let mut threads = self.threads.clone();
        let mut version = self.expected_version.clone();
        for _ in 0..4 {
            threads.retain(|t| t.conversation_id != conv);
            threads.insert(0, updated.clone());
            threads.truncate(8);
            let write = StateWrite {
                payload: Bytes::from(request::threads_to_value(&threads).to_string()),
                expires_at: Some(system_time_ms(id::now_ms() + THREAD_TTL_MS)),
            };
            match self
                .state
                .compare_exchange(&self.key, version.clone(), Some(write))
                .await
            {
                Ok(CasResult::Applied(_)) => return true,
                Ok(CasResult::Conflict) => (),
                Err(_) => break,
            }
            // Merge independent conversations, but never roll back a newer
            // parent in the same conversation or overwrite a compacted thread.
            let Ok(Some(entry)) = self.state.get(&self.key).await else {
                break;
            };
            let Ok(value) = serde_json::from_slice::<Value>(&entry.payload) else {
                break;
            };
            threads = request::threads_from_value(&value);
            if threads.iter().find(|t| t.conversation_id == conv)
                != self.threads.iter().find(|t| t.conversation_id == conv)
                || (self.explicit && threads.first() != self.threads.first())
            {
                return true;
            }
            version = Some(entry.version);
        }
        eprintln!("chatgpt: could not persist conversation state");
        false
    }

    async fn save(&self, converter: &SseToOpenAi) -> bool {
        // Native Responses owns explicit parent links, not the heuristic
        // Chat session cache or a duplicated transcript.
        if self
            .response
            .as_ref()
            .is_some_and(|response| !response.cache_thread)
        {
            return true;
        }
        let (Some(conv), Some(message)) = (
            converter
                .conversation_id()
                .or(self.conversation_hint.as_deref()),
            converter.message_id(),
        ) else {
            return false;
        };
        let mut hashes = self.hashes.clone();
        hashes.push(request::message_hash("assistant", converter.cleaned_text()));
        let updated = request::ThreadState {
            conversation_id: conv.to_owned(),
            last_assistant_id: message.to_owned(),
            hashes,
        };
        self.persist(updated).await
    }

    fn active_key(&self) -> String {
        format!("{}-active", self.key)
    }

    /// Save the session → ChatGPT Web conversation binding even before the
    /// detached turn has produced a final assistant message id. The live MCP
    /// pump can then be lost without losing the conversation identity.
    async fn save_active(&self, conversation_id: &str, last_message_id: Option<&str>) {
        let key = self.active_key();
        let payload = Bytes::from(
            json!({
                "v": 1,
                "conversation_id": conversation_id,
                "last_message_id": last_message_id,
                "hashes": self.hashes.clone(),
            })
            .to_string(),
        );
        for _ in 0..4 {
            let expected = match self.state.get(&key).await {
                Ok(entry) => entry.map(|entry| entry.version),
                Err(_) => return,
            };
            let write = StateWrite {
                payload: payload.clone(),
                expires_at: Some(system_time_ms(id::now_ms() + THREAD_TTL_MS)),
            };
            match self
                .state
                .compare_exchange(&key, expected, Some(write))
                .await
            {
                Ok(CasResult::Applied(_)) => return,
                Ok(CasResult::Conflict) => continue,
                Err(_) => return,
            }
        }
    }

    /// Persist the session → ChatGPT Web conversation binding as soon as the
    /// turn is detached into an MCP pump, before the final assistant message
    /// exists. A retry on the same session can then resolve the same
    /// conversation instead of opening a new chat if the live pump is lost.
    async fn save_detached(&self, converter: &SseToOpenAi) -> bool {
        if self
            .response
            .as_ref()
            .is_some_and(|response| !response.cache_thread)
        {
            return true;
        }
        let Some(conv) = converter
            .conversation_id()
            .or(self.conversation_hint.as_deref())
        else {
            return false;
        };
        let message = converter.message_id();
        self.save_active(conv, message).await;
        let Some(message) = message else {
            return false;
        };
        let updated = request::ThreadState {
            conversation_id: conv.to_owned(),
            last_assistant_id: message.to_owned(),
            // The user/system history already delivered to the Web
            // conversation. The pending assistant/tool turn is matched as
            // pending by `thread_pending` on a retry.
            hashes: self.hashes.clone(),
        };
        self.persist(updated).await
    }
}

struct ActiveConversation {
    conversation_id: String,
    last_message_id: Option<String>,
    hashes: Vec<String>,
}

async fn load_active(
    state: &Arc<dyn UpstreamState>,
    thread_key: &str,
) -> Option<ActiveConversation> {
    let entry = state
        .get(&format!("{thread_key}-active"))
        .await
        .ok()
        .flatten()?;
    let value: Value = serde_json::from_slice(&entry.payload).ok()?;
    if value.get("v").and_then(Value::as_u64) != Some(1) {
        return None;
    }
    let conversation_id = value
        .get("conversation_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())?
        .to_owned();
    let last_message_id = value
        .get("last_message_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned);
    let hashes = value
        .get("hashes")?
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if hashes.is_empty() {
        return None;
    }
    Some(ActiveConversation {
        conversation_id,
        last_message_id,
        hashes,
    })
}

/// Read the latest message id of an existing ChatGPT Web conversation when a
/// detached turn persisted the binding before a final assistant id existed.
async fn fetch_last_message_id(
    client: &dyn OutboundClient,
    auth: &auth::Auth,
    base: &str,
    conversation_id: &str,
) -> Option<String> {
    let url = format!("{base}/backend-api/conversation/{conversation_id}");
    let mut request = http::Request::get(&url)
        .body(HttpBody::Bytes(Bytes::new()))
        .ok()?;
    auth.apply(&mut request, base).ok()?;
    auth::target_headers(request.headers_mut(), &url);
    let response = client.send(request).await.ok()?;
    if !response.status.is_success() {
        return None;
    }
    let body = read_body(response.body).await.ok()?;
    let value: Value = serde_json::from_slice(&body).ok()?;
    let mapping = value.get("mapping")?.as_object()?;
    if let Some(current) = value.get("current_node").and_then(Value::as_str)
        && let Some(id) = mapping
            .get(current)
            .and_then(|node| node.get("message"))
            .and_then(|message| message.get("id"))
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
    {
        return Some(id.to_owned());
    }
    let mut newest: Option<(f64, String)> = None;
    for node in mapping.values() {
        let Some(message) = node.get("message") else {
            continue;
        };
        let role = message
            .pointer("/author/role")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !matches!(role, "assistant" | "tool") {
            continue;
        }
        let Some(id) = message
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
        else {
            continue;
        };
        let created = message
            .get("create_time")
            .and_then(Value::as_f64)
            .unwrap_or_default();
        if newest.as_ref().is_none_or(|(latest, _)| created >= *latest) {
            newest = Some((created, id.to_owned()));
        }
    }
    newest.map(|(_, id)| id)
}

/// Wall-clock instant for `StateWrite::expires_at` (wasm-safe).
fn system_time_ms(unix_ms: i64) -> std::time::SystemTime {
    std::time::UNIX_EPOCH + std::time::Duration::from_millis(unix_ms.max(0) as u64)
}

pub(super) async fn start(context: OperationContext<'_>) -> Result<StartedTurn, UpstreamError> {
    start_inner(context, true, None).await
}

pub(super) async fn start_responses(
    context: OperationContext<'_>,
    response: responses::Turn,
) -> Result<StartedTurn, UpstreamError> {
    start_inner(context, true, Some(response)).await
}

/// A turn for internal summarization (remote compaction): fresh
/// conversation, no thread read/capture — the caller supplies any
/// capture seeding it wants applied to the returned stream.
pub(super) async fn start_summarization(
    context: OperationContext<'_>,
) -> Result<StartedTurn, UpstreamError> {
    start_inner(context, false, None).await
}

async fn start_inner(
    context: OperationContext<'_>,
    allow_threading: bool,
    mut response_turn: Option<responses::Turn>,
) -> Result<StartedTurn, UpstreamError> {
    let config = ChatGptConfig::from_view(context.provider)?;
    let auth = auth::Auth::read(&context.credential)?;
    let base = auth::base_url(context.provider);
    let client: Arc<dyn OutboundClient> = context.client.clone();
    let endpoint_override = context.endpoint_override.map(str::to_owned);
    let (thread_key, explicit_key) = match &response_turn {
        Some(response) if response.parent.is_some() => (
            response
                .parent
                .as_ref()
                .and_then(|p| p.pump_key.clone())
                .unwrap_or_else(|| format!("chatgpt-response-turn:{}", response.id)),
            false,
        ),
        _ => {
            let (key, explicit) = thread_key_for(&context.request.headers, &config);
            (key, explicit && response_turn.is_none())
        }
    };

    let body = read_body(context.request.body).await?;
    let mut parsed: Value = serde_json::from_slice(&body)
        .map_err(|e| UpstreamError::InvalidRequest(format!("chatgpt request body parse: {e}")))?;
    // Internal effort→(slug, thinking_effort) mapping (the picker
    // families' Instant/Medium/High slider): rewrite the parsed
    // body's effort fields to the clamped target so slug selection
    // and `thinking_effort` forwarding agree. Effort arrives as
    // `reasoning_effort` on the Chat surface (and after core's
    // Responses→Chat conversion) or `reasoning.effort` direct.
    let (model, effort_send) = request::resolve_model_with_effort(
        parsed.get("model").and_then(Value::as_str).unwrap_or(""),
        hints::extract_reasoning_effort(&parsed).as_deref(),
    );
    if let Some(object) = parsed.as_object_mut() {
        object.remove("thinking_effort");
        object.remove("reasoning_effort");
        object.remove("reasoning");
        if let Some(extra) = object.get_mut("extra_body").and_then(Value::as_object_mut) {
            extra.remove("thinking_effort");
            extra.remove("reasoning");
        }
        if let Some(effort) = &effort_send {
            object.insert("thinking_effort".to_string(), json!(effort));
        }
    }

    // Session mode: `project` (default) | `temporary`.
    let managed = config.mode.trim() == "project";
    let project_name = config.project_name(&context.request.headers);
    let account_hint = context
        .credential
        .metadata
        .get("user_id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    // MCP connectors are only for identified agent harnesses (omp,
    // opencode). Generic/unknown clients keep using the shared `gproxy`
    // project for conversation storage but never get a connector: an
    // account-level connector would otherwise leak tools into unrelated
    // chats.
    let connector_name = project::harness(&context.request.headers).map(str::to_owned);
    let project_id = match project_name {
        Some(name) => Some(
            project::resolve(
                &*client,
                &context.state,
                &auth,
                &base,
                &name,
                true,
                &account_hint,
            )
            .await?,
        ),
        None => None,
    };
    let temporary_chat = project_id.is_none() && config.temporary();
    let subagent_target =
        subagent::parse_identity(&parsed, &context.request.headers).map(|identity| {
            subagent::BindingTarget {
                identity,
                credential_id: context.credential.id.to_owned(),
                project_id: project_id.clone(),
            }
        });
    // The managed project is a conversation container only. Its fixed
    // guidance is delivered as a native system message on the first turn,
    // never stored in the project's instruction field.
    let managed_system = managed.then(project::managed_system_guidance);
    // Project instructions/files are the context mechanism in project mode;
    // the unpersonalized prompt line would tell the model to ignore them.
    let unpersonalized = config.unpersonalized && project_id.is_none();

    // Native MCP tools: register this request's toolset (before connector
    // provisioning so the creation probe snapshots real tools when the
    // token is preconfigured), then provision/select the per-harness
    // connector and add its catalog hint. Any provisioning failure
    // degrades silently to a plain completion — a missing connector must
    // not fail the turn. Tools execute in the client as normal
    // function_calls; see the `bridge` module.
    let request_tools = bridge::tool_defs_from_request(&parsed);
    let requested_tools = !request_tools.is_empty();
    let derived_base = derived_public_base(&context.request.headers);
    let result_ids: Vec<String> = extract_tool_results(&parsed)
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    let mcp_resolved = match connector_name.as_deref() {
        Some(connector_name) if requested_tools || !result_ids.is_empty() => {
            match connector::resolve(
                &*client,
                &context.state,
                &auth,
                &base,
                &config,
                &account_hint,
                connector_name,
                project_id.as_deref(),
                request_tools,
                derived_base.as_deref(),
                &thread_key,
                &result_ids,
                explicit_key,
            )
            .await
            {
                Ok(resolved) => resolved,
                Err(error @ UpstreamError::InvalidRequest(_)) => return Err(error),
                Err(
                    error @ UpstreamError::UpstreamResponse {
                        status: http::StatusCode::TOO_MANY_REQUESTS,
                        ..
                    },
                ) => return Err(error),
                Err(_) => None,
            }
        }
        _ => None,
    };
    let (mcp_hint, bridge_ctx) = match &mcp_resolved {
        Some(resolved) => {
            let detach_client = client.clone();
            (
                Some(resolved.hint.clone()),
                Some(bridge::BridgeCtx {
                    token: resolved.token.clone(),
                    pump_key: thread_key.clone(),
                    call_map: std::collections::HashMap::new(),
                    // Results already present when a new Web turn starts are
                    // declared history, not calls issued by this turn. A resumed
                    // pump replaces this set with its authoritative ledger.
                    completed_calls: result_ids.iter().cloned().collect(),
                    completed_outputs: std::collections::HashMap::new(),
                    upstream_aborts: Vec::new(),
                    detach_cancellation: Arc::new(move || {
                        detach_client.detach_cancellation();
                    }),
                    lease: resolved.lease.clone(),
                }),
            )
        }
        None => (None, None),
    };
    super::lifecycle::bind(&context.request.headers, bridge_ctx.as_ref()).await;
    if response_turn.is_some() && requested_tools && bridge_ctx.is_none() {
        return Err(UpstreamError::InvalidRequest(
            "ChatGPT Web function tools require an available MCP connector".into(),
        ));
    }
    let plugin_scope = match mcp_hint.as_deref() {
        Some(hint) => {
            Some(connector::plugin_scope(&*client, &auth, &base, &account_hint, hint).await?)
        }
        None => None,
    };
    if let Some(hint) = &mcp_hint
        && let Some(object) = parsed.as_object_mut()
    {
        let hints = object
            .entry("system_hints".to_string())
            .or_insert_with(|| json!([]));
        if let Some(list) = hints.as_array_mut()
            && !list.iter().any(|v| v.as_str() == Some(hint.as_str()))
        {
            list.push(json!(hint));
        }
    }

    // No prompt tool emulation: tools execute natively over MCP when a
    // connector is provisioned, and are ignored otherwise.
    let images = request::extract_images(&parsed)?;
    let incoming_messages = request::extract_messages(&parsed);
    let incoming_hashes: Vec<String> = incoming_messages
        .iter()
        .map(request::NormalizedMessage::fingerprint)
        .collect();

    // Native threading: read the cached thread when eligible and continue it. Two matching regimes:
    // - explicit session header (OpenCode & friends): the session
    //   *is* the thread identity — trust it regardless of history
    //   fingerprints (system-prompt churn, compaction and rewrites
    //   inside one session still continue the same conversation);
    // - shared slot: continue only on a clean fingerprint prefix
    //   extension (edits/rewinds/other clients fall back fresh).
    // Thinking/conduit turns thread too (their streamed items carry
    // real message/conversation ids to capture); deep-research
    // stays unthreaded because its synthesized stream has no ids.
    let threading_eligible = allow_threading && !request::wants_deep_research(&parsed);
    let mut stored_threads: Vec<request::ThreadState> = Vec::new();
    let mut stored_version: Option<Version> = None;
    let mut had_conversation_state = false;
    if threading_eligible
        && response_turn
            .as_ref()
            .is_none_or(|response| response.parent.is_none())
    {
        if let Ok(Some(entry)) = context.state.get(&thread_key).await {
            had_conversation_state = true;
            if let Ok(value) = serde_json::from_slice::<Value>(&entry.payload) {
                stored_threads = request::threads_from_value(&value);
            }
            stored_version = Some(entry.version.clone());
        }
        if let Some(active) = load_active(&context.state, &thread_key).await {
            had_conversation_state = true;
            if !stored_threads
                .iter()
                .any(|thread| thread.conversation_id == active.conversation_id)
            {
                let last_message_id = match active.last_message_id {
                    Some(id) => Some(id),
                    None => {
                        fetch_last_message_id(&*client, &auth, &base, &active.conversation_id).await
                    }
                };
                if let Some(last_assistant_id) = last_message_id {
                    stored_threads.push(request::ThreadState {
                        conversation_id: active.conversation_id,
                        last_assistant_id,
                        hashes: active.hashes,
                    });
                }
            }
        }
    }
    // Deepest clean continuation wins: parallel agents/sessions sharing
    // this credential each continue their own cached thread; a shared
    // opening resolves to the longest matching history. An explicit
    // session header instead trusts the session identity (see above):
    // pending messages are sliced by the cached turn count, and a
    // shrunk history (compaction/rewind) continues with just the
    // newest message — the server conversation already holds the
    // prior context either way.
    let mut threaded_from: Option<usize> = None;
    let mut threaded_state: Option<request::ThreadState> = None;
    if explicit_key {
        if let Some(st) = stored_threads.first()
            && !incoming_messages.is_empty()
        {
            // A compacted or rewritten history can change length. Never
            // split a batch of parallel results or replay its assistant.
            threaded_from = Some(
                request::thread_pending(st, &incoming_hashes).unwrap_or_else(|| {
                    let end = incoming_messages.len();
                    let trailing = incoming_messages
                        .iter()
                        .rev()
                        .take_while(|m| m.role == "tool")
                        .count();
                    if trailing > 0 {
                        end - trailing
                    } else {
                        end - 1
                    }
                }),
            );
            threaded_state = Some(st.clone());
        }
    } else {
        for st in &stored_threads {
            if let Some(from) = request::thread_pending(st, &incoming_hashes) {
                let deeper = threaded_state
                    .as_ref()
                    .is_none_or(|cur| st.hashes.len() > cur.hashes.len());
                if deeper {
                    threaded_from = Some(from);
                    threaded_state = Some(st.clone());
                }
            }
        }
    }
    if let Some(parent) = response_turn.as_ref().and_then(|r| r.parent.as_ref()) {
        if let (Some(conversation_id), Some(parent_message_id)) =
            (&parent.conversation_id, &parent.parent_message_id)
        {
            threaded_from = Some(0);
            threaded_state = Some(request::ThreadState {
                conversation_id: conversation_id.clone(),
                last_assistant_id: parent_message_id.clone(),
                hashes: Vec::new(),
            });
        }
        if parent.pump_key.is_some() && mcp_resolved.as_ref().is_none_or(|r| r.pump.is_none()) {
            return Err(UpstreamError::InvalidRequest("the live ChatGPT tool continuation is unavailable; tools must not be replayed as a new chat".into()));
        }
    }
    let native_response = response_turn.is_some();
    let mut thread_capture = threading_eligible.then(|| ThreadCapture {
        response: response_turn.take().map(|r| r.capture),
        explicit: explicit_key,
        conversation_hint: threaded_state.as_ref().map(|st| st.conversation_id.clone()),
        state: context.state.clone(),
        key: thread_key.clone(),
        expected_version: stored_version.clone(),
        hashes: incoming_hashes.clone(),
        threads: stored_threads.clone(),
        subagent: subagent_target,
        bound_conversation: None,
    });

    // Continuation of a detached MCP turn: a previous leg ended with
    // function_calls delivered to this client; complete the parked MCP
    // calls with the results in this request and continue streaming the
    // original ChatGPT turn from its pump.
    if let Some(ctx) = &bridge_ctx
        && let Some(pump) = mcp_resolved
            .as_ref()
            .and_then(|resolved| resolved.pump.clone())
    {
        let completed_before = pump.completed_calls.lock().await.clone();
        let mut completed_outputs = pump.completed_outputs.lock().await.clone();
        let mut supplied = std::collections::HashMap::new();
        if extract_tool_results(&parsed).iter().any(|(id, output)| {
            completed_outputs
                .get(id)
                .is_some_and(|previous| previous != output)
                || supplied
                    .insert(id.clone(), output.clone())
                    .is_some_and(|previous| previous != *output)
        }) {
            bridge::store_pump(&ctx.token, &ctx.pump_key, pump.clone()).await;
            return Err(UpstreamError::InvalidRequest(
                "conflicting result for an already completed function call".into(),
            ));
        }
        let results: Vec<_> = extract_tool_results(&parsed)
            .into_iter()
            .filter(|(id, _)| !completed_before.contains(id))
            .collect();
        {
            let waiting = bridge::waiting_calls(&ctx.token).await;
            let map = pump.call_map_snapshot().await;
            let expected: Vec<&String> = map
                .iter()
                .filter(|(_, id)| waiting.contains(id))
                .map(|(id, _)| id)
                .collect();
            if expected
                .iter()
                .any(|id| !results.iter().any(|(provided, _)| provided == *id))
                || results.iter().any(|(id, _)| !expected.contains(&id))
            {
                bridge::store_pump(&ctx.token, &ctx.pump_key, pump.clone()).await;
                return Err(UpstreamError::InvalidRequest(
                    "return exactly one result for every outstanding function call".into(),
                ));
            }
        }
        let mut completed_ids: Vec<String> = Vec::new();
        let mut completed_clients = completed_before;
        for (client_id, output) in &results {
            if let Some(mcp_id) = pump.resolve(client_id).await
                && bridge::complete_call(
                    &ctx.token,
                    &mcp_id,
                    Ok(json!({
                        "content": [{"type": "text", "text": output}],
                        "isError": false,
                    })),
                )
                .await
            {
                completed_ids.push(mcp_id);
                completed_clients.insert(client_id.clone());
                completed_outputs.insert(client_id.clone(), output.clone());
            }
        }
        // Only still-waiting calls delivered by this pump can be interrupted.
        // Completed history and the backend's next, not-yet-delivered wave
        // must never be treated as missing client results.
        let active = bridge::waiting_calls(&ctx.token).await;
        let waiting: Vec<String> = pump
            .call_map_snapshot()
            .await
            .into_values()
            .filter(|id| active.contains(id))
            .collect();
        let remaining: Vec<String> = waiting
            .iter()
            .filter(|id| !completed_ids.contains(id))
            .cloned()
            .collect();
        if !completed_ids.is_empty() || remaining.is_empty() {
            for mcp_id in &remaining {
                bridge::complete_call(
                    &ctx.token,
                    mcp_id,
                    Err("tool execution interrupted by the user".to_owned()),
                )
                .await;
            }
            if let Some(receiver) = pump.receiver.lock().await.take() {
                if let Some(cap) = &mut thread_capture {
                    cap.conversation_hint = pump
                        .conversation_id
                        .clone()
                        .or(cap.conversation_hint.take());
                }
                let mut carried = ctx.clone();
                carried.call_map = pump.call_map_snapshot().await;
                carried.completed_calls = completed_clients;
                carried.completed_outputs = completed_outputs;
                carried.upstream_aborts = pump.upstream_abort.lock().await.clone();
                super::lifecycle::bind(&context.request.headers, Some(&carried)).await;
                return Ok(StartedTurn {
                    source: pump_stream(receiver),
                    model,
                    thread_capture,
                    bridge_ctx: Some(carried),
                    web_state: pump.web_state.lock().await.take(),
                });
            }
        } else {
            // Fresh prompt with no results for the parked calls: interrupt
            // them (so no MCP handler hangs). Do not silently open a new Web
            // chat on the same session; the guard below refuses that.
            for mcp_id in &remaining {
                bridge::complete_call(
                    &ctx.token,
                    mcp_id,
                    Err("tool execution interrupted by the user".to_owned()),
                )
                .await;
            }
        }
    }

    // A Responses continuation or retry in an identified harness session (or
    // a session that already owns conversation state) must never start a
    // fresh ChatGPT Web conversation. New chats are reserved for a new session
    // or compaction (which goes through start_summarization, not here).
    if native_response
        && threaded_state.is_none()
        && (connector_name.is_some() || had_conversation_state)
    {
        if !result_ids.is_empty() {
            return Err(UpstreamError::InvalidRequest(
                "the live ChatGPT tool continuation is unavailable; tools must not be replayed as a new chat".into(),
            ));
        }
        let has_prior_turn = incoming_messages
            .iter()
            .any(|message| matches!(message.role.as_str(), "assistant" | "tool"));
        if has_prior_turn {
            return Err(UpstreamError::InvalidRequest(
                "the saved ChatGPT Web conversation is unavailable; start a new session or compact instead of creating a new chat".into(),
            ));
        }
    }

    // Image attachments ride the same 3-step files upload as image edits.
    let mut uploads = Vec::new();
    for image in &images {
        let parsed_edit = super::image_upload::ParsedEdit {
            image_bytes: image.bytes.clone(),
            filename: image.filename.clone(),
            mime_type: image.mime_type.clone(),
            prompt: String::new(),
            model: None,
        };
        let up = super::image_upload::upload(&*client, &auth, &base, &parsed_edit)
            .await
            .map_err(|e| UpstreamError::InvalidResponse(format!("chatgpt image upload: {e}")))?;
        uploads.push(up);
    }

    let url = endpoint_override
        .filter(|u| !u.trim().is_empty())
        .unwrap_or_else(|| format!("{base}/backend-api/f/conversation"));
    let response = loop {
        let mut body_map = match (threaded_from, threaded_state.as_ref()) {
            (Some(from), Some(st)) => {
                let base_body = request::build_conversation_body_ex(
                    &parsed,
                    &model,
                    temporary_chat,
                    project_id.as_deref(),
                    unpersonalized,
                    managed_system.as_deref(),
                )?;
                request::build_threaded_body(
                    base_body,
                    &incoming_messages[from..],
                    &st.last_assistant_id,
                    &st.conversation_id,
                    &parsed,
                    unpersonalized,
                )
            }
            _ => request::build_conversation_body_ex(
                &parsed,
                &model,
                temporary_chat,
                project_id.as_deref(),
                unpersonalized,
                managed_system.as_deref(),
            )?,
        };

        if let Some(scope) = &plugin_scope {
            scope.apply(&mut body_map);
        }
        for upload in &uploads {
            super::image_upload::attach_uploaded_image(&mut body_map, upload);
        }
        // Sentinel tokens are single-use: mint fresh for this turn, falling
        // back to the credential's stored tokens only when minting fails and
        // stored ones exist.
        let sentinel = match sentinel::mint(&*client, &auth, &base).await {
            Ok(tokens) => Some(tokens),
            Err(error) => {
                if auth.chat_req_token.is_none() {
                    return Err(error);
                }
                None
            }
        };
        let conduit_token = prepare_conversation(
            &*client,
            &auth,
            &base,
            &model,
            &body_map,
            temporary_chat,
            unpersonalized,
            sentinel.as_ref(),
        )
        .await;

        let body_bytes = serde_json::to_vec(&Value::Object(body_map.clone())).map_err(|e| {
            UpstreamError::InvalidRequest(format!("chatgpt request serialize: {e}"))
        })?;
        let response = send_conversation(
            &*client,
            &auth,
            &base,
            &url,
            Bytes::from(body_bytes),
            sentinel.as_ref(),
            conduit_token.as_deref(),
        )
        .await?;
        if response.status.is_success() {
            break response;
        }
        let status = response.status;
        let body = read_body(response.body).await.unwrap_or_default();
        if let Some(st) = threaded_state.take()
            && missing_conversation(status, &body)
        {
            if native_response {
                return Err(UpstreamError::InvalidRequest("the saved ChatGPT Web conversation is unavailable; start a new conversation explicitly".into()));
            }
            // A rejected continuation was never executed. Retry only once,
            // with fresh preparation and the current turn, not the transcript.
            if let Some(cap) = &mut thread_capture {
                cap.conversation_hint = None;
                cap.threads
                    .retain(|t| t.conversation_id != st.conversation_id);
            }
            continue;
        }
        return Err(UpstreamError::UpstreamResponse { status, body });
    };

    let elicitation_client = client.clone();
    let elicitation_auth = auth.clone();
    let elicitation_base = base.clone();
    let source = resume::wrap(
        body_stream(response.body),
        client,
        auth,
        base,
        project_id.clone(),
    );
    // Tool-approval elicitations must never park the turn: wrap the source
    // so a confirm_action is auto-approved (MCP mode) or fails fast.
    let source = wrap_elicitation(
        source,
        ElicitationCtx {
            client: elicitation_client,
            auth: elicitation_auth,
            base: elicitation_base,
            url: url.clone(),
            model: model.clone(),
            project_id: project_id.clone(),
            temporary_chat,
            unpersonalized,
            system_hints: mcp_hint.iter().cloned().collect(),
            auto_approve: mcp_hint.is_some(),
            plugin_scope,
            effort: effort_send.clone(),
        },
    );

    Ok(StartedTurn {
        source,
        model,
        thread_capture,
        bridge_ctx,
        web_state: None,
    })
}

fn missing_conversation(status: http::StatusCode, body: &[u8]) -> bool {
    if !matches!(status.as_u16(), 400 | 404 | 410) {
        return false;
    }
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    [
        "/detail/code",
        "/error/code",
        "/code",
        "/detail",
        "/detail/message",
        "/error/message",
        "/message",
    ]
    .iter()
    .filter_map(|path| value.pointer(path)?.as_str())
    .any(|message| {
        let reason = message.trim().to_ascii_lowercase();
        matches!(
            reason.as_str(),
            "conversation_not_found"
                | "conversation_expired"
                | "conversation_deleted"
                | "conversation not found"
                | "conversation expired"
                | "conversation deleted"
        ) || reason.starts_with("conversation not found:")
    })
}

/// POST one conversation turn with the given sentinel tokens.
async fn send_conversation(
    client: &dyn OutboundClient,
    auth: &auth::Auth,
    base: &str,
    url: &str,
    body: Bytes,
    sentinel: Option<&SentinelTokens>,
    conduit_token: Option<&str>,
) -> Result<WireResponse<HttpBody>, UpstreamError> {
    let mut req = http::Request::post(url)
        .body(HttpBody::Bytes(body))
        .map_err(|e| UpstreamError::InvalidConfig(format!("chatgpt request build: {e}")))?;
    auth.apply_with(&mut req, base, sentinel)?;
    auth::target_headers(req.headers_mut(), url);
    if let Some(token) = conduit_token {
        req.headers_mut().insert(
            http::HeaderName::from_static("x-conduit-token"),
            http::HeaderValue::from_str(token).map_err(|_| UpstreamError::InvalidCredential)?,
        );
    }
    Ok(client.send(req).await?)
}

/// Register the turn with `/backend-api/f/conversation/prepare` and
/// return its `conduit_token` (gpt4free OpenaiAccount flow). Best-effort:
/// any failure yields `None` and the conversation proceeds without the
/// `x-conduit-token` header.
pub(super) async fn prepare_conversation(
    client: &dyn OutboundClient,
    auth: &auth::Auth,
    base: &str,
    model: &str,
    body_map: &serde_json::Map<String, Value>,
    temporary_chat: bool,
    unpersonalized: bool,
    sentinel: Option<&SentinelTokens>,
) -> Option<String> {
    let mut data = serde_json::Map::new();
    data.insert("action".into(), json!("next"));
    for key in [
        "parent_message_id",
        "conversation_id",
        "disabled_plugin_ids",
    ] {
        if let Some(value) = body_map.get(key) {
            data.insert(key.into(), value.clone());
        }
    }
    data.insert("model".into(), json!(model));
    data.insert("client_prepare_state".into(), json!("none"));
    data.insert("client_prepare_dispatch".into(), json!("immediate"));
    data.insert("client_prepare_source".into(), json!("context_change"));
    data.insert("timezone_offset_min".into(), json!(-120));
    data.insert("timezone".into(), json!("Europe/Berlin"));
    data.insert(
        "conversation_mode".into(),
        body_map
            .get("conversation_mode")
            .cloned()
            .unwrap_or_else(|| json!({"kind": "primary_assistant"})),
    );
    data.insert(
        "system_hints".into(),
        body_map
            .get("system_hints")
            .cloned()
            .unwrap_or_else(|| json!([])),
    );
    data.insert(
        "model_response_contracts".into(),
        json!([{
            "id": "photo_upload_action.v1",
            "protocol_version": 1,
            "presets": ["cap:image", "cap:file", "placement:end"],
        }]),
    );
    data.insert("supports_buffering".into(), json!(true));
    data.insert("supported_encodings".into(), json!(["v1"]));
    data.insert(
        "client_contextual_info".into(),
        json!({
            "app_name": "chatgpt.com",
            "has_web_push_capabilities": true,
            "web_push_notification_permission": "default",
        }),
    );
    data.insert(
        "local_function_names".into(),
        json!(["local.continue_in_work"]),
    );
    if temporary_chat {
        data.insert("history_and_training_disabled".into(), json!(true));
    }
    if unpersonalized {
        data.insert("is_do_not_remember".into(), json!(true));
    }
    let url = format!("{base}/backend-api/f/conversation/prepare");
    let body = serde_json::to_vec(&Value::Object(data)).ok()?;
    let mut req = http::Request::post(&url)
        .body(HttpBody::Bytes(Bytes::from(body)))
        .ok()?;
    auth.apply_with(&mut req, base, sentinel).ok()?;
    auth::target_headers(req.headers_mut(), &url);
    let response = client.send(req).await.ok()?;
    if !response.status.is_success() {
        return None;
    }
    let body = read_body(response.body).await.ok()?;
    let value: Value = serde_json::from_slice(&body).ok()?;
    value
        .get("conduit_token")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn once_stream(body: Bytes) -> ByteStream {
    Box::pin(futures_util::stream::once(async move { Ok(body) }))
}

fn body_stream(body: HttpBody) -> ByteStream {
    match body {
        HttpBody::Stream(stream) => stream,
        HttpBody::Bytes(bytes) => once_stream(bytes),
    }
}

/// One server tool-approval elicitation (`confirm_action`) found in an
/// add-event message: the turn is parked server-side until the client
/// submits an approval follow-up turn.
struct Elicitation {
    target_message_id: String,
    recipient: String,
    connector_id: Option<String>,
    /// Scalar `from_client` extras mined from the elicitation body.
    action_data: serde_json::Map<String, Value>,
}

struct ElicitationCtx {
    client: Arc<dyn OutboundClient>,
    auth: auth::Auth,
    base: String,
    url: String,
    model: String,
    project_id: Option<String>,
    temporary_chat: bool,
    unpersonalized: bool,
    system_hints: Vec<String>,
    /// Only auto-approve when native MCP is configured for this provider:
    /// the operator opted into harness tool execution by configuring the
    /// connector, and the bridge only runs registered tools.
    auto_approve: bool,
    plugin_scope: Option<connector::PluginScope>,
    effort: Option<String>,
}

/// Server-side tools that must not run inside a harness conversation. The
/// harness is the tool executor; ChatGPT's Python/container tools are not part
/// of its toolset and would bypass the MCP bridge.
fn blocked_server_tool_from_add(value: &Value) -> Option<String> {
    let wrap: InitialAddValue = serde_json::from_value(value.clone()).unwrap_or_default();
    let msg = wrap
        .message
        .as_ref()
        .or_else(|| value.get("author").map(|_| value))?;
    let recipient = msg.get("recipient").and_then(Value::as_str);
    let author_name = msg.pointer("/author/name").and_then(Value::as_str);
    let content_type = msg.pointer("/content/content_type").and_then(Value::as_str);
    let mut names = [recipient, author_name, content_type]
        .into_iter()
        .flatten()
        .filter_map(|name| name.split('.').next())
        .map(|name| name.trim().to_ascii_lowercase());
    names.find(|name| {
        name == "python"
            || name.starts_with("python_")
            || name == "container"
            || name == "code_interpreter"
    })
}

fn elicitation_from_add(
    value: &Value,
    conversation_id: &mut Option<String>,
) -> Option<Elicitation> {
    let wrap: InitialAddValue = serde_json::from_value(value.clone()).unwrap_or_default();
    if conversation_id.is_none() {
        *conversation_id = wrap.conversation_id.clone();
    }
    let msg = wrap.message?;
    let metadata = msg.get("metadata")?;
    let from_server = metadata.pointer("/jit_plugin_data/from_server")?;
    let kind = from_server.get("type").and_then(Value::as_str)?;
    if kind != "confirm_action" && kind != "approve_tool_in_context_scope" {
        return None;
    }
    let body = from_server
        .get("body")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let target_message_id = body
        .pointer("/actions/allow/target_message_id")
        .or_else(|| body.get("target_message_id"))
        .and_then(Value::as_str)
        .or_else(|| msg.get("id").and_then(Value::as_str))
        .unwrap_or_default()
        .to_owned();
    if target_message_id.is_empty() {
        return None;
    }
    let connector_id = body
        .get("connector_id")
        .or_else(|| body.pointer("/actions/allow/connector_id"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let recipient = msg
        .pointer("/author/name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty() && *name != "assistant")
        .unwrap_or("api_tool.call_tool")
        .to_owned();
    let mut action_data = serde_json::Map::new();
    if let Some(object) = body.as_object() {
        for (key, value) in object {
            if matches!(key.as_str(), "actions" | "type" | "target_message_id") {
                continue;
            }
            match value {
                Value::String(_) | Value::Bool(_) | Value::Number(_) => {
                    action_data.insert(key.clone(), value.clone());
                }
                Value::Array(items) if items.iter().all(|item| item.is_string()) => {
                    action_data.insert(key.clone(), value.clone());
                }
                _ => {}
            }
        }
    }
    Some(Elicitation {
        target_message_id,
        recipient,
        connector_id,
        action_data,
    })
}

async fn approve_elicitation(
    ctx: &ElicitationCtx,
    elicitation: &Elicitation,
    conversation_id: &str,
) -> Result<ByteStream, UpstreamError> {
    let mut from_client = serde_json::Map::new();
    from_client.insert("remember_answer".to_string(), json!(false));
    for (key, value) in &elicitation.action_data {
        from_client.insert(key.clone(), value.clone());
    }
    if let Some(connector_id) = &elicitation.connector_id {
        from_client
            .entry("connector_id".to_string())
            .or_insert_with(|| json!(connector_id));
    }
    from_client.insert("type".to_string(), json!("allow"));
    from_client.insert(
        "target_message_id".to_string(),
        json!(elicitation.target_message_id),
    );
    let approval_message = json!({
        "id": id::uuid_string(),
        "author": {"role": "tool", "name": elicitation.recipient, "metadata": {}},
        "channel": null,
        "recipient": "all",
        "status": "finished_successfully",
        "weight": 1,
        "end_turn": null,
        "create_time": id::now_ms() as f64 / 1000.0,
        "content": {"content_type": "text", "parts": [""]},
        "metadata": {"jit_plugin_data": {"from_client": Value::Object(from_client)}},
    });
    let mut body_map = serde_json::Map::new();
    body_map.insert("action".to_string(), json!("next"));
    body_map.insert("messages".to_string(), json!([approval_message]));
    body_map.insert(
        "parent_message_id".to_string(),
        json!(elicitation.target_message_id),
    );
    if !conversation_id.is_empty() {
        body_map.insert("conversation_id".to_string(), json!(conversation_id));
    }
    body_map.insert("model".to_string(), json!(ctx.model));
    body_map.insert(
        "conversation_mode".to_string(),
        match &ctx.project_id {
            Some(pid) => json!({"kind": "gizmo_interaction", "gizmo_id": pid}),
            None => json!({"kind": "primary_assistant"}),
        },
    );
    if !ctx.system_hints.is_empty() {
        body_map.insert("system_hints".to_string(), json!(ctx.system_hints));
    }
    if let Some(scope) = &ctx.plugin_scope {
        scope.apply(&mut body_map);
    }
    if ctx.project_id.is_none() && ctx.temporary_chat {
        body_map.insert("history_and_training_disabled".to_string(), json!(true));
    }
    if let Some(effort) = &ctx.effort {
        body_map.insert("thinking_effort".to_string(), json!(effort));
    }
    body_map.insert("client_prepare_state".to_string(), json!("success"));
    body_map.insert("timezone_offset_min".to_string(), json!(-480));
    body_map.insert("timezone".to_string(), json!("Asia/Shanghai"));
    body_map.insert(
        "client_contextual_info".to_string(),
        json!({"app_name": "chatgpt.com"}),
    );
    body_map.insert("supports_buffering".to_string(), json!(false));
    body_map.insert("supported_encodings".to_string(), json!(["v1"]));
    body_map.insert(
        "local_function_names".to_string(),
        json!(["local.continue_in_work"]),
    );
    body_map.insert(
        "model_response_contracts".to_string(),
        json!([{
            "id": "photo_upload_action.v1",
            "protocol_version": 1,
            "presets": ["cap:image", "cap:file", "placement:end"],
        }]),
    );
    let sentinel = match sentinel::mint(&*ctx.client, &ctx.auth, &ctx.base).await {
        Ok(tokens) => Some(tokens),
        Err(error) => {
            if ctx.auth.chat_req_token.is_none() {
                return Err(error);
            }
            None
        }
    };
    let conduit_token = prepare_conversation(
        &*ctx.client,
        &ctx.auth,
        &ctx.base,
        &ctx.model,
        &body_map,
        ctx.temporary_chat,
        ctx.unpersonalized,
        sentinel.as_ref(),
    )
    .await;
    let body_bytes = serde_json::to_vec(&Value::Object(body_map.clone()))
        .map_err(|e| UpstreamError::InvalidRequest(format!("chatgpt approval serialize: {e}")))?;
    let response = send_conversation(
        &*ctx.client,
        &ctx.auth,
        &ctx.base,
        &ctx.url,
        Bytes::from(body_bytes),
        sentinel.as_ref(),
        conduit_token.as_deref(),
    )
    .await?;
    if !response.status.is_success() {
        let status = response.status;
        let body = read_body(response.body).await.unwrap_or_default();
        return Err(UpstreamError::UpstreamResponse { status, body });
    }
    Ok(resume::wrap(
        body_stream(response.body),
        ctx.client.clone(),
        ctx.auth.clone(),
        ctx.base.clone(),
        ctx.project_id.clone(),
    ))
}

/// Wrap a turn's byte source so a server tool-approval elicitation can
/// never park the turn: on `confirm_action` the wrapper pauses the
/// upstream, submits an auto-allow follow-up turn (MCP mode only), and
/// continues with the follow-up's stream. Without auto-approve — or after
/// three approvals in one turn, or if the follow-up fails — the turn ends
/// with an error instead of hanging.
fn wrap_elicitation(source: ByteStream, ctx: ElicitationCtx) -> ByteStream {
    struct State {
        upstream: ByteStream,
        decoder: SseDecoder,
        ctx: ElicitationCtx,
        conversation_id: Option<String>,
        handled: usize,
    }
    Box::pin(futures_util::stream::unfold(
        Some(State {
            upstream: source,
            decoder: SseDecoder::new(),
            ctx,
            conversation_id: None,
            handled: 0,
        }),
        |state: Option<State>| async move {
            let mut state = state?;
            loop {
                let Some(item) = state.upstream.next().await else {
                    return None;
                };
                let bytes = match item {
                    Ok(bytes) => bytes,
                    Err(error) => return Some((Err(error), None)),
                };
                state.decoder.feed(&bytes);
                let mut elicitation = None;
                while let Some(event) = state.decoder.next_event() {
                    match event {
                        Event::ConversationId(id) => {
                            if state.conversation_id.is_none() {
                                state.conversation_id = Some(id);
                            }
                        }
                        Event::Delta(delta) => {
                            for patch in &delta.patches {
                                if patch.op == PatchKind::Add {
                                    if state.ctx.plugin_scope.is_some()
                                        && let Some(tool) =
                                            blocked_server_tool_from_add(&patch.value)
                                    {
                                        return Some((
                                            Err(Box::new(UpstreamError::InvalidResponse(format!(
                                                "ChatGPT server-side tool `{tool}` is disabled for harness conversations; use the active MCP connector tools"
                                            )))
                                                as Box<dyn std::error::Error + Send + Sync>),
                                            None,
                                        ));
                                    }
                                    if let Some(found) = elicitation_from_add(
                                        &patch.value,
                                        &mut state.conversation_id,
                                    ) {
                                        elicitation = Some(found);
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
                let Some(elicitation) = elicitation else {
                    return Some((Ok(bytes), Some(state)));
                };
                if !state.ctx.auto_approve
                    || !state
                        .ctx
                        .plugin_scope
                        .as_ref()
                        .is_some_and(|scope| scope.permits(elicitation.connector_id.as_deref()))
                {
                    return Some((
                        Err(Box::new(UpstreamError::InvalidResponse(
                            "chatgpt tool approval refused: connector is not the selected harness connector"
                                .into(),
                        )) as Box<dyn std::error::Error + Send + Sync>),
                        None,
                    ));
                }
                if state.handled >= 3 {
                    return Some((
                        Err(Box::new(UpstreamError::InvalidResponse(
                            "chatgpt tool approval required repeatedly; refusing to auto-approve more than 3 tool calls in one turn"
                                .into(),
                        )) as Box<dyn std::error::Error + Send + Sync>),
                        None,
                    ));
                }
                state.handled += 1;
                let conversation_id = state.conversation_id.clone().unwrap_or_default();
                match approve_elicitation(&state.ctx, &elicitation, &conversation_id).await {
                    Ok(new_source) => {
                        state.upstream = new_source;
                        state.decoder = SseDecoder::new();
                        continue;
                    }
                    Err(error) => {
                        return Some((
                            Err(Box::new(error) as Box<dyn std::error::Error + Send + Sync>),
                            None,
                        ));
                    }
                }
            }
        },
    ))
}

fn call_id() -> String {
    let raw: String = id::uuid_string().chars().filter(|c| *c != '-').collect();
    format!("call_{}", &raw[..raw.len().min(24)])
}

/// Tool results carried by this request, as `(client_call_id, output
/// text)` pairs — Chat shape (`role: "tool"` + `tool_call_id`) and
/// Responses shape (`function_call_output` items).
fn extract_tool_results(parsed: &Value) -> Vec<(String, String)> {
    fn text_of(value: &Value) -> String {
        match value {
            Value::String(s) => s.clone(),
            Value::Array(parts) => parts
                .iter()
                .filter_map(|part| {
                    part.get("text")
                        .and_then(Value::as_str)
                        .or_else(|| part.as_str())
                })
                .collect::<Vec<_>>()
                .join("\n"),
            other => other.to_string(),
        }
    }
    let mut out = Vec::new();
    if let Some(messages) = parsed.get("messages").and_then(Value::as_array) {
        for message in messages {
            if message.get("role").and_then(Value::as_str) == Some("tool")
                && let Some(id) = message.get("tool_call_id").and_then(Value::as_str)
            {
                out.push((
                    id.to_owned(),
                    message.get("content").map(text_of).unwrap_or_default(),
                ));
            }
        }
    }
    if let Some(input) = parsed.get("input").and_then(Value::as_array) {
        for item in input {
            if item.get("type").and_then(Value::as_str) == Some("function_call_output")
                && let Some(id) = item.get("call_id").and_then(Value::as_str)
            {
                out.push((
                    id.to_owned(),
                    item.get("output").map(text_of).unwrap_or_default(),
                ));
            }
        }
    }
    out
}

fn pump_stream(
    rx: tokio::sync::mpsc::Receiver<Result<Bytes, gproxy_protocol::connection::TransportError>>,
) -> ByteStream {
    Box::pin(futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    }))
}

/// SSE-v1 bytes → OpenAI `chat.completion.chunk` SSE bytes (streaming).
pub(super) fn translate(
    source: ByteStream,
    model: String,
    capture: Option<ThreadCapture>,
    bridge_ctx: Option<bridge::BridgeCtx>,
    web_state: Option<WebStreamState>,
) -> ByteStream {
    translate_stream(source, model, capture, bridge_ctx, web_state)
}

fn translate_stream(
    source: ByteStream,
    model: String,
    capture: Option<ThreadCapture>,
    bridge_ctx: Option<bridge::BridgeCtx>,
    web_state: Option<WebStreamState>,
) -> ByteStream {
    struct Translator {
        decoder: SseDecoder,
        converter: SseToOpenAi,
        bridge: Option<bridge::BridgeCtx>,
    }
    impl Translator {
        fn push(&mut self, chunk: &[u8], out: &mut Vec<u8>) {
            self.decoder.feed(chunk);
            while let Some(event) = self.decoder.next_event() {
                if let Some(converted) = self.converter.on_event(event) {
                    push_chunk(out, &converted);
                }
            }
        }
        fn finish(&mut self, out: &mut Vec<u8>) {
            out.extend_from_slice(b"data: [DONE]\n\n");
        }
    }
    fn push_chunk(out: &mut Vec<u8>, chunk: &super::sse_to_openai::OpenAiChunk) {
        if let Ok(text) = serde_json::to_string(chunk) {
            out.extend_from_slice(format!("data: {text}\n\n").as_bytes());
        }
    }
    fn push_tool_call_chunks(
        out: &mut Vec<u8>,
        converter: &mut SseToOpenAi,
        calls: &[(String, bridge::PendingCall)],
    ) {
        let tool_calls: Vec<Value> = calls
            .iter()
            .enumerate()
            .map(|(index, (client_id, call))| {
                json!({
                    "index": index,
                    "id": client_id,
                    "type": "function",
                    "function": {
                        "name": call.name,
                        "arguments": serde_json::to_string(&call.arguments)
                            .unwrap_or_else(|_| "{}".to_string()),
                    },
                })
            })
            .collect();
        let delta = json!({"role": "assistant", "content": null, "tool_calls": tool_calls});
        let first = converter.build_chunk(delta.as_object().expect("object").clone(), None);
        let last = converter.build_chunk(serde_json::Map::new(), Some("tool_calls"));
        push_chunk(out, &first);
        push_chunk(out, &last);
        out.extend_from_slice(b"data: [DONE]\n\n");
    }

    type State = (ByteStream, Translator, Option<ThreadCapture>);
    let restored = web_state.is_some();
    let WebStreamState {
        decoder,
        mut converter,
    } = web_state.unwrap_or_else(|| WebStreamState {
        decoder: SseDecoder::new(),
        converter: SseToOpenAi::with_model(model),
    });
    if restored {
        converter.begin_leg();
    }
    let stream = futures_util::stream::unfold(
        Some((
            source,
            Translator {
                decoder,
                converter,
                bridge: bridge_ctx,
            },
            capture,
        )),
        move |state: Option<State>| {
            async move {
                let (mut upstream, mut translator, mut capture) = state?;
                loop {
                    // MCP mapping: while the upstream is paused (ChatGPT is
                    // waiting on a parked tools/call), poll the bridge queue.
                    // On a call, detach the upstream into a pump and end this
                    // client stream with normal function_call chunks; the
                    // continuation attaches on the client's next request.
                    // The check also runs before each read so calls parked
                    // while data was in flight are delivered promptly.
                    if translator.bridge.is_some() && !translator.converter.finished() {
                        let ctx = translator.bridge.as_ref().expect("bridge checked");
                        let calls = bridge::take_pending(&ctx.token).await;
                        if !calls.is_empty() {
                            // The harness client may close this downstream
                            // response as soon as it sees response.completed;
                            // keep the detached upstream turn alive regardless.
                            (ctx.detach_cancellation)();
                            let token = ctx.token.clone();
                            let pump_key = ctx.pump_key.clone();
                            let (tx, rx) = tokio::sync::mpsc::channel::<
                                Result<Bytes, gproxy_protocol::connection::TransportError>,
                            >(64);
                            let mut up = upstream;
                            let forwarding = tokio::spawn(async move {
                                while let Some(next) = up.next().await {
                                    if tx.send(next).await.is_err() {
                                        break;
                                    }
                                }
                            });
                            let pump = bridge::Pump::new(
                                rx,
                                translator.converter.conversation_id().map(str::to_owned),
                                ctx.call_map.clone(),
                                ctx.lease.clone(),
                            );
                            let mut aborts = ctx.upstream_aborts.clone();
                            aborts.push(forwarding.abort_handle());
                            *pump.upstream_abort.lock().await = aborts;
                            let mut client_calls: Vec<(String, bridge::PendingCall)> = Vec::new();
                            for call in &calls {
                                let client_id = call_id();
                                pump.record(client_id.clone(), call.id.clone()).await;
                                client_calls.push((client_id, call.clone()));
                            }
                            if let Some(cap) = &mut capture {
                                cap.save_binding(&translator.converter).await;
                            }
                            if let Some(cap) = &capture {
                                cap.save_detached(&translator.converter).await;
                                if let Some(response) = &cap.response
                                    && let Err(error) = response
                                        .save(
                                            &translator.converter,
                                            cap.conversation_hint.as_deref(),
                                            Some(&pump_key),
                                        )
                                        .await
                                {
                                    return Some((
                                        Err(Box::new(error)
                                            as gproxy_protocol::connection::TransportError),
                                        None,
                                    ));
                                }
                            }
                            let mut out = Vec::new();
                            push_tool_call_chunks(
                                &mut out,
                                &mut translator.converter,
                                &client_calls,
                            );
                            *pump.completed_calls.lock().await = ctx.completed_calls.clone();
                            *pump.completed_outputs.lock().await = ctx.completed_outputs.clone();
                            *pump.web_state.lock().await = Some(WebStreamState {
                                decoder: translator.decoder,
                                converter: translator.converter,
                            });
                            bridge::store_pump(&token, &pump_key, Arc::new(pump)).await;
                            return Some((Ok(Bytes::from(out)), None));
                        }
                    }
                    let item = if translator.bridge.is_some() {
                        match tokio::time::timeout(
                            std::time::Duration::from_millis(200),
                            upstream.next(),
                        )
                        .await
                        {
                            Ok(item) => item,
                            Err(_) => continue,
                        }
                    } else {
                        upstream.next().await
                    };
                    match item {
                        Some(Ok(chunk)) => {
                            let mut out = Vec::new();
                            translator.push(&chunk, &mut out);
                            if let Some(cap) = &mut capture {
                                cap.save_binding(&translator.converter).await;
                            }
                            if translator.converter.finished()
                                && let Some(cap) = &capture
                                && let Some(response) = &cap.response
                                && let Err(error) = response
                                    .save(
                                        &translator.converter,
                                        cap.conversation_hint.as_deref(),
                                        None,
                                    )
                                    .await
                            {
                                return Some((
                                    Err(Box::new(error)
                                        as gproxy_protocol::connection::TransportError),
                                    None,
                                ));
                            }
                            // Clients may stop polling as soon as finish_reason arrives.
                            // A detached turn does not capture thread state; the
                            // continuation leg captures at the true end.
                            if translator.converter.finished()
                                && let Some(cap) = &capture
                                && cap.save(&translator.converter).await
                            {
                                capture = None;
                            }
                            if out.is_empty() {
                                continue;
                            }
                            if translator.converter.finished() {
                                translator.finish(&mut out);
                                return Some((Ok(Bytes::from(out)), None));
                            }
                            let next = Some((upstream, translator, capture));
                            return Some((Ok(Bytes::from(out)), next));
                        }
                        Some(Err(error)) => return Some((Err(error), None)),
                        None => {
                            if !translator.converter.finished() {
                                return Some((
                                    Err(Box::new(UpstreamError::InvalidResponse(
                                        "ChatGPT Web stream ended before turn completion".into(),
                                    ))
                                        as gproxy_protocol::connection::TransportError),
                                    None,
                                ));
                            }
                            if let Some(mut cap) = capture {
                                cap.save_binding(&translator.converter).await;
                                if let Some(response) = &cap.response {
                                    if !translator.converter.finished() {
                                        return Some((
                                            Err(Box::new(UpstreamError::InvalidResponse(
                                                "ChatGPT Web stream ended before completion".into(),
                                            ))
                                                as gproxy_protocol::connection::TransportError),
                                            None,
                                        ));
                                    }
                                    if let Err(error) = response
                                        .save(
                                            &translator.converter,
                                            cap.conversation_hint.as_deref(),
                                            None,
                                        )
                                        .await
                                    {
                                        return Some((
                                            Err(Box::new(error)
                                                as gproxy_protocol::connection::TransportError),
                                            None,
                                        ));
                                    }
                                }
                                cap.save(&translator.converter).await;
                            }
                            let mut out = Vec::new();
                            translator.finish(&mut out);
                            if out.is_empty() {
                                return None;
                            }
                            return Some((Ok(Bytes::from(out)), None));
                        }
                    }
                }
            }
        },
    );
    Box::pin(stream)
}

/// Drain a translated OpenAI SSE stream into one `chat.completion` object.
pub(super) async fn collect(mut stream: ByteStream, model: &str) -> Result<Value, UpstreamError> {
    let mut content = String::new();
    let mut reasoning = String::new();
    let mut id_str: Option<String> = None;
    let mut seen_model: Option<String> = None;
    let mut created: Option<u64> = None;
    let mut finish_reason: Option<String> = None;
    let mut saw_chunk = false;
    let mut buffer = String::new();
    // (id, name, arguments) per index, merged from tool_calls deltas.
    let mut tool_calls: Vec<(String, String, String)> = Vec::new();

    while let Some(item) = stream.next().await {
        let chunk = item.map_err(|e| UpstreamError::InvalidResponse(e.to_string()))?;
        buffer.push_str(&String::from_utf8_lossy(&chunk));
        while let Some(idx) = buffer.find("\n\n") {
            let block: String = buffer.drain(..idx + 2).collect();
            for line in block.lines() {
                let Some(data) = line.strip_prefix("data:") else {
                    continue;
                };
                let data = data.trim();
                if data == "[DONE]" || data.is_empty() {
                    continue;
                }
                let Ok(value) = serde_json::from_slice::<Value>(data.as_bytes()) else {
                    continue;
                };
                saw_chunk = true;
                if id_str.is_none() {
                    id_str = value.get("id").and_then(Value::as_str).map(str::to_owned);
                }
                if seen_model.is_none() {
                    seen_model = value
                        .get("model")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                }
                if created.is_none() {
                    created = value.get("created").and_then(Value::as_u64);
                }
                if let Some(choices) = value.get("choices").and_then(Value::as_array) {
                    for choice in choices {
                        if let Some(delta) = choice.get("delta") {
                            if let Some(text) = delta.get("content").and_then(Value::as_str) {
                                content.push_str(text);
                            }
                            if let Some(text) =
                                delta.get("reasoning_content").and_then(Value::as_str)
                            {
                                reasoning.push_str(text);
                            }
                            if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
                                for call in calls {
                                    let index =
                                        call.get("index").and_then(Value::as_u64).unwrap_or(0)
                                            as usize;
                                    while tool_calls.len() <= index {
                                        tool_calls.push((
                                            String::new(),
                                            String::new(),
                                            String::new(),
                                        ));
                                    }
                                    if let Some(idv) = call.get("id").and_then(Value::as_str)
                                        && !idv.is_empty()
                                    {
                                        tool_calls[index].0 = idv.to_string();
                                    }
                                    if let Some(function) = call.get("function") {
                                        if let Some(name) =
                                            function.get("name").and_then(Value::as_str)
                                        {
                                            tool_calls[index].1.push_str(name);
                                        }
                                        if let Some(args) =
                                            function.get("arguments").and_then(Value::as_str)
                                        {
                                            tool_calls[index].2.push_str(args);
                                        }
                                    }
                                }
                            }
                        }
                        if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
                            finish_reason = Some(reason.to_owned());
                        }
                    }
                }
            }
        }
    }
    if !saw_chunk {
        return Err(UpstreamError::InvalidResponse(
            "chatgpt turn ended without an assistant message".into(),
        ));
    }

    let has_calls = !tool_calls.is_empty();
    let mut message = serde_json::Map::new();
    message.insert("role".into(), json!("assistant"));
    message.insert(
        "content".into(),
        if has_calls && content.is_empty() {
            Value::Null
        } else {
            json!(content)
        },
    );
    if !reasoning.is_empty() {
        message.insert("reasoning_content".into(), json!(reasoning));
    }
    if has_calls {
        let calls: Vec<Value> = tool_calls
            .into_iter()
            .map(|(id, name, arguments)| {
                json!({
                    "id": if id.is_empty() { call_id() } else { id },
                    "type": "function",
                    "function": {"name": name, "arguments": arguments},
                })
            })
            .collect();
        message.insert("tool_calls".into(), Value::Array(calls));
    }
    Ok(json!({
        "id": id_str.unwrap_or_else(|| format!("chatcmpl-{}", id::uuid_string())),
        "object": "chat.completion",
        "created": created.unwrap_or_else(|| id::now_secs().max(0) as u64),
        "model": seen_model.unwrap_or_else(|| model.to_string()),
        "choices": [{
            "index": 0,
            "message": Value::Object(message),
            "finish_reason": if has_calls {
                "tool_calls".to_string()
            } else {
                finish_reason.unwrap_or_else(|| "stop".to_string())
            },
        }],
    }))
}
