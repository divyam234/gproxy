//! ChatGPT Web: a chatgpt.com browser session used as an upstream.
//!
//! Wire facts follow the v2 channel (removed in v2.1.3, restored here):
//! the session is a browser cookie exchanged at `/api/auth/session` for a
//! bearer `access_token`; a generation is a `/backend-api/f/conversation`
//! turn answering in the SSE-v1 multi-channel patch stream, translated
//! in-channel to OpenAI Chat chunks (reasoning surfaced as
//! `reasoning_content`); thinking / pro / deep-research turns hand off to
//! a per-user conduit WebSocket. Images are conversation turns with
//! `picture_v2`: generation polls the conversation for asset pointers,
//! edits upload the source through the files API first — both download
//! the result back as base64 `images.response` data.
//!
//! The browser-session credential is the only way in: there is no OAuth,
//! so login is pasting the session cookie (`__Secure-next-auth…`) as a
//! `cookie` credential and the host refresh (expiry 0 at creation) mints
//! the access token before the first request. Sentinel tokens are
//! single-use and minted fresh per turn (latest gpt4free algorithm
//! first, the v2 FNV algorithm as fallback).
//!
//! The TLS/HTTP fingerprint chatgpt.com expects is a ConnectionProfile
//! concern: the default connection is wreq's captured Edge 147 emulation
//! (matching the Edge-147 client-hints header set the channel sends).
//! Function calls use native MCP mapping. Responses and Chat Completions
//! share the Web-turn runtime; Responses stores only continuation links.

mod auth;
pub mod bridge;
mod browser_date;
mod challenge_keys;
mod conduit;
mod connector;
mod headers;
mod hints;
mod id;
mod image_download;
mod image_upload;
mod images;
mod lifecycle;
mod models;
mod pow;
mod pow_new;
mod project;
mod refresh;
mod request;
mod responses;
mod sentinel;
mod sentinel_config;
mod sse;
mod sse_to_openai;
pub mod subagent;
mod turn;
mod turnstile;

use gproxy_protocol::{Dialect, HttpBody, Operation, WireResponse, connection::Bytes};
use http::{HeaderValue, StatusCode, header};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::channel::{
    BaseChannel, ChannelCapabilities, ChannelDescriptor, ChannelServices, HOST_CONFIG_KEYS,
    OperationContext, Rejection, RejectionContext, RejectionKind, ServiceContext,
};
use gproxy_client::{Backend, ConnectionConfig, EmulationConfig};
use gproxy_upstream::{
    ConfigKey, ConfigKeyKind, CredentialRefresh, ProviderView, UpstreamError, UpstreamFuture,
    UpstreamKind,
};

pub const ID: &str = "chatgpt";

async fn generate_unjournaled(
    context: OperationContext<'_>,
    streaming: bool,
) -> Result<WireResponse<HttpBody>, UpstreamError> {
    if context.dialect == Dialect::OpenAi {
        return responses::generate(context, streaming).await;
    }
    dialect_guard(
        if streaming {
            Operation::StreamGenerateContent
        } else {
            Operation::GenerateContent
        },
        &context,
        Dialect::OpenAiChat,
    )?;
    let started = turn::start(context).await?;
    let stream = turn::translate(
        started.source,
        started.model.clone(),
        started.thread_capture,
        started.bridge_ctx,
        started.web_state,
    );
    if !streaming {
        let value = turn::collect(stream, &started.model).await?;
        let body = serde_json::to_vec(&value)
            .map_err(|e| UpstreamError::InvalidResponse(e.to_string()))?;
        return Ok(local_response("application/json", Bytes::from(body)));
    }
    let mut headers = http::HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    Ok(WireResponse {
        status: StatusCode::OK,
        headers,
        body: HttpBody::Stream(stream),
    })
}

/// Continuation-brief prompt for remote compaction: preserve exactly
/// what a fresh context needs to continue seamlessly, drop the rest.
const COMPACTION_PROMPT: &str = "You are compacting a conversation so it can continue in a fresh context window. \
Rewrite the entire conversation below as ONE dense continuation brief that lets the assistant \
continue seamlessly without the original history.\n\n\
Preserve, in this order:\n\
1. The user's overall goal and current task.\n\
2. Binding constraints, preferences and system-level rules (verbatim where exact wording matters).\n\
3. Key facts, names, identifiers, paths, URLs, values and decisions (verbatim where exactness matters).\n\
4. Work completed, results obtained, approaches tried and ruled out, and the current state.\n\
5. Open questions, pending steps and next actions.\n\n\
Drop greetings, repetition, dead ends and raw tool outputs (keep only their conclusions). \
Do not invent facts. Do not mention that you are summarizing. \
Output ONLY the continuation brief, as plain text.";

/// Provider `config` JSON understood by this channel. Unknown keys are
/// ignored. The origin is the provider `base_url` column.
#[derive(Debug, Deserialize)]
#[serde(default)]
pub struct ChatGptConfig {
    /// Session mode: `project` (default) or `temporary`.
    pub mode: String,
    /// Internal override for the public MCP base URL. Not exposed in the
    /// console; normal operation derives the URL from the Cloudflare
    /// tunnel below.
    pub mcp_server_url: String,
    /// Internal fallback: derive the public base from request
    /// Host/X-Forwarded-* headers when neither an explicit URL nor a
    /// Cloudflare token is configured.
    pub mcp_auto_url: bool,
    /// Cloudflare API token (Account Tunnel Edit + Zone DNS Edit + Zone
    /// Read). This is the only MCP setting in the console. gproxy
    /// auto-detects the zone from the token and request host, creates one
    /// static tunnel per harness plus its proxied DNS CNAME, runs
    /// `cloudflared tunnel run`, and provisions/links the ChatGPT
    /// connector. Empty disables MCP.
    pub mcp_cf_token: String,
    /// Internal override for the tunnel zone. Empty auto-detects the zone
    /// from the Cloudflare account and request host.
    pub mcp_cf_domain: String,
    /// Internal override for the local origin reached by cloudflared.
    /// Defaults to `http://127.0.0.1:8787`.
    pub mcp_cf_origin: String,
    /// Internal fixed MCP path token (tests/advanced use). Empty generates
    /// a random token at provisioning time and persists it.
    pub mcp_token: String,
    /// Unpersonalized chats: send `is_do_not_remember` (ChatGPT's
    /// Unpersonalized switch — no saved memories, custom instructions
    /// or plugins for this chat) and append a no-memory/no-search
    /// instruction to the prompt. Explicit client web-search requests
    /// still work. On by default: gateway chats must not read or write
    /// the account's memory (a fresh chat otherwise answers personal
    /// questions from saved memories).
    pub unpersonalized: bool,
}

impl Default for ChatGptConfig {
    fn default() -> Self {
        Self {
            mode: "project".into(),
            mcp_server_url: String::new(),
            mcp_auto_url: false,
            mcp_cf_token: String::new(),
            mcp_cf_domain: String::new(),
            mcp_cf_origin: "http://127.0.0.1:8787".to_owned(),
            mcp_token: String::new(),
            unpersonalized: true,
        }
    }
}

impl ChatGptConfig {
    pub fn from_view(provider: ProviderView<'_>) -> Result<Self, UpstreamError> {
        if provider.config.get("temporary_chat").is_some() {
            return Err(UpstreamError::InvalidConfig(
                "temporary_chat is no longer supported; set mode to project or temporary".into(),
            ));
        }
        let mut config: Self = serde_json::from_value(provider.config.clone())
            .map_err(|error| UpstreamError::InvalidConfig(error.to_string()))?;
        config.mode = config.mode.trim().to_owned();
        if !matches!(config.mode.as_str(), "project" | "temporary") {
            return Err(UpstreamError::InvalidConfig(
                "chatgpt mode must be project or temporary; normal/persistent mode is not supported".into(),
            ));
        }
        Ok(config)
    }

    /// Whether turns are temporary chats (excluded from the account's
    /// history). Project mode is always persistent.
    fn temporary(&self) -> bool {
        self.mode == "temporary"
    }

    fn project_name(&self, headers: &http::HeaderMap) -> Option<String> {
        if self.mode.trim() != "project" {
            return None;
        }
        // Unknown clients (playground, curl, a harness that sends no
        // identifying headers) share the generic managed project instead
        // of failing the turn. Known harnesses use their own project
        // names directly.
        Some(project::harness(headers).unwrap_or("gproxy").to_owned())
    }
}

#[cfg(test)]
mod mode_tests {
    use super::*;

    fn config(value: Value) -> Result<ChatGptConfig, UpstreamError> {
        ChatGptConfig::from_view(ProviderView {
            id: "mode-test",
            channel: ID,
            base_url: None,
            config: &value,
        })
    }

    #[test]
    fn project_and_harness_automation_are_default() {
        let config = config(json!({})).unwrap();
        assert_eq!(config.mode, "project");
        assert!(!config.temporary());
        assert_eq!(
            config.project_name(&http::HeaderMap::new()).as_deref(),
            Some("gproxy")
        );
    }

    #[test]
    fn known_harness_header_selects_its_own_project_name() {
        let config = config(json!({})).unwrap();
        for (header, expected) in [
            ("omp", "omp"),
            ("oh-my-pi", "omp"),
            ("opencode", "opencode"),
        ] {
            let mut headers = http::HeaderMap::new();
            headers.insert(
                "x-gproxy-harness",
                http::HeaderValue::from_static(header),
            );
            assert_eq!(
                config.project_name(&headers).as_deref(),
                Some(expected),
                "header {header}"
            );
        }
    }

    #[test]
    fn temporary_is_explicit_and_never_resolves_a_project() {
        let config = config(json!({"mode":" temporary "})).unwrap();
        assert!(config.temporary());
        assert!(config.project_name(&http::HeaderMap::new()).is_none());
    }

    #[test]
    fn removed_and_invalid_modes_do_not_fall_back() {
        for mode in ["normal", "persistent", "", "unknown"] {
            assert!(matches!(
                config(json!({"mode":mode})),
                Err(UpstreamError::InvalidConfig(_))
            ));
        }
        for legacy in [true, false] {
            assert!(matches!(
                config(json!({"temporary_chat":legacy})),
                Err(UpstreamError::InvalidConfig(_))
            ));
            assert!(matches!(
                config(json!({"mode":"project","temporary_chat":legacy})),
                Err(UpstreamError::InvalidConfig(_))
            ));
        }
    }
}

/// The chatgpt web channel. Stateless; per-turn state lives in the egress
/// calls themselves (the project cache is process-global, as in v2).
pub struct ChatGpt;

/// Best-effort soft-delete of a superseded server-side conversation
/// (`PATCH {is_visible: false}` hides it from the sidebar, as the web
/// frontend does). Failures are ignored: an orphaned sidebar entry is
/// harmless.
async fn delete_conversation(
    client: &dyn crate::OutboundClient,
    auth: &auth::Auth,
    base: &str,
    conversation_id: &str,
) {
    let url = format!("{base}/backend-api/conversation/{conversation_id}");
    let Ok(mut req) = http::Request::builder()
        .method(http::Method::PATCH)
        .uri(url)
        .body(HttpBody::Bytes(Bytes::from_static(
            b"{\"is_visible\":false}",
        )))
    else {
        return;
    };
    let _ = auth.apply(&mut req, base);
    let _ = client.send(req).await;
}

fn local_response(content_type: &'static str, body: Bytes) -> WireResponse<HttpBody> {
    let mut headers = http::HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    WireResponse {
        status: StatusCode::OK,
        headers,
        body: HttpBody::Bytes(body),
    }
}

fn dialect_guard(
    operation: Operation,
    context: &OperationContext<'_>,
    expected: Dialect,
) -> Result<(), UpstreamError> {
    if context.dialect == expected {
        Ok(())
    } else {
        Err(UpstreamError::UnsupportedOperation(
            gproxy_protocol::OperationKey {
                operation,
                dialect: context.dialect,
            },
        ))
    }
}

impl UpstreamKind for ChatGpt {
    fn id(&self) -> &'static str {
        ID
    }

    fn display_name(&self) -> &'static str {
        "ChatGPT Web (chatgpt.com session)"
    }

    fn credential_kinds(&self) -> Vec<&'static str> {
        vec!["cookie"]
    }

    /// The wreq-util Edge 147 preset on the host's platform, with its
    /// HTTP/2 settings and default headers: what chatgpt.com expects from
    /// a browser client. The default for providers naming no profile.
    fn default_connection(&self) -> Option<ConnectionConfig> {
        Some(ConnectionConfig {
            backend: Backend::Wreq,
            emulation: Some(EmulationConfig::Preset {
                profile: "edge_147".into(),
                platform: host_platform().into(),
                http2: true,
                headers: true,
            }),
            gzip: true,
            brotli: true,
            deflate: true,
            zstd: true,
            ..ConnectionConfig::default()
        })
    }

    fn validate_credential_secret(&self, secret: &Value) -> Result<(), UpstreamError> {
        let has_cookie = auth::field(secret, "cookie")
            .and_then(auth::normalize_cookie)
            .is_some();
        let has_token = auth::field(secret, "access_token").is_some();
        if has_cookie || has_token {
            Ok(())
        } else {
            Err(UpstreamError::InvalidCredential)
        }
    }

    fn initial_credential_expiry(&self, _secret: &Value) -> Option<i64> {
        // A pasted cookie has minted nothing yet; refresh on first use.
        Some(0)
    }

    fn credential_refresh(&self) -> Option<&dyn CredentialRefresh> {
        Some(self)
    }
}

fn host_platform() -> &'static str {
    match std::env::consts::OS {
        "macos" => "macos",
        "windows" => "windows",
        _ => "linux",
    }
}

impl ChannelServices for ChatGpt {
    fn routes(&self) -> &[crate::channel::ServiceRoute] {
        subagent::service_routes()
    }

    fn call<'a>(
        &'a self,
        context: ServiceContext<'a>,
    ) -> UpstreamFuture<'a, WireResponse<HttpBody>> {
        subagent::service_call(context)
    }
}

impl BaseChannel for ChatGpt {
    fn descriptor(&self) -> ChannelDescriptor {
        ChannelDescriptor {
            id: ID,
            display_name: "ChatGPT Web (chatgpt.com session)",
            credential_kinds: vec!["cookie"],
            login_variants: vec![],
            login_modes: vec![],
            capabilities: ChannelCapabilities {
                refresh: true,
                ..Default::default()
            },
            config_keys: [
                ConfigKey::optional(
                    "base_url",
                    ConfigKeyKind::String,
                    "chatgpt.com origin; defaults to https://chatgpt.com. Provider column, not config JSON.",
                )
                .with_placeholder(auth::DEFAULT_BASE_URL),
                ConfigKey::optional(
                    "mode",
                    ConfigKeyKind::String,
                    "Session mode: project (default) or temporary. Project chats stay in a dedicated project; temporary chats stay out of the account history. Normal/persistent mode is not supported.",
                ),
                ConfigKey::optional(
                    "mcp_cf_token",
                    ConfigKeyKind::String,
                    "Cloudflare API token with Account Tunnel Edit, Zone DNS Edit and Zone Read for the gateway domain. The only MCP setting: gproxy detects the zone from the token and request host, creates one static tunnel per harness plus its proxied DNS CNAME, runs `cloudflared tunnel run`, and provisions/links the ChatGPT connector automatically. Treat as a credential.",
                ),
                ConfigKey::optional(
                    "unpersonalized",
                    ConfigKeyKind::Bool,
                    "Unpersonalized chats: sends is_do_not_remember (no saved memories, custom instructions or plugins for this chat) and appends a no-memory/no-search instruction. Explicit client web-search requests still honoured. On by default so gateway chats never use the account's memory.",
                ),
            ]
            .into_iter()
            .chain(HOST_CONFIG_KEYS)
            .collect(),
        }
    }

    fn local_operations(&self) -> &'static [Operation] {
        &[Operation::ListModels]
    }

    fn services(&self) -> Option<&dyn ChannelServices> {
        Some(self)
    }

    fn native_dialects(&self, _provider: ProviderView<'_>, operation: Operation) -> Vec<Dialect> {
        match operation {
            Operation::GenerateContent | Operation::StreamGenerateContent => {
                vec![Dialect::OpenAi, Dialect::OpenAiChat]
            }
            Operation::ListModels
            | Operation::CreateImage
            | Operation::EditImage
            | Operation::CompactContent => vec![Dialect::OpenAi],
            _ => Vec::new(),
        }
    }

    /// The live `/backend-api/models/gpts` picker, reshaped — purely
    /// dynamic: picker errors (including auth failures) propagate instead
    /// of being masked by a bundled catalogue.
    fn list_models<'a>(
        &'a self,
        context: OperationContext<'a>,
    ) -> UpstreamFuture<'a, WireResponse<HttpBody>> {
        Box::pin(async move {
            dialect_guard(Operation::ListModels, &context, Dialect::OpenAi)?;
            let auth = auth::Auth::read(&context.credential)?;
            let base = auth::base_url(context.provider);
            let url = format!("{base}/backend-api/models/gpts");
            let mut req = http::Request::get(url)
                .body(HttpBody::Bytes(Bytes::new()))
                .map_err(|e| UpstreamError::InvalidConfig(e.to_string()))?;
            auth.apply(&mut req, &base)?;
            let response = context.client.send(req).await?;
            let status = response.status;
            let body = crate::channel::read_body(response.body).await?;
            if !status.is_success() {
                return Err(UpstreamError::UpstreamResponse { status, body });
            }
            let models = models::reshape_model_list(&body)?;
            Ok(local_response("application/json", models))
        })
    }

    fn generate_content<'a>(
        &'a self,
        context: OperationContext<'a>,
    ) -> UpstreamFuture<'a, WireResponse<HttpBody>> {
        Box::pin(lifecycle::generate(context, false))
    }

    fn stream_generate_content<'a>(
        &'a self,
        context: OperationContext<'a>,
    ) -> UpstreamFuture<'a, WireResponse<HttpBody>> {
        Box::pin(lifecycle::generate(context, true))
    }

    fn create_image<'a>(
        &'a self,
        context: OperationContext<'a>,
    ) -> UpstreamFuture<'a, WireResponse<HttpBody>> {
        Box::pin(self.image_call(false, context))
    }

    fn edit_image<'a>(
        &'a self,
        context: OperationContext<'a>,
    ) -> UpstreamFuture<'a, WireResponse<HttpBody>> {
        Box::pin(self.image_call(true, context))
    }

    /// Remote compaction, native to this channel: rewrite the whole
    /// submitted history as a dense continuation brief (see
    /// [`COMPACTION_PROMPT`]) via one summarization turn, return it as
    /// the replacement history, and seed the thread cache with
    /// `[system?, summary]` on the summarization conversation so the
    /// next turn continues it natively.
    fn compact_content<'a>(
        &'a self,
        context: OperationContext<'a>,
    ) -> UpstreamFuture<'a, WireResponse<HttpBody>> {
        Box::pin(async move {
            dialect_guard(Operation::CompactContent, &context, Dialect::OpenAi)?;
            let config = ChatGptConfig::from_view(context.provider)?;
            let body = crate::channel::read_body(context.request.body).await?;
            let parsed: Value = serde_json::from_slice(&body)
                .map_err(|e| UpstreamError::InvalidRequest(format!("compact body parse: {e}")))?;
            let (model, effort_send) = request::resolve_model_with_effort(
                parsed.get("model").and_then(Value::as_str).unwrap_or(""),
                hints::extract_reasoning_effort(&parsed).as_deref(),
            );
            let instructions = parsed
                .get("instructions")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let history = request::extract_messages(&parsed);
            if history.is_empty() {
                let empty: Vec<Value> = Vec::new();
                let bytes = serde_json::to_vec(&json!({"output": empty}))
                    .map_err(|e| UpstreamError::InvalidResponse(e.to_string()))?;
                return Ok(local_response("application/json", Bytes::from(bytes)));
            }
            let transcript = history
                .iter()
                .map(|m| {
                    let role = if m.role == "tool" {
                        "tool result"
                    } else {
                        &m.role
                    };
                    format!("{role}: {}", m.text)
                })
                .collect::<Vec<_>>()
                .join("\n");
            let mut prompt = COMPACTION_PROMPT.to_string();
            if !instructions.is_empty() {
                prompt.push_str(&format!(
                    "\n\nThe conversation's binding system instructions were:\n{instructions}\n\
                     Preserve them in effect in the summary; do not lose or contradict any constraint in them."
                ));
            }
            prompt.push_str(&format!("\n\nConversation to compact:\n{transcript}"));

            // Seed capture: preset hashes align with the history the
            // client will send next ([system?, summary-as-assistant, ...]),
            // so the first post-compaction turn continues the
            // summarization conversation natively.
            let (thread_key, explicit_key) =
                turn::thread_key_for(&context.request.headers, &config);
            let (expected_version, threads) = match context.state.get(&thread_key).await {
                Ok(Some(entry)) => {
                    let threads = serde_json::from_slice::<Value>(&entry.payload)
                        .map(|v| request::threads_from_value(&v))
                        .unwrap_or_default();
                    (Some(entry.version.clone()), threads)
                }
                _ => (None, Vec::new()),
            };
            let snapshot_threads = threads.clone();
            let mut hashes = Vec::new();
            if !instructions.is_empty() {
                hashes.push(request::message_hash("system", &instructions));
            }
            let capture = Some(turn::ThreadCapture {
                response: None,
                explicit: explicit_key,
                conversation_hint: None,
                state: context.state.clone(),
                key: thread_key.clone(),
                expected_version,
                hashes,
                threads,
                subagent: None,
                bound_conversation: None,
            });

            let mut synthetic_body = json!({
                "model": model,
                "messages": [{"role": "user", "content": prompt}],
            });
            if let Some(effort) = &effort_send {
                synthetic_body["thinking_effort"] = json!(effort);
            }
            let synthetic = gproxy_protocol::WireRequest {
                method: http::Method::POST,
                path: "/v1/chat/completions".into(),
                query: None,
                headers: context.request.headers.clone(),
                body: HttpBody::Bytes(Bytes::from(
                    serde_json::to_vec(&synthetic_body)
                        .map_err(|e| UpstreamError::InvalidRequest(e.to_string()))?,
                )),
            };
            let started = turn::start_summarization(OperationContext {
                provider: context.provider,
                credential: context.credential,
                dialect: Dialect::OpenAiChat,
                request: synthetic,
                client: context.client.clone(),
                state: context.state.clone(),
                instance_id: context.instance_id.clone(),
                endpoint_override: None,
            })
            .await?;
            let stream = turn::translate(
                started.source,
                started.model.clone(),
                capture,
                started.bridge_ctx,
                started.web_state,
            );
            let completion = turn::collect(stream, &started.model).await?;
            let summary = completion
                .pointer("/choices/0/message/content")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_string();
            if summary.is_empty() {
                return Err(UpstreamError::InvalidResponse(
                    "chatgpt compaction produced an empty summary".into(),
                ));
            }
            // Best-effort cleanup: delete the superseded server-side
            // conversation(s) for this session so compacted-away
            // history does not accumulate in the account sidebar. Only
            // for explicit per-session keys — the shared slot holds
            // other agents' live threads, which must not be touched.
            if explicit_key {
                let seeded_id = match context.state.get(&thread_key).await {
                    Ok(Some(entry)) => serde_json::from_slice::<Value>(&entry.payload)
                        .map(|v| {
                            request::threads_from_value(&v)
                                .first()
                                .map(|t| t.conversation_id.clone())
                        })
                        .unwrap_or(None),
                    _ => None,
                };
                if let (Some(seeded_id), Ok(auth)) =
                    (seeded_id, auth::Auth::read(&context.credential))
                {
                    let base = auth::base_url(context.provider);
                    for old in &snapshot_threads {
                        if old.conversation_id != seeded_id {
                            delete_conversation(
                                &*context.client,
                                &auth,
                                &base,
                                &old.conversation_id,
                            )
                            .await;
                        }
                    }
                }
            }
            let body = json!({"output": [{
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": summary}],
            }]});
            let bytes = serde_json::to_vec(&body)
                .map_err(|e| UpstreamError::InvalidResponse(e.to_string()))?;
            Ok(local_response("application/json", Bytes::from(bytes)))
        })
    }

    /// A Cloudflare or auth rejection (401/403, or a `cf-mitigated`
    /// challenge on any status) means the browser session + anti-bot
    /// tokens are dead; everything else defers to the standard reading.
    fn classify_rejection(&self, context: RejectionContext<'_>) -> Option<Rejection> {
        if context.status == StatusCode::UNAUTHORIZED
            || context.status == StatusCode::FORBIDDEN
            || context.headers.contains_key("cf-mitigated")
        {
            return Some(Rejection::new(RejectionKind::Auth));
        }
        crate::channel::standard_rejection(context)
    }
}

impl ChatGpt {
    async fn image_call(
        &self,
        is_edit: bool,
        context: OperationContext<'_>,
    ) -> Result<WireResponse<HttpBody>, UpstreamError> {
        let operation = if is_edit {
            Operation::EditImage
        } else {
            Operation::CreateImage
        };
        dialect_guard(operation, &context, Dialect::OpenAi)?;
        let config = ChatGptConfig::from_view(context.provider)?;
        if config.temporary() {
            return Err(UpstreamError::InvalidRequest(
                "ChatGPT image generation and editing require Project mode; Temporary mode cannot poll stored image results".into(),
            ));
        }
        let auth = auth::Auth::read(&context.credential)?;
        let base = auth::base_url(context.provider);
        let body = crate::channel::read_body(context.request.body).await?;
        let model = request::resolve_model(
            serde_json::from_slice::<Value>(&body)
                .ok()
                .and_then(|v| v.get("model").and_then(Value::as_str).map(str::to_owned))
                .as_deref()
                .unwrap_or(""),
        );
        let name = config
            .project_name(&context.request.headers)
            .ok_or_else(|| {
                UpstreamError::InvalidConfig("image requests require Project mode".into())
            })?;
        let account_hint = context
            .credential
            .metadata
            .get("user_id")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let project_id = project::resolve(
            &*context.client,
            &context.state,
            &auth,
            &base,
            &name,
            true,
            account_hint,
        )
        .await?;
        images::run(
            &*context.client,
            &auth,
            &base,
            model,
            body,
            is_edit,
            config.unpersonalized,
            &project_id,
        )
        .await
    }
}
