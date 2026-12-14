//! Native Responses facade over the shared Web-turn runtime.
//! Only Web parent IDs and live-pump references are stored, never a copy of
//! the transcript. A missing continuation is an error, not a fresh chat.
use std::{sync::Arc, time::Duration};

use futures_util::StreamExt;
use gproxy_protocol::{
    Dialect, HttpBody, WireResponse,
    capability::{CasResult, StateWrite},
    connection::{ByteStream, Bytes},
    transform::{
        generate::chat_responses::{
            self as convert, ResponsesResponseContext,
            stream::{ChatToResponsesStream, StreamLimits},
        },
        identity::{IdNamespace, IdentityFlow, IdentityRole, SourceIdentity, TargetIdPolicy},
    },
    wire::openai::responses::GenerateContentRequestBody,
};
use gproxy_upstream::{UpstreamError, UpstreamState};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{id, request, sse_to_openai::SseToOpenAi, turn};
use crate::channel::{OperationContext, read_body};

const MAX_FRAME: usize = 16 * 1024 * 1024;
const LINK_TTL: Duration = Duration::from_secs(24 * 60 * 60);

fn invalid(message: impl Into<String>) -> UpstreamError {
    UpstreamError::InvalidRequest(message.into())
}

fn conversion(error: impl std::fmt::Display) -> UpstreamError {
    invalid(format!("chatgpt Responses: {error}"))
}

fn key(response_id: &str) -> String {
    format!(
        "chatgpt-response:{}",
        request::message_hash("response", response_id)
    )
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Link {
    pub conversation_id: Option<String>,
    pub parent_message_id: Option<String>,
    pub pump_key: Option<String>,
}

pub(super) struct Capture {
    state: Arc<dyn UpstreamState>,
    key: String,
    enabled: bool,
    pub cache_thread: bool,
}

impl Capture {
    pub async fn save(
        &self,
        converter: &SseToOpenAi,
        conversation_hint: Option<&str>,
        pump_key: Option<&str>,
    ) -> Result<(), UpstreamError> {
        if !self.enabled {
            return Ok(());
        }
        let link = Link {
            conversation_id: converter
                .conversation_id()
                .or(conversation_hint)
                .map(str::to_owned),
            parent_message_id: converter.message_id().map(str::to_owned),
            pump_key: pump_key.map(str::to_owned),
        };
        if link.pump_key.is_none()
            && (link.conversation_id.is_none() || link.parent_message_id.is_none())
        {
            return Err(UpstreamError::InvalidResponse(
                "chatgpt Responses: completed turn has no resumable Web parent".into(),
            ));
        }
        let payload = Bytes::from(serde_json::to_vec(&link).map_err(conversion)?);
        for _ in 0..3 {
            let entry = self.state.get(&self.key).await?;
            if let Some(entry) = &entry {
                if entry.payload == payload {
                    return Ok(());
                }
                return Err(UpstreamError::Host(
                    "ChatGPT response continuation identity collision".into(),
                ));
            }
            match self
                .state
                .compare_exchange(
                    &self.key,
                    entry.map(|entry| entry.version),
                    Some(StateWrite {
                        payload: payload.clone(),
                        expires_at: Some(
                            std::time::UNIX_EPOCH
                                + Duration::from_millis(id::now_ms().max(0) as u64)
                                + LINK_TTL,
                        ),
                    }),
                )
                .await?
            {
                CasResult::Applied(_) => return Ok(()),
                CasResult::Conflict => continue,
            }
        }
        Err(UpstreamError::Host(
            "could not save ChatGPT Web response continuation".into(),
        ))
    }
}

pub(super) struct Turn {
    pub id: String,
    pub parent: Option<Link>,
    pub capture: Capture,
}

pub(super) async fn generate(
    mut context: OperationContext<'_>,
    streaming: bool,
) -> Result<WireResponse<HttpBody>, UpstreamError> {
    let bytes = read_body(context.request.body).await?;
    let original: GenerateContentRequestBody =
        serde_json::from_slice(&bytes).map_err(conversion)?;
    let body: Value = serde_json::from_slice(&bytes).map_err(conversion)?;
    // These controls are not enforced by the Web runtime. Reject them
    // rather than echoing a setting that the upstream never honored.
    // `max_output_tokens` and `include` are accepted for client
    // compatibility. The Web runtime does not enforce an output cap, and
    // extra include artifacts (for example reasoning.encrypted_content)
    // are simply not produced.
    for field in [
        "temperature",
        "top_p",
        "prompt_cache_options",
        "top_logprobs",
        "max_tool_calls",
        "context_management",
        "prompt",
        "background_options",
    ] {
        if body.get(field).is_some_and(|v| !v.is_null()) {
            return Err(invalid(format!("ChatGPT Web cannot enforce {field}")));
        }
    }
    if body.get("background") == Some(&json!(true))
        || body.get("parallel_tool_calls") == Some(&json!(false))
        || body
            .get("tool_choice")
            .is_some_and(|v| !v.is_null() && v != "auto" && v != "none")
        || body
            .pointer("/text/format/type")
            .is_some_and(|v| v != "text")
        || body
            .get("truncation")
            .is_some_and(|v| !v.is_null() && v != "disabled")
        || body
            .get("service_tier")
            .is_some_and(|v| !v.is_null() && v != "auto")
    {
        return Err(invalid(
            "the requested background, tool-selection, or structured-output mode is not supported by ChatGPT Web",
        ));
    }
    let mut result_ids = std::collections::HashSet::new();
    if let Some(items) = body.get("input").and_then(Value::as_array) {
        for item in items
            .iter()
            .filter(|item| item["type"] == "function_call_output")
        {
            if let Some(id) = item["call_id"].as_str()
                && !result_ids.insert(id)
            {
                return Err(invalid("duplicate function_call_output call_id"));
            }
        }
    }
    if body.get("conversation").is_some_and(|v| !v.is_null()) {
        return Err(invalid(
            "ChatGPT Web supports previous_response_id, not the Conversations API",
        ));
    }
    let previous = match body.get("previous_response_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(id)) if !id.trim().is_empty() && id.len() <= 512 => Some(id.as_str()),
        _ => {
            return Err(invalid(
                "previous_response_id must be a nonempty response ID",
            ));
        }
    };
    let parent = match previous {
        Some(previous) => {
            let entry = context.state.get(&key(previous)).await?
                .ok_or_else(|| invalid("previous_response_id has no available ChatGPT Web continuation; start a new conversation explicitly"))?;
            let link: Link = serde_json::from_slice(&entry.payload)
                .map_err(|_| invalid("previous_response_id has invalid continuation state"))?;
            if link.pump_key.is_none()
                && (link.conversation_id.as_deref().is_none_or(str::is_empty)
                    || link.parent_message_id.as_deref().is_none_or(str::is_empty))
            {
                return Err(invalid("previous_response_id has invalid Web parent IDs"));
            }
            Some(link)
        }
        None => None,
    };
    let mut input = original.clone();
    input.previous_response_id = None;
    input.conversation = None;
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let projected = convert::responses_to_chat_request(input, model).map_err(conversion)?;
    let chat = serde_json::to_value(projected.value).map_err(conversion)?;
    if request::wants_deep_research(&chat) {
        return Err(invalid(
            "ChatGPT Web deep research has no supported Responses continuation",
        ));
    }
    let messages = request::extract_messages(&chat);
    if messages.is_empty() {
        return Err(invalid("input contains no supported conversation messages"));
    }
    if parent.as_ref().is_some_and(|p| p.pump_key.is_some())
        && !messages.iter().any(|m| m.role == "tool")
    {
        return Err(invalid("the previous response is waiting for tool results"));
    }

    let mut namespace = [0; 16];
    getrandom::fill(&mut namespace)
        .map_err(|_| UpstreamError::Host("response identity randomness unavailable".into()))?;
    let mut flow = IdentityFlow::new(IdNamespace(namespace));
    let policy = TargetIdPolicy::new(Dialect::OpenAi);
    let response_id = flow
        .resolve_or_allocate(
            IdentityRole::Response,
            SourceIdentity::new(Dialect::OpenAiChat, None, 0),
            &policy,
        )
        .map_err(conversion)?
        .emitted_id;
    let capture = Capture {
        state: context.state.clone(),
        key: key(&response_id),
        // Persist the continuation regardless of the client's `store`
        // preference: ChatGPT Web threading is what keeps turns on the
        // same conversation and avoids replaying history.
        enabled: true,
        cache_thread: parent.is_none(),
    };
    context.request.body =
        HttpBody::Bytes(Bytes::from(serde_json::to_vec(&chat).map_err(conversion)?));
    let started = turn::start_responses(
        context,
        Turn {
            id: response_id,
            parent,
            capture,
        },
    )
    .await?;
    let stream = turn::translate(
        started.source,
        started.model.clone(),
        started.thread_capture,
        started.bridge_ctx,
        started.web_state,
    );
    let response_context = ResponsesResponseContext {
        request: original,
        effective_parallel_tool_calls: body
            .get("parallel_tool_calls")
            .and_then(Value::as_bool)
            .unwrap_or(true),
        effective_tool_choice: serde_json::from_value(
            body.get("tool_choice").cloned().unwrap_or(json!("auto")),
        )
        .map_err(conversion)?,
        effective_prompt_cache_options: None,
        usage: Default::default(),
    };
    let close_connection = streaming && body.get("tools").is_some_and(|t| !t.is_null());
    let (content_type, body) = if streaming {
        let converter = ChatToResponsesStream::new_with_policy(
            response_context,
            flow,
            StreamLimits {
                max_bytes: MAX_FRAME,
            },
            policy,
        )
        .map_err(conversion)?;
        (
            "text/event-stream",
            HttpBody::Stream(translate(stream, converter)),
        )
    } else {
        let chat = turn::collect(stream, &started.model).await?;
        let result = convert::chat_to_responses_response(
            serde_json::from_value(chat).map_err(conversion)?,
            response_context,
            &mut flow,
            &policy,
        )
        .map_err(conversion)?;
        (
            "application/json",
            HttpBody::Bytes(Bytes::from(
                serde_json::to_vec(&result.value).map_err(conversion)?,
            )),
        )
    };
    Ok(WireResponse {
        status: http::StatusCode::OK,
        headers: {
            let mut headers = http::HeaderMap::from_iter([
                (
                    http::header::CONTENT_TYPE,
                    http::HeaderValue::from_static(content_type),
                ),
                (
                    http::header::CACHE_CONTROL,
                    http::HeaderValue::from_static("no-cache"),
                ),
            ]);
            if close_connection {
                headers.insert(
                    http::header::CONNECTION,
                    http::HeaderValue::from_static("close"),
                );
            }
            headers
        },
        body,
    })
}

fn translate(source: ByteStream, converter: ChatToResponsesStream) -> ByteStream {
    fn failure(error: impl std::fmt::Display, sequence: i64) -> Bytes {
        let event = json!({
            "type":"error","code":"server_error","message":error.to_string(),
            "param":null,"sequence_number":sequence,
        });
        Bytes::from(format!("event: error\ndata: {event}\n\n"))
    }
    struct State {
        source: ByteStream,
        converter: Option<ChatToResponsesStream>,
        bytes: Vec<u8>,
        sequence: i64,
        completed: bool,
    }
    Box::pin(futures_util::stream::unfold(
        Some(State {
            source,
            converter: Some(converter),
            bytes: Vec::new(),
            sequence: 0,
            completed: false,
        }),
        |slot| async move {
            let mut state = slot?;
            loop {
                while let Some(end) = state.bytes.iter().position(|byte| *byte == b'\n') {
                    let line: Vec<u8> = state.bytes.drain(..=end).collect();
                    let line = line.strip_suffix(b"\n").unwrap_or(&line);
                    let line = line.strip_suffix(b"\r").unwrap_or(line);
                    let Some(data) = line.strip_prefix(b"data: ") else {
                        continue;
                    };
                    let events = if data == b"[DONE]" {
                        let mut converter = state.converter.take().expect("converter");
                        match converter.push_done() {
                            Ok(()) => converter.finish().map(|end| end.chunks),
                            Err(error) => Err(error),
                        }
                    } else {
                        match serde_json::from_slice(data) {
                            Ok(chunk) => state
                                .converter
                                .as_mut()
                                .expect("converter")
                                .push(chunk)
                                .map(|result| result.value),
                            Err(error) => return Some((Ok(failure(error, state.sequence)), None)),
                        }
                    };
                    match events.and_then(|events| {
                        let mut out = Vec::new();
                        for event in events {
                            let value = serde_json::to_value(event)?;
                            if let Some(sequence) = value["sequence_number"].as_i64() {
                                state.sequence = sequence.saturating_add(1);
                            }
                            let kind = value["type"].as_str().unwrap_or("response.failed");
                            if kind == "response.completed" {
                                state.completed = true;
                            }
                            out.extend_from_slice(
                                format!("event: {kind}\ndata: {value}\n\n").as_bytes(),
                            );
                        }
                        Ok(out)
                    }) {
                        Ok(out) if !out.is_empty() => {
                            let next = state.converter.is_some().then_some(state);
                            return Some((Ok(Bytes::from(out)), next));
                        }
                        Ok(_) if state.converter.is_none() => return None,
                        Ok(_) => (),
                        Err(error) => return Some((Ok(failure(error, state.sequence)), None)),
                    }
                }
                match state.source.next().await {
                    Some(Ok(chunk)) => {
                        if state.bytes.len() + chunk.len() > MAX_FRAME {
                            return Some((
                                Ok(failure(
                                    "ChatGPT Responses frame exceeds limit",
                                    state.sequence,
                                )),
                                None,
                            ));
                        }
                        state.bytes.extend_from_slice(&chunk);
                    }
                    Some(Err(error)) => return Some((Ok(failure(error, state.sequence)), None)),
                    None => {
                        if state.completed {
                            // The response already completed; a Web stream
                            // that stays open for tool results is not an error.
                            return None;
                        }
                        return Some((
                            Ok(failure(
                                "ChatGPT Responses stream ended without a terminal marker",
                                state.sequence,
                            )),
                            None,
                        ));
                    }
                }
            }
        },
    ))
}
