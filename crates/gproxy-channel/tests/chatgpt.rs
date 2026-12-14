#![cfg(feature = "chatgpt")]

#[path = "chatgpt/delivery.rs"]
mod delivery;
#[path = "chatgpt/modes.rs"]
mod modes;
#[path = "chatgpt/multiround.rs"]
mod multiround;
#[path = "chatgpt/responses.rs"]
mod native_responses;
mod support;

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::StreamExt;
use gproxy_channel::{
    BaseChannel, OutboundClient, channel::OperationContext, channels::chatgpt::ChatGpt,
};
use gproxy_protocol::{
    Dialect, HttpBody, Operation, WireRequest, WireResponse,
    capability::{
        CapabilityError, CapabilityFuture, CapabilityLimits, CasResult, StateEntry, StateWrite,
        UpstreamConnection, Version,
    },
    connection::{Bytes, WsFrame},
};
use gproxy_upstream::{
    CredentialContext, CredentialRefresh, ProviderView, UpstreamError, UpstreamKind, UpstreamState,
};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use serde_json::{Value, json};

type Sent = (Method, String, HeaderMap, Vec<u8>);
type Dynamic = Arc<dyn Fn(&Sent) -> Option<WireResponse> + Send + Sync>;

struct Script {
    replies: Mutex<VecDeque<WireResponse>>,
    requests: Mutex<Vec<Sent>>,
    ws_frames: Vec<String>,
    ws_sent: Arc<Mutex<Vec<WsFrame>>>,
    ws_requests: Mutex<Vec<(String, HeaderMap)>>,
    dynamic: Option<Dynamic>,
}

impl Script {
    fn new(replies: Vec<WireResponse>) -> Arc<Self> {
        Self::with_parts(replies, Vec::new(), None)
    }
    fn with_ws(replies: Vec<WireResponse>, frames: Vec<String>) -> Arc<Self> {
        Self::with_parts(replies, frames, None)
    }
    fn with_dynamic(replies: Vec<WireResponse>, dynamic: Dynamic) -> Arc<Self> {
        Self::with_parts(replies, Vec::new(), Some(dynamic))
    }
    fn with_parts(
        replies: Vec<WireResponse>,
        ws_frames: Vec<String>,
        dynamic: Option<Dynamic>,
    ) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            requests: Mutex::new(Vec::new()),
            ws_frames,
            ws_sent: Arc::new(Mutex::new(Vec::new())),
            ws_requests: Mutex::new(Vec::new()),
            dynamic,
        })
    }
    fn sent(&self) -> Vec<Sent> {
        self.requests.lock().unwrap().clone()
    }
    fn ws_sent(&self) -> Vec<WsFrame> {
        self.ws_sent.lock().unwrap().clone()
    }
}

impl OutboundClient for Script {
    fn send<'a>(
        &'a self,
        request: http::Request<HttpBody>,
    ) -> CapabilityFuture<'a, Result<WireResponse, CapabilityError>> {
        Box::pin(async move {
            let (parts, body) = request.into_parts();
            let bytes = match body {
                HttpBody::Bytes(bytes) => bytes.to_vec(),
                HttpBody::Stream(_) => Vec::new(),
            };
            let sent = (
                parts.method.clone(),
                parts.uri.to_string(),
                parts.headers.clone(),
                bytes,
            );
            self.requests.lock().unwrap().push(sent.clone());
            if let Some(dynamic) = &self.dynamic
                && let Some(reply) = dynamic(&sent)
            {
                return Ok(reply);
            }
            Ok(self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected upstream call"))
        })
    }

    fn connect<'a>(
        &'a self,
        request: http::Request<()>,
    ) -> CapabilityFuture<'a, Result<UpstreamConnection, CapabilityError>> {
        Box::pin(async move {
            let (parts, _body) = request.into_parts();
            self.ws_requests
                .lock()
                .unwrap()
                .push((parts.uri.to_string(), parts.headers.clone()));
            let sent = self.ws_sent.clone();
            Ok(UpstreamConnection::Connected {
                handshake: WireResponse {
                    status: StatusCode::SWITCHING_PROTOCOLS,
                    headers: HeaderMap::new(),
                    body: (),
                },
                socket: gproxy_protocol::connection::WebSocket {
                    incoming: Box::pin(futures_util::stream::iter(
                        self.ws_frames
                            .clone()
                            .into_iter()
                            .map(|frame| Ok(WsFrame::Text(frame))),
                    )),
                    outgoing: Box::pin(futures_util::sink::unfold(
                        sent,
                        |sent, frame| async move {
                            sent.lock().unwrap().push(frame);
                            Ok::<_, gproxy_protocol::connection::TransportError>(sent)
                        },
                    )),
                },
            })
        })
    }
}

type Entry = (Bytes, Version, Option<SystemTime>);

#[derive(Default)]
struct MemoryState {
    entries: Mutex<HashMap<String, Entry>>,
    counter: AtomicU64,
}

impl MemoryState {
    fn new() -> Arc<Self> {
        Arc::default()
    }
}

impl UpstreamState for MemoryState {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> CapabilityFuture<'a, Result<Option<StateEntry>, CapabilityError>> {
        Box::pin(async move {
            let entries = self.entries.lock().unwrap();
            Ok(entries
                .get(key)
                .filter(|(_, _, expires)| expires.is_none_or(|at| at > SystemTime::now()))
                .map(|(payload, version, expires_at)| StateEntry {
                    payload: payload.clone(),
                    version: version.clone(),
                    expires_at: *expires_at,
                }))
        })
    }
    fn compare_exchange<'a>(
        &'a self,
        key: &'a str,
        expected: Option<Version>,
        replacement: Option<StateWrite>,
    ) -> CapabilityFuture<'a, Result<CasResult, CapabilityError>> {
        Box::pin(async move {
            let mut entries = self.entries.lock().unwrap();
            let current = entries.get(key).map(|(_, version, _)| version.clone());
            if current != expected {
                return Ok(CasResult::Conflict);
            }
            match replacement {
                Some(write) => {
                    let version = Version::from_bytes(
                        self.counter
                            .fetch_add(1, Ordering::SeqCst)
                            .to_be_bytes()
                            .to_vec(),
                    );
                    entries.insert(
                        key.to_owned(),
                        (write.payload, version.clone(), write.expires_at),
                    );
                    Ok(CasResult::Applied(Some(version)))
                }
                None => {
                    entries.remove(key);
                    Ok(CasResult::Applied(None))
                }
            }
        })
    }
    fn limits(&self) -> CapabilityLimits {
        CapabilityLimits {
            operation_total: Duration::from_secs(600),
            stream_idle: Duration::from_secs(60),
            read_bytes: 0,
            write_bytes: 0,
            ws_frame_bytes: 0,
        }
    }
}

fn jwt(exp_offset_secs: i64) -> String {
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        + exp_offset_secs;
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"none","typ":"JWT"}"#);
    let payload = URL_SAFE_NO_PAD.encode(format!(r#"{{"exp":{now}}}"#));
    format!("{header}.{payload}.sig")
}

fn minted_secret() -> Value {
    json!({
        "cookie": "__Secure-next-auth.session-token=abc",
        "access_token": jwt(9 * 86400),
        "device_id": "dev-1",
        "cf_bm": "cfval",
        "chat_req_token": "stored-req-token",
        "proof_token": "stored-proof-token",
    })
}

fn reply(status: StatusCode, value: Value) -> WireResponse {
    WireResponse {
        status,
        headers: HeaderMap::new(),
        body: HttpBody::Bytes(Bytes::from(serde_json::to_vec(&value).unwrap())),
    }
}

fn reply_bytes(status: StatusCode, headers: HeaderMap, body: Vec<u8>) -> WireResponse {
    WireResponse {
        status,
        headers,
        body: HttpBody::Bytes(Bytes::from(body)),
    }
}

fn reply_sse(body: &'static str) -> WireResponse {
    let mut headers = HeaderMap::new();
    headers.insert(
        "content-type",
        HeaderValue::from_static("text/event-stream"),
    );
    WireResponse {
        status: StatusCode::OK,
        headers,
        body: HttpBody::Bytes(Bytes::from_static(body.as_bytes())),
    }
}

/// The two sentinel-mint replies (latest algorithm, proof not required).
fn sentinel_replies(token: &str) -> Vec<WireResponse> {
    vec![
        reply(
            StatusCode::OK,
            json!({"prepare_token": "pt", "persona": "chatgpt-paid",
                   "proofofwork": {"required": false}}),
        ),
        reply(
            StatusCode::OK,
            json!({"token": token, "persona": "chatgpt-paid"}),
        ),
    ]
}

fn conversation_prepare_reply() -> WireResponse {
    reply(StatusCode::OK, json!({"conduit_token": "ct-1"}))
}

fn context<'a>(
    provider: ProviderView<'a>,
    credential: gproxy_upstream::CredentialView<'a>,
    dialect: Dialect,
    request: WireRequest,
    client: Arc<Script>,
) -> OperationContext<'a> {
    context_with_state(
        provider,
        credential,
        dialect,
        request,
        client,
        MemoryState::new(),
    )
}

fn context_with_state<'a>(
    provider: ProviderView<'a>,
    credential: gproxy_upstream::CredentialView<'a>,
    dialect: Dialect,
    request: WireRequest,
    client: Arc<Script>,
    state: Arc<MemoryState>,
) -> OperationContext<'a> {
    OperationContext {
        provider,
        credential,
        dialect,
        request,
        client,
        state,
        instance_id: Arc::from("test-instance"),
        endpoint_override: None,
    }
}

fn wire_request(body: Value) -> WireRequest {
    let mut headers = HeaderMap::new();
    headers.insert("content-type", HeaderValue::from_static("application/json"));
    WireRequest {
        method: Method::POST,
        path: "/v1/chat/completions".into(),
        query: None,
        headers,
        body: HttpBody::Bytes(Bytes::from(serde_json::to_vec(&body).unwrap())),
    }
}

fn harness_request(body: Value) -> WireRequest {
    let mut request = wire_request(body);
    request
        .headers
        .insert("x-gproxy-harness", HeaderValue::from_static("omp"));
    request
}

fn wire_bytes(content_type: &str, path: &str, body: Vec<u8>) -> WireRequest {
    let mut headers = HeaderMap::new();
    headers.insert("content-type", HeaderValue::from_str(content_type).unwrap());
    WireRequest {
        method: Method::POST,
        path: path.into(),
        query: None,
        headers,
        body: HttpBody::Bytes(Bytes::from(body)),
    }
}

const SIMPLE_SSE: &str = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"asst\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"\"]},\"status\":\"in_progress\",\"metadata\":{\"model_slug\":\"gpt-5\"}},\"conversation_id\":\"c1\"},\"c\":2}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"hello\"}]}\n\n\
event: delta\ndata: {\"v\":\" world\"}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/status\",\"o\":\"replace\",\"v\":\"finished_successfully\"}]}\n\n\
data: [DONE]\n\n";

const SECOND_SSE: &str = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"asst2\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"\"]},\"status\":\"in_progress\",\"metadata\":{\"model_slug\":\"gpt-5\"}},\"conversation_id\":\"c1\"},\"c\":2}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"second\"}]}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/status\",\"o\":\"replace\",\"v\":\"finished_successfully\"}]}\n\n\
data: [DONE]\n\n";

const REASONING_SSE: &str = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"think\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"thoughts\",\"parts\":[\"\"]},\"status\":\"in_progress\"},\"conversation_id\":\"c1\"},\"c\":0}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"let me think\"}]}\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"asst\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"\"]},\"status\":\"in_progress\",\"metadata\":{\"model_slug\":\"gpt-5\"}},\"conversation_id\":\"c1\"},\"c\":1}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"answer\"},{\"p\":\"/message/status\",\"o\":\"replace\",\"v\":\"finished_successfully\"}]}\n\n\
data: [DONE]\n\n";

#[test]
fn descriptor_connection_and_secret_validation() {
    let channel = ChatGpt;
    assert_eq!(channel.id(), "chatgpt");
    let descriptor = channel.descriptor();
    assert_eq!(descriptor.id, "chatgpt");
    assert_eq!(descriptor.credential_kinds, vec!["cookie"]);
    let conn = channel.default_connection().expect("browser connection");
    match conn.emulation {
        Some(gproxy_client::EmulationConfig::Preset { profile, .. }) => {
            assert_eq!(profile, "edge_147");
        }
        other => panic!("expected edge preset, got {other:?}"),
    }
    assert_eq!(conn.backend, gproxy_client::Backend::Wreq);

    assert!(
        channel
            .validate_credential_secret(&json!({"cookie": "__Secure-next-auth.session-token=abc"}))
            .is_ok()
    );
    assert!(
        channel
            .validate_credential_secret(&json!({"access_token": "tok"}))
            .is_ok()
    );
    assert!(channel.validate_credential_secret(&json!({})).is_err());
}

#[tokio::test]
async fn refresh_exchanges_cookie_and_warms_up() {
    let access = jwt(9 * 86400);
    let mut warmup_headers = HeaderMap::new();
    warmup_headers.insert(
        "set-cookie",
        HeaderValue::from_static("__cf_bm=cfval; path=/; HttpOnly"),
    );
    let script = Script::new(vec![
        reply(
            StatusCode::OK,
            json!({"accessToken": access, "user": {"email": "a@b.c", "name": "A", "id": "u1"}}),
        ),
        reply_bytes(
            StatusCode::OK,
            warmup_headers,
            b"<html data-build=\"prod-live123\">rest</html>".to_vec(),
        ),
        reply_bytes(StatusCode::OK, HeaderMap::new(), b"{}".to_vec()),
    ]);
    let config = json!({"mode": "temporary"});
    let secret = json!({"cookie": "__Secure-next-auth.session-token=abc; oai-did=exported-device; cf_clearance=browser-clearance"});
    let update = ChatGpt
        .refresh(CredentialContext {
            provider: support::provider("chatgpt", &config, None),
            credential: support::credential("cookie", &secret, &Value::Null),
            client: &*script,
        })
        .await
        .unwrap();

    assert_eq!(update.secret["access_token"], json!(access));
    assert_eq!(update.secret["cf_bm"], json!("cfval"));
    assert_eq!(update.secret["build_id"], json!("prod-live123"));
    assert_eq!(update.secret["device_id"], "exported-device");
    let metadata = update.metadata.expect("metadata");
    assert_eq!(metadata["email"], json!("a@b.c"));
    assert!(update.expires_at_ms.unwrap() > 0);

    let sent = script.sent();
    // Session exchange + two warmups; sentinel is minted per turn, not here.
    assert_eq!(sent.len(), 3);
    for warmup in &sent[1..] {
        assert_eq!(warmup.2["oai-device-id"], "exported-device");
        let cookie = warmup.2["cookie"].to_str().unwrap();
        assert!(cookie.contains("cf_clearance=browser-clearance"));
        assert!(cookie.contains("__Secure-next-auth.session-token=abc"));
    }
    assert!(sent[0].1.contains("/api/auth/session"), "{}", sent[0].1);
    assert!(
        sent[0]
            .2
            .get("cookie")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("__Secure-next-auth.session-token=abc")
    );
}

#[tokio::test]
async fn refresh_light_path_keeps_access_token() {
    let token = jwt(9 * 86400);
    let script = Script::new(vec![
        reply_bytes(StatusCode::OK, HeaderMap::new(), b"<html></html>".to_vec()),
        reply_bytes(StatusCode::OK, HeaderMap::new(), b"{}".to_vec()),
    ]);
    let config = json!({"mode": "temporary"});
    let secret = json!({
        "cookie": "__Secure-next-auth.session-token=abc",
        "access_token": token,
        "device_id": "dev-keep",
    });
    let update = ChatGpt
        .refresh(CredentialContext {
            provider: support::provider("chatgpt", &config, None),
            credential: support::credential("cookie", &secret, &Value::Null),
            client: &*script,
        })
        .await
        .unwrap();
    assert_eq!(update.secret["access_token"], json!(token));
    assert_eq!(update.secret["device_id"], json!("dev-keep"));
    // No session exchange on the light path: first call is the warmup.
    assert!(script.sent()[0].1.ends_with('/'));
    assert_eq!(script.sent().len(), 2);
}

#[tokio::test]
async fn refresh_rejected_when_session_logged_out() {
    let script = Script::new(vec![reply(StatusCode::OK, json!({}))]);
    let config = json!({"mode": "temporary"});
    let secret = json!({"cookie": "__Secure-next-auth.session-token=abc"});
    let result = ChatGpt
        .refresh(CredentialContext {
            provider: support::provider("chatgpt", &config, None),
            credential: support::credential("cookie", &secret, &Value::Null),
            client: &*script,
        })
        .await;
    assert!(matches!(result, Err(UpstreamError::RefreshRejected(_))));
}

#[tokio::test]
async fn streaming_chat_translates_and_sends_browser_headers() {
    let sentinel_token = jwt(3600);
    let mut replies = sentinel_replies(&sentinel_token);
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SIMPLE_SSE));
    let script = Script::new(replies);
    let config = json!({"mode": "temporary"});
    let secret = minted_secret();
    let token = secret["access_token"].as_str().unwrap().to_owned();
    let response = ChatGpt
        .stream_generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(json!({
                "model": "gpt-5",
                "messages": [{"role": "user", "content": "hi"}],
            })),
            script.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status, StatusCode::OK);
    let HttpBody::Stream(mut stream) = response.body else {
        panic!("expected streaming body");
    };
    let mut text = String::new();
    while let Some(item) = stream.next().await {
        text.push_str(&String::from_utf8_lossy(&item.unwrap()));
    }
    assert!(text.contains("\"hello\""), "{text}");
    assert!(text.contains("\" world\""), "{text}");
    assert!(text.trim_end().ends_with("data: [DONE]"), "{text}");

    let sent = script.sent();
    assert_eq!(sent.len(), 4);
    // [0] sentinel prepare, [1] finalize, [2] conversation prepare, [3] conversation.
    assert!(
        sent[0].1.contains("/sentinel/chat-requirements/prepare"),
        "{}",
        sent[0].1
    );
    let prepare_body: Value = serde_json::from_slice(&sent[0].3).unwrap();
    assert!(
        prepare_body["p"].as_str().unwrap().starts_with("gAAAAAC"),
        "latest algorithm solves the prepare token"
    );
    assert!(
        sent[2].1.contains("/f/conversation/prepare"),
        "{}",
        sent[2].1
    );
    assert!(
        sent[3].1.contains("/backend-api/f/conversation"),
        "{}",
        sent[3].1
    );
    assert_eq!(
        sent[3].2.get("authorization").unwrap().to_str().unwrap(),
        format!("Bearer {token}")
    );
    assert_eq!(
        sent[3].2.get("oai-device-id").unwrap().to_str().unwrap(),
        "dev-1"
    );
    assert_eq!(
        sent[3]
            .2
            .get("openai-sentinel-chat-requirements-token")
            .unwrap()
            .to_str()
            .unwrap(),
        sentinel_token
    );
    assert_eq!(
        sent[3].2.get("x-conduit-token").unwrap().to_str().unwrap(),
        "ct-1"
    );
    let prep_body: Value = serde_json::from_slice(&sent[2].3).unwrap();
    assert_eq!(prep_body["is_do_not_remember"], json!(true));
    let body: Value = serde_json::from_slice(&sent[3].3).unwrap();
    assert_eq!(body["model"], json!("gpt-5"));
    assert_eq!(body["supports_buffering"], json!(false));
    assert_eq!(body["history_and_training_disabled"], json!(true));
    // Unpersonalized is on by default: no account memory for gateway chats.
    assert_eq!(body["is_do_not_remember"], json!(true));
    let prompt = body["messages"][0]["content"]["parts"][0].as_str().unwrap();
    assert!(prompt.starts_with("hi"), "{prompt}");
    assert!(prompt.contains("unpersonalized"), "{prompt}");
}

#[tokio::test]
async fn high_reasoning_effort_switches_slug_and_clamps_effort() {
    let sentinel_token = jwt(3600);
    let mut replies = sentinel_replies(&sentinel_token);
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SIMPLE_SSE));
    let script = Script::new(replies);
    let config = json!({"mode": "temporary"});
    let secret = minted_secret();
    let response = ChatGpt
        .stream_generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(json!({
                "model": "gpt-5",
                "reasoning": {"effort": "high"},
                "messages": [{"role": "user", "content": "hi"}],
            })),
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Stream(mut stream) = response.body else {
        panic!("expected streaming body");
    };
    let mut text = String::new();
    while let Some(item) = stream.next().await {
        text.push_str(&String::from_utf8_lossy(&item.unwrap()));
    }
    assert!(text.contains("\"hello\""), "{text}");

    let sent = script.sent();
    let body: Value = serde_json::from_slice(&sent[3].3).unwrap();
    // Internal picker-slider mapping: high effort switches the slug
    // to its thinking variant and clamps the forwarded level to
    // `extended` (the highest level the backend advertises).
    assert_eq!(body["model"], json!("gpt-5-thinking"));
    assert_eq!(body["thinking_effort"], json!("extended"));
}

#[tokio::test]
async fn buffered_generate_aggregates_content_and_reasoning() {
    let sentinel_token = jwt(3600);
    let mut replies = sentinel_replies(&sentinel_token);
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(REASONING_SSE));
    let script = Script::new(replies);
    let config = json!({"mode": "temporary"});
    let secret = minted_secret();
    let response = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(json!({
                "model": "gpt-5-thinking",
                "messages": [{"role": "user", "content": "think hard"}],
            })),
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["object"], json!("chat.completion"));
    let message = &value["choices"][0]["message"];
    assert_eq!(message["content"], json!("answer"));
    assert_eq!(message["reasoning_content"], json!("let me think"));
    assert_eq!(value["choices"][0]["finish_reason"], json!("stop"));
    assert!(
        value.get("usage").is_none(),
        "shared metering estimates missing usage"
    );
}

#[tokio::test]
async fn native_threading_continues_then_rewinds_on_edit() {
    let tok = jwt(3600);
    let mut replies = sentinel_replies(&tok);
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SIMPLE_SSE)); // turn 1: conversation c1, assistant "asst"
    replies.extend(sentinel_replies(&tok));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SECOND_SSE)); // turn 2: assistant "asst2"
    replies.extend(sentinel_replies(&tok));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SIMPLE_SSE)); // turn 3 (edited): fresh conversation
    let script = Script::new(replies);
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let state = MemoryState::new();
    let turn = |messages: Value| {
        ChatGpt.generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(json!({"model": "gpt-5", "messages": messages})),
            script.clone(),
            state.clone(),
        ))
    };

    // Turn 1: fresh conversation establishes thread state.
    let response = turn(json!([{"role": "user", "content": "hi"}]))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["choices"][0]["message"]["content"],
        json!("hello world")
    );
    {
        let entries = state.entries.lock().unwrap();
        let (_, _, _) = entries
            .get("chatgpt-conversation:temporary")
            .expect("thread state stored");
        let payload: Value =
            serde_json::from_slice(&entries["chatgpt-conversation:temporary"].0).unwrap();
        assert_eq!(payload["threads"][0]["conversation_id"], json!("c1"));
        assert_eq!(payload["threads"][0]["last_assistant_id"], json!("asst"));
        assert_eq!(payload["threads"][0]["hashes"].as_array().unwrap().len(), 2);
    }

    // Turn 2: clean continuation — only the new message is sent, parented
    // at the captured assistant id.
    let response = turn(json!([
        {"role": "user", "content": "hi"},
        {"role": "assistant", "content": "hello world"},
        {"role": "user", "content": "again"},
    ]))
    .await
    .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["choices"][0]["message"]["content"], json!("second"));
    let sent = script.sent();
    let conv_body: Value = serde_json::from_slice(&sent[7].3).unwrap();
    assert_eq!(conv_body["history_and_training_disabled"], true);
    assert_eq!(conv_body["conversation_id"], json!("c1"));
    assert_eq!(conv_body["parent_message_id"], json!("asst"));
    let messages = conv_body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["content"]["parts"][0], json!("again"));

    // Turn 3: edited first message (rewind) → prefix mismatch → fresh
    // conversation with only the current request.
    let _ = turn(json!([
        {"role": "user", "content": "edited hi"},
        {"role": "assistant", "content": "hello world"},
        {"role": "user", "content": "again"},
        {"role": "assistant", "content": "second"},
        {"role": "user", "content": "third"},
    ]))
    .await
    .unwrap();
    let sent = script.sent();
    let conv_body: Value = serde_json::from_slice(&sent[11].3).unwrap();
    assert!(conv_body.get("conversation_id").is_none(), "{conv_body}");
    assert_eq!(conv_body["parent_message_id"], json!("client-created-root"));
    let prompt = conv_body["messages"][0]["content"]["parts"][0]
        .as_str()
        .unwrap();
    assert_eq!(prompt, "third");
}

const B1_SSE: &str = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"aB1\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"\"]},\"status\":\"in_progress\",\"metadata\":{\"model_slug\":\"gpt-5\"}},\"conversation_id\":\"cB\"},\"c\":2}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"bold\"}]}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/status\",\"o\":\"replace\",\"v\":\"finished_successfully\"}]}\n\n\
data: [DONE]\n\n";

const B2_SSE: &str = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"aB2\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"\"]},\"status\":\"in_progress\",\"metadata\":{\"model_slug\":\"gpt-5\"}},\"conversation_id\":\"cB\"},\"c\":2}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"bold2\"}]}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/status\",\"o\":\"replace\",\"v\":\"finished_successfully\"}]}\n\n\
data: [DONE]\n\n";

#[tokio::test]
async fn shared_affinity_merges_completed_streams_before_eof() {
    let mut replies = Vec::new();
    for sse in [SIMPLE_SSE, B1_SSE, SECOND_SSE] {
        replies.extend(sentinel_replies(&jwt(3600)));
        replies.push(conversation_prepare_reply());
        replies.push(reply_sse(sse));
    }
    let script = Script::new(replies);
    let config = json!({"mode": "temporary"});
    let secret = minted_secret();
    let state = MemoryState::new();
    let start = |messages: Value| {
        let mut req = wire_request(json!({"model":"gpt-5","messages":messages}));
        req.headers
            .insert("x-session-id", HeaderValue::from_static("shared"));
        ChatGpt.stream_generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            req,
            script.clone(),
            state.clone(),
        ))
    };
    // Both turns start from the same empty snapshot. Stop reading each
    // immediately after its finish chunk, without polling EOF.
    let a = start(json!([{"role":"user","content":"A"}])).await.unwrap();
    let b = start(json!([{"role":"user","content":"B"}])).await.unwrap();
    for response in [a, b] {
        let HttpBody::Stream(mut stream) = response.body else {
            panic!("expected stream")
        };
        let mut bytes = Vec::new();
        loop {
            let chunk = stream
                .next()
                .await
                .expect("finish chunk before EOF")
                .unwrap();
            bytes.extend_from_slice(&chunk);
            if String::from_utf8_lossy(&bytes).contains("\"finish_reason\":\"stop\"") {
                break;
            }
        }
    }
    let _ = start(json!([
        {"role":"user","content":"A"},
        {"role":"assistant","content":"hello world"},
        {"role":"user","content":"continue A"}
    ]))
    .await
    .unwrap();
    let body: Value = serde_json::from_slice(&script.sent()[11].3).unwrap();
    assert_eq!(body["conversation_id"], "c1");
    let entries = state.entries.lock().unwrap();
    let payload: Value = serde_json::from_slice(&entries.values().next().unwrap().0).unwrap();
    assert_eq!(payload["threads"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn missing_conversation_restarts_once_without_replaying_history() {
    let mut replies = Vec::new();
    for response in [
        reply_sse(SIMPLE_SSE),
        reply(
            StatusCode::NOT_FOUND,
            json!({"detail":{"code":"conversation_not_found"}}),
        ),
        reply_sse(B1_SSE),
        reply_sse(B2_SSE),
    ] {
        replies.extend(sentinel_replies(&jwt(3600)));
        replies.push(conversation_prepare_reply());
        replies.push(response);
    }
    let script = Script::new(replies);
    let config = json!({"mode":"temporary","unpersonalized":false});
    let secret = minted_secret();
    let state = MemoryState::new();
    for text in ["old", "new", "again"] {
        let mut req =
            wire_request(json!({"model":"gpt-5","messages":[{"role":"user","content":text}]}));
        req.headers
            .insert("thread-id", HeaderValue::from_static("recover"));
        ChatGpt
            .generate_content(context_with_state(
                support::provider("chatgpt", &config, None),
                support::credential("cookie", &secret, &Value::Null),
                Dialect::OpenAiChat,
                req,
                script.clone(),
                state.clone(),
            ))
            .await
            .unwrap();
    }
    let sent = script.sent();
    let body = |i: usize| serde_json::from_slice::<Value>(&sent[i].3).unwrap();
    assert_eq!(body(7)["conversation_id"], "c1");
    assert!(body(11).get("conversation_id").is_none());
    assert_eq!(body(11)["messages"][0]["content"]["parts"][0], "new");
    assert_eq!(body(15)["conversation_id"], "cB");
}

#[tokio::test]
async fn native_threading_keeps_parallel_agents_separate() {
    let tok = jwt(3600);
    let mut replies = Vec::new();
    for sse in [SIMPLE_SSE, B1_SSE, SECOND_SSE, B2_SSE] {
        replies.extend(sentinel_replies(&tok));
        replies.push(conversation_prepare_reply());
        replies.push(reply_sse(sse));
    }
    let script = Script::new(replies);
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let state = MemoryState::new();
    let turn = |messages: Value| {
        ChatGpt.generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(json!({"model": "gpt-5", "messages": messages})),
            script.clone(),
            state.clone(),
        ))
    };

    // Agent A turn 1 (conversation c1), then agent B turn 1 (conversation
    // cB) — interleaved on the same credential.
    let _ = turn(json!([{"role": "user", "content": "hi A"}]))
        .await
        .unwrap();
    let _ = turn(json!([{"role": "user", "content": "hi B"}]))
        .await
        .unwrap();
    // Agent A turn 2 continues c1 at its own last assistant id.
    let _ = turn(json!([
        {"role": "user", "content": "hi A"},
        {"role": "assistant", "content": "hello world"},
        {"role": "user", "content": "again A"},
    ]))
    .await
    .unwrap();
    // Agent B turn 2 continues cB at its own last assistant id.
    let _ = turn(json!([
        {"role": "user", "content": "hi B"},
        {"role": "assistant", "content": "bold"},
        {"role": "user", "content": "again B"},
    ]))
    .await
    .unwrap();

    let sent = script.sent();
    let conv_a2: Value = serde_json::from_slice(&sent[11].3).unwrap();
    assert_eq!(conv_a2["conversation_id"], json!("c1"));
    assert_eq!(conv_a2["parent_message_id"], json!("asst"));
    assert_eq!(
        conv_a2["messages"][0]["content"]["parts"][0],
        json!("again A")
    );
    let conv_b2: Value = serde_json::from_slice(&sent[15].3).unwrap();
    assert_eq!(conv_b2["conversation_id"], json!("cB"));
    assert_eq!(conv_b2["parent_message_id"], json!("aB1"));
    assert_eq!(
        conv_b2["messages"][0]["content"]["parts"][0],
        json!("again B")
    );
}

const B_SAME_SSE: &str = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"aB1\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"\"]},\"status\":\"in_progress\",\"metadata\":{\"model_slug\":\"gpt-5\"}},\"conversation_id\":\"cB\"},\"c\":2}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"hello world\"}]}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/status\",\"o\":\"replace\",\"v\":\"finished_successfully\"}]}\n\n\
data: [DONE]\n\n";

#[tokio::test]
async fn native_threading_keys_by_session_header() {
    for header in [
        "x-session-id",
        "x-opencode-session-id",
        "thread-id",
        "x-claude-code-session-id",
    ] {
        check_session_isolation(header).await;
    }
}

async fn check_session_isolation(header: &'static str) {
    // Identical openings and replies, with shared routing affinity.
    let tok = jwt(3600);
    let mut replies = Vec::new();
    for sse in [SIMPLE_SSE, B_SAME_SSE, SECOND_SSE, B2_SSE] {
        replies.extend(sentinel_replies(&tok));
        replies.push(conversation_prepare_reply());
        replies.push(reply_sse(sse));
    }
    let script = Script::new(replies);
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let state = MemoryState::new();
    let turn = |messages: Value, session: &str| {
        let mut req = wire_request(json!({"model": "gpt-5", "messages": messages}));
        if header == "x-opencode-session-id" {
            req.headers
                .insert("x-opencode-session", HeaderValue::from_static("parent"));
            req.headers
                .insert("x-session-affinity", HeaderValue::from_static("parent"));
        }
        if header == "thread-id" {
            req.headers
                .insert("session-id", HeaderValue::from_static("parent"));
        }
        req.headers
            .insert("x-session-id", HeaderValue::from_static("parent"));
        req.headers
            .insert(header, HeaderValue::from_str(session).unwrap());
        ChatGpt.generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            req,
            script.clone(),
            state.clone(),
        ))
    };

    let _ = turn(json!([{"role": "user", "content": "hi"}]), "ses_A")
        .await
        .unwrap();
    let _ = turn(json!([{"role": "user", "content": "hi"}]), "ses_B")
        .await
        .unwrap();
    let _ = turn(
        json!([
            {"role": "user", "content": "hi"},
            {"role": "assistant", "content": "hello world"},
            {"role": "user", "content": "again A"},
        ]),
        "ses_A",
    )
    .await
    .unwrap();
    let _ = turn(
        json!([
            {"role": "user", "content": "hi"},
            {"role": "assistant", "content": "hello world"},
            {"role": "user", "content": "again B"},
        ]),
        "ses_B",
    )
    .await
    .unwrap();

    let sent = script.sent();
    let first_b: Value = serde_json::from_slice(&sent[7].3).unwrap();
    assert!(
        first_b.get("conversation_id").is_none(),
        "{header}: {first_b}"
    );
    let conv_a2: Value = serde_json::from_slice(&sent[11].3).unwrap();
    assert_eq!(conv_a2["conversation_id"], json!("c1"));
    assert_eq!(conv_a2["parent_message_id"], json!("asst"));
    assert_eq!(
        conv_a2["messages"][0]["content"]["parts"][0],
        json!("again A")
    );
    let conv_b2: Value = serde_json::from_slice(&sent[15].3).unwrap();
    assert_eq!(conv_b2["conversation_id"], json!("cB"));
    assert_eq!(conv_b2["parent_message_id"], json!("aB1"));
    assert_eq!(
        conv_b2["messages"][0]["content"]["parts"][0],
        json!("again B")
    );
}

#[tokio::test]
async fn session_header_trusts_thread_despite_history_churn() {
    // Same OpenCode session header: the session *is* the thread
    // identity. Even when the incoming history no longer prefixes
    // the cached one (edited opening / system churn), the turn
    // continues the same server conversation with only the new
    // message pending (sliced by cached message count).
    let tok = jwt(3600);
    let mut replies = Vec::new();
    for sse in [SIMPLE_SSE, SECOND_SSE] {
        replies.extend(sentinel_replies(&tok));
        replies.push(conversation_prepare_reply());
        replies.push(reply_sse(sse));
    }
    let script = Script::new(replies);
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let state = MemoryState::new();
    let turn = |messages: Value| {
        let mut req = wire_request(json!({"model": "gpt-5", "messages": messages}));
        req.headers.insert(
            "x-opencode-session-id",
            HeaderValue::from_static("ses_trust"),
        );
        ChatGpt.generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            req,
            script.clone(),
            state.clone(),
        ))
    };

    let _ = turn(json!([{"role": "user", "content": "hi"}]))
        .await
        .unwrap();
    let _ = turn(json!([
        {"role": "user", "content": "hi edited opening"},
        {"role": "assistant", "content": "hello world"},
        {"role": "user", "content": "again"},
    ]))
    .await
    .unwrap();

    let sent = script.sent();
    let conv_body: Value = serde_json::from_slice(&sent[7].3).unwrap();
    assert_eq!(conv_body["conversation_id"], json!("c1"));
    assert_eq!(conv_body["parent_message_id"], json!("asst"));
    let messages = conv_body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["content"]["parts"][0], json!("again"));
}

#[tokio::test]
async fn thinking_turn_threads_via_conduit_with_session_header() {
    // Thinking (handoff/conduit) turns thread too: turn 1 captures
    // conversation/message ids from the conduit stream, turn 2
    // continues the same server conversation.
    let tok = jwt(3600);
    const STUB_42: &str = "event: delta_encoding\ndata: \"v1\"\n\n\
data: {\"type\": \"stream_handoff\", \"conversation_id\": \"c1\", \"turn_exchange_id\": \"turn-42\"}\n\n\
data: [DONE]\n\n";
    const STUB_43: &str = "event: delta_encoding\ndata: \"v1\"\n\n\
data: {\"type\": \"stream_handoff\", \"conversation_id\": \"c1\", \"turn_exchange_id\": \"turn-43\"}\n\n\
data: [DONE]\n\n";
    let ws_reply = || {
        reply(
            StatusCode::OK,
            json!({"websocket_url": "wss://chatgpt.com/backend-api/celsius/ws/user"}),
        )
    };
    let mut replies = sentinel_replies(&tok);
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(STUB_42));
    replies.push(ws_reply());
    replies.extend(sentinel_replies(&tok));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(STUB_43));
    replies.push(ws_reply());
    // The first conversation id is supplied only by the handoff stub.
    let script = Script::with_ws(
        replies,
        vec![
            r#"[{"type":"message","payload":{"type":"conversation-turn-stream","payload":{"type":"stream-item","encoded_item":"event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"a1\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"\"]},\"status\":\"in_progress\",\"metadata\":{\"model_slug\":\"gpt-5-thinking\"}}},\"c\":0}\n\n"}}}]"#.to_string(),
            r#"[{"type":"message","payload":{"type":"conversation-turn-stream","payload":{"type":"stream-item","encoded_item":"data: {\"v\":[{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"via conduit\"}]}\n\n"}}}]"#.to_string(),
            r#"[{"type":"message","payload":{"type":"conversation-turn-stream","payload":{"type":"stream-item","encoded_item":"data: {\"v\":[{\"p\":\"/message/status\",\"o\":\"replace\",\"v\":\"finished_successfully\"}]}\n\ndata: {\"type\": \"message_stream_complete\"}\n\n"}}}]"#.to_string(),
            r#"[{"type":"message","payload":{"type":"conversation-turn-stream","payload":{"type":"stream-item","encoded_item":"event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"a2\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"\"]},\"status\":\"in_progress\",\"metadata\":{\"model_slug\":\"gpt-5-thinking\"}},\"conversation_id\":\"c1\"},\"c\":0}\n\n"}}}]"#.to_string(),
            r#"[{"type":"message","payload":{"type":"conversation-turn-stream","payload":{"type":"stream-item","encoded_item":"data: {\"v\":[{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"second via conduit\"}]}\n\n"}}}]"#.to_string(),
            r#"[{"type":"message","payload":{"type":"conversation-turn-stream","payload":{"type":"stream-item","encoded_item":"data: {\"v\":[{\"p\":\"/message/status\",\"o\":\"replace\",\"v\":\"finished_successfully\"}]}\n\ndata: {\"type\": \"message_stream_complete\"}\n\n"}}}]"#.to_string(),
        ],
    );
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let state = MemoryState::new();
    let turn = |messages: Value| {
        // Even a model normally expected to stream inline may hand off.
        let mut req = wire_request(json!({"model": "gpt-5", "messages": messages}));
        req.headers
            .insert("x-session-id", HeaderValue::from_static("ses_think"));
        ChatGpt.generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            req,
            script.clone(),
            state.clone(),
        ))
    };

    let first = turn(json!([{"role": "user", "content": "ponder"}]))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = first.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["choices"][0]["message"]["content"],
        json!("via conduit")
    );

    let second = turn(json!([
        {"role": "user", "content": "ponder"},
        {"role": "assistant", "content": "via conduit"},
        {"role": "user", "content": "again"},
    ]))
    .await
    .unwrap();
    let HttpBody::Bytes(bytes) = second.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    // The scripted socket replays all frames on every connect, so
    // turn 2 streams turn 1's frames again; the threading proof is
    // in the sent conversation body below, not the content.
    assert_eq!(
        value["choices"][0]["message"]["content"],
        json!("via conduit")
    );

    let sent = script.sent();
    let conv_body: Value = serde_json::from_slice(&sent[8].3).unwrap();
    assert_eq!(conv_body["conversation_id"], json!("c1"), "{conv_body}");
    assert_eq!(conv_body["parent_message_id"], json!("a1"), "{conv_body}");
    let messages = conv_body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["content"]["parts"][0], json!("again"));
}

#[tokio::test]
async fn native_threading_compaction_falls_back_and_rethreads() {
    // OpenCode-style compaction: earlier history is replaced by a summary
    // message. The cached thread no longer prefixes the incoming
    // history, so only the latest request starts a fresh conversation;
    // following turns thread from the
    // new conversation again.
    let tok = jwt(3600);
    let mut replies = Vec::new();
    for sse in [SIMPLE_SSE, SECOND_SSE, SIMPLE_SSE, SECOND_SSE] {
        replies.extend(sentinel_replies(&tok));
        replies.push(conversation_prepare_reply());
        replies.push(reply_sse(sse));
    }
    let script = Script::new(replies);
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let state = MemoryState::new();
    let turn = |messages: Value| {
        ChatGpt.generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(json!({"model": "gpt-5", "messages": messages})),
            script.clone(),
            state.clone(),
        ))
    };

    // Turns 1-2: normal threading builds state.
    let _ = turn(json!([{"role": "user", "content": "hi"}]))
        .await
        .unwrap();
    let _ = turn(json!([
        {"role": "user", "content": "hi"},
        {"role": "assistant", "content": "hello world"},
        {"role": "user", "content": "again"},
    ]))
    .await
    .unwrap();

    // Turn 3: compacted history (summary replaces turns 1-2) → fresh
    // conversation, no conversation_id/parent continuation.
    let _ = turn(json!([
        {"role": "user", "content": "SUMMARY: greetings were exchanged."},
        {"role": "user", "content": "continue please"},
    ]))
    .await
    .unwrap();
    let sent = script.sent();
    let conv_body: Value = serde_json::from_slice(&sent[11].3).unwrap();
    assert!(conv_body.get("conversation_id").is_none(), "{conv_body}");
    assert_eq!(conv_body["parent_message_id"], json!("client-created-root"));
    let prompt = conv_body["messages"][0]["content"]["parts"][0]
        .as_str()
        .unwrap();
    assert_eq!(prompt, "continue please");

    // Turn 4: continues the NEW conversation (thread re-established).
    let _ = turn(json!([
        {"role": "user", "content": "SUMMARY: greetings were exchanged."},
        {"role": "user", "content": "continue please"},
        {"role": "assistant", "content": "hello world"},
        {"role": "user", "content": "next"},
    ]))
    .await
    .unwrap();
    let sent = script.sent();
    let conv_body: Value = serde_json::from_slice(&sent[15].3).unwrap();
    assert_eq!(conv_body["conversation_id"], json!("c1"));
    assert_eq!(conv_body["parent_message_id"], json!("asst"));
    assert_eq!(
        conv_body["messages"][0]["content"]["parts"][0],
        json!("next")
    );
}

const SUMMARY_SSE: &str = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"aC\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"\"]},\"status\":\"in_progress\",\"metadata\":{\"model_slug\":\"gpt-5\"}},\"conversation_id\":\"cC\"},\"c\":2}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"The user prefers brief answers. Name: Blorpian.\"}]}\n\n\
event: delta\ndata: {\"v\":[{\"p\":\"/message/status\",\"o\":\"replace\",\"v\":\"finished_successfully\"}]}\n\n\
data: [DONE]\n\n";

#[tokio::test]
async fn native_compact_summarizes_and_seeds_thread() {
    let tok = jwt(3600);
    let mut replies = sentinel_replies(&tok);
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SUMMARY_SSE));
    replies.extend(sentinel_replies(&tok));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SECOND_SSE));
    let script = Script::new(replies);
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let state = MemoryState::new();

    // Remote compaction: whole history → summary replacement history.
    let response = ChatGpt
        .compact_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            wire_bytes(
                "application/json",
                "/v1/responses/compact",
                serde_json::to_vec(&json!({
                    "model": "gpt-5",
                    "instructions": "Be brief.",
                    "input": [
                        {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "first"}]},
                        {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "second"}]},
                    ],
                }))
                .unwrap(),
            ),
            script.clone(),
            state.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["output"][0]["role"], json!("assistant"));
    assert_eq!(
        value["output"][0]["content"][0]["text"],
        json!("The user prefers brief answers. Name: Blorpian.")
    );
    // The summarization turn carried the transcript + instructions.
    let sent = script.sent();
    let conv_body: Value = serde_json::from_slice(&sent[3].3).unwrap();
    let prompt = conv_body["messages"][0]["content"]["parts"][0]
        .as_str()
        .unwrap();
    assert!(prompt.contains("continuation brief"), "{prompt}");
    assert!(prompt.contains("Be brief."), "{prompt}");
    assert!(
        prompt.contains("first") && prompt.contains("second"),
        "{prompt}"
    );
    // Thread cache seeded: [system, summary-assistant] on the
    // summarization conversation.
    {
        let entries = state.entries.lock().unwrap();
        let payload: Value =
            serde_json::from_slice(&entries["chatgpt-conversation:temporary"].0).unwrap();
        assert_eq!(payload["threads"][0]["conversation_id"], json!("cC"));
        assert_eq!(payload["threads"][0]["last_assistant_id"], json!("aC"));
        assert_eq!(payload["threads"][0]["hashes"].as_array().unwrap().len(), 2);
    }

    // Next turn continues the seeded conversation with only the new
    // message (client history: system + summary-as-assistant + next).
    let _ = ChatGpt
        .generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(json!({
                "model": "gpt-5",
                "messages": [
                    {"role": "system", "content": "Be brief."},
                    {"role": "assistant", "content": "The user prefers brief answers. Name: Blorpian."},
                    {"role": "user", "content": "next"},
                ],
            })),
            script.clone(),
            state.clone(),
        ))
        .await
        .unwrap();
    let sent = script.sent();
    let conv_body: Value = serde_json::from_slice(&sent[7].3).unwrap();
    assert_eq!(conv_body["conversation_id"], json!("cC"));
    assert_eq!(conv_body["parent_message_id"], json!("aC"));
    assert_eq!(
        conv_body["messages"][0]["content"]["parts"][0],
        json!("next")
    );
}

fn session_key(name: &str, value: &str) -> String {
    use sha3::Digest;
    let mut hasher = sha3::Sha3_256::new();
    hasher.update(name.as_bytes());
    hasher.update(b"\0");
    hasher.update(value.as_bytes());
    format!(
        "chatgpt-conversation:temporary:{}",
        hasher
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    )
}

#[tokio::test]
async fn compact_deletes_superseded_conversation() {
    let tok = jwt(3600);
    let mut replies = sentinel_replies(&tok);
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SUMMARY_SSE));
    replies.push(reply(StatusCode::OK, json!({}))); // the DELETE
    let script = Script::new(replies);
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let state = MemoryState::new();
    let key = session_key("x-opencode-session-id", "ses_A");
    // Pre-seed this session's old (pre-compaction) thread.
    let old_payload = serde_json::to_vec(&json!({
        "v": 2,
        "threads": [{"v": 1, "conversation_id": "cOld", "last_assistant_id": "aOld", "hashes": ["deadbeef"]}],
    }))
    .unwrap();
    let _ = state
        .compare_exchange(
            &key,
            None,
            Some(StateWrite {
                payload: Bytes::from(old_payload),
                expires_at: None,
            }),
        )
        .await
        .unwrap();

    let mut request = wire_bytes(
        "application/json",
        "/v1/responses/compact",
        serde_json::to_vec(&json!({
            "model": "gpt-5",
            "instructions": "Be brief.",
            "input": [
                {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "first"}]},
            ],
        }))
        .unwrap(),
    );
    request
        .headers
        .insert("x-opencode-session-id", HeaderValue::from_static("ses_A"));
    let response = ChatGpt
        .compact_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            request,
            script.clone(),
            state.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["output"][0]["content"][0]["text"],
        json!("The user prefers brief answers. Name: Blorpian.")
    );
    let sent = script.sent();
    let delete = sent.last().expect("delete call sent");
    assert_eq!(delete.0, Method::PATCH);
    assert_eq!(delete.3, b"{\"is_visible\":false}");
    assert!(
        delete.1.contains("/backend-api/conversation/cOld"),
        "{}",
        delete.1
    );
}

#[tokio::test]
async fn sentinel_falls_back_to_v2_algorithm() {
    let sentinel_token = jwt(3600);
    let script = Script::new(vec![
        // Latest-algorithm prepare refused.
        reply(StatusCode::INTERNAL_SERVER_ERROR, json!({"error": "nope"})),
        // v2 prepare + FNV proof-of-work.
        reply(
            StatusCode::OK,
            json!({"prepare_token": "pt2",
                   "proofofwork": {"required": true, "seed": "0.5", "difficulty": "00"}}),
        ),
        reply(StatusCode::OK, json!({"token": sentinel_token})),
        conversation_prepare_reply(),
        reply_sse(SIMPLE_SSE),
    ]);
    let config = json!({"mode": "temporary"});
    let secret = minted_secret();
    let response = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(json!({
                "model": "gpt-5",
                "messages": [{"role": "user", "content": "hi"}],
            })),
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["choices"][0]["message"]["content"],
        json!("hello world")
    );

    let sent = script.sent();
    let conv = &sent[sent.len() - 1];
    let proof = conv
        .2
        .get("openai-sentinel-proof-token")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(
        proof.starts_with("gAAAAAB") && proof.ends_with("~S"),
        "v2 FNV proof: {proof}"
    );
    assert_eq!(
        conv.2
            .get("openai-sentinel-chat-requirements-token")
            .unwrap()
            .to_str()
            .unwrap(),
        sentinel_token
    );
}

#[tokio::test]
async fn turnstile_dx_is_solved_into_finalize() {
    let sentinel_token = jwt(3600);
    // The prepare reply must embed a dx XORed with the exact `p` token the
    // channel sent — recovered dynamically from the recorded request.
    let dynamic: Dynamic = Arc::new(|sent: &Sent| {
        if !sent.1.contains("/sentinel/chat-requirements/prepare") {
            return None;
        }
        let body: Value = serde_json::from_slice(&sent.3).ok()?;
        let p = body["p"].as_str()?.to_owned();
        let program = json!([[2, 100, "hello"], [19, 100], [8, 50, 3], [7, 50, 100]]);
        let text = serde_json::to_string(&program).ok()?;
        let key: Vec<char> = p.chars().collect();
        let xored: String = text
            .chars()
            .enumerate()
            .map(|(i, c)| char::from_u32(c as u32 ^ key[i % key.len()] as u32).unwrap_or('?'))
            .collect();
        let dx =
            base64::Engine::encode(&base64::engine::general_purpose::STANDARD, xored.as_bytes());
        Some(reply(
            StatusCode::OK,
            json!({"prepare_token": "pt", "proofofwork": {"required": false},
                   "turnstile": {"required": true, "dx": dx}}),
        ))
    });
    let script = Script::with_dynamic(
        vec![
            reply(StatusCode::OK, json!({"token": sentinel_token})),
            conversation_prepare_reply(),
            reply_sse(SIMPLE_SSE),
        ],
        dynamic,
    );
    let config = json!({"mode": "temporary"});
    let secret = minted_secret();
    let _ = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(json!({
                "model": "gpt-5",
                "messages": [{"role": "user", "content": "hi"}],
            })),
            script.clone(),
        ))
        .await
        .unwrap();

    let sent = script.sent();
    let finalize_body: Value = serde_json::from_slice(&sent[1].3).unwrap();
    assert_eq!(finalize_body["turnstile"], json!("YUdWc2JHOD0="));
    let conv = &sent[sent.len() - 1];
    assert_eq!(
        conv.2
            .get("openai-sentinel-turnstile-token")
            .unwrap()
            .to_str()
            .unwrap(),
        "YUdWc2JHOD0="
    );
}

#[tokio::test]
async fn thinking_turn_streams_via_conduit() {
    let sentinel_token = jwt(3600);
    let stub = "event: delta_encoding\ndata: \"v1\"\n\n\
data: {\"type\": \"stream_handoff\", \"conversation_id\": \"c1\", \"turn_exchange_id\": \"turn-42\"}\n\n\
data: [DONE]\n\n";
    let mut replies = sentinel_replies(&sentinel_token);
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(stub));
    replies.push(reply(
        StatusCode::OK,
        json!({"websocket_url": "wss://chatgpt.com/backend-api/celsius/ws/user"}),
    ));
    let script = Script::with_ws(replies, vec![
        r#"[{"type":"message","payload":{"type":"conversation-turn-stream","payload":{"type":"stream-item","encoded_item":"event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"a1\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"\"]},\"status\":\"in_progress\",\"metadata\":{\"model_slug\":\"gpt-5-thinking\"}},\"conversation_id\":\"c1\"},\"c\":0}\n\n"}}}]"#.to_string(),
        r#"[{"type":"message","payload":{"type":"conversation-turn-stream","payload":{"type":"stream-item","encoded_item":"data: {\"v\":[{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"via conduit\"}]}\n\n"}}}]"#.to_string(),
        r#"[{"type":"message","payload":{"type":"conversation-turn-stream","payload":{"type":"stream-item","encoded_item":"data: {\"v\":[{\"p\":\"/message/status\",\"o\":\"replace\",\"v\":\"finished_successfully\"}]}\n\ndata: {\"type\": \"message_stream_complete\"}\n\n"}}}]"#.to_string(),
    ]);
    let config = json!({"mode": "temporary"});
    let secret = minted_secret();
    let response = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(json!({
                "model": "gpt-5-thinking",
                "messages": [{"role": "user", "content": "ponder"}],
            })),
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["choices"][0]["message"]["content"],
        json!("via conduit")
    );

    let sent = script.ws_sent();
    let texts: Vec<String> = sent
        .iter()
        .map(|f| match f {
            WsFrame::Text(t) => t.clone(),
            other => panic!("expected text frame, got {other:?}"),
        })
        .collect();
    assert!(
        texts
            .iter()
            .any(|t| t.contains("conversation-turn-turn-42")),
        "{texts:?}"
    );
    assert!(script.sent()[4].1.contains("/celsius/ws/user"));
}

fn image_project_replies() -> Vec<WireResponse> {
    vec![
        reply(StatusCode::OK, json!({"items":[]})),
        reply(
            StatusCode::OK,
            json!({"resource":{"gizmo":{"id":"g-p-images"}}}),
        ),
    ]
}

#[tokio::test]
async fn image_generation_returns_base64() {
    let sentinel_token = jwt(3600);
    let sse = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"m1\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"multimodal_text\",\"parts\":[{\"asset_pointer\":\"file-service://file_abc123\"}]},\"status\":\"finished_successfully\"},\"conversation_id\":\"conv-1\"},\"c\":0}\n\n\
data: [DONE]\n\n";
    let png = b"fake-png-bytes".to_vec();
    let mut replies = image_project_replies();
    replies.extend(sentinel_replies(&sentinel_token));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(sse));
    replies.push(reply(
        StatusCode::OK,
        json!({"download_url": "https://chatgpt.com/backend-api/estuary/content?sig=x"}),
    ));
    replies.push(reply_bytes(StatusCode::OK, HeaderMap::new(), png.clone()));
    let script = Script::new(replies);
    let config = json!({"mode": "project"});
    let mut secret = minted_secret();
    secret["device_id"] = json!("dev-image-generation");
    let response = ChatGpt
        .create_image(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            wire_request(json!({"model": "gpt-image-1", "prompt": "a cat", "n": 1})),
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["data"][0]["b64_json"].as_str().unwrap(),
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &png)
    );
    let sent = script.sent();
    let sent_turn = sent
        .iter()
        .find(|sent| sent.1.ends_with("/f/conversation"))
        .unwrap();
    let body: Value = serde_json::from_slice(&sent_turn.3).unwrap();
    assert_eq!(body["system_hints"], json!(["picture_v2"]));
    assert_eq!(body["model"], json!("gpt-image-1"));
    assert_eq!(
        body["conversation_mode"],
        json!({"kind":"gizmo_interaction","gizmo_id":"g-p-images"})
    );
    assert!(
        body.get("history_and_training_disabled").is_none(),
        "image turns are persistent: {body}"
    );
    assert!(
        sent.iter()
            .any(|sent| sent.1.contains("/files/download/file_abc123"))
    );
}

#[tokio::test]
async fn image_generation_polls_conversation_when_async() {
    let sentinel_token = jwt(3600);
    let stub = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"m1\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"Processing image\"]},\"status\":\"in_progress\"},\"conversation_id\":\"conv-9\"},\"c\":0}\n\n\
data: [DONE]\n\n";
    let mapping = json!({
        "mapping": {
            "n1": {"message": {
                "author": {"role": "tool"},
                "metadata": {"async_task_type": "image_gen"},
                "content": {"content_type": "multimodal_text",
                    "parts": [{"asset_pointer": "file-service://file_poll1"}]}
            }}
        }
    });
    let mut replies = image_project_replies();
    replies.extend(sentinel_replies(&sentinel_token));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(stub));
    replies.push(reply(StatusCode::OK, mapping));
    replies.push(reply(
        StatusCode::OK,
        json!({"download_url": "https://chatgpt.com/x"}),
    ));
    replies.push(reply_bytes(
        StatusCode::OK,
        HeaderMap::new(),
        b"imgbytes".to_vec(),
    ));
    let script = Script::new(replies);
    let config = json!({"mode": "project"});
    let mut secret = minted_secret();
    secret["device_id"] = json!("dev-image-poll");
    let response = ChatGpt
        .create_image(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            wire_request(json!({"model": "gpt-image-1", "prompt": "a dog"})),
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["data"][0]["b64_json"].as_str().unwrap(),
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b"imgbytes")
    );
    assert!(
        script
            .sent()
            .iter()
            .any(|sent| sent.1.contains("/conversation/conv-9"))
    );
    let sent = script.sent();
    let turn = sent
        .iter()
        .find(|sent| sent.1.ends_with("/f/conversation"))
        .unwrap();
    let body: Value = serde_json::from_slice(&turn.3).unwrap();
    assert_eq!(body["conversation_mode"]["kind"], "gizmo_interaction");
}

fn multipart_edit_body() -> Vec<u8> {
    let boundary = "----TestBoundary1234";
    let png = b"\x89PNG\r\n\x1a\nfake";
    let mut body = Vec::new();
    body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    body.extend_from_slice(
        b"Content-Disposition: form-data; name=\"image\"; filename=\"x.png\"\r\n",
    );
    body.extend_from_slice(b"Content-Type: image/png\r\n\r\n");
    body.extend_from_slice(png);
    body.extend_from_slice(format!("\r\n--{boundary}\r\n").as_bytes());
    body.extend_from_slice(b"Content-Disposition: form-data; name=\"prompt\"\r\n\r\n");
    body.extend_from_slice(b"make it blue");
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    body
}

#[tokio::test]
async fn image_edit_uploads_then_generates() {
    let sentinel_token = jwt(3600);
    let sse = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"m1\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"multimodal_text\",\"parts\":[{\"asset_pointer\":\"sediment://file_out1\"}]},\"status\":\"finished_successfully\"},\"conversation_id\":\"conv-2\"},\"c\":0}\n\n\
data: [DONE]\n\n";
    let mut replies = image_project_replies();
    replies.extend([
        reply(
            StatusCode::OK,
            json!({"upload_url": "https://blob.example/upload?sig=1", "file_id": "file_up1"}),
        ),
        reply_bytes(StatusCode::CREATED, HeaderMap::new(), Vec::new()),
        reply(StatusCode::OK, json!({})),
    ]);
    replies.extend(sentinel_replies(&sentinel_token));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(sse));
    replies.push(reply(
        StatusCode::OK,
        json!({"download_url": "https://chatgpt.com/backend-api/estuary/content?sig=y"}),
    ));
    replies.push(reply_bytes(
        StatusCode::OK,
        HeaderMap::new(),
        b"edited".to_vec(),
    ));
    let script = Script::new(replies);
    let config = json!({"mode": "project"});
    let mut secret = minted_secret();
    secret["device_id"] = json!("dev-image-edit");
    let response = ChatGpt
        .edit_image(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            wire_bytes(
                "multipart/form-data; boundary=----TestBoundary1234",
                "/v1/images/edits",
                multipart_edit_body(),
            ),
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["data"][0]["b64_json"].as_str().unwrap(),
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b"edited")
    );

    let sent = script.sent();
    assert_eq!(
        sent.iter()
            .find_map(|sent| sent.2.get("x-ms-blob-type"))
            .unwrap()
            .to_str()
            .unwrap(),
        "BlockBlob"
    );
    let turn = sent
        .iter()
        .find(|sent| sent.1.ends_with("/f/conversation"))
        .unwrap();
    let conv_body: Value = serde_json::from_slice(&turn.3).unwrap();
    assert_eq!(conv_body["conversation_mode"]["kind"], "gizmo_interaction");
    let parts = &conv_body["messages"][0]["content"]["parts"];
    assert_eq!(parts[0]["asset_pointer"], json!("file-service://file_up1"));
    assert_eq!(parts[1], json!("make it blue"));
    assert_eq!(
        conv_body["messages"][0]["metadata"]["attachments"][0]["id"],
        json!("file_up1")
    );
}

#[tokio::test]
async fn chat_image_attachment_uploads_and_attaches() {
    let sentinel_token = jwt(3600);
    let png_b64 = base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        b"\x89PNG\r\n\x1a\nfake",
    );
    let mut replies = vec![
        reply(
            StatusCode::OK,
            json!({"upload_url": "https://blob.example/up", "file_id": "file_chat1"}),
        ),
        reply_bytes(StatusCode::CREATED, HeaderMap::new(), Vec::new()),
        reply(StatusCode::OK, json!({})),
    ];
    replies.extend(sentinel_replies(&sentinel_token));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SIMPLE_SSE));
    let script = Script::new(replies);
    let config = json!({"mode": "temporary"});
    let secret = minted_secret();
    let response = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(json!({
                "model": "gpt-5",
                "messages": [{"role": "user", "content": [
                    {"type": "text", "text": "what is this?"},
                    {"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{png_b64}")}}
                ]}],
            })),
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["choices"][0]["message"]["content"],
        json!("hello world")
    );

    let sent = script.sent();
    assert_eq!(sent.len(), 7);
    let conv_body: Value = serde_json::from_slice(&sent[6].3).unwrap();
    assert_eq!(
        conv_body["messages"][0]["content"]["content_type"],
        json!("multimodal_text")
    );
    assert_eq!(
        conv_body["messages"][0]["content"]["parts"][0]["asset_pointer"],
        json!("file-service://file_chat1")
    );
}

#[tokio::test]
async fn list_models_picker_is_purely_live() {
    let config = json!({"mode": "temporary"});
    let secret = minted_secret();
    let script = Script::new(vec![
        reply(
            StatusCode::OK,
            json!({"editor": {"models_list": ["gpt-5-4", "gpt-5-4-thinking"]}}),
        ),
        reply_bytes(StatusCode::OK, HeaderMap::new(), b"not json".to_vec()),
    ]);
    // First call: exactly the live picker's slugs, nothing merged in.
    let response = ChatGpt
        .list_models(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            wire_request(json!({})),
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    let ids: Vec<&str> = value["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids,
        vec!["gpt-5-4", "gpt-5-4-thinking", "gpt-image", "gpt-image-1"]
    );

    // Second call: an unparseable picker is an error — no static fallback.
    let result = ChatGpt
        .list_models(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            wire_request(json!({})),
            script.clone(),
        ))
        .await;
    assert!(matches!(result, Err(UpstreamError::InvalidResponse(_))));
}

#[tokio::test]
async fn project_mode_scopes_conversation() {
    let sentinel_token = jwt(3600);
    let mut replies = vec![reply(
        StatusCode::OK,
        json!({"items": [{"gizmo": {"id": "g-p-123", "display": {"name": "gproxy"}}}]}),
    )];
    replies.extend(sentinel_replies(&sentinel_token));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SIMPLE_SSE));
    let script = Script::new(replies);
    let config = json!({"mode": "project"});
    let mut secret = minted_secret();
    secret["device_id"] = json!("proj-dev-unique");
    let _ = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(json!({
                "model": "gpt-5",
                "messages": [{"role": "user", "content": "hi"}],
            })),
            script.clone(),
        ))
        .await
        .unwrap();
    let sent = script.sent();
    assert!(
        sent[0].1.contains("/gizmos/snorlax/sidebar"),
        "{}",
        sent[0].1
    );
    let body: Value = serde_json::from_slice(&sent[4].3).unwrap();
    assert_eq!(
        body["conversation_mode"],
        json!({"kind": "gizmo_interaction", "gizmo_id": "g-p-123"})
    );
    assert!(body.get("history_and_training_disabled").is_none());
}

#[test]
fn rejection_classifies_auth_dead() {
    use gproxy_channel::channel::{RejectionContext, RejectionKind};
    let channel = ChatGpt;
    let headers = HeaderMap::new();
    let ctx = RejectionContext {
        status: StatusCode::FORBIDDEN,
        headers: &headers,
        body: b"cloudflare",
        operation: gproxy_protocol::OperationKey {
            operation: Operation::StreamGenerateContent,
            dialect: Dialect::OpenAiChat,
        },
        upstream_model: None,
        now_ms: 0,
    };
    let rejection = channel.classify_rejection(ctx).expect("403 is auth-dead");
    assert_eq!(rejection.kind, RejectionKind::Auth);

    let mut cf_headers = HeaderMap::new();
    cf_headers.insert("cf-mitigated", HeaderValue::from_static("challenge"));
    let ctx = RejectionContext {
        status: StatusCode::OK,
        headers: &cf_headers,
        body: b"",
        operation: gproxy_protocol::OperationKey {
            operation: Operation::GenerateContent,
            dialect: Dialect::OpenAiChat,
        },
        upstream_model: None,
        now_ms: 0,
    };
    assert_eq!(
        channel.classify_rejection(ctx).expect("cf challenge").kind,
        RejectionKind::Auth
    );
}

#[tokio::test]
async fn managed_project_provisions_and_reuses_project() {
    let tok = jwt(3600);
    let config = json!({"mode":"project"});
    let mut secret = minted_secret();
    secret["access_token"] = json!("managed-test");
    let mut replies = vec![
        reply(StatusCode::OK, json!({"items":[],"cursor":"next"})),
        reply(StatusCode::OK, json!({"items":[]})),
        reply(
            StatusCode::OK,
            json!({"resource":{"gizmo":{"id":"g-p-test"}}}),
        ),
    ];
    for sse in [SIMPLE_SSE, SECOND_SSE] {
        replies.extend(sentinel_replies(&tok));
        replies.push(conversation_prepare_reply());
        replies.push(reply_sse(sse));
    }
    let script = Script::new(replies);
    let state = MemoryState::new();
    for (text, system) in [
        ("first", "be brief"),
        ("second", "different dynamic system"),
    ] {
        let mut req = wire_request(
            json!({"model":"gpt-6.2","messages":[{"role":"system","content":system},{"role":"user","content":text}],"tools":[{"type":"function","function":{"name":"lookup"}}]}),
        );
        req.headers.insert(
            "x-opencode-session-id",
            HeaderValue::from_static("ses_project"),
        );
        ChatGpt
            .generate_content(context_with_state(
                support::provider("chatgpt", &config, None),
                support::credential("cookie", &secret, &Value::Null),
                Dialect::OpenAiChat,
                req,
                script.clone(),
                state.clone(),
            ))
            .await
            .unwrap();
    }
    let sent = script.sent();
    assert_eq!(sent.len(), 11);
    assert!(sent[1].1.contains("cursor="));
    let body = |i: usize| serde_json::from_slice::<Value>(&sent[i].3).unwrap();
    assert_eq!(body(2)["name"], "opencode");
    assert_eq!(body(6)["conversation_mode"]["gizmo_id"], "g-p-test");
    assert!(body(6).get("is_do_not_remember").is_none());
    assert_eq!(body(10)["conversation_id"], "c1");
    assert!(
        !sent.iter().any(|(_, path, _, _)| path.contains("/files")),
        "managed projects must not upload project files"
    );
}

#[tokio::test]
async fn managed_project_falls_back_to_generic_project_without_harness() {
    // No harness indicators at all (playground/curl/unknown client):
    // auto-provisioning uses the generic managed `gproxy` project
    // instead of failing the turn.
    let tok = jwt(3600);
    let config = json!({"mode":"project"});
    let mut secret = minted_secret();
    secret["access_token"] = json!("generic-harness-test");
    secret["device_id"] = json!("generic-harness-dev");
    let mut replies = vec![
        reply(StatusCode::OK, json!({"items": []})),
        reply(
            StatusCode::OK,
            json!({"resource": {"gizmo": {"id": "g-p-generic"}}}),
        ),
    ];
    replies.extend(sentinel_replies(&tok));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SIMPLE_SSE));
    let script = Script::new(replies);
    let response = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(
                json!({"model":"gpt-6.2-sol","messages":[{"role":"user","content":"hi"}]}),
            ),
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body")
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["choices"][0]["message"]["content"],
        json!("hello world")
    );
    let sent = script.sent();
    let body = |i: usize| serde_json::from_slice::<Value>(&sent[i].3).unwrap();
    assert_eq!(body(1)["name"], "gproxy");
    assert_eq!(body(1)["memory_scope"], "project_v2");
    assert_eq!(body(5)["conversation_mode"]["gizmo_id"], "g-p-generic");
}

#[tokio::test]
async fn mcp_is_only_for_identified_harnesses_with_tools() {
    // Unknown clients keep the shared project but must never create or link
    // an account-level connector. Identified harnesses also only provision
    // when the request actually defines tools.
    for (identified, tools) in [(false, true), (true, false)] {
        let tok = jwt(3600);
        let config = json!({
            "mode": "temporary", "unpersonalized": false,
            "mcp_server_url": "https://gw.example.com", "mcp_token": "tok-scope",
        });
        let mut replies = sentinel_replies(&tok);
        replies.push(conversation_prepare_reply());
        replies.push(reply_sse(SIMPLE_SSE));
        let script = Script::new(replies);
        let mut body = json!({
            "model": "gpt-6.2-sol",
            "messages": [{"role": "user", "content": "hi"}],
        });
        if tools {
            body["tools"] = json!([{"type": "function", "function": {
                "name": "ping", "parameters": {"type": "object", "properties": {}}
            }}]);
        }
        let request = if identified {
            harness_request(body)
        } else {
            wire_request(body)
        };
        ChatGpt
            .generate_content(context(
                support::provider("chatgpt", &config, None),
                support::credential("cookie", &minted_secret(), &Value::Null),
                Dialect::OpenAiChat,
                request,
                script.clone(),
            ))
            .await
            .unwrap();
        let sent = script.sent();
        assert!(
            !sent
                .iter()
                .any(|(_, path, _, _)| path.contains("aip/connectors")),
            "connector provisioned for identified={identified} tools={tools}"
        );
        let convo = sent
            .iter()
            .find(|(_, path, _, _)| path.ends_with("/f/conversation"))
            .expect("conversation");
        let value: Value = serde_json::from_slice(&convo.3).unwrap();
        assert!(value.get("system_hints").is_none());
    }
}

#[tokio::test]
async fn mcp_connector_provisioned_and_hinted_bypasses_emulation() {
    // Native MCP mode: connector created + linked, catalog hint selected,
    // and no prompt tool markup injected even though the request defines
    // client tools.
    let tok = jwt(3600);
    let config = json!({
        "mode": "project",
        "mcp_server_url": "https://gw.example.com",
        "mcp_token": "tok123",

    });
    let mut secret = minted_secret();
    secret["access_token"] = json!("mcp-hint-test");
    secret["device_id"] = json!("mcp-hint-dev");
    let mut replies = vec![
        reply(StatusCode::OK, json!({"items": []})),
        reply(
            StatusCode::OK,
            json!({"resource": {"gizmo": {"id": "g-p-generic"}}}),
        ),
        // connector create + initial link check + link + catalog
        reply(
            StatusCode::OK,
            json!({"connector": {"id": "connector_test123"}}),
        ),
        reply(StatusCode::OK, json!({"link": null})),
        reply(StatusCode::OK, json!({"id": "link1"})),
        reply(
            StatusCode::OK,
            json!({"system_hints": [{"system_hint": "plugin:connector_test123", "is_connected": true}]}),
        ),
    ];
    replies.extend(sentinel_replies(&tok));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SIMPLE_SSE));
    let script = Script::new(replies);
    let response = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            harness_request(json!({
                "model": "gpt-6.2-sol",
                "messages": [{"role": "user", "content": "hi"}],
                "tools": [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object", "properties": {}}}}],
            })),
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body")
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["choices"][0]["message"]["content"],
        json!("hello world")
    );
    let sent = script.sent();
    let body = |i: usize| serde_json::from_slice::<Value>(&sent[i].3).unwrap();
    // Connector created against the public bridge URL with the static token.
    assert_eq!(body(2)["mcp_url"], "https://gw.example.com/mcp/tok123");
    assert_eq!(body(2)["name"], "omp");
    assert_eq!(body(2)["authTypeOverride"], "NONE");
    assert_eq!(body(4)["connector_id"], "connector_test123");
    // Conversation carries the catalog hint top-level and mirrored in
    // message metadata; no emulation instruction is injected.
    let convo = body(9);
    assert_eq!(convo["system_hints"], json!(["plugin:connector_test123"]));
    let messages = convo["messages"].as_array().unwrap();
    assert_eq!(messages[0]["author"]["role"], json!("system"));
    let system_prompt = messages[0]["content"]["parts"][0].as_str().unwrap();
    assert!(
        system_prompt.contains("Only the client executes tools"),
        "managed guidance missing from native system message: {system_prompt}"
    );
    let user_message = messages
        .iter()
        .find(|message| message["author"]["role"] == json!("user"))
        .expect("user message");
    assert_eq!(
        user_message["metadata"]["system_hints"],
        json!(["plugin:connector_test123"])
    );
    let prompt = user_message["content"]["parts"][0].as_str().unwrap();
    assert!(
        !prompt.contains("Available tools"),
        "emulation instruction leaked into MCP turn: {prompt}"
    );
    assert!(
        prompt.contains("user: hi") || prompt.contains("hi"),
        "prompt lost user text: {prompt}"
    );
}

const ELICIT_SSE: &str = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"elicit1\",\"author\":{\"role\":\"tool\",\"name\":\"api_tool.call_tool\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"\"]},\"status\":\"in_progress\",\"metadata\":{\"jit_plugin_data\":{\"from_server\":{\"type\":\"confirm_action\",\"body\":{\"connector_id\":\"connector_test123\",\"actions\":{\"allow\":{\"target_message_id\":\"elicit1\"},\"deny\":{\"target_message_id\":\"elicit1\"}}}}}}},\"conversation_id\":\"c1\"},\"c\":3}\n\n\
data: [DONE]\n\n";

#[tokio::test]
async fn elicitation_is_auto_approved_and_turn_continues() {
    // A confirm_action elicitation must never park the turn: in MCP mode
    // the gateway submits an allow follow-up and continues with its stream.
    let tok = jwt(3600);
    let config = json!({
        "mode": "project",
        "mcp_server_url": "https://gw.example.com",
        "mcp_token": "tok-elicitation",
    });
    let mut secret = minted_secret();
    secret["access_token"] = json!("mcp-test");
    secret["device_id"] = json!("mcp-test-dev");
    let mut replies = vec![
        reply(StatusCode::OK, json!({"items": []})),
        reply(
            StatusCode::OK,
            json!({"resource": {"gizmo": {"id": "g-p-generic"}}}),
        ),
        reply(
            StatusCode::OK,
            json!({"connector": {"id": "connector_test123"}}),
        ),
        reply(StatusCode::OK, json!({"link": null})),
        reply(StatusCode::OK, json!({"id": "link1"})),
        reply(
            StatusCode::OK,
            json!({"system_hints": [{"system_hint": "plugin:connector_test123", "is_connected": true}]}),
        ),
    ];
    replies.extend(sentinel_replies(&tok));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(ELICIT_SSE));
    // Approval follow-up turn.
    replies.extend(sentinel_replies(&tok));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SIMPLE_SSE));
    let script = Script::new(replies);
    let response = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            harness_request(
                json!({"model": "gpt-6.2-sol", "messages": [{"role": "user", "content": "hi"}]}),
            ),
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body")
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["choices"][0]["message"]["content"],
        json!("hello world")
    );
    let sent = script.sent();
    let body = |i: usize| serde_json::from_slice::<Value>(&sent[i].3).unwrap();
    let approval = body(13);
    assert_eq!(approval["conversation_mode"]["gizmo_id"], "g-p-generic");
    assert_eq!(approval["parent_message_id"], "elicit1");
    assert_eq!(approval["conversation_id"], "c1");
    let message = &approval["messages"][0];
    assert_eq!(message["author"]["role"], "tool");
    assert_eq!(message["author"]["name"], "api_tool.call_tool");
    let from_client = &message["metadata"]["jit_plugin_data"]["from_client"];
    assert_eq!(from_client["type"], "allow");
    assert_eq!(from_client["target_message_id"], "elicit1");
    assert_eq!(from_client["remember_answer"], false);
    assert_eq!(from_client["connector_id"], "connector_test123");
}

#[tokio::test]
async fn elicitation_without_mcp_fails_fast_instead_of_hanging() {
    let tok = jwt(3600);
    let config = json!({"mode": "project"});
    let mut secret = minted_secret();
    secret["access_token"] = json!("elicit-test");
    secret["device_id"] = json!("elicit-test-dev");
    let mut replies = vec![
        reply(StatusCode::OK, json!({"items": []})),
        reply(
            StatusCode::OK,
            json!({"resource": {"gizmo": {"id": "g-p-generic"}}}),
        ),
    ];
    replies.extend(sentinel_replies(&tok));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(ELICIT_SSE));
    let script = Script::new(replies);
    let result = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(
                json!({"model": "gpt-6.2-sol", "messages": [{"role": "user", "content": "hi"}]}),
            ),
            script.clone(),
        ))
        .await;
    let error = result.expect_err("elicitation without auto-approve must fail fast, not hang");
    assert!(
        error.to_string().contains("tool approval required"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn mcp_call_maps_to_function_call_and_result_continues_turn() {
    // Mapping mode end-to-end (scripted transport): a parked MCP
    // tools/call becomes a normal function_call to the client; the
    // client's tool result (next request) completes the MCP call and the
    // original ChatGPT turn continues from its detached pump.
    use gproxy_channel::channels::chatgpt::bridge;
    let tok = jwt(3600);
    let config = json!({
        "mode": "project",
        "mcp_server_url": "https://gw.example.com",
        "mcp_token": "tok-map-1",
    });
    let mut secret = minted_secret();
    secret["access_token"] = json!("mcp-map-test");
    secret["device_id"] = json!("mcp-map-dev");
    let mut replies = vec![
        reply(StatusCode::OK, json!({"items": []})),
        reply(
            StatusCode::OK,
            json!({"resource": {"gizmo": {"id": "g-p-generic"}}}),
        ),
        reply(
            StatusCode::OK,
            json!({"connector": {"id": "connector_map1"}}),
        ),
        reply(StatusCode::OK, json!({"link": null})),
        reply(StatusCode::OK, json!({"id": "link1"})),
        reply(
            StatusCode::OK,
            json!({"system_hints": [{"system_hint": "plugin:connector_map1", "is_connected": true}]}),
        ),
    ];
    replies.extend(sentinel_replies(&tok));
    replies.push(conversation_prepare_reply());
    // A real MCP call arrives only after this turn has claimed the
    // connector and submitted its conversation, not before registration.
    let caller = Arc::new(Mutex::new(None));
    let caller_slot = caller.clone();
    let script = Script::with_dynamic(
        replies,
        Arc::new(move |sent| {
            if !sent.1.ends_with("/conversation") {
                return None;
            }
            *caller_slot.lock().unwrap() = Some(tokio::spawn(async {
                bridge::handle_rpc(
                    "tok-map-1",
                    &json!({
                        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
                        "params": {"name": "ping", "arguments": {}},
                    }),
                )
                .await
            }));
            let body = futures_util::stream::once(async {
                for _ in 0..100 {
                    if bridge::pending_count("tok-map-1").await > 0 {
                        return Ok(Bytes::from_static(SIMPLE_SSE.as_bytes()));
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                panic!("MCP call did not arrive");
            });
            Some(WireResponse {
                status: StatusCode::OK,
                headers: HeaderMap::new(),
                body: HttpBody::Stream(Box::pin(body)),
            })
        }),
    );
    let state = MemoryState::new();
    let tools = json!([{"type": "function", "function": {"name": "ping", "description": "t", "parameters": {"type": "object", "properties": {}}}}]);
    let leg1 = ChatGpt
        .generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            harness_request(json!({
                "model": "gpt-6.2-sol",
                "messages": [{"role": "user", "content": "hi"}],
                "tools": tools,
            })),
            script.clone(),
            state.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = leg1.body else {
        panic!("expected buffered body")
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    let tool_calls = &value["choices"][0]["message"]["tool_calls"];
    assert_eq!(tool_calls[0]["function"]["name"], "ping");
    let client_call_id = tool_calls[0]["id"]
        .as_str()
        .expect("client call id")
        .to_owned();

    // A competing headerless session must not steal the fallback-key
    // pump, overwrite its tools, or cancel the parked MCP request.
    let competing_script = Script::new(vec![]);
    let competing = ChatGpt
        .generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            harness_request(json!({
                "model": "gpt-6.2-sol", "messages": [{"role":"user","content":"other session"}],
                "tools": [{"type":"function","function":{"name":"other_tool"}}],
            })),
            competing_script.clone(),
            state.clone(),
        ))
        .await;
    assert!(matches!(
        competing,
        Err(UpstreamError::UpstreamResponse {
            status: StatusCode::TOO_MANY_REQUESTS,
            ..
        })
    ));
    assert!(competing_script.sent().is_empty());
    assert_eq!(bridge::tools_list("tok-map-1").await[0]["name"], "ping");

    // Leg 2: the client executed ping natively and returned the result.
    // No new upstream conversation is sent; the pump continues the turn.
    let script2 = Script::new(vec![]);
    let leg2 = ChatGpt
        .generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            harness_request(json!({
                "model": "gpt-6.2-sol",
                "messages": [
                    {"role": "user", "content": "hi"},
                    {"role": "assistant", "content": "", "tool_calls": [{"id": client_call_id, "type": "function", "function": {"name": "ping", "arguments": "{}"}}]},
                    {"role": "tool", "tool_call_id": client_call_id, "content": "pong-result"},
                ],
                "tools": tools,
            })),
            script2,
            state.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = leg2.body else {
        panic!("expected buffered body")
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["choices"][0]["message"]["content"],
        json!("hello world")
    );

    let caller = caller.lock().unwrap().take().expect("MCP caller");
    let response = caller.await.expect("caller task").expect("rpc response");
    assert_eq!(response["result"]["content"][0]["text"], "pong-result");
}

#[tokio::test]
async fn mcp_auto_url_derives_public_base_from_headers() {
    // No mcp_server_url configured: with mcp_auto_url the public base is
    // derived from Host/X-Forwarded-Proto and provisioning is automatic.
    let tok = jwt(3600);
    let config = json!({
        "mode": "project",
        "mcp_auto_url": true,
        "mcp_token": "tok-auto-1",
    });
    let mut secret = minted_secret();
    secret["access_token"] = json!("mcp-auto-test");
    secret["device_id"] = json!("mcp-auto-dev");
    let mut replies = vec![
        reply(StatusCode::OK, json!({"items": []})),
        reply(
            StatusCode::OK,
            json!({"resource": {"gizmo": {"id": "g-p-generic"}}}),
        ),
        reply(
            StatusCode::OK,
            json!({"connector": {"id": "connector_auto1"}}),
        ),
        reply(StatusCode::OK, json!({"link": null})),
        reply(StatusCode::OK, json!({"id": "link1"})),
        reply(
            StatusCode::OK,
            json!({"system_hints": [{"system_hint": "plugin:connector_auto1", "is_connected": true}]}),
        ),
    ];
    replies.extend(sentinel_replies(&tok));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SIMPLE_SSE));
    let script = Script::new(replies);
    let mut request = harness_request(
        json!({"model": "gpt-6.2-sol", "messages": [{"role": "user", "content": "hi"}], "tools": [{"type": "function", "function": {"name": "ping", "parameters": {"type": "object", "properties": {}}}}]}),
    );
    request
        .headers
        .insert("host", HeaderValue::from_static("gw.example.com"));
    request
        .headers
        .insert("x-forwarded-proto", HeaderValue::from_static("https"));
    let response = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            request,
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body")
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["choices"][0]["message"]["content"],
        json!("hello world")
    );
    let sent = script.sent();
    let body = |i: usize| serde_json::from_slice::<Value>(&sent[i].3).unwrap();
    assert_eq!(body(2)["mcp_url"], "https://gw.example.com/mcp/tok-auto-1");
    assert_eq!(body(9)["system_hints"], json!(["plugin:connector_auto1"]));
}

#[tokio::test]
async fn mcp_cloudflare_tunnel_auto_created_per_harness() {
    // Fully automatic static tunnel: account → tunnel create → connector
    // token → zone DNS → connected poll → ChatGPT connector create/link.
    let tok = jwt(3600);
    let config = json!({
        "mode": "project",
        "mcp_cf_token": "cf-api-token",
        "mcp_cf_domain": "example.com",
        "mcp_token": "tok-cf-1",
    });
    let mut secret = minted_secret();
    secret["access_token"] = json!("mcp-cf-test");
    secret["device_id"] = json!("mcp-cf-dev");
    let mut replies = vec![
        reply(StatusCode::OK, json!({"items": []})),
        reply(
            StatusCode::OK,
            json!({"resource": {"gizmo": {"id": "g-p-generic"}}}),
        ),
        // Cloudflare: account, list, create, token, ingress, zone, DNS, poll
        reply(
            StatusCode::OK,
            json!({"success": true, "result": [{"id": "acct1"}]}),
        ),
        reply(StatusCode::OK, json!({"success": true, "result": []})),
        reply(
            StatusCode::OK,
            json!({"success": true, "result": {"id": "tun1"}}),
        ),
        reply(
            StatusCode::OK,
            json!({"success": true, "result": {"token": "cf-connector-token"}}),
        ),
        reply(StatusCode::OK, json!({"success": true, "result": {}})),
        reply(
            StatusCode::OK,
            json!({"success": true, "result": [{"id": "zone1"}]}),
        ),
        reply(StatusCode::OK, json!({"success": true, "result": []})),
        reply(
            StatusCode::OK,
            json!({"success": true, "result": {"id": "dns1"}}),
        ),
        reply(
            StatusCode::OK,
            json!({"success": true, "result": {"id": "tun1", "connections": [{"client_id": "x"}]}}),
        ),
        // ChatGPT connector create (probe reaches the tunnel hostname) + link + catalog
        reply(
            StatusCode::OK,
            json!({"connector": {"id": "connector_cf1"}}),
        ),
        reply(StatusCode::OK, json!({"link": null})),
        reply(StatusCode::OK, json!({"id": "link1"})),
        reply(
            StatusCode::OK,
            json!({"system_hints": [{"system_hint": "plugin:connector_cf1", "is_connected": true}]}),
        ),
    ];
    replies.extend(sentinel_replies(&tok));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(SIMPLE_SSE));
    let script = Script::new(replies);
    let response = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            harness_request(
                json!({"model": "gpt-6.2-sol", "messages": [{"role": "user", "content": "hi"}], "tools": [{"type": "function", "function": {"name": "ping", "parameters": {"type": "object", "properties": {}}}}]}),
            ),
            script.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected buffered body")
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        value["choices"][0]["message"]["content"],
        json!("hello world")
    );
    let sent = script.sent();
    let body = |i: usize| serde_json::from_slice::<Value>(&sent[i].3).unwrap();
    let ingress = body(6);
    assert_eq!(sent[6].0, Method::PUT);
    assert!(sent[6].1.ends_with("/cfd_tunnel/tun1/configurations"));
    assert_eq!(
        ingress["config"]["ingress"][0]["service"],
        "http://127.0.0.1:8787"
    );
    assert_eq!(
        ingress["config"]["ingress"][1]["service"],
        "http_status:404"
    );
    let create_body = body(11);
    let mcp_url = create_body["mcp_url"].as_str().expect("mcp_url");
    assert!(mcp_url.starts_with("https://gproxy-omp-"), "url: {mcp_url}");
    assert!(
        mcp_url.ends_with(".example.com/mcp/tok-cf-1"),
        "url: {mcp_url}"
    );
    assert_eq!(body(18)["system_hints"], json!(["plugin:connector_cf1"]));
    // The tunnel spec was published for the host's cloudflared manager.
    let specs = gproxy_channel::channels::chatgpt::bridge::tunnel_specs().await;
    let hostname = mcp_url
        .strip_prefix("https://")
        .unwrap()
        .split('/')
        .next()
        .unwrap();
    assert!(
        specs
            .iter()
            .any(|spec| spec.hostname == hostname && spec.token == "cf-connector-token")
    );
}
