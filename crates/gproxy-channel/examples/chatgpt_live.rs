//! Live diagnostic driver for the chatgpt channel against chatgpt.com.
//!
//! Usage:
//!   cargo run -p gproxy-channel --features chatgpt-live --example chatgpt_live \
//!       -- [cookie.json] [stage]
//!
//! `cookie.json` holds a browser-export cookie array, or
//! `{"cookie": "__Secure-next-auth.session-token=…; …"}`
//! (a bare token or a full `Cookie:` header string also work), or an
//! `{"access_token": "…"}` secret. Default path: `./.chatgpt-cookie.json`
//! (gitignored). `stage` is one of `refresh | models | chat | image`
//! (default: all, in that order).
//!
//! Env: `CHATGPT_MODEL` (default `gpt-5`), `CHATGPT_PROMPT`,
//! `CHATGPT_IMAGE_PROMPT`, `CHATGPT_BASE_URL`.
//!
//! Every stage prints a redacted trace (which fields minted, lengths,
//! statuses) so a challenge failure can be diagnosed from scratch:
//! swap algorithms, inspect prepare/finalize answers, adjust headers.

#[cfg(feature = "chatgpt")]
mod mem_state {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, Ordering};

    use gproxy_protocol::{
        capability::{
            CapabilityError, CapabilityFuture, CapabilityLimits, CasResult, StateEntry, StateWrite,
            Version,
        },
        connection::Bytes,
    };
    use gproxy_upstream::UpstreamState;

    #[derive(Default)]
    pub struct MemState {
        pub map: std::sync::Mutex<HashMap<String, (Bytes, Version)>>,
        counter: AtomicU64,
    }
    impl UpstreamState for MemState {
        fn get<'a>(
            &'a self,
            key: &'a str,
        ) -> CapabilityFuture<'a, Result<Option<StateEntry>, CapabilityError>> {
            Box::pin(async move {
                Ok(self
                    .map
                    .lock()
                    .unwrap()
                    .get(key)
                    .map(|(payload, version)| StateEntry {
                        payload: payload.clone(),
                        version: version.clone(),
                        expires_at: None,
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
                let mut map = self.map.lock().unwrap();
                let current = map.get(key).map(|(_, v)| v.clone());
                if current != expected {
                    return Ok(CasResult::Conflict);
                }
                Ok(match replacement {
                    Some(write) => {
                        let version = Version::from_bytes(
                            self.counter
                                .fetch_add(1, Ordering::SeqCst)
                                .to_be_bytes()
                                .to_vec(),
                        );
                        map.insert(key.to_string(), (write.payload, version.clone()));
                        CasResult::Applied(Some(version))
                    }
                    None => {
                        map.remove(key);
                        CasResult::Applied(None)
                    }
                })
            })
        }
        fn limits(&self) -> CapabilityLimits {
            CapabilityLimits {
                operation_total: std::time::Duration::from_secs(1200),
                stream_idle: std::time::Duration::from_secs(300),
                read_bytes: 0,
                write_bytes: 0,
                ws_frame_bytes: 0,
            }
        }
    }
}

#[cfg(feature = "chatgpt")]
fn main() {
    tokio_main();
}

#[cfg(not(feature = "chatgpt"))]
fn main() {
    eprintln!("build with --features chatgpt");
}

#[cfg(feature = "chatgpt")]
#[tokio::main(flavor = "current_thread")]
async fn tokio_main() {
    use std::sync::Arc;

    use futures_util::StreamExt;
    use gproxy_channel::{
        BaseChannel, OutboundClient, channel::OperationContext, channels::chatgpt::ChatGpt,
    };
    use gproxy_client::ClientPool;
    use gproxy_protocol::connection::Bytes;
    use gproxy_protocol::{Dialect, HttpBody, WireRequest};
    use gproxy_upstream::{
        CredentialContext, CredentialRefresh, CredentialView, NoState, ProviderView, UpstreamKind,
    };
    use http::{HeaderMap, HeaderValue, Method};
    use serde_json::{Value, json};

    let args: Vec<String> = std::env::args().collect();
    let path = args
        .get(1)
        .cloned()
        .unwrap_or_else(|| ".chatgpt-cookie.json".into());
    let stage = args.get(2).map(|s| s.as_str()).unwrap_or("all");

    let raw = match std::fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(e) => {
            eprintln!("cannot read cookie file {path}: {e}");
            std::process::exit(2);
        }
    };
    let file_value: Value = match serde_json::from_str(&raw) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("cookie file is not valid JSON: {e}");
            std::process::exit(2);
        }
    };
    let secret: Value = match &file_value {
        Value::Array(cookies) => {
            let pairs: Vec<_> = cookies
                .iter()
                .filter(|cookie| {
                    let domain = cookie["domain"]
                        .as_str()
                        .unwrap_or("")
                        .trim_start_matches('.');
                    domain == "chatgpt.com" || domain.ends_with(".chatgpt.com")
                })
                .filter_map(|cookie| {
                    Some(format!(
                        "{}={}",
                        cookie["name"].as_str()?,
                        cookie["value"].as_str()?
                    ))
                })
                .collect();
            if pairs.is_empty() {
                eprintln!("cookie export has no chatgpt.com cookies");
                std::process::exit(2);
            }
            json!({"cookie":pairs.join("; ")})
        }
        Value::Object(map) if map.contains_key("secret") => map["secret"].clone(),
        Value::Object(_) => file_value.clone(),
        Value::String(s) => json!({"cookie": s}),
        _ => {
            eprintln!("cookie file must be an export array, credential object, or cookie string");
            std::process::exit(2);
        }
    };
    for key in ["cookie", "access_token", "device_id", "build_id"] {
        match secret.get(key).and_then(Value::as_str) {
            Some(v) => println!("input {key}: present (len={})", v.len()),
            None => println!("input {key}: absent"),
        }
    }

    let channel = ChatGpt;
    let conn = channel.default_connection().expect("chatgpt connection");
    println!("connection: {:?}", conn.backend);
    let pool = ClientPool::default();
    let client: Arc<dyn OutboundClient> = match pool.get(&conn).await {
        Ok(client) => client,
        Err(e) => {
            eprintln!("client build failed: {e}");
            std::process::exit(2);
        }
    };

    let base_url = std::env::var("CHATGPT_BASE_URL")
        .ok()
        .filter(|s| !s.is_empty());
    // Unset = channel default (unpersonalized on). `CHATGPT_UNPERSONALIZED=0`
    // reproduces the old personalized behaviour for A/B checks.
    let unpersonalized_env = std::env::var("CHATGPT_UNPERSONALIZED").ok();
    let mut config_obj = serde_json::Map::new();
    // A diagnostic must not create or alter the user's shared projects.
    config_obj.insert("mode".into(), json!("temporary"));
    match unpersonalized_env.as_deref() {
        Some("0") | Some("false") => {
            config_obj.insert("unpersonalized".into(), json!(false));
        }
        Some("1") | Some("true") => {
            config_obj.insert("unpersonalized".into(), json!(true));
        }
        _ => {}
    }
    let config = Value::Object(config_obj);
    let provider = ProviderView {
        id: "live",
        channel: "chatgpt",
        base_url: base_url.as_deref(),
        config: &config,
    };
    let metadata = Value::Null;
    fn make_credential<'a>(secret: &'a Value, metadata: &'a Value) -> CredentialView<'a> {
        CredentialView {
            id: "live",
            provider_id: "live",
            auth_kind: "cookie",
            secret,
            metadata,
            version: 1,
            expires_at_ms: None,
        }
    }
    async fn read_body(body: HttpBody) -> Result<Bytes, String> {
        let limits = gproxy_protocol::codec::CodecLimits {
            max_buffer_bytes: u64::MAX,
            max_value_bytes: u64::MAX,
            max_body_bytes: u64::MAX,
            max_line_bytes: u64::MAX,
            max_part_bytes: u64::MAX,
            max_parts: usize::MAX,
        };
        gproxy_protocol::codec::read_http_body(body, limits)
            .await
            .map_err(|e| e.to_string())
    }

    // ---- stage: refresh (cookie exchange + warmup) ----
    let refreshed = match channel
        .refresh(CredentialContext {
            provider,
            credential: make_credential(&secret, &metadata),
            client: &*client,
        })
        .await
    {
        Ok(update) => {
            println!("refresh: ok, expires_at_ms={:?}", update.expires_at_ms);
            for key in [
                "access_token",
                "cookie",
                "device_id",
                "cf_bm",
                "cf_bm_expires_at_ms",
                "build_id",
                "chat_req_token",
                "proof_token",
            ] {
                match update.secret.get(key) {
                    Some(Value::String(s)) => {
                        println!("  secret {key}: present (len={})", s.len())
                    }
                    Some(v) => println!("  secret {key}: {v}"),
                    None => println!("  secret {key}: absent"),
                }
            }
            if let Some(meta) = &update.metadata {
                println!("  metadata: {meta}");
            }
            update.secret
        }
        Err(e) => {
            println!("refresh: FAILED: {e}");
            if let gproxy_upstream::UpstreamError::UpstreamResponse { status, body } = &e {
                println!(
                    "  status={status} body={}",
                    String::from_utf8_lossy(body)
                        .chars()
                        .take(400)
                        .collect::<String>()
                );
            }
            if stage == "refresh" || stage == "all" {
                std::process::exit(1);
            }
            secret.clone()
        }
    };

    let credential = make_credential(&refreshed, &metadata);
    let run = |name: &str| stage == "all" || stage == name;

    let mut headers = HeaderMap::new();
    headers.insert("content-type", HeaderValue::from_static("application/json"));
    let wire = |path: &str, body: Value| WireRequest {
        method: Method::POST,
        path: path.into(),
        query: None,
        headers: headers.clone(),
        body: HttpBody::Bytes(Bytes::from(serde_json::to_vec(&body).unwrap())),
    };
    let context = |dialect: Dialect, request: WireRequest| OperationContext {
        provider,
        credential,
        dialect,
        request,
        client: client.clone(),
        state: Arc::new(NoState::default()),
        instance_id: Arc::from("chatgpt-live"),
        endpoint_override: None,
    };

    // ---- stage: models ----
    if run("models") {
        match channel
            .list_models(context(Dialect::OpenAi, wire("/v1/models", json!({}))))
            .await
        {
            Ok(response) => {
                let body = read_body(response.body).await.unwrap_or_default();
                let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let ids: Vec<String> = value["data"]
                    .as_array()
                    .map(|data| {
                        data.iter()
                            .filter_map(|m| m["id"].as_str().map(str::to_owned))
                            .collect()
                    })
                    .unwrap_or_default();
                println!(
                    "models: ok ({}), first: {:?}",
                    ids.len(),
                    &ids[..ids.len().min(8)]
                );
            }
            Err(e) => {
                println!("models: FAILED: {e}");
            }
        }
    }

    // ---- stage: chat (streaming) ----
    if run("chat") {
        let model = std::env::var("CHATGPT_MODEL").unwrap_or_else(|_| "gpt-5".into());
        let prompt = std::env::var("CHATGPT_PROMPT").unwrap_or_else(|_| {
            "Say hello in one short sentence and include the word pineapple.".into()
        });
        let mut chat_body =
            json!({"model": model, "messages": [{"role": "user", "content": prompt}]});
        if let Ok(effort) = std::env::var("CHATGPT_THINKING_EFFORT")
            && !effort.is_empty()
        {
            chat_body["thinking_effort"] = json!(effort);
        }
        match channel
            .stream_generate_content(context(
                Dialect::OpenAiChat,
                wire("/v1/chat/completions", chat_body),
            ))
            .await
        {
            Ok(response) => {
                println!("chat: status={}", response.status);
                let HttpBody::Stream(mut stream) = response.body else {
                    println!("chat: expected streaming body");
                    std::process::exit(1);
                };
                let mut text = String::new();
                let mut reasoning = String::new();
                let mut saw_tool_call = false;
                let mut chunk_model: Option<String> = None;
                while let Some(item) = stream.next().await {
                    match item {
                        Ok(bytes) => {
                            let chunk = String::from_utf8_lossy(&bytes);
                            for line in chunk.lines() {
                                if let Some(data) = line.strip_prefix("data: ")
                                    && let Ok(v) = serde_json::from_str::<Value>(data)
                                    && let Some(d) = v.pointer("/choices/0/delta")
                                {
                                    if let Some(s) = d["content"].as_str() {
                                        text.push_str(s);
                                    }
                                    if let Some(s) = d["reasoning_content"].as_str() {
                                        reasoning.push_str(s);
                                    }
                                    if chunk_model.is_none()
                                        && let Some(m) = v["model"].as_str()
                                    {
                                        chunk_model = Some(m.to_string());
                                    }
                                    if let Some(calls) = d.get("tool_calls") {
                                        saw_tool_call = true;
                                        println!("chat: tool_calls delta: {calls}");
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            println!("chat: stream error: {e}");
                            break;
                        }
                    }
                }
                println!("chat: chunk model={chunk_model:?}");
                println!("chat: reasoning ({} chars): {}", reasoning.len(), reasoning);
                println!("chat: content ({} chars): {}", text.len(), text);
                if text.is_empty() && !saw_tool_call {
                    println!(
                        "chat: FAILED (empty content — see sentinel/conversation errors above)"
                    );
                    std::process::exit(1);
                }
            }
            Err(e) => {
                println!("chat: FAILED: {e}");
                if let gproxy_upstream::UpstreamError::UpstreamResponse { status, body } = &e {
                    println!(
                        "  status={status} body={}",
                        String::from_utf8_lossy(body)
                            .chars()
                            .take(600)
                            .collect::<String>()
                    );
                }
                std::process::exit(1);
            }
        }
    }

    // ---- stage: edit (image edit via multipart upload) ----
    if run("edit") {
        use base64::Engine as _;
        let png = base64::engine::general_purpose::STANDARD
            .decode("iVBORw0KGgoAAAANSUhEUgAAAEAAAABACAIAAAAlC+aJAAAAeUlEQVR4nO3PQQkAMAzAwMqpfz0TMxF7HINABFzm7H7dcEEDWtCAFjSgBQ1oQQNa0IAWNKAFDWhBA1rQgBY0oAUNaEEDWtCAFjSgBQ1oQQNa0IAWNKAFDWhBA1rQgBY0oAUNaEEDWtCAFjSgBQ1oQQNa0IAWNKAFj13zk8EPp8weQAAAAABJRU5ErkJggg==")
            .expect("embedded png");
        let prompt = std::env::var("CHATGPT_EDIT_PROMPT")
            .unwrap_or_else(|_| "turn the background into a light blue gradient".into());
        let boundary = "----gproxyLiveBoundary";
        let mut body: Vec<u8> = Vec::new();
        let part = |body: &mut Vec<u8>,
                    name: &str,
                    filename: Option<&str>,
                    ctype: Option<&str>,
                    bytes: &[u8]| {
            body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
            let disposition = match filename {
                Some(f) => {
                    format!("Content-Disposition: form-data; name=\"{name}\"; filename=\"{f}\"\r\n")
                }
                None => format!("Content-Disposition: form-data; name=\"{name}\"\r\n"),
            };
            body.extend_from_slice(disposition.as_bytes());
            if let Some(ct) = ctype {
                body.extend_from_slice(format!("Content-Type: {ct}\r\n").as_bytes());
            }
            body.extend_from_slice(b"\r\n");
            body.extend_from_slice(bytes);
            body.extend_from_slice(b"\r\n");
        };
        part(&mut body, "model", None, None, b"gpt-5");
        part(&mut body, "prompt", None, None, prompt.as_bytes());
        part(
            &mut body,
            "image",
            Some("image.png"),
            Some("image/png"),
            &png,
        );
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
        let mut edit_headers = HeaderMap::new();
        edit_headers.insert(
            "content-type",
            HeaderValue::from_str(&format!("multipart/form-data; boundary={boundary}")).unwrap(),
        );
        let request = WireRequest {
            method: Method::POST,
            path: "/v1/images/edits".into(),
            query: None,
            headers: edit_headers,
            body: HttpBody::Bytes(Bytes::from(body)),
        };
        match channel.edit_image(context(Dialect::OpenAi, request)).await {
            Ok(response) => {
                let body = read_body(response.body).await.unwrap_or_default();
                let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let count = value["data"].as_array().map(|d| d.len()).unwrap_or(0);
                let b64_len = value["data"][0]["b64_json"]
                    .as_str()
                    .map(|s| s.len())
                    .unwrap_or(0);
                println!("edit: ok, {count} item(s), first b64 len={b64_len}");
                if count == 0 {
                    std::process::exit(1);
                }
            }
            Err(e) => {
                println!("edit: FAILED: {e}");
                if let gproxy_upstream::UpstreamError::UpstreamResponse { status, body } = &e {
                    println!(
                        "  status={status} body={}",
                        String::from_utf8_lossy(body)
                            .chars()
                            .take(600)
                            .collect::<String>()
                    );
                }
                std::process::exit(1);
            }
        }
    }

    // ---- stage: image ----
    if run("image") {
        let prompt = std::env::var("CHATGPT_IMAGE_PROMPT")
            .unwrap_or_else(|_| "a simple red circle on a white background".into());
        let image_model =
            std::env::var("CHATGPT_IMAGE_MODEL").unwrap_or_else(|_| "gpt-image-1".into());
        match channel
            .create_image(context(
                Dialect::OpenAi,
                wire(
                    "/v1/images/generations",
                    json!({"model": image_model, "prompt": prompt, "n": 1}),
                ),
            ))
            .await
        {
            Ok(response) => {
                let body = read_body(response.body).await.unwrap_or_default();
                let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let count = value["data"].as_array().map(|d| d.len()).unwrap_or(0);
                let b64_len = value["data"][0]["b64_json"]
                    .as_str()
                    .map(|s| s.len())
                    .unwrap_or(0);
                println!("image: ok, {count} item(s), first b64 len={b64_len}");
                if count == 0 {
                    std::process::exit(1);
                }
            }
            Err(e) => {
                println!("image: FAILED: {e}");
                if let gproxy_upstream::UpstreamError::UpstreamResponse { status, body } = &e {
                    println!(
                        "  status={status} body={}",
                        String::from_utf8_lossy(body)
                            .chars()
                            .take(600)
                            .collect::<String>()
                    );
                }
                std::process::exit(1);
            }
        }
    }

    // ---- stage: compact (remote compaction) ----
    if run("compact") {
        use crate::mem_state::MemState;
        use gproxy_upstream::UpstreamState;

        let cstate_mem = Arc::new(MemState::default());
        let cstate: Arc<dyn UpstreamState> = cstate_mem.clone();
        let cconfig = json!({"mode": "temporary"});
        let cprovider = ProviderView {
            id: "live",
            channel: "chatgpt",
            base_url: base_url.as_deref(),
            config: &cconfig,
        };
        let ccredential = make_credential(&refreshed, &metadata);
        let cctx = |dialect: Dialect, mut request: WireRequest| {
            request
                .headers
                .insert("x-session-id", HeaderValue::from_static("ses_livecompact"));
            OperationContext {
                provider: cprovider,
                credential: ccredential,
                dialect,
                request,
                client: client.clone(),
                state: cstate.clone(),
                instance_id: Arc::from("chatgpt-live"),
                endpoint_override: None,
            }
        };
        let dump_threads = |label: &str| {
            let map = cstate_mem.map.lock().unwrap();
            for (k, (payload, _)) in map.iter() {
                let v: Value = serde_json::from_slice(payload).unwrap_or(Value::Null);
                let convs: Vec<String> = v["threads"]
                    .as_array()
                    .map(|ts| {
                        ts.iter()
                            .filter_map(|t| t["conversation_id"].as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                println!(
                    "compact {label}: key={} convs={convs:?}",
                    &k[..k.len().min(44)]
                );
            }
        };

        // Pre-compaction turn creates the conversation compaction will
        // supersede (and delete).
        match channel
            .generate_content(cctx(
                Dialect::OpenAiChat,
                wire(
                    "/v1/chat/completions",
                    json!({"model": "gpt-5", "messages": [{"role": "user", "content": "Hi, my name is Zorblaxian and I like trains. Acknowledge briefly."}]}),
                ),
            ))
            .await
        {
            Ok(response) => {
                let body = read_body(response.body).await.unwrap_or_default();
                let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                println!("compact pre-turn: {}", value["choices"][0]["message"]["content"].as_str().unwrap_or_default());
            }
            Err(e) => {
                println!("compact pre-turn: FAILED: {e}");
                std::process::exit(1);
            }
        }
        dump_threads("after pre-turn");

        match channel
            .compact_content(cctx(
                Dialect::OpenAi,
                wire(
                    "/v1/responses/compact",
                    json!({
                        "model": "gpt-5",
                        "instructions": "Be brief.",
                        "input": [
                            {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Hi, my name is Zorblaxian and I like trains."}]},
                            {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Noted, Zorblaxian — trains it is."}]},
                            {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Remember that."}]},
                        ],
                    }),
                ),
            ))
            .await
        {
            Ok(response) => {
                let body = read_body(response.body).await.unwrap_or_default();
                let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let summary = value["output"][0]["content"][0]["text"]
                    .as_str()
                    .unwrap_or_default();
                println!("compact: ok, summary: {summary}");
                if summary.is_empty() {
                    std::process::exit(1);
                }
            }
            Err(e) => {
                println!("compact: FAILED: {e}");
                if let gproxy_upstream::UpstreamError::UpstreamResponse { status, body } = &e {
                    println!(
                        "  status={status} body={}",
                        String::from_utf8_lossy(body).chars().take(600).collect::<String>()
                    );
                }
                std::process::exit(1);
            }
        }
        dump_threads("after compact");
    }

    // ---- stage: thread (native conversation continuation + rewind) ----
    if run("thread") {
        use crate::mem_state::MemState;
        use gproxy_upstream::UpstreamState;
        let tconfig = json!({"mode": "temporary"});
        let tprovider = ProviderView {
            id: "live",
            channel: "chatgpt",
            base_url: base_url.as_deref(),
            config: &tconfig,
        };
        let tstate: Arc<dyn UpstreamState> = Arc::new(MemState::default());
        let tcredential = make_credential(&refreshed, &metadata);
        let ask = |messages: Value| {
            let request = wire(
                "/v1/chat/completions",
                json!({"model": "gpt-5", "messages": messages}),
            );
            OperationContext {
                provider: tprovider,
                credential: tcredential,
                dialect: Dialect::OpenAiChat,
                request,
                client: client.clone(),
                state: tstate.clone(),
                instance_id: Arc::from("chatgpt-live"),
                endpoint_override: None,
            }
        };
        let answer_of = |body: Bytes| -> String {
            let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            value["choices"][0]["message"]["content"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        };

        // Turn 1: fresh conversation establishes the thread.
        let r1 = channel
            .generate_content(ask(json!([
                {"role": "user", "content": "My name is Zorblaxian. Acknowledge briefly."}
            ])))
            .await;
        let a1 = match r1 {
            Ok(response) => {
                let body = read_body(response.body).await.unwrap_or_default();
                let text = answer_of(body);
                println!("thread turn1: {text}");
                text
            }
            Err(e) => {
                println!("thread turn1: FAILED: {e}");
                std::process::exit(1);
            }
        };
        // Turn 2: clean continuation — only the new message is sent.
        let r2 = channel
            .generate_content(ask(json!([
                {"role": "user", "content": "My name is Zorblaxian. Acknowledge briefly."},
                {"role": "assistant", "content": a1},
                {"role": "user", "content": "What is my name?"}
            ])))
            .await;
        match r2 {
            Ok(response) => {
                let body = read_body(response.body).await.unwrap_or_default();
                println!("thread turn2: {}", answer_of(body));
            }
            Err(e) => {
                println!("thread turn2: FAILED: {e}");
                std::process::exit(1);
            }
        }
        // Interleaved second agent on the same credential: its own
        // conversation must not disturb agent A's thread.
        let b1 = match channel
            .generate_content(ask(json!([
                {"role": "user", "content": "My name is Krelq. Acknowledge briefly."}
            ])))
            .await
        {
            Ok(response) => {
                let body = read_body(response.body).await.unwrap_or_default();
                let text = answer_of(body);
                println!("thread B turn1: {text}");
                text
            }
            Err(e) => {
                println!("thread B turn1: FAILED: {e}");
                std::process::exit(1);
            }
        };
        match channel
            .generate_content(ask(json!([
                {"role": "user", "content": "My name is Krelq. Acknowledge briefly."},
                {"role": "assistant", "content": b1},
                {"role": "user", "content": "What is my name?"}
            ])))
            .await
        {
            Ok(response) => {
                let body = read_body(response.body).await.unwrap_or_default();
                println!("thread B turn2: {}", answer_of(body));
            }
            Err(e) => {
                println!("thread B turn2: FAILED: {e}");
                std::process::exit(1);
            }
        }

        // Turn 3: edited first message (rewind) — fresh conversation
        // carrying the edited history.
        let r3 = channel
            .generate_content(ask(json!([
                {"role": "user", "content": "My name is Blorpian. Acknowledge briefly."},
                {"role": "assistant", "content": a1},
                {"role": "user", "content": "What is my name?"}
            ])))
            .await;
        match r3 {
            Ok(response) => {
                let body = read_body(response.body).await.unwrap_or_default();
                println!("thread turn3 (edited): {}", answer_of(body));
            }
            Err(e) => {
                println!("thread turn3: FAILED: {e}");
                std::process::exit(1);
            }
        }

        // Turn 4: compacted history (summary + new question as
        // consecutive user messages) — fresh conversation carrying the
        // summary; the model must answer from the summary alone.
        let r4 = channel
            .generate_content(ask(json!([
                {"role": "user", "content": "SUMMARY: The user's name is Blorpian (they corrected it earlier); greetings were exchanged."},
                {"role": "user", "content": "Based only on the summary, what is my name?"}
            ])))
            .await;
        match r4 {
            Ok(response) => {
                let body = read_body(response.body).await.unwrap_or_default();
                println!("thread turn4 (compacted): {}", answer_of(body));
            }
            Err(e) => {
                println!("thread turn4: FAILED: {e}");
                std::process::exit(1);
            }
        }
    }

    println!("done");
}
