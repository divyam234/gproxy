// Keep the scripted Web transport and credential/state fixtures identical to
// the Chat tests. This module is included there so the whole public-channel
// path is tested, not a standalone protocol conversion.
use super::*;

fn web_replies(sse: &'static str) -> Vec<WireResponse> {
    let mut replies = sentinel_replies(&jwt(3600));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(sse));
    replies
}

fn responses_request(body: Value, session: Option<&str>) -> WireRequest {
    let mut request = wire_request(body);
    request.path = "/v1/responses".into();
    if let Some(session) = session {
        request.headers.insert(
            "x-opencode-session-id",
            HeaderValue::from_str(session).unwrap(),
        );
    }
    request
}

fn harness_responses_request(mut request: WireRequest) -> WireRequest {
    request
        .headers
        .insert("x-gproxy-harness", HeaderValue::from_static("omp"));
    request
}

async fn run(
    body: Value,
    state: Arc<MemoryState>,
    script: Arc<Script>,
    session: Option<&str>,
) -> Result<Value, UpstreamError> {
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let response = ChatGpt
        .generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            responses_request(body, session),
            script,
            state,
        ))
        .await?;
    let HttpBody::Bytes(bytes) = response.body else {
        panic!("expected JSON")
    };
    Ok(serde_json::from_slice(&bytes).unwrap())
}

fn web_body(script: &Script) -> Value {
    let sent = script.sent();
    let request = sent
        .iter()
        .find(|sent| sent.1.ends_with("/f/conversation"))
        .unwrap();
    serde_json::from_slice(&request.3).unwrap()
}

const SECOND: &str = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"asst2\",\"author\":{\"role\":\"assistant\"},\"channel\":\"final\",\"content\":{\"content_type\":\"text\",\"parts\":[\"second reply\"]},\"status\":\"in_progress\"},\"conversation_id\":\"c1\"},\"c\":1}\n\n\
event: delta\ndata: {\"p\":\"/message/status\",\"o\":\"replace\",\"v\":\"finished_successfully\",\"c\":1}\n\n\
data: [DONE]\n\n";

#[tokio::test]
async fn native_responses_links_continue_and_branch_without_local_history() {
    let state = MemoryState::new();
    let first = run(
        json!({"model":"gpt-6.2-sol","input":"first"}),
        state.clone(),
        Script::new(web_replies(SIMPLE_SSE)),
        Some("same-session"),
    )
    .await
    .unwrap();
    assert_eq!(first["object"], "response");
    assert_eq!(first["status"], "completed");
    assert_eq!(first["output"][0]["content"][0]["text"], "hello world");
    let second_script = Script::new(web_replies(SECOND));
    let second = run(
        json!({
            "model":"gpt-6.2-sol","previous_response_id":first["id"],"input":"second",
        }),
        state.clone(),
        second_script.clone(),
        Some("same-session"),
    )
    .await
    .unwrap();
    assert_ne!(first["id"], second["id"]);
    assert_eq!(web_body(&second_script)["conversation_id"], "c1");
    assert_eq!(web_body(&second_script)["parent_message_id"], "asst");
    assert_eq!(
        web_body(&second_script)["messages"][0]["content"]["parts"][0],
        "second"
    );
    // Fork from response 1 after response 2 completed. Session identity must
    // not redirect the fork to the newest parent ("asst2").
    let fork_script = Script::new(web_replies(SECOND));
    run(
        json!({"model":"gpt-6.2-sol","previous_response_id":first["id"],"input":"fork"}),
        state.clone(),
        fork_script.clone(),
        Some("same-session"),
    )
    .await
    .unwrap();
    assert_eq!(web_body(&fork_script)["parent_message_id"], "asst");
    let entries = state.entries.lock().unwrap();
    assert_eq!(
        entries
            .keys()
            .filter(|key| key.starts_with("chatgpt-response:"))
            .count(),
        3
    );
    for (_, (payload, _, _)) in entries
        .iter()
        .filter(|(key, _)| key.starts_with("chatgpt-response:"))
    {
        let link: Value = serde_json::from_slice(payload).unwrap();
        assert!(link.get("input").is_none());
        assert!(link.get("output").is_none());
        assert!(link.get("hashes").is_none());
        assert_eq!(link["conversation_id"], "c1");
    }
}

#[tokio::test]
async fn native_responses_missing_parent_does_not_start_a_fresh_chat() {
    let state = MemoryState::new();
    for previous in [json!("resp_missing"), json!(""), json!(42)] {
        let script = Script::new(vec![]);
        let result = run(
            json!({
                "model":"gpt-6.2-sol","previous_response_id":previous,"input":"continue",
            }),
            state.clone(),
            script.clone(),
            None,
        )
        .await;
        assert!(matches!(result, Err(UpstreamError::InvalidRequest(_))));
        assert!(script.sent().is_empty());
    }
}

#[tokio::test]
async fn native_responses_deleted_web_conversation_is_not_recreated() {
    let state = MemoryState::new();
    let first = run(
        json!({"model":"gpt-6.2-sol","input":"hello"}),
        state.clone(),
        Script::new(web_replies(SIMPLE_SSE)),
        None,
    )
    .await
    .unwrap();
    let mut replies = sentinel_replies(&jwt(3600));
    replies.push(conversation_prepare_reply());
    replies.push(reply(
        StatusCode::NOT_FOUND,
        json!({"detail":"Conversation not found"}),
    ));
    let script = Script::new(replies);
    let result = run(
        json!({"model":"gpt-6.2-sol","input":"continue","previous_response_id":first["id"]}),
        state,
        script.clone(),
        None,
    )
    .await;
    assert!(matches!(result, Err(UpstreamError::InvalidRequest(_))));
    assert_eq!(
        script
            .sent()
            .iter()
            .filter(|sent| sent.1.ends_with("/f/conversation"))
            .count(),
        1
    );
}

#[tokio::test]
async fn native_responses_stream_has_typed_lifecycle_and_saved_parent() {
    let state = MemoryState::new();
    let mut replies = sentinel_replies(&jwt(3600));
    replies.push(conversation_prepare_reply());
    // Split the Web SSE stream at every byte, including Unicode sequences.
    let unicode = SIMPLE_SSE
        .replace("hello", "héllo")
        .replace(" world", " 🌍");
    replies.push(WireResponse {
        status: StatusCode::OK,
        headers: HeaderMap::new(),
        body: HttpBody::Stream(Box::pin(futures_util::stream::iter(
            unicode
                .into_bytes()
                .into_iter()
                .map(|byte| Ok(Bytes::from(vec![byte]))),
        ))),
    });
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let response = ChatGpt
        .stream_generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            responses_request(
                json!({"model":"gpt-6.2-sol","input":"hello","stream":true}),
                None,
            ),
            Script::new(replies),
            state.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(response.headers["content-type"], "text/event-stream");
    let HttpBody::Stream(mut stream) = response.body else {
        panic!("expected SSE")
    };
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        bytes.extend_from_slice(&chunk.unwrap());
    }
    let text = String::from_utf8(bytes).unwrap();
    let events: Vec<Value> = text
        .lines()
        .filter_map(|line| {
            line.strip_prefix("data: ")
                .map(|data| serde_json::from_str(data).unwrap())
        })
        .collect();
    for event in &events {
        serde_json::from_value::<gproxy_protocol::wire::openai::responses::stream::StreamEvent>(
            event.clone(),
        )
        .unwrap();
    }
    assert_eq!(events.first().unwrap()["type"], "response.created");
    let final_event = events.last().unwrap();
    assert_eq!(final_event["type"], "response.completed");
    assert_eq!(
        final_event["response"]["output"][0]["content"][0]["text"],
        "héllo 🌍"
    );
    assert_eq!(final_event["response"]["id"], events[0]["response"]["id"]);
    assert!(!text.contains("[DONE]"));
    let script = Script::new(web_replies(SECOND));
    run(json!({"model":"gpt-6.2-sol","input":"again","previous_response_id":final_event["response"]["id"]}),
        state, script.clone(), None).await.unwrap();
    assert_eq!(web_body(&script)["parent_message_id"], "asst");
}

#[tokio::test]
async fn native_responses_replays_stateless_tool_history_as_context() {
    // A client-managed transcript can carry completed function_call and
    // function_call_output pairs. Those are context, not a live
    // continuation, and must be flattened into the new conversation.
    let script = Script::new(web_replies(SIMPLE_SSE));
    let response = run(
        json!({
            "model":"gpt-6.2-sol",
            "input":[
                {"role":"user","content":"run it"},
                {"type":"function_call","call_id":"call_1","name":"bash","arguments":"{}"},
                {"type":"function_call_output","call_id":"call_1","output":"OMP_OK"},
                {"role":"user","content":"done"},
            ],
        }),
        MemoryState::new(),
        script.clone(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(response["status"], "completed");
    let body = web_body(&script);
    let messages = body["messages"].as_array().unwrap();
    assert!(
        messages.iter().any(|m| m["content"]["parts"][0]
            .as_str()
            .is_some_and(|text| text.contains("tool result: OMP_OK"))),
        "tool result missing from flattened history: {body}"
    );
}

#[tokio::test]
async fn native_responses_does_not_save_a_truncated_web_stream() {
    let partial = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"partial\",\"author\":{\"role\":\"assistant\"},\"channel\":\"final\",\"content\":{\"content_type\":\"text\",\"parts\":[\"unfinished\"]},\"status\":\"in_progress\"},\"conversation_id\":\"c1\"},\"c\":1}\n\n";
    let state = MemoryState::new();
    let result = run(
        json!({"model":"gpt-6.2-sol","input":"hello"}),
        state.clone(),
        Script::new(web_replies(partial)),
        None,
    )
    .await;
    assert!(result.is_err());
    assert!(state.entries.lock().unwrap().is_empty());
}

async fn decoded(response: WireResponse) -> Value {
    match response.body {
        HttpBody::Bytes(bytes) => serde_json::from_slice(&bytes).unwrap(),
        HttpBody::Stream(mut stream) => {
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.next().await {
                bytes.extend_from_slice(&chunk.unwrap());
            }
            String::from_utf8(bytes)
                .unwrap()
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .map(|data| serde_json::from_str::<Value>(data).unwrap())
                .find(|event| event["type"] == "response.completed")
                .expect("completed event")["response"]
                .clone()
        }
    }
}

#[tokio::test]
async fn native_responses_detached_tool_session_survives_pump_loss() {
    use gproxy_channel::channels::chatgpt::bridge;
    let token = "native-response-durable-session";
    let session = "durable-session";
    let config = json!({
        "mode":"temporary","unpersonalized":false,
        "mcp_server_url":"https://gw.example.com","mcp_token":token,
    });
    let mut secret = minted_secret();
    secret["device_id"] = json!(token);
    let tools = json!([{"type":"function","name":"ping",
        "parameters":{"type":"object","properties":{"n":{"type":"integer"}}}}]);
    let callers = Arc::new(Mutex::new(Vec::new()));
    let callers_slot = callers.clone();
    let mut replies = vec![
        reply(StatusCode::OK, json!({"connector":{"id":token}})),
        reply(StatusCode::OK, json!({"link":null})),
        reply(StatusCode::OK, json!({"id":"native-link"})),
        reply(
            StatusCode::OK,
            json!({"system_hints":[{"system_hint":format!("plugin:{token}")}]}),
        ),
    ];
    replies.extend(sentinel_replies(&jwt(3600)));
    replies.push(conversation_prepare_reply());
    let script = Script::with_dynamic(
        replies,
        Arc::new(move |sent| {
            if !sent.1.ends_with("/f/conversation") {
                return None;
            }
            let callers = callers_slot.clone();
            let parked = futures_util::stream::once(async move {
                callers.lock().unwrap().push(tokio::spawn(async move {
                    bridge::handle_rpc(
                        token,
                        &json!({
                            "jsonrpc":"2.0","id":1,"method":"tools/call",
                            "params":{"name":"ping","arguments":{"n":1}},
                        }),
                    )
                    .await
                    .unwrap()
                }));
                for _ in 0..100 {
                    if bridge::pending_count(token).await == 1 {
                        return Ok(Bytes::from_static(b": tool parked\n\n"));
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                panic!("MCP call did not arrive");
            });
            // Conversation id arrives before any assistant message id. The
            // detach path must persist the session binding without a final
            // message id so a later retry can still resolve the conversation.
            let prefix = b"event: delta_encoding\ndata: \"v1\"\n\ndata: {\"type\":\"conversation_id\",\"conversation_id\":\"c1\"}\n\n";
            Some(WireResponse {
                status: StatusCode::OK,
                headers: HeaderMap::new(),
                body: HttpBody::Stream(Box::pin(
                    futures_util::stream::iter([Ok(Bytes::from_static(prefix))])
                        .chain(parked)
                        .chain(futures_util::stream::iter([Ok(Bytes::from_static(
                            SIMPLE_SSE.as_bytes(),
                        ))])),
                )),
            })
        }),
    );
    let state = MemoryState::new();
    let first = decoded(
        ChatGpt
            .stream_generate_content(context_with_state(
                support::provider("chatgpt", &config, None),
                support::credential("cookie", &secret, &Value::Null),
                Dialect::OpenAi,
                harness_responses_request(responses_request(
                    json!({
                        "model":"gpt-6.2-sol","input":"use tool","tools":tools,"stream":true,
                    }),
                    Some(session),
                )),
                script,
                state.clone(),
            ))
            .await
            .unwrap(),
    )
    .await;
    let call = first["output"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "function_call")
        .unwrap()
        .clone();
    assert!(
        state
            .entries
            .lock()
            .unwrap()
            .keys()
            .any(|key| key.ends_with("-active")),
        "detach must persist the session conversation binding"
    );

    // Simulate the live pump being consumed/lost, cleaning up its parked MCP
    // call so the retry behaves like a fresh client request on the same session.
    let pump_key = {
        let entries = state.entries.lock().unwrap();
        let (_, (payload, _, _)) = entries
            .iter()
            .find(|(key, _)| key.starts_with("chatgpt-response:"))
            .unwrap();
        serde_json::from_slice::<Value>(payload).unwrap()["pump_key"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let pump = bridge::take_pump(token, &pump_key)
        .await
        .expect("live pump");
    for mcp_id in pump.call_map_snapshot().await.into_values() {
        assert!(bridge::complete_call(token, &mcp_id, Err("simulated pump loss".into())).await);
    }
    drop(pump);
    for task in std::mem::take(&mut *callers.lock().unwrap()) {
        assert_eq!(task.await.unwrap()["result"]["isError"], true);
    }

    // Retry on the same session without previous_response_id. The active
    // binding has no message id, so GProxy resolves the conversation tail and
    // sends the pending turn to c1; it must not start a new chat.
    let mut retry_replies = vec![reply(
        StatusCode::OK,
        json!({
            "current_node":"node-1",
            "mapping":{"node-1":{"id":"node-1","message":{
                "id":"asst-current-1","author":{"role":"assistant"},"create_time":1.0
            }}}
        }),
    )];
    retry_replies.extend(sentinel_replies(&jwt(3600)));
    retry_replies.push(conversation_prepare_reply());
    retry_replies.push(reply_sse(SIMPLE_SSE));
    let retry_script = Script::new(retry_replies);
    let retry = decoded(
        ChatGpt
            .stream_generate_content(context_with_state(
                support::provider("chatgpt", &config, None),
                support::credential("cookie", &secret, &Value::Null),
                Dialect::OpenAi,
                harness_responses_request(responses_request(
                    json!({
                        "model":"gpt-6.2-sol",
                        "input":[
                            {"role":"user","content":"use tool"},
                            call.clone(),
                            {
                                "type":"function_call_output",
                                "call_id":call["call_id"].clone(),
                                "output":"pong",
                            },
                        ],
                        "tools":tools,"stream":true,
                    }),
                    Some(session),
                )),
                retry_script.clone(),
                state.clone(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(retry["status"], "completed");
    let sent = retry_script.sent();
    let conversations: Vec<_> = sent
        .iter()
        .filter(|sent| sent.1.ends_with("/f/conversation"))
        .collect();
    assert_eq!(conversations.len(), 1, "retry must issue one Web turn");
    let body: Value = serde_json::from_slice(&conversations[0].3).unwrap();
    assert_eq!(body["conversation_id"], "c1");
    assert_eq!(body["parent_message_id"], "asst-current-1");
    assert!(
        body["messages"].to_string().contains("tool result: pong"),
        "pending tool result missing from the continued conversation: {body}"
    );
}

#[tokio::test]
async fn native_responses_harness_continuation_without_binding_never_opens_new_chat() {
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let script = Script::new(vec![]);
    let result = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            harness_responses_request(responses_request(
                json!({
                    "model":"gpt-6.2-sol",
                    "input":[
                        {"role":"user","content":"first"},
                        {"role":"assistant","content":"answer"},
                        {"role":"user","content":"retry"},
                    ],
                }),
                Some("missing-session-binding"),
            )),
            script.clone(),
        ))
        .await;
    assert!(matches!(result, Err(UpstreamError::InvalidRequest(_))));
    assert!(script.sent().is_empty());
}

#[tokio::test]
async fn native_responses_parallel_tools_round_trip_across_both_surfaces() {
    use gproxy_channel::channels::chatgpt::bridge;
    for (token, first_streamed, stored) in [
        ("native-response-tools-buffered", false, true),
        ("native-response-tools-streamed", true, true),
        ("native-response-tools-stateless", true, false),
        ("native-response-tools-lost", false, true),
    ] {
        let config = json!({
            "mode":"temporary","unpersonalized":false,
            "mcp_server_url":"https://gw.example.com","mcp_token":token,
        });
        let mut secret = minted_secret();
        secret["device_id"] = json!(token);
        let tools = json!([{"type":"function","name":"ping",
            "parameters":{"type":"object","properties":{"n":{"type":"integer"}}}}]);
        let callers = Arc::new(Mutex::new(Vec::new()));
        let callers_slot = callers.clone();
        let mut replies = vec![
            reply(StatusCode::OK, json!({"connector":{"id":token}})),
            reply(StatusCode::OK, json!({"link":null})),
            reply(StatusCode::OK, json!({"id":"native-link"})),
            reply(
                StatusCode::OK,
                json!({"system_hints":[{"system_hint":format!("plugin:{token}")}]}),
            ),
        ];
        replies.extend(sentinel_replies(&jwt(3600)));
        replies.push(conversation_prepare_reply());
        let script = Script::with_dynamic(
            replies,
            Arc::new(move |sent| {
                if !sent.1.ends_with("/f/conversation") {
                    return None;
                }
                let prefix = first_streamed.then(|| Ok(Bytes::from_static(
                b"event: delta_encoding\ndata: \"v1\"\n\nevent: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"before-tools\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"working\"]},\"status\":\"in_progress\"},\"conversation_id\":\"c1\"},\"c\":1}\n\n",
            )));
                let callers = callers_slot.clone();
                let parked = futures_util::stream::once(async move {
                    for n in 0..2 {
                        callers.lock().unwrap().push(tokio::spawn(async move {
                            bridge::handle_rpc(
                                token,
                                &json!({
                                    "jsonrpc":"2.0","id":n,"method":"tools/call",
                                    "params":{"name":"ping","arguments":{"n":n}},
                                }),
                            )
                            .await
                            .unwrap()
                        }));
                    }
                    for _ in 0..100 {
                        if bridge::pending_count(token).await == 2 {
                            return Ok(Bytes::from_static(b": tools parked\n\n"));
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    panic!("parallel MCP calls did not arrive");
                });
                Some(WireResponse {
                    status: StatusCode::OK,
                    headers: HeaderMap::new(),
                    body: HttpBody::Stream(Box::pin(
                        futures_util::stream::iter(prefix).chain(parked).chain(
                            futures_util::stream::iter([Ok(Bytes::from_static(
                                SIMPLE_SSE.as_bytes(),
                            ))]),
                        ),
                    )),
                })
            }),
        );
        let state = MemoryState::new();
        let ctx = context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            harness_responses_request(responses_request(
                json!({
                    "model":"gpt-6.2-sol","input":"use both tools","tools":tools,"stream":first_streamed,
                }),
                None,
            )),
            script,
            state.clone(),
        );
        let first = decoded(if first_streamed {
            ChatGpt.stream_generate_content(ctx).await.unwrap()
        } else {
            ChatGpt.generate_content(ctx).await.unwrap()
        })
        .await;
        let calls: Vec<&Value> = first["output"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["type"] == "function_call")
            .collect();
        assert_eq!(calls.len(), 2);
        assert_ne!(calls[0]["call_id"], calls[1]["call_id"]);
        // A wrong call ID must not take or cancel the live pump.
        let wrong_script = Script::new(vec![]);
        let wrong = ChatGpt.generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null), Dialect::OpenAi,
            responses_request(json!({
                "model":"gpt-6.2-sol","previous_response_id":if stored { first["id"].clone() } else { Value::Null },
                "input":[{"type":"function_call_output","call_id":"call_wrong","output":"wrong"}],
                "tools":tools,
            }), None), wrong_script.clone(), state.clone(),
        )).await;
        assert!(wrong.is_err());
        assert!(wrong_script.sent().is_empty());
        assert_eq!(bridge::waiting_calls(token).await.len(), 2);

        let outputs: Vec<Value> = calls
            .iter()
            .rev()
            .map(|call| {
                assert_eq!(call["name"], "ping");
                let args: Value =
                    serde_json::from_str(call["arguments"].as_str().unwrap()).unwrap();
                json!({"type":"function_call_output","call_id":call["call_id"],
                "output":format!("pong-{}", args["n"])})
            })
            .collect();
        let partial_script = Script::new(vec![]);
        let partial = ChatGpt.generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null), Dialect::OpenAi,
            responses_request(json!({
                "model":"gpt-6.2-sol","previous_response_id":if stored { first["id"].clone() } else { Value::Null },
                "input":[outputs[0]],"tools":tools,
            }), None), partial_script.clone(), state.clone(),
        )).await;
        assert!(partial.is_err());
        assert!(partial_script.sent().is_empty());
        assert_eq!(
            bridge::waiting_calls(token).await.len(),
            2,
            "partial results must not cancel calls"
        );
        if token.ends_with("-lost") {
            let pump_key = {
                let entries = state.entries.lock().unwrap();
                let (_, (payload, _, _)) = entries
                    .iter()
                    .find(|(key, _)| key.starts_with("chatgpt-response:"))
                    .unwrap();
                serde_json::from_slice::<Value>(payload).unwrap()["pump_key"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            };
            drop(
                bridge::take_pump(token, &pump_key)
                    .await
                    .expect("live pump"),
            );
            let lost_script = Script::new(vec![]);
            let lost = ChatGpt
                .generate_content(context_with_state(
                    support::provider("chatgpt", &config, None),
                    support::credential("cookie", &secret, &Value::Null),
                    Dialect::OpenAi,
                    responses_request(
                        json!({
                            "model":"gpt-6.2-sol","previous_response_id":first["id"],
                            "input":outputs,"tools":tools,
                        }),
                        None,
                    ),
                    lost_script.clone(),
                    state.clone(),
                ))
                .await;
            assert!(lost.is_err());
            assert!(lost_script.sent().is_empty());
            let tasks = std::mem::take(&mut *callers.lock().unwrap());
            for task in tasks {
                assert_eq!(task.await.unwrap()["result"]["isError"], true);
            }
            continue;
        }
        let mut input = outputs.clone();
        if !stored {
            input = vec![json!({"role":"user","content":"use both tools"})];
            input.extend(first["output"].as_array().unwrap().iter().cloned());
            input.extend(outputs.clone());
        }
        let script2 = Script::new(vec![]);
        let ctx = context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            responses_request(
                json!({
                    "model":"gpt-6.2-sol","previous_response_id":if stored { first["id"].clone() } else { Value::Null },
                    "input":input,"tools":tools,"stream":!first_streamed,
                }),
                None,
            ),
            script2.clone(),
            state.clone(),
        );
        let second = decoded(if first_streamed {
            ChatGpt.generate_content(ctx).await.unwrap()
        } else {
            ChatGpt.stream_generate_content(ctx).await.unwrap()
        })
        .await;
        assert_eq!(second["output"][0]["content"][0]["text"], "hello world");
        assert_ne!(first["id"], second["id"]);
        assert!(
            script2.sent().is_empty(),
            "tool results must resume the original Web turn"
        );
        let tasks = std::mem::take(&mut *callers.lock().unwrap());
        for task in tasks {
            let rpc = task.await.unwrap();
            let expected = format!("pong-{}", rpc["id"]);
            assert_eq!(rpc["result"]["content"][0]["text"], expected);
        }
        // Replaying a completed result is not another tool execution.
        let replay_script = Script::new(vec![]);
        let replay = ChatGpt.generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null), Dialect::OpenAi,
            responses_request(json!({
                "model":"gpt-6.2-sol","previous_response_id":if stored { second["id"].clone() } else { Value::Null },
                "input":outputs,"tools":tools,
            }), None), replay_script.clone(), state.clone(),
        )).await;
        assert!(replay.is_err());
        assert!(replay_script.sent().is_empty());
    }
}

#[tokio::test]
async fn native_responses_expired_and_corrupt_links_fail_before_network() {
    for corrupt in [false, true] {
        let state = MemoryState::new();
        let first = run(
            json!({"model":"gpt-6.2-sol","input":"hello"}),
            state.clone(),
            Script::new(web_replies(SIMPLE_SSE)),
            None,
        )
        .await
        .unwrap();
        {
            let mut entries = state.entries.lock().unwrap();
            let (_, entry) = entries
                .iter_mut()
                .find(|(key, _)| key.starts_with("chatgpt-response:"))
                .unwrap();
            if corrupt {
                entry.0 = Bytes::from_static(b"{\"conversation_id\":null}");
            } else {
                entry.2 = Some(SystemTime::UNIX_EPOCH);
            }
        }
        let script = Script::new(vec![]);
        let result = run(
            json!({"model":"gpt-6.2-sol","input":"continue","previous_response_id":first["id"]}),
            state,
            script.clone(),
            None,
        )
        .await;
        assert!(result.is_err());
        assert!(script.sent().is_empty());
    }
}

#[tokio::test]
async fn native_responses_manual_history_resumes_but_edits_do_not_inherit_the_wrong_chat() {
    let state = MemoryState::new();
    run(
        json!({"model":"gpt-6.2-sol","input":"remember A"}),
        state.clone(),
        Script::new(web_replies(SIMPLE_SSE)),
        Some("manual"),
    )
    .await
    .unwrap();
    let script = Script::new(web_replies(SECOND));
    run(
        json!({"model":"gpt-6.2-sol","input":[
            {"role":"user","content":"remember A"},
            {"role":"assistant","content":"hello world"},
            {"role":"user","content":"continue"},
        ]}),
        state.clone(),
        script.clone(),
        Some("manual"),
    )
    .await
    .unwrap();
    assert_eq!(web_body(&script)["conversation_id"], "c1");
    assert_eq!(web_body(&script)["parent_message_id"], "asst");
    assert_eq!(web_body(&script)["messages"].as_array().unwrap().len(), 1);
    let edited = Script::new(vec![]);
    let result = run(
        json!({"model":"gpt-6.2-sol","input":[
            {"role":"user","content":"remember B instead"},
            {"role":"assistant","content":"hello world"},
            {"role":"user","content":"continue"},
        ]}),
        state,
        edited.clone(),
        Some("manual"),
    )
    .await;
    assert!(matches!(result, Err(UpstreamError::InvalidRequest(_))));
    assert!(edited.sent().is_empty());
}

#[tokio::test]
async fn native_responses_accepts_unenforceable_client_defaults() {
    // OMP sends these on every Responses request. They are accepted for
    // compatibility but never forwarded as if the Web runtime honored them.
    let script = Script::new(web_replies(SIMPLE_SSE));
    let response = run(
        json!({
            "model":"gpt-6.2-sol",
            "input":"hello",
            "max_output_tokens":128000,
            "include":["reasoning.encrypted_content"],
        }),
        MemoryState::new(),
        script.clone(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(response["status"], "completed");
    let body = web_body(&script);
    assert!(body.get("max_output_tokens").is_none());
    assert!(body.get("include").is_none());
}

#[tokio::test]
async fn native_responses_unsupported_controls_and_duplicate_results_fail_before_network() {
    for field in [
        json!({"temperature":0.2}),
        json!({"parallel_tool_calls":false}),
        json!({"tool_choice":"required"}),
        json!({"text":{"format":{"type":"json_schema","name":"x","schema":{"type":"object"}}}}),
        json!({"conversation":"conv_123"}),
        json!({"tools":[{"type":"function","name":"missing_connector","parameters":{"type":"object"}}]}),
        json!({"input":[
            {"type":"function_call_output","call_id":"call_duplicate","output":"a"},
            {"type":"function_call_output","call_id":"call_duplicate","output":"b"},
        ]}),
    ] {
        let mut body = json!({"model":"gpt-6.2-sol","input":"hello"});
        body.as_object_mut()
            .unwrap()
            .extend(field.as_object().unwrap().clone());
        let script = Script::new(vec![]);
        let result = run(body, MemoryState::new(), script.clone(), None).await;
        assert!(result.is_err());
        assert!(script.sent().is_empty());
    }
}

#[tokio::test]
async fn native_responses_stream_failure_emits_error_not_completed() {
    let prefix = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"partial\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"partial\"]},\"status\":\"in_progress\"},\"conversation_id\":\"c1\"},\"c\":1}\n\n";
    let state = MemoryState::new();
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let response = ChatGpt
        .stream_generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            responses_request(
                json!({"model":"gpt-6.2-sol","input":"hello","stream":true}),
                None,
            ),
            Script::new(web_replies(prefix)),
            state.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Stream(mut stream) = response.body else {
        panic!("expected stream")
    };
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        bytes.extend_from_slice(&chunk.unwrap());
    }
    let text = String::from_utf8(bytes).unwrap();
    let events: Vec<Value> = text
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(|data| serde_json::from_str(data).unwrap())
        .collect();
    assert_eq!(events.last().unwrap()["type"], "error");
    for event in &events {
        serde_json::from_value::<gproxy_protocol::wire::openai::responses::stream::StreamEvent>(
            event.clone(),
        )
        .unwrap();
        assert_ne!(event["type"], "response.completed");
    }
    assert!(state.entries.lock().unwrap().is_empty());
}

#[tokio::test]
async fn native_responses_cancellation_does_not_save_a_partial_parent() {
    let prefix = "event: delta_encoding\ndata: \"v1\"\n\n\
event: delta\ndata: {\"p\":\"\",\"o\":\"add\",\"v\":{\"message\":{\"id\":\"partial\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"partial\"]},\"status\":\"in_progress\"},\"conversation_id\":\"c1\"},\"c\":1}\n\n";
    let mut replies = sentinel_replies(&jwt(3600));
    replies.push(conversation_prepare_reply());
    replies.push(WireResponse {
        status: StatusCode::OK,
        headers: HeaderMap::new(),
        body: HttpBody::Stream(Box::pin(
            futures_util::stream::iter([Ok(Bytes::from_static(prefix.as_bytes()))])
                .chain(futures_util::stream::pending()),
        )),
    });
    let state = MemoryState::new();
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let response = ChatGpt
        .stream_generate_content(context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            responses_request(
                json!({"model":"gpt-6.2-sol","input":"hello","stream":true}),
                None,
            ),
            Script::new(replies),
            state.clone(),
        ))
        .await
        .unwrap();
    let HttpBody::Stream(mut stream) = response.body else {
        panic!("expected stream")
    };
    let first = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        std::str::from_utf8(&first)
            .unwrap()
            .contains("response.created")
    );
    drop(stream);
    assert!(state.entries.lock().unwrap().is_empty());
}

#[tokio::test]
async fn native_responses_failed_state_write_is_not_reported_as_success() {
    struct RejectWrites;
    impl UpstreamState for RejectWrites {
        fn get<'a>(
            &'a self,
            _: &'a str,
        ) -> CapabilityFuture<'a, Result<Option<StateEntry>, CapabilityError>> {
            Box::pin(async { Ok(None) })
        }
        fn compare_exchange<'a>(
            &'a self,
            _: &'a str,
            _: Option<Version>,
            _: Option<StateWrite>,
        ) -> CapabilityFuture<'a, Result<CasResult, CapabilityError>> {
            Box::pin(async {
                Err(CapabilityError::new(
                    gproxy_protocol::capability::CapabilityErrorKind::Storage,
                    gproxy_protocol::capability::CapabilityErrorStage::Start,
                    "state unavailable",
                ))
            })
        }
        fn limits(&self) -> CapabilityLimits {
            MemoryState::new().limits()
        }
    }
    let config = json!({"mode": "temporary", "unpersonalized": false});
    let secret = minted_secret();
    let mut ctx = context(
        support::provider("chatgpt", &config, None),
        support::credential("cookie", &secret, &Value::Null),
        Dialect::OpenAi,
        responses_request(json!({"model":"gpt-6.2-sol","input":"hello"}), None),
        Script::new(web_replies(SIMPLE_SSE)),
    );
    ctx.state = Arc::new(RejectWrites);
    let result = ChatGpt.generate_content(ctx).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn native_responses_thinking_conduit_preserves_reasoning_and_final_parent() {
    for streaming in [false, true] {
        let stub = "event: delta_encoding\ndata: \"v1\"\n\n\
data: {\"type\":\"stream_handoff\",\"conversation_id\":\"c1\",\"turn_exchange_id\":\"native-thinking\"}\n\n\
data: [DONE]\n\n";
        let mut replies = web_replies(stub);
        replies.push(reply(
            StatusCode::OK,
            json!({
                "websocket_url":"wss://chatgpt.com/backend-api/celsius/ws/user",
            }),
        ));
        let encoded = REASONING_SSE.replace(
            "data: [DONE]\n\n",
            "data: {\"type\":\"message_stream_complete\"}\n\n",
        );
        let script = Script::with_ws(
            replies,
            vec![
                json!([{
                    "type":"message","payload":{"type":"conversation-turn-stream","payload":{
                        "type":"stream-item","encoded_item":encoded,
                    }},
                }])
                .to_string(),
            ],
        );
        let config = json!({"mode": "temporary", "unpersonalized": false});
        let secret = minted_secret();
        let state = MemoryState::new();
        let ctx = context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            responses_request(
                json!({
                    "model":"gpt-5-thinking","input":"think carefully","stream":streaming,
                    "reasoning":{"effort":"high"},
                }),
                None,
            ),
            script,
            state.clone(),
        );
        let response = decoded(if streaming {
            ChatGpt.stream_generate_content(ctx).await.unwrap()
        } else {
            ChatGpt.generate_content(ctx).await.unwrap()
        })
        .await;
        assert_eq!(response["status"], "completed");
        let output = response["output"].as_array().unwrap();
        let answer = output
            .iter()
            .find(|item| item["type"] == "message")
            .unwrap();
        let reasoning = output
            .iter()
            .find(|item| item["type"] == "reasoning")
            .unwrap();
        assert_eq!(answer["content"][0]["text"], "answer");
        assert!(reasoning.to_string().contains("let me think"));
        let next_script = Script::new(web_replies(SECOND));
        run(
            json!({
                "model":"gpt-5-thinking","input":"continue","previous_response_id":response["id"],
            }),
            state,
            next_script.clone(),
            None,
        )
        .await
        .unwrap();
        // Continue from the final assistant, never the earlier "think" item.
        assert_eq!(web_body(&next_script)["parent_message_id"], "asst");
    }
}
