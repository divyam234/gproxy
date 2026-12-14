use super::*;
use gproxy_channel::channels::chatgpt::bridge;

#[tokio::test]
async fn late_sse_handoff_preserves_implicit_channels_and_deduplicates_replay() {
    let root = "event: delta\ndata: {\"v\":{\"message\":{\"id\":\"resume-answer\",\"author\":{\"role\":\"assistant\"},\"recipient\":\"all\",\"status\":\"in_progress\",\"content\":{\"content_type\":\"text\",\"parts\":[\"\"]}}}}\n\n";
    let prefix = "event: delta\ndata: {\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"Raft elects a leader\"}\n\n";
    for replay in [false, true] {
        for (responses, streaming) in [(false, false), (true, false), (true, true)] {
            let token = if replay {
                "data: {\"type\":\"resume_conversation_token\",\"conversation_id\":\"resume-c\",\"kind\":\"topic\",\"token\":\"resume-secret\"}\n\n"
            } else {
                ""
            };
            let handoff = if replay {
                json!({"type":"stream_handoff","conversation_id":"resume-c","turn_exchange_id":"resume-turn","options":[{"type":"resume_sse_endpoint"}]})
            } else {
                json!({"type":"stream_handoff","conversation_id":"resume-c"})
            };
            let initial = format!(
                "event: delta_encoding\ndata: \"v1\"\n\n{token}{root}{prefix}data: {handoff}\n\ndata: [DONE]\n\n"
            );
            let catchup = if replay {
                format!("{root}{prefix}")
            } else {
                String::new()
            };
            let resumed = format!(
                "event: delta_encoding\ndata: \"v1\"\n\n{catchup}event: delta\ndata: {{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\" with randomized timeouts.\"}}\n\ndata: {{\"type\":\"message_stream_complete\",\"conversation_id\":\"resume-c\"}}\n\ndata: [DONE]\n\n"
            );
            let mut replies = sentinel_replies(&jwt(3600));
            replies.push(conversation_prepare_reply());
            replies.push(reply_sse(Box::leak(initial.into_boxed_str())));
            replies.push(reply_sse(Box::leak(resumed.into_boxed_str())));
            let script = Script::new(replies);
            let response = ChatGpt.generate_content(context(
                support::provider("chatgpt", &json!({"mode":"temporary"}), None),
                support::credential("cookie", &minted_secret(), &Value::Null),
                if responses { Dialect::OpenAi } else { Dialect::OpenAiChat },
                wire_request(if responses {
                    json!({"model":"gpt-5-thinking","stream":streaming,"input":"explain raft"})
                } else {
                    json!({"model":"gpt-5-thinking","stream":streaming,"messages":[{"role":"user","content":"explain raft"}]})
                }),
                script.clone(),
            )).await.unwrap();
            assert_eq!(
                content(&decode(response, responses).await, responses),
                "Raft elects a leader with randomized timeouts.",
                "replay={replay} responses={responses} streaming={streaming}"
            );
            let requests = script.sent();
            let resume = requests
                .iter()
                .find(|sent| sent.1.ends_with("/f/conversation/resume"))
                .unwrap();
            assert_eq!(resume.0, Method::POST);
            if replay {
                assert_eq!(resume.2["x-conduit-token"], "resume-secret");
            } else {
                assert!(!resume.2.contains_key("x-conduit-token"));
            }
            let body: Value = serde_json::from_slice(&resume.3).unwrap();
            assert_eq!(
                body,
                json!({"conversation_id":"resume-c","offset":if replay {5} else {4}})
            );
        }
    }
}

struct Web {
    step: usize,
    token: &'static str,
    calls: Vec<tokio::task::JoinHandle<Value>>,
    results: Arc<Mutex<Vec<Value>>>,
}

#[tokio::test]
async fn invalid_resume_identity_or_replay_never_becomes_a_successful_answer() {
    let root = "data: {\"v\":{\"message\":{\"id\":\"a\",\"author\":{\"role\":\"assistant\"},\"content\":{\"content_type\":\"text\",\"parts\":[\"\"]}}}}\n\n";
    let initial = format!(
        "{root}data: {{\"p\":\"/message/content/parts/0\",\"o\":\"append\",\"v\":\"prefix\"}}\n\ndata: {{\"type\":\"stream_handoff\",\"conversation_id\":\"one\"}}\n\n"
    );
    for resumed in [
        "data: {\"type\":\"message_stream_complete\",\"conversation_id\":\"other\"}\n\n".to_owned(),
        format!("{root}data: {{\"v\":\"changed replay\"}}\n\n"),
        root.to_owned(), // replay EOF before the delivered prefix is caught up
    ] {
        let mut replies = sentinel_replies(&jwt(3600));
        replies.push(conversation_prepare_reply());
        replies.push(reply_sse(Box::leak(initial.clone().into_boxed_str())));
        replies.push(reply_sse(Box::leak(resumed.into_boxed_str())));
        let result = ChatGpt.generate_content(context(
            support::provider("chatgpt", &json!({"mode":"temporary"}), None),
            support::credential("cookie", &minted_secret(), &Value::Null),
            Dialect::OpenAiChat,
            wire_request(json!({"model":"gpt-5-thinking","messages":[{"role":"user","content":"resume"}]})),
            Script::new(replies),
        )).await;
        assert!(result.is_err());
    }
}

impl Web {
    async fn call(&mut self, numbers: &[usize]) {
        for &n in numbers {
            let token = self.token;
            self.calls.push(tokio::spawn(async move {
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
        for _ in 0..1000 {
            // The interceptor may already have drained the queue. Waiters
            // remain visible after delivery; completed tasks cover a client
            // that returned its results before this producer was polled.
            if bridge::waiting_calls(self.token).await.len() == numbers.len()
                || self.calls.iter().all(tokio::task::JoinHandle::is_finished)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        panic!("MCP wave did not reach the gateway");
    }

    async fn returned(&mut self) {
        for task in self.calls.drain(..) {
            let result = task.await.unwrap();
            assert_ne!(result["result"]["isError"], true, "{result}");
            self.results.lock().unwrap().push(result);
        }
    }
}

fn web_stream(
    token: &'static str,
    results: Arc<Mutex<Vec<Value>>>,
) -> gproxy_protocol::connection::ByteStream {
    Box::pin(futures_util::stream::unfold(
        Web {
            step: 0,
            token,
            calls: Vec::new(),
            results,
        },
        |mut web| async move {
            let bytes = match web.step {
            0 => Bytes::from_static(b"event: delta_encoding\ndata: \"v1\"\n\nevent: delta\ndata: {\"o\":\"add\",\"v\":{\"message\":{\"id\":\"work\",\"author\":{\"role\":\"assistant\"},\"channel\":\"commentary\",\"end_turn\":false,\"status\":\"in_progress\",\"content\":{\"content_type\":\"text\",\"parts\":[\"Starting\"]}},\"conversation_id\":\"multi-c\"},\"c\":7}\n\n"),
            1 => Bytes::from_static(b"event: delta\ndata: {\"p\":\"/message/status\",\"o\":\"replace\",\"v\":\"finished_successfully\"}\n\n"),
            2 => {
                web.call(&[0,1]).await;
                // Park in the middle of both a JSON frame and a Unicode
                // character. The next leg must reuse the Web decoder.
                let mut bytes = b"event: delta\ndata: {\"p\":\"/message/content/parts/0\",\"o\":\"replace\",\"v\":\"Starting ".to_vec();
                bytes.extend_from_slice(&[0xf0,0x9f]);
                Bytes::from(bytes)
            }
            3 => {
                web.returned().await;
                let mut bytes = vec![0x8c,0x8d];
                bytes.extend_from_slice(b"\"}\n\n");
                Bytes::from(bytes)
            }
            4 => Bytes::from_static(b"event: delta\ndata: {\"o\":\"add\",\"v\":{\"message\":{\"id\":\"more\",\"author\":{\"role\":\"assistant\"},\"channel\":\"commentary\",\"end_turn\":false,\"status\":\"finished_successfully\",\"content\":{\"content_type\":\"text\",\"parts\":[\"Checking\"]}},\"conversation_id\":\"multi-c\"},\"c\":8}\n\n"),
            5 => {
                web.call(&[2,3,4]).await;
                Bytes::from_static(b": wave two\n\n")
            }
            6 => {
                web.returned().await;
                // No add, channel, path, or explicit operation. Both
                // converter channel state and replacement state must survive.
                Bytes::from_static(b"event: delta\ndata: {\"v\":\" complete\"}\n\n")
            }
            7 => {
                web.call(&[5]).await;
                Bytes::from_static(b": wave three\n\n")
            }
            8 => {
                web.returned().await;
                Bytes::from_static(b"event: delta\ndata: {\"o\":\"add\",\"v\":{\"message\":{\"id\":\"final\",\"author\":{\"role\":\"assistant\"},\"channel\":\"final\",\"end_turn\":true,\"status\":\"finished_successfully\",\"content\":{\"content_type\":\"text\",\"parts\":[\"Final answer\"]}},\"conversation_id\":\"multi-c\"},\"c\":9}\n\ndata: {\"type\":\"message_stream_complete\",\"conversation_id\":\"multi-c\"}\n\ndata: [DONE]\n\n")
            }
            _ => return None,
        };
            web.step += 1;
            Some((Ok(bytes), web))
        },
    ))
}

async fn decode(response: WireResponse, responses: bool) -> Value {
    match response.body {
        HttpBody::Bytes(bytes) => serde_json::from_slice(&bytes).unwrap(),
        HttpBody::Stream(mut stream) => {
            assert!(responses);
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.next().await {
                bytes.extend_from_slice(&chunk.unwrap());
            }
            let frames = String::from_utf8(bytes).unwrap();
            let events: Vec<Value> = frames
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .map(|data| serde_json::from_str(data).unwrap())
                .collect();
            for event in &events {
                assert_ne!(event["type"], "error", "{event}");
                serde_json::from_value::<
                    gproxy_protocol::wire::openai::responses::stream::StreamEvent,
                >(event.clone())
                .unwrap();
            }
            events
                .iter()
                .find(|event| event["type"] == "response.completed")
                .unwrap()["response"]
                .clone()
        }
    }
}

fn content(response: &Value, responses: bool) -> String {
    if responses {
        response["output"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["type"] == "message")
            .flat_map(|item| item["content"].as_array().unwrap())
            .filter_map(|part| part["text"].as_str())
            .collect()
    } else {
        response["choices"][0]["message"]["content"]
            .as_str()
            .unwrap_or("")
            .into()
    }
}

fn harness_request(body: Value) -> WireRequest {
    let mut request = wire_request(body);
    request
        .headers
        .insert("x-gproxy-harness", HeaderValue::from_static("omp"));
    request
}

async fn case(token: &'static str, responses: bool, manual: bool) {
    let config = json!({
        "mode":"temporary","unpersonalized":false,
        "mcp_server_url":"https://gw.example.com","mcp_token":token,
    });
    let mut secret = minted_secret();
    secret["device_id"] = json!(token);
    let tools = if responses {
        json!([{"type":"function","name":"ping","parameters":{"type":"object","properties":{"n":{"type":"integer"}}}}])
    } else {
        json!([{"type":"function","function":{"name":"ping","parameters":{"type":"object","properties":{"n":{"type":"integer"}}}}}])
    };
    let results = Arc::new(Mutex::new(Vec::new()));
    let results_slot = results.clone();
    let mut replies = vec![
        reply(StatusCode::OK, json!({"connector":{"id":token}})),
        reply(StatusCode::OK, json!({"link":null})),
        reply(StatusCode::OK, json!({"id":"multi-link"})),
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
            sent.1.ends_with("/f/conversation").then(|| WireResponse {
                status: StatusCode::OK,
                headers: HeaderMap::new(),
                body: HttpBody::Stream(web_stream(token, results_slot.clone())),
            })
        }),
    );
    let state = MemoryState::new();
    let mut history = vec![json!({"role":"user","content":"start"})];
    let mut input = json!(history);
    let mut previous = Value::Null;
    let mut visible = Vec::new();
    let mut ids = std::collections::HashSet::new();
    for (leg, expected_count) in [2, 3, 1, 0].into_iter().enumerate() {
        let streaming = responses && leg % 2 == 0;
        let body = if responses {
            json!({"model":"gpt-6.2-sol","input":input,"tools":tools,
                "previous_response_id":previous,"stream":streaming})
        } else {
            json!({"model":"gpt-6.2-sol","messages":history,"tools":tools})
        };
        if !responses && leg == 2 {
            let mut conflicting = body.clone();
            let previous = conflicting["messages"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|message| message["role"] == "tool")
                .unwrap();
            previous["content"] = json!("changed already-completed result");
            let mut request = harness_request(conflicting);
            request
                .headers
                .insert("x-session-id", HeaderValue::from_static(token));
            let rejected = ChatGpt
                .generate_content(context_with_state(
                    support::provider("chatgpt", &config, None),
                    support::credential("cookie", &secret, &Value::Null),
                    Dialect::OpenAiChat,
                    request,
                    Script::new(vec![]),
                    state.clone(),
                ))
                .await;
            assert!(
                rejected.is_err(),
                "conflicting completed results must not consume the next batch"
            );
        }
        let mut request = harness_request(body.clone());
        if responses {
            request.path = "/v1/responses".into();
        }
        request
            .headers
            .insert("x-session-id", HeaderValue::from_static(token));
        let delivery_key = format!("{token}-leg-{leg}");
        request.headers.insert(
            "idempotency-key",
            HeaderValue::from_str(&delivery_key).unwrap(),
        );
        let client = if leg == 0 {
            script.clone()
        } else {
            Script::new(vec![])
        };
        let ctx = context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            if responses {
                Dialect::OpenAi
            } else {
                Dialect::OpenAiChat
            },
            request,
            client.clone(),
            state.clone(),
        );
        let response = decode(
            if streaming {
                ChatGpt.stream_generate_content(ctx).await.unwrap()
            } else {
                ChatGpt.generate_content(ctx).await.unwrap()
            },
            responses,
        )
        .await;
        // A lost response must replay the original identity and function
        // call IDs, not issue another Web request or deliver another batch.
        let mut retry = harness_request(body);
        if responses {
            retry.path = "/v1/responses".into();
        }
        retry
            .headers
            .insert("x-session-id", HeaderValue::from_static(token));
        retry.headers.insert(
            "idempotency-key",
            HeaderValue::from_str(&delivery_key).unwrap(),
        );
        let retry_client = Script::new(vec![]);
        let retry_ctx = context_with_state(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            if responses {
                Dialect::OpenAi
            } else {
                Dialect::OpenAiChat
            },
            retry,
            retry_client.clone(),
            state.clone(),
        );
        let replay = decode(
            if streaming {
                ChatGpt.stream_generate_content(retry_ctx).await.unwrap()
            } else {
                ChatGpt.generate_content(retry_ctx).await.unwrap()
            },
            responses,
        )
        .await;
        assert_eq!(response, replay);
        assert!(retry_client.sent().is_empty());
        assert!(
            ids.insert(response["id"].as_str().unwrap().to_owned()),
            "client response ID repeated across tool rounds"
        );
        let text = content(&response, responses);
        if leg == 0 {
            assert_eq!(text, "Starting");
        }
        if leg == 3 {
            assert!(text.ends_with("Final answer"));
        }
        visible.push(text);
        let calls: Vec<Value> = if responses {
            assert_eq!(response["status"], "completed");
            let output = response["output"].as_array().unwrap();
            history.extend(output.iter().cloned());
            output
                .iter()
                .filter(|item| item["type"] == "function_call")
                .cloned()
                .collect()
        } else {
            let message = response["choices"][0]["message"].clone();
            let calls = message["tool_calls"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            history.push(message);
            assert_eq!(
                response["choices"][0]["finish_reason"],
                if expected_count == 0 {
                    "stop"
                } else {
                    "tool_calls"
                }
            );
            calls
        };
        assert_eq!(calls.len(), expected_count, "wrong tool wave on leg {leg}");
        let outputs: Vec<Value> = calls
            .iter()
            .rev()
            .map(|call| {
                let (id, arguments) = if responses {
                    (&call["call_id"], &call["arguments"])
                } else {
                    (&call["id"], &call["function"]["arguments"])
                };
                let arguments: Value = serde_json::from_str(arguments.as_str().unwrap()).unwrap();
                let text = format!("result-{}", arguments["n"]);
                if responses {
                    json!({"type":"function_call_output","call_id":id,"output":text})
                } else {
                    json!({"role":"tool","tool_call_id":id,"content":text})
                }
            })
            .collect();
        if !responses && leg == 0 {
            for invalid in [
                vec![outputs[0].clone()],
                vec![json!({"role":"tool","tool_call_id":"unknown-call","content":"wrong"})],
            ] {
                let mut messages = history.clone();
                messages.extend(invalid);
                let mut request = harness_request(json!({
                    "model":"gpt-6.2-sol","messages":messages,"tools":tools
                }));
                request
                    .headers
                    .insert("x-session-id", HeaderValue::from_static(token));
                let client = Script::new(vec![]);
                let rejected = ChatGpt
                    .generate_content(context_with_state(
                        support::provider("chatgpt", &config, None),
                        support::credential("cookie", &secret, &Value::Null),
                        Dialect::OpenAiChat,
                        request,
                        client.clone(),
                        state.clone(),
                    ))
                    .await;
                assert!(
                    rejected.is_err(),
                    "invalid tool batch must preserve the live turn"
                );
                assert!(client.sent().is_empty());
                assert!(results.lock().unwrap().is_empty());
            }
        }
        history.extend(outputs.clone());
        if responses {
            if manual {
                input = json!(history);
            } else {
                input = json!(outputs);
                previous = response["id"].clone();
            }
        }
        if leg > 0 {
            assert!(
                client.sent().is_empty(),
                "a tool round started another Web conversation"
            );
        }
        if leg == 3 && responses && !manual {
            let links = state.entries.lock().unwrap();
            let parents: Vec<Value> = links
                .iter()
                .filter(|(key, _)| key.starts_with("chatgpt-response:"))
                .map(|(_, (payload, _, _))| serde_json::from_slice(payload).unwrap())
                .collect();
            assert!(parents.iter().any(
                |parent| parent["parent_message_id"] == "final" && parent["pump_key"].is_null()
            ));
        }
    }
    assert_eq!(
        script
            .sent()
            .iter()
            .filter(|sent| sent.1.ends_with("/f/conversation"))
            .count(),
        1
    );
    // RPC arrival and the buffered Web stream are separate transports:
    // progress may be emitted on the next client leg. It must still be
    // retained exactly once and in Web-message order.
    let visible = visible.join("\n");
    let mut after = 0;
    for text in ["Starting", "🌍", "Checking", " complete", "Final answer"] {
        assert_eq!(visible.matches(text).count(), 1, "{visible}");
        let position = visible.find(text).unwrap();
        assert!(position >= after, "{visible}");
        after = position + text.len();
    }
    assert!(!visible.contains('\u{fffd}'));
    {
        let results = results.lock().unwrap();
        assert_eq!(results.len(), 6);
        for rpc in results.iter() {
            assert_eq!(
                rpc["result"]["content"][0]["text"],
                format!("result-{}", rpc["id"])
            );
        }
    }
    // Start another Web turn after the six completed calls. Its first
    // operation is a tool, with NO visible Web message before the result.
    // This also proves old results from a previous Web turn are history.
    let result_slot = results.clone();
    let mut replies = sentinel_replies(&jwt(3600));
    replies.push(conversation_prepare_reply());
    let next_script = Script::with_dynamic(
        replies,
        Arc::new(move |sent| {
            if !sent.1.ends_with("/f/conversation") {
                return None;
            }
            let results = result_slot.clone();
            Some(WireResponse {
                status: StatusCode::OK,
                headers: HeaderMap::new(),
                body: HttpBody::Stream(Box::pin(futures_util::stream::once(async move {
                    let rpc = bridge::handle_rpc(
                        token,
                        &json!({
                            "jsonrpc":"2.0","id":6,"method":"tools/call",
                            "params":{"name":"ping","arguments":{"n":6}},
                        }),
                    )
                    .await
                    .unwrap();
                    assert_ne!(rpc["result"]["isError"], true, "{rpc}");
                    results.lock().unwrap().push(rpc);
                    Ok(Bytes::from_static(b"event: delta\ndata: {\"o\":\"add\",\"v\":{\"message\":{\"id\":\"next-final\",\"author\":{\"role\":\"assistant\"},\"end_turn\":true,\"status\":\"finished_successfully\",\"content\":{\"content_type\":\"text\",\"parts\":[\"Next answer\"]}},\"conversation_id\":\"multi-c\"},\"c\":12}\n\ndata: {\"type\":\"message_stream_complete\",\"conversation_id\":\"multi-c\"}\n\ndata: [DONE]\n\n"))
                }))),
            })
        }),
    );
    history.push(json!({"role":"user","content":"next"}));
    let mut next_input = if manual {
        json!(history)
    } else {
        json!("next")
    };
    for leg in 0..2 {
        let body = if responses {
            json!({"model":"gpt-6.2-sol","input":next_input,"tools":tools,
                "previous_response_id":previous})
        } else {
            json!({"model":"gpt-6.2-sol","messages":history,"tools":tools})
        };
        let client = if leg == 0 {
            next_script.clone()
        } else {
            Script::new(vec![])
        };
        let mut request = harness_request(body);
        if responses {
            request.path = "/v1/responses".into();
        }
        request
            .headers
            .insert("x-session-id", HeaderValue::from_static(token));
        let response = ChatGpt
            .generate_content(context_with_state(
                support::provider("chatgpt", &config, None),
                support::credential("cookie", &secret, &Value::Null),
                if responses {
                    Dialect::OpenAi
                } else {
                    Dialect::OpenAiChat
                },
                request,
                client.clone(),
                state.clone(),
            ))
            .await
            .unwrap();
        let response = decode(response, responses).await;
        if leg == 1 {
            assert_eq!(content(&response, responses), "Next answer");
            assert!(client.sent().is_empty());
            break;
        }
        assert!(
            content(&response, responses).is_empty(),
            "tool-first call must not require a preamble"
        );
        let result = if responses {
            let output = response["output"].as_array().unwrap();
            let call = output
                .iter()
                .find(|item| item["type"] == "function_call")
                .unwrap();
            history.extend(output.iter().cloned());
            previous = if manual {
                Value::Null
            } else {
                response["id"].clone()
            };
            json!({"type":"function_call_output","call_id":call["call_id"],"output":"result-6"})
        } else {
            let message = response["choices"][0]["message"].clone();
            let id = message["tool_calls"][0]["id"].clone();
            history.push(message);
            json!({"role":"tool","tool_call_id":id,"content":"result-6"})
        };
        history.push(result.clone());
        next_input = if manual {
            json!(history)
        } else {
            json!([result])
        };
    }
    let sent = next_script.sent();
    let body: Value = serde_json::from_slice(
        &sent
            .iter()
            .find(|sent| sent.1.ends_with("/f/conversation"))
            .unwrap()
            .3,
    )
    .unwrap();
    assert_eq!(body["parent_message_id"], "final");
    assert_eq!(body["conversation_id"], "multi-c");
    assert_eq!(results.lock().unwrap().len(), 7);
}

#[tokio::test]
async fn three_tool_waves_keep_the_same_web_turn_and_decoder() {
    for (token, responses, manual) in [
        ("multi-chat-history", false, true),
        ("multi-responses-parent", true, false),
        ("multi-responses-history", true, true),
    ] {
        tokio::time::timeout(Duration::from_secs(10), case(token, responses, manual))
            .await
            .expect("multi-round continuation hung");
    }
}

#[tokio::test]
async fn authoritative_completion_does_not_wait_for_socket_eof() {
    for (responses, streaming) in [(false, false), (true, false), (true, true)] {
        let run = async {
            let mut replies = sentinel_replies(&jwt(3600));
            replies.push(conversation_prepare_reply());
            let bytes = Bytes::from_static(b"event: delta\ndata: {\"o\":\"add\",\"v\":{\"message\":{\"id\":\"terminal\",\"author\":{\"role\":\"assistant\"},\"end_turn\":true,\"status\":\"finished_successfully\",\"content\":{\"content_type\":\"text\",\"parts\":[\"done\"]}},\"conversation_id\":\"terminal-c\"},\"c\":1}\n\ndata: {\"type\":\"message_stream_complete\",\"conversation_id\":\"terminal-c\"}\n\n");
            replies.push(WireResponse {
                status: StatusCode::OK,
                headers: HeaderMap::new(),
                body: HttpBody::Stream(Box::pin(
                    futures_util::stream::iter([Ok(bytes)]).chain(futures_util::stream::pending()),
                )),
            });
            let config = json!({"mode":"temporary"});
            let secret = minted_secret();
            let ctx = context(
                support::provider("chatgpt", &config, None),
                support::credential("cookie", &secret, &Value::Null),
                if responses {
                    Dialect::OpenAi
                } else {
                    Dialect::OpenAiChat
                },
                wire_request(if responses {
                    json!({"model":"gpt-6.2-sol","input":"hello","stream":streaming})
                } else {
                    json!({"model":"gpt-6.2-sol","messages":[{"role":"user","content":"hello"}]})
                }),
                Script::new(replies),
            );
            let response = if streaming {
                ChatGpt.stream_generate_content(ctx).await.unwrap()
            } else {
                ChatGpt.generate_content(ctx).await.unwrap()
            };
            assert_eq!(
                content(&decode(response, responses).await, responses),
                "done"
            );
        };
        tokio::time::timeout(Duration::from_secs(2), run)
            .await
            .expect("waited for transport EOF after turn completion");
    }
}

#[tokio::test]
async fn whole_message_conduit_completion_reaches_the_turn_converter() {
    let stub = "data: {\"type\":\"stream_handoff\",\"conversation_id\":\"report-c\",\"turn_exchange_id\":\"report-turn\"}\n\ndata: [DONE]\n\n";
    let mut replies = sentinel_replies(&jwt(3600));
    replies.push(conversation_prepare_reply());
    replies.push(reply_sse(stub));
    replies.push(reply(
        StatusCode::OK,
        json!({
            "websocket_url":"wss://chatgpt.com/backend-api/celsius/ws/user",
        }),
    ));
    let script = Script::with_ws(
        replies,
        vec![
            json!({"payload":{
                "type":"conversation-update","update_type":"add-messages","update_content":{
                    "messages":[{
                        "id":"report","author":{"role":"assistant"},"recipient":"all",
                        "end_turn":true,"status":"finished_successfully",
                        "content":{"content_type":"text","parts":["Report answer"]},
                    }],
                },
            }})
            .to_string(),
        ],
    );
    let config = json!({"mode":"temporary"});
    let secret = minted_secret();
    let response = ChatGpt
        .generate_content(context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAiChat,
            wire_request(
                json!({"model":"gpt-5-thinking","messages":[{"role":"user","content":"report"}]}),
            ),
            script,
        ))
        .await
        .unwrap();
    assert_eq!(
        content(&decode(response, false).await, false),
        "Report answer"
    );
}
