use super::*;

async fn bytes(response: WireResponse) -> Vec<u8> {
    match response.body {
        HttpBody::Bytes(bytes) => bytes.to_vec(),
        HttpBody::Stream(mut stream) => {
            let mut out = Vec::new();
            while let Some(chunk) = stream.next().await {
                out.extend_from_slice(&chunk.unwrap());
            }
            out
        }
    }
}

#[tokio::test]
async fn disconnected_observers_replay_the_same_response_without_network() {
    for responses in [false, true] {
        let config = json!({"mode":"temporary"});
        let secret = minted_secret();
        let key = if responses {
            "delivery-responses"
        } else {
            "delivery-chat"
        };
        let body = if responses {
            json!({"model":"gpt-5","input":"hello","stream":true})
        } else {
            json!({"model":"gpt-5","messages":[{"role":"user","content":"hello"}],"stream":true})
        };
        let mut replies = sentinel_replies(&jwt(3600));
        replies.push(conversation_prepare_reply());
        replies.push(reply_sse(SIMPLE_SSE));
        let script = Script::new(replies);
        let state = MemoryState::new();
        let request = || {
            let mut request = wire_request(body.clone());
            if responses {
                request.path = "/v1/responses".into();
            }
            request
                .headers
                .insert("idempotency-key", HeaderValue::from_static(key));
            request
        };
        let first = ChatGpt
            .stream_generate_content(context_with_state(
                support::provider("chatgpt", &config, None),
                support::credential("cookie", &secret, &Value::Null),
                if responses {
                    Dialect::OpenAi
                } else {
                    Dialect::OpenAiChat
                },
                request(),
                script.clone(),
                state.clone(),
            ))
            .await
            .unwrap();
        let delivery_id = first.headers["x-gproxy-delivery-id"].clone();
        drop(first); // do not read even one body chunk
        let mut replayed = Vec::new();
        for _ in 0..2 {
            let empty = Script::new(vec![]);
            let response = ChatGpt
                .stream_generate_content(context_with_state(
                    support::provider("chatgpt", &config, None),
                    support::credential("cookie", &secret, &Value::Null),
                    if responses {
                        Dialect::OpenAi
                    } else {
                        Dialect::OpenAiChat
                    },
                    request(),
                    empty.clone(),
                    state.clone(),
                ))
                .await
                .unwrap();
            assert_eq!(response.headers["x-gproxy-delivery-id"], delivery_id);
            replayed.push(bytes(response).await);
            assert!(empty.sent().is_empty());
        }
        assert_eq!(replayed[0], replayed[1]);
        assert!(String::from_utf8_lossy(&replayed[0]).contains("hello"));
        let mut conflicting = request();
        conflicting.body = HttpBody::Bytes(Bytes::from(
            json!({
                "model":"gpt-5","messages":[{"role":"user","content":"different"}],"stream":true
            })
            .to_string(),
        ));
        assert!(
            ChatGpt
                .stream_generate_content(context_with_state(
                    support::provider("chatgpt", &config, None),
                    support::credential("cookie", &secret, &Value::Null),
                    if responses {
                        Dialect::OpenAi
                    } else {
                        Dialect::OpenAiChat
                    },
                    conflicting,
                    Script::new(vec![]),
                    state.clone(),
                ))
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn explicit_cancel_closes_upstream_after_observer_disconnect() {
    struct Closed(Option<tokio::sync::oneshot::Sender<()>>);
    impl Drop for Closed {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }
    for responses in [false, true] {
        let config = json!({"mode":"temporary"});
        let secret = minted_secret();
        let key = if responses {
            "cancel-responses"
        } else {
            "cancel-chat"
        };
        let body = if responses {
            json!({"model":"gpt-5","input":"hello","stream":true})
        } else {
            json!({"model":"gpt-5","messages":[{"role":"user","content":"hello"}],"stream":true})
        };
        let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
        let idle = futures_util::stream::unfold(Closed(Some(closed_tx)), |guard| async move {
            std::future::pending::<()>().await;
            Some((Ok(Bytes::new()), guard))
        });
        let mut replies = sentinel_replies(&jwt(3600));
        replies.push(conversation_prepare_reply());
        replies.push(WireResponse {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: HttpBody::Stream(Box::pin(idle)),
        });
        let state = MemoryState::new();
        let request = |cancel: bool| {
            let mut request = wire_request(body.clone());
            if responses {
                request.path = "/v1/responses".into();
            }
            request
                .headers
                .insert("idempotency-key", HeaderValue::from_static(key));
            if cancel {
                request
                    .headers
                    .insert("x-gproxy-turn-action", HeaderValue::from_static("cancel"));
            }
            request
        };
        let response = ChatGpt
            .stream_generate_content(context_with_state(
                support::provider("chatgpt", &config, None),
                support::credential("cookie", &secret, &Value::Null),
                if responses {
                    Dialect::OpenAi
                } else {
                    Dialect::OpenAiChat
                },
                request(false),
                Script::new(replies),
                state.clone(),
            ))
            .await
            .unwrap();
        drop(response);
        let cancellation = ChatGpt
            .stream_generate_content(context_with_state(
                support::provider("chatgpt", &config, None),
                support::credential("cookie", &secret, &Value::Null),
                if responses {
                    Dialect::OpenAi
                } else {
                    Dialect::OpenAiChat
                },
                request(true),
                Script::new(vec![]),
                state.clone(),
            ))
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes(cancellation).await).unwrap()["cancelled"],
            true
        );
        tokio::time::timeout(Duration::from_secs(2), closed_rx)
            .await
            .unwrap()
            .unwrap();
        let retry = ChatGpt
            .stream_generate_content(context_with_state(
                support::provider("chatgpt", &config, None),
                support::credential("cookie", &secret, &Value::Null),
                if responses {
                    Dialect::OpenAi
                } else {
                    Dialect::OpenAiChat
                },
                request(false),
                Script::new(vec![]),
                state.clone(),
            ))
            .await;
        assert!(retry.is_err(), "cancelled delivery cannot execute again");
    }
}
