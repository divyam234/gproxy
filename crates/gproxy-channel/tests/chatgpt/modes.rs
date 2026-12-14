use super::*;

async fn generate(
    responses: bool,
    config: &Value,
    secret: &Value,
    script: Arc<Script>,
) -> Result<WireResponse, UpstreamError> {
    ChatGpt
        .generate_content(context(
            support::provider("chatgpt", config, None),
            support::credential("cookie", secret, &Value::Null),
            if responses {
                Dialect::OpenAi
            } else {
                Dialect::OpenAiChat
            },
            wire_request(if responses {
                json!({"model":"gpt-6.2-sol","input":"hello"})
            } else {
                json!({"model":"gpt-6.2-sol","messages":[{"role":"user","content":"hello"}]})
            }),
            script,
        ))
        .await
}

fn turn_body(script: &Script) -> Value {
    let sent = script.sent();
    serde_json::from_slice(
        &sent
            .iter()
            .find(|sent| sent.1.ends_with("/f/conversation"))
            .unwrap()
            .3,
    )
    .unwrap()
}

#[tokio::test]
async fn omitted_mode_creates_a_managed_project_on_both_api_surfaces() {
    for responses in [false, true] {
        let mut replies = vec![
            reply(StatusCode::OK, json!({"items":[]})),
            reply(
                StatusCode::OK,
                json!({"resource":{"gizmo":{"id":"g-p-default-mode"}}}),
            ),
        ];
        replies.extend(sentinel_replies(&jwt(3600)));
        replies.push(conversation_prepare_reply());
        replies.push(reply_sse(SIMPLE_SSE));
        let script = Script::new(replies);
        let mut secret = minted_secret();
        secret["device_id"] = json!(format!("default-mode-{responses}"));
        generate(responses, &json!({}), &secret, script.clone())
            .await
            .unwrap();
        let sent = script.sent();
        let created: Value = serde_json::from_slice(&sent[1].3).unwrap();
        assert_eq!(created["name"], "gproxy");
        assert_eq!(created["memory_scope"], "project_v2");
        let body = turn_body(&script);
        assert_eq!(
            body["conversation_mode"],
            json!({
                "kind":"gizmo_interaction","gizmo_id":"g-p-default-mode",
            })
        );
        assert!(body.get("history_and_training_disabled").is_none());
    }
}

#[tokio::test]
async fn temporary_mode_never_provisions_a_project_on_either_surface() {
    for responses in [false, true] {
        let mut replies = sentinel_replies(&jwt(3600));
        replies.push(conversation_prepare_reply());
        replies.push(reply_sse(SIMPLE_SSE));
        let script = Script::new(replies);
        generate(
            responses,
            &json!({"mode":"temporary"}),
            &minted_secret(),
            script.clone(),
        )
        .await
        .unwrap();
        let body = turn_body(&script);
        assert_eq!(body["history_and_training_disabled"], true);
        assert_eq!(body["conversation_mode"]["kind"], "primary_assistant");
        assert!(
            !script
                .sent()
                .iter()
                .any(|sent| sent.1.contains("/projects") || sent.1.contains("/gizmos"))
        );
    }
}

#[tokio::test]
async fn invalid_or_removed_modes_are_rejected_before_network() {
    for responses in [false, true] {
        for config in [
            json!({"mode":"normal"}),
            json!({"mode":"persistent"}),
            json!({"mode":"unknown"}),
            json!({"mode":""}),
            json!({"temporary_chat":false}),
            json!({"temporary_chat":true}),
        ] {
            let script = Script::new(vec![]);
            let result = generate(responses, &config, &minted_secret(), script.clone()).await;
            assert!(matches!(result, Err(UpstreamError::InvalidConfig(_))));
            assert!(script.sent().is_empty());
        }
    }
}

#[tokio::test]
async fn failed_default_project_provisioning_never_creates_a_normal_chat() {
    for responses in [false, true] {
        let script = Script::new(vec![reply(
            StatusCode::FORBIDDEN,
            json!({"error":"project unavailable"}),
        )]);
        let mut secret = minted_secret();
        secret["device_id"] = json!(format!("failed-default-project-{responses}"));
        let result = generate(responses, &json!({}), &secret, script.clone()).await;
        assert!(result.is_err());
        let sent = script.sent();
        assert_eq!(sent.len(), 1);
        assert!(!sent.iter().any(|sent| sent.1.ends_with("/f/conversation")));
    }
}

#[tokio::test]
async fn temporary_image_requests_fail_instead_of_using_a_persistent_chat() {
    for edit in [false, true] {
        let config = json!({"mode":"temporary"});
        let secret = minted_secret();
        let script = Script::new(vec![]);
        let ctx = context(
            support::provider("chatgpt", &config, None),
            support::credential("cookie", &secret, &Value::Null),
            Dialect::OpenAi,
            wire_request(json!({"prompt":"test image"})),
            script.clone(),
        );
        let result = if edit {
            ChatGpt.edit_image(ctx).await
        } else {
            ChatGpt.create_image(ctx).await
        };
        assert!(matches!(result, Err(UpstreamError::InvalidRequest(_))));
        assert!(script.sent().is_empty());
    }
}
