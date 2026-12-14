//! Transport handoffs are consumed before the shared, persistent Web decoder.
//! A new HTTP response is not a new logical message stream.
use super::*;

const MAX_BUFFER: usize = 16 * 1024 * 1024;
const MAX_HANDOFFS: usize = 16;

#[derive(Default)]
struct State {
    conversation: Option<String>,
    token: Option<String>,
    topic: Option<String>,
    offset: u64,
    history: Vec<Value>,
    history_bytes: usize,
    resumed: bool,
    replay: Option<usize>,
}

impl State {
    fn identify(&mut self, value: &Value) -> Result<(), String> {
        if let Some(id) = value
            .get("conversation_id")
            .or_else(|| value.pointer("/v/conversation_id"))
            .and_then(Value::as_str)
        {
            if id.is_empty() || self.conversation.as_deref().is_some_and(|old| old != id) {
                return Err("chatgpt resume conversation mismatch".into());
            }
            self.conversation = Some(id.to_owned());
        }
        Ok(())
    }

    fn delta(&mut self, value: &Value) -> Result<bool, String> {
        if self.resumed {
            self.resumed = false;
            // Offset-zero catch-up starts with the original root snapshot.
            // A mid-stream resume instead starts with a continuation patch.
            if self.history.first() == Some(value)
                || value.pointer("/v/message/id").is_some_and(|id| {
                    self.history
                        .first()
                        .and_then(|old| old.pointer("/v/message/id"))
                        == Some(id)
                })
            {
                self.replay = Some(0);
            }
        }
        if let Some(index) = self.replay {
            if self.history.get(index) != Some(value) {
                return Err("chatgpt resume replay differs from delivered prefix".into());
            }
            self.replay = (index + 1 < self.history.len()).then_some(index + 1);
            return Ok(false);
        }
        self.history_bytes += value.to_string().len();
        if self.history_bytes > MAX_BUFFER {
            return Err("chatgpt resume replay ledger exceeded limit".into());
        }
        self.history.push(value.clone());
        Ok(true)
    }
}

fn block_data(block: &[u8]) -> (Option<String>, Option<Value>) {
    let text = String::from_utf8_lossy(block);
    let data = text
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(str::trim_start)
        .collect::<Vec<_>>()
        .join("\n");
    let event = text
        .lines()
        .find_map(|line| line.strip_prefix("event:"))
        .map(|name| name.trim().to_owned());
    (event, serde_json::from_str(&data).ok())
}

pub(super) fn wrap(
    mut source: ByteStream,
    client: Arc<dyn OutboundClient>,
    auth: auth::Auth,
    base: String,
    project_id: Option<String>,
) -> ByteStream {
    Box::pin(async_stream::try_stream! {
        let mut state = State::default();
        let mut pending = Vec::new();
        let mut handoffs = 0;
        loop {
            let Some(chunk) = source.next().await else {
                if state.replay.is_some() {
                    Err("chatgpt resume ended before replay caught up".to_owned())?;
                }
                if !pending.is_empty() {
                    yield Bytes::from(std::mem::take(&mut pending));
                }
                break;
            };
            pending.extend_from_slice(&chunk.map_err(|e| e.to_string())?);
            if pending.len() > MAX_BUFFER {
                Err("chatgpt SSE block exceeded limit".to_owned())?;
            }
            loop {
                // Match both LF and CRLF without decoding split UTF-8 bytes.
                let boundary = pending.windows(2).position(|w| w == b"\n\n").map(|i| i + 2)
                    .into_iter().chain(pending.windows(4).position(|w| w == b"\r\n\r\n").map(|i| i + 4))
                    .min();
                let Some(end) = boundary else { break };
                let block: Vec<u8> = pending.drain(..end).collect();
                let (event, value) = block_data(&block);
                if let Some(value) = &value {
                    state.identify(value)?;
                    let kind = value.get("type").and_then(Value::as_str);
                    if kind == Some("resume_conversation_token") {
                        state.token = Some(value.get("token").and_then(Value::as_str)
                            .filter(|s| !s.is_empty()).ok_or("chatgpt empty resume token")?.to_owned());
                        state.topic = value.get("topic_id").and_then(Value::as_str).map(str::to_owned);
                    }
                    if kind == Some("stream_handoff") {
                        if let Some(options) = value.get("options").and_then(Value::as_array) {
                            for topic in options.iter().filter_map(|option| option.get("topic_id").and_then(Value::as_str)) {
                                if state.topic.as_deref().is_some_and(|old| old != topic) {
                                    Err("chatgpt handoff topic mismatch".to_owned())?;
                                }
                                state.topic = Some(topic.to_owned());
                            }
                        }
                        handoffs += 1;
                        if handoffs > MAX_HANDOFFS || state.replay.is_some() {
                            Err("chatgpt invalid or repeated stream handoff".to_owned())?;
                        }
                        state.offset += 1;
                        // Keep the conversation identity even when a legacy WS
                        // handoff is the first event in the original response.
                        if let Some(id) = &state.conversation {
                            yield Bytes::from(format!("data: {}\n\n", json!({
                                "type":"conversation_id", "conversation_id": id
                            })));
                        }
                        let sse = value.get("options").and_then(Value::as_array)
                            .is_some_and(|options| options.iter().any(|option| {
                                option.get("type").and_then(Value::as_str) == Some("resume_sse_endpoint")
                            }));
                        if !sse && let Some(turn) = value.get("turn_exchange_id")
                            .and_then(Value::as_str).filter(|s| !s.is_empty())
                        {
                            source = conduit::fetch_turn_stream(
                                client.clone(), auth.clone(), base.clone(), turn.to_owned()
                            ).await.map_err(|e| format!("chatgpt conduit: {e}"))?;
                        } else {
                            let conversation = state.conversation.as_deref()
                                .ok_or("chatgpt handoff has no conversation ID")?;
                            let url = format!("{base}/backend-api/f/conversation/resume");
                            let mut request = http::Request::post(&url).body(HttpBody::Bytes(
                                Bytes::from(json!({"conversation_id":conversation,"offset":state.offset}).to_string())
                            )).map_err(|e| e.to_string())?;
                            auth.apply_with(&mut request, &base, None).map_err(|e| e.to_string())?;
                            auth::target_headers(request.headers_mut(), &url);
                            for (name, value) in [
                                ("x-conduit-token", state.token.as_deref()),
                                ("chatgpt-project-id", project_id.as_deref()),
                            ] {
                                if let Some(value) = value {
                                    request.headers_mut().insert(
                                        http::HeaderName::from_static(name),
                                        http::HeaderValue::from_str(value).map_err(|_| "chatgpt invalid resume header")?,
                                    );
                                }
                            }
                            let response = client.send(request).await.map_err(|e| e.to_string())?;
                            if !response.status.is_success() {
                                Err(format!("chatgpt resume returned HTTP {}", response.status))?;
                            }
                            source = body_stream(response.body);
                        }
                        state.resumed = true;
                        pending.clear(); // old response's [DONE] belongs to the handoff
                        break;
                    }
                    let delta = value.get("v").is_some() && kind.is_none();
                    if delta && !state.delta(value)? {
                        continue;
                    }
                }
                // Encoding banners are transport metadata, not a decoder reset.
                if event.is_some() || value.is_some() || block.windows(6).any(|w| w == b"[DONE]") {
                    state.offset += 1;
                }
                yield Bytes::from(block);
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crlf_and_multiline_data_are_parsed_without_changing_unicode() {
        let (event, value) = block_data(
            "event: delta\r\ndata: {\"p\":\"/message/content/parts/0\",\r\ndata: \"o\":\"append\",\"v\":\"🌍\"}\r\n\r\n".as_bytes(),
        );
        assert_eq!(event.as_deref(), Some("delta"));
        assert_eq!(value.unwrap()["v"], "🌍");
    }

    #[test]
    fn replay_is_checked_and_continuations_are_not_dropped() {
        let root = json!({"v":{"message":{"id":"a"}}});
        let prefix = json!({"p":"/message/content/parts/0","o":"append","v":"hello"});
        let tail = json!({"v":" world"});
        let mut state = State::default();
        assert!(state.delta(&root).unwrap());
        assert!(state.delta(&prefix).unwrap());
        state.resumed = true;
        assert!(!state.delta(&root).unwrap());
        assert!(!state.delta(&prefix).unwrap());
        assert!(state.delta(&tail).unwrap());
        state.resumed = true;
        assert!(state.delta(&json!({"v":"!"})).unwrap());
        state.resumed = true;
        assert!(
            state
                .delta(&json!({"v":{"message":{"id":"a","changed":true}}}))
                .is_err()
        );
    }

    #[test]
    fn new_message_after_handoff_is_not_a_replay() {
        let mut state = State::default();
        state
            .delta(&json!({"v":{"message":{"id":"progress"}}}))
            .unwrap();
        state.resumed = true;
        assert!(
            state
                .delta(&json!({"v":{"message":{"id":"final"}}}))
                .unwrap()
        );
        state.identify(&json!({"conversation_id":"one"})).unwrap();
        assert!(state.identify(&json!({"conversation_id":"two"})).is_err());
    }
}
