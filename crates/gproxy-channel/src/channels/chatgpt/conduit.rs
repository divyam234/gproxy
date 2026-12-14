//! ChatGPT handoff conduit (calibrated live, June 2026).
//!
//! Thinking / pro / deep-research turns answer via **`stream_handoff`**: the
//! `POST /backend-api/f/conversation` response is only a stub naming a
//! `conversation-turn-{turn_id}` topic; the real turn streams over a per-user
//! conduit WebSocket. This module drives that path:
//!
//! 1. `GET /backend-api/celsius/ws/user` → `{ websocket_url }`.
//! 2. open the WSS through the assigned client (its connection profile
//!    carries the browser emulation + proxy); send a `connect` then a
//!    `subscribe` to the turn topic from `offset:"0"`.
//! 3. payload shapes:
//!      - **thinking** turns carry arrays of `conversation-turn-stream`
//!        envelopes whose `encoded_item` is the SAME SSE-v1 delta text the
//!        inline path emits;
//!      - **consumer deep research** streams BOTH its live progress and its
//!        final report as bare-object `update-widget-state` frames:
//!        `plan.steps[]` advance pending→in_progress→completed with a
//!        `reason` narrative (`reasoning_content`), and the finished report
//!        rides in the same frame as `widget_state.report_message` → content.
//!      - the **o3 / API deep-research** shape batches whole messages via
//!        `update_type: add-messages` (deduped by id).
//!
//! [`fetch_turn_stream`] yields synthesized SSE incrementally as each frame
//! arrives, feeding the same translator the inline path uses.

use std::sync::Arc;
use std::time::Duration;

use gproxy_protocol::HttpBody;
use gproxy_protocol::connection::{ByteStream, Bytes, TransportError, WsFrame, WsReceiver};
use serde_json::Value;

use super::auth::Auth;
use crate::OutboundClient;
use crate::channel::read_body;
use futures_util::{SinkExt, StreamExt};
use gproxy_protocol::capability::UpstreamConnection;

mod state;

pub(super) use state::MsgSynth;

/// Give up if no frame arrives for this long after the last one. Deep
/// research can pause minutes between steps, so this is generous. (Native
/// builds enforce it with a timer; wasm builds rely on the host's stream
/// idle limit.)
const IDLE_TIMEOUT: Duration = Duration::from_secs(180);
/// Hard ceiling on a single turn. Deep research routinely runs many minutes.
const TOTAL_DEADLINE_MS: i64 = 1_800_000;

/// The `connect` handshake frame the browser sends before subscribing.
const CONNECT_FRAME: &str = r#"[{"id":1,"command":{"type":"connect","presence":{"type":"presence","state":"background"}}}]"#;

/// Connect + subscribe, then return a byte stream that yields synthesized
/// SSE-v1 deltas AS each conduit frame arrives.
pub(super) async fn fetch_turn_stream(
    client: Arc<dyn OutboundClient>,
    auth: Auth,
    base: String,
    turn_id: String,
) -> Result<ByteStream, String> {
    let ws_url = conduit_url(&*client, &auth, &base).await?;
    let mut headers = auth.headers(&base).map_err(|e| e.to_string())?;
    // The upgrade layer owns the handshake headers; drop any the profile
    // set so they are not duplicated.
    for name in ["upgrade", "connection", "sec-websocket-key"] {
        headers.remove(name);
    }
    let mut request = http::Request::builder()
        .method(http::Method::GET)
        .uri(ws_url)
        .body(())
        .map_err(|e| format!("conduit request build: {e}"))?;
    *request.headers_mut() = headers;
    let socket = match client
        .connect(request)
        .await
        .map_err(|e| format!("open conduit: {e}"))?
    {
        UpstreamConnection::Connected { socket, .. } => socket,
        UpstreamConnection::Rejected(response) => {
            let status = response.status;
            let body = read_body(response.body).await.unwrap_or_default();
            return Err(format!(
                "conduit websocket rejected: {status}: {}",
                String::from_utf8_lossy(&body)
                    .chars()
                    .take(200)
                    .collect::<String>()
            ));
        }
    };
    let mut outgoing = socket.outgoing;
    outgoing
        .send(WsFrame::Text(CONNECT_FRAME.to_string()))
        .await
        .map_err(|e| format!("conduit connect: {e}"))?;
    let subscribe = format!(
        r#"[{{"id":2,"command":{{"type":"subscribe","topic_id":"conversation-turn-{turn_id}","offset":"0"}}}}]"#
    );
    outgoing
        .send(WsFrame::Text(subscribe))
        .await
        .map_err(|e| format!("conduit subscribe: {e}"))?;

    let deadline_ms = super::id::now_ms() + TOTAL_DEADLINE_MS;
    type State = (
        WsReceiver,
        gproxy_protocol::connection::WsSender,
        MsgSynth,
        i64,
    );
    let stream = futures_util::stream::unfold(
        Some((socket.incoming, outgoing, MsgSynth::default(), deadline_ms)),
        |state: Option<State>| async move {
            let (mut incoming, outgoing, mut synth, deadline_ms) = state?;
            loop {
                if super::id::now_ms() >= deadline_ms {
                    return None;
                }
                match next_frame(&mut incoming).await {
                    Some(Ok(frame)) => {
                        let text = match &frame {
                            WsFrame::Text(text) => text.clone(),
                            WsFrame::Binary(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                            WsFrame::Ping(_) | WsFrame::Pong(_) => continue,
                            WsFrame::Close(_) => return None,
                        };
                        let mut out = String::new();
                        let done = absorb_frame(&text, &mut out, &mut synth);
                        if done {
                            // Whole-message/widget updates and explicit
                            // turn-complete envelopes may have no encoded SSE
                            // terminator. Preserve that semantic completion
                            // for the shared turn converter.
                            out.push_str("data: {\"type\":\"message_stream_complete\"}\n\n");
                        }
                        if !out.is_empty() {
                            let next = if done {
                                None
                            } else {
                                Some((incoming, outgoing, synth, deadline_ms))
                            };
                            return Some((Ok(Bytes::from(out)), next));
                        }
                        if done {
                            return None;
                        }
                        // No output this frame (heartbeat / noise) — keep reading.
                    }
                    // socket closed, idle timeout, or recv error → end the stream
                    _ => return None,
                }
            }
        },
    );
    Ok(Box::pin(stream))
}

/// One frame with the idle bound applied where a timer exists.
#[cfg(not(target_arch = "wasm32"))]
async fn next_frame(incoming: &mut WsReceiver) -> Option<Result<WsFrame, TransportError>> {
    match tokio::time::timeout(IDLE_TIMEOUT, incoming.next()).await {
        Ok(Some(result)) => Some(result),
        _ => None,
    }
}

/// wasm32 has no timer here; the host's stream idle limit bounds the wait.
#[cfg(target_arch = "wasm32")]
async fn next_frame(incoming: &mut WsReceiver) -> Option<Result<WsFrame, TransportError>> {
    let _ = IDLE_TIMEOUT;
    incoming.next().await
}

/// Fetch the per-user conduit `websocket_url`.
async fn conduit_url(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
) -> Result<String, String> {
    let url = format!("{base}/backend-api/celsius/ws/user");
    let mut req = http::Request::get(url)
        .body(HttpBody::Bytes(Bytes::new()))
        .map_err(|e| format!("conduit url request: {e}"))?;
    auth.apply(&mut req, base).map_err(|e| e.to_string())?;
    let resp = client
        .send(req)
        .await
        .map_err(|e| format!("conduit url send: {e}"))?;
    let status = resp.status;
    let body = read_body(resp.body).await.map_err(|e| e.to_string())?;
    if !status.is_success() {
        return Err(format!("celsius/ws/user: {status}"));
    }
    let v: Value = serde_json::from_slice(&body).map_err(|e| format!("conduit url parse: {e}"))?;
    v.get("websocket_url")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| "celsius/ws/user: missing websocket_url".into())
}

/// Absorb one received frame (a JSON array of pub/sub envelopes, or one
/// bare-object envelope). Returns `true` when the turn is complete.
fn absorb_frame(frame: &str, sse: &mut String, synth: &mut MsgSynth) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(frame) else {
        return false;
    };
    let envelopes: Vec<&Value> = match &value {
        Value::Array(a) => a.iter().collect(),
        Value::Object(_) => vec![&value],
        _ => return false,
    };
    let mut done = false;
    for env in envelopes {
        // Explicit turn-complete envelope.
        if env.pointer("/payload/type").and_then(Value::as_str)
            == Some("conversation-turn-complete")
        {
            done = true;
        }
        // Deep research: a `conversation-update` with `add-messages` or
        // `update-widget-state` (the update object sits at `payload` or,
        // when wrapped, `payload.payload`).
        for cu in [env.get("payload"), env.pointer("/payload/payload")]
            .into_iter()
            .flatten()
        {
            match cu.get("update_type").and_then(Value::as_str) {
                Some("add-messages") => {
                    if let Some(msgs) = cu
                        .pointer("/update_content/messages")
                        .and_then(Value::as_array)
                    {
                        done |= synth.push_messages(msgs, sse);
                    }
                }
                Some("update-widget-state") => {
                    if let Some(uc) = cu.get("update_content") {
                        done |= synth.push_widget(uc, sse);
                    }
                }
                _ => {}
            }
        }
        // Thinking: subscribe-reply catchups replay the turn so far.
        if let Some(catchups) = env.pointer("/reply/catchups").and_then(Value::as_array) {
            for c in catchups {
                if let Some(item) = c
                    .pointer("/payload/payload/encoded_item")
                    .and_then(Value::as_str)
                {
                    done |= push_item(item, sse, synth);
                }
            }
        }
        // Thinking: live stream item.
        if let Some(item) = env
            .pointer("/payload/payload/encoded_item")
            .and_then(Value::as_str)
        {
            done |= push_item(item, sse, synth);
        }
    }
    done
}

/// Append one `encoded_item` SSE fragment; returns `true` if it marks the
/// end of the turn (`message_stream_complete` typed event, or `[DONE]`).
fn push_item(item: &str, sse: &mut String, synth: &mut MsgSynth) -> bool {
    sse.push_str(item);
    synth.stream_decoder.feed(item.as_bytes());
    let mut done = false;
    while let Some(event) = synth.stream_decoder.next_event() {
        done |= matches!(
            event,
            super::sse::Event::Complete(_) | super::sse::Event::Done
        );
    }
    done
}

#[cfg(test)]
mod tests;
