//! Image generation / edit for the chatgpt web channel.
//!
//! Both flows are channel-driven multi-step exchanges driven here with the
//! owned client: generation forces `system_hints = ["picture_v2"]` on a
//! persistent conversation turn, edit first uploads the source image (see
//! [`super::image_upload`]) and attaches it to the user turn. The turn
//! response is scanned for asset pointers (polling the conversation when
//! the image materializes asynchronously), each pointer is downloaded to
//! base64, and the result is wrapped in the OpenAI `images.response`
//! shape. Responses always carry `b64_json`: chatgpt.com file URLs are
//! same-host authenticated endpoints, useless to a downstream caller.

use gproxy_protocol::{HttpBody, WireResponse, connection::Bytes};
use serde_json::{Value, json};

use super::auth::Auth;
use super::id;
use super::image_download::{download_image_b64, poll_conversation_for_images};
use super::sse::{Event, PatchKind, SseDecoder};
use crate::OutboundClient;
use crate::channel::read_body;
use gproxy_upstream::UpstreamError;

/// A pointer to an image stored in ChatGPT's file service. `file-service://`
/// ids are kept as-is; `sediment://` ids are prefixed with `sed:` so the
/// downloader routes to the right endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ImagePointer {
    pub id: String,
    pub conversation_id: String,
}

/// Extract image pointers + conversation id from a full SSE-v1 body.
pub(super) fn extract_image_pointers(body: &[u8]) -> (Vec<ImagePointer>, Option<String>) {
    let mut decoder = SseDecoder::new();
    decoder.feed(body);

    let mut conversation_id: Option<String> = None;
    let mut ids: Vec<String> = Vec::new();

    while let Some(event) = decoder.next_event() {
        let Event::Delta(delta) = event else { continue };
        for patch in delta.patches {
            // Whole-wrapper "add": message + conversation_id.
            if patch.op == PatchKind::Add && patch.path.is_empty() {
                if let Some(cid) = patch.value.get("conversation_id").and_then(Value::as_str) {
                    conversation_id = Some(cid.to_string());
                }
                if let Some(parts) = patch
                    .value
                    .get("message")
                    .and_then(|m| m.get("content"))
                    .and_then(|c| c.get("parts"))
                    .and_then(|p| p.as_array())
                {
                    collect_pointers_from_parts(parts, &mut ids);
                }
                continue;
            }
            // Incremental text appends / replaces can carry the pointer string.
            if (patch.op == PatchKind::Append || patch.op == PatchKind::Replace)
                && patch.path == "/message/content/parts/0"
                && let Some(text) = patch.value.as_str()
            {
                scan_text_for_pointers(text, &mut ids);
            }
            // Whole `parts` array replaced with new multimodal parts.
            if patch.op == PatchKind::Replace
                && patch.path == "/message/content/parts"
                && let Some(parts) = patch.value.as_array()
            {
                collect_pointers_from_parts(parts, &mut ids);
            }
        }
    }

    ids.sort();
    ids.dedup();
    let cid = conversation_id.clone().unwrap_or_default();
    (
        ids.into_iter()
            .map(|id| ImagePointer {
                id,
                conversation_id: cid.clone(),
            })
            .collect(),
        conversation_id,
    )
}

pub(super) fn collect_pointers_from_parts(parts: &[Value], ids: &mut Vec<String>) {
    for part in parts {
        if let Some(ptr) = part.get("asset_pointer").and_then(Value::as_str) {
            push_pointer(ptr, ids);
        }
    }
}

fn scan_text_for_pointers(text: &str, ids: &mut Vec<String>) {
    for scheme in ["file-service://", "sediment://"] {
        let mut rest = text;
        while let Some(idx) = rest.find(scheme) {
            let start = idx + scheme.len();
            let tail = &rest[start..];
            let end = tail
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
                .unwrap_or(tail.len());
            if end > 0 {
                let id = &tail[..end];
                let stored = if scheme.starts_with("sed") {
                    format!("sed:{id}")
                } else {
                    id.to_string()
                };
                push_pointer_raw(&stored, ids);
            }
            rest = &tail[end..];
        }
    }
}

fn push_pointer(raw: &str, ids: &mut Vec<String>) {
    if let Some(id) = raw.strip_prefix("file-service://") {
        push_pointer_raw(id, ids);
    } else if let Some(id) = raw.strip_prefix("sediment://") {
        push_pointer_raw(&format!("sed:{id}"), ids);
    }
}

fn push_pointer_raw(id: &str, ids: &mut Vec<String>) {
    if !id.is_empty() && !ids.iter().any(|x| x == id) {
        ids.push(id.to_string());
    }
}

/// Build an OpenAI `images.response` body from `(b64, revised_prompt)` items.
fn build_openai_images_response(items: Vec<(String, String)>) -> Bytes {
    let data: Vec<Value> = items
        .into_iter()
        .map(|(b64, revised_prompt)| json!({ "b64_json": b64, "revised_prompt": revised_prompt }))
        .collect();
    let body = json!({ "created": id::now_secs(), "data": data });
    Bytes::from(serde_json::to_vec(&body).unwrap_or_default())
}

fn local_response(status: http::StatusCode, body: Bytes) -> WireResponse<HttpBody> {
    let mut headers = http::HeaderMap::new();
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    WireResponse {
        status,
        headers,
        body: HttpBody::Bytes(body),
    }
}

/// Orchestrate the full image gen/edit exchange and answer with an OpenAI
/// `images.response`. `model` is the resolved upstream slug; `inbound` is
/// the (possibly multipart) client body.
pub(super) async fn run(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
    model: String,
    inbound: Bytes,
    is_edit: bool,
    unpersonalized: bool,
    project_id: &str,
) -> Result<WireResponse<HttpBody>, UpstreamError> {
    run_inner(
        client,
        auth,
        base,
        model,
        inbound,
        is_edit,
        unpersonalized,
        project_id,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_inner(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
    model: String,
    inbound: Bytes,
    is_edit: bool,
    unpersonalized: bool,
    project_id: &str,
) -> Result<WireResponse<HttpBody>, UpstreamError> {
    let invalid = |message: String| UpstreamError::InvalidRequest(message);
    // 1. Build the chat-shaped body + (edit) upload the source image.
    let (openai_json, upload, count, model) = if is_edit {
        let mut parsed = super::image_upload::parse_edit_body(&inbound)
            .map_err(|e| invalid(format!("image edit: {e}")))?;
        let model = parsed
            .model
            .take()
            .map(|m| super::request::resolve_model(&m))
            .unwrap_or(model);
        let up = super::image_upload::upload(client, auth, base, &parsed)
            .await
            .map_err(|e| UpstreamError::InvalidResponse(format!("image upload: {e}")))?;
        (
            json!({ "messages": [{ "role": "user", "content": parsed.prompt }] }),
            Some(up),
            1usize,
            model,
        )
    } else {
        let req: Value = serde_json::from_slice(&inbound)
            .map_err(|e| invalid(format!("image request parse: {e}")))?;
        let prompt = req.get("prompt").and_then(Value::as_str).unwrap_or("");
        let n = req
            .get("n")
            .and_then(Value::as_u64)
            .unwrap_or(1)
            .clamp(1, 4) as usize;
        (
            json!({ "messages": [{ "role": "user", "content": prompt }] }),
            None,
            n,
            model,
        )
    };

    // Image results require polling a stored conversation. Always keep that
    // conversation inside the selected project, never a normal sidebar chat.
    let mut body_map =
        super::request::build_conversation_body(&openai_json, &model, false, Some(project_id))?;
    if unpersonalized {
        // Flag only (no prompt line): image prompts must stay clean,
        // but the turn still must not read/write account memory.
        body_map.insert("is_do_not_remember".to_string(), json!(true));
    }
    body_map.insert("system_hints".to_string(), json!(["picture_v2"]));
    if let Some(up) = upload.as_ref() {
        super::image_upload::attach_uploaded_image(&mut body_map, up);
    }
    // Fresh per-turn sentinel tokens (stored ones only as fallback).
    let sentinel = match super::sentinel::mint(client, auth, base).await {
        Ok(tokens) => Some(tokens),
        Err(error) => {
            if auth.chat_req_token.is_none() {
                return Err(error);
            }
            None
        }
    };
    let conduit_token = super::turn::prepare_conversation(
        client,
        auth,
        base,
        &model,
        &body_map,
        false,
        unpersonalized,
        sentinel.as_ref(),
    )
    .await;

    let body = serde_json::to_vec(&Value::Object(body_map))
        .map_err(|e| UpstreamError::InvalidRequest(format!("image body serialize: {e}")))?;

    // 3. POST the conversation; buffer the response.
    let url = format!("{base}/backend-api/f/conversation");
    let mut req = http::Request::post(&url)
        .body(HttpBody::Bytes(Bytes::from(body)))
        .map_err(|e| UpstreamError::InvalidConfig(format!("image conversation build: {e}")))?;
    auth.apply_with(&mut req, base, sentinel.as_ref())?;
    super::auth::target_headers(req.headers_mut(), &url);
    if let Some(token) = &conduit_token
        && let Ok(value) = http::HeaderValue::from_str(token)
    {
        req.headers_mut()
            .insert(http::HeaderName::from_static("x-conduit-token"), value);
    }
    let resp = client.send(req).await?;
    let status = resp.status;
    let resp_body = read_body(resp.body).await?;
    if !status.is_success() {
        return Err(UpstreamError::UpstreamResponse {
            status,
            body: resp_body,
        });
    }

    // 4. Pointers: immediate, else poll the conversation (≤180s).
    let (immediate, conv_id) = extract_image_pointers(&resp_body);
    let conv_id = match conv_id {
        Some(cid) => cid,
        None => {
            return Err(UpstreamError::InvalidResponse(
                "chatgpt image response missing conversation_id".into(),
            ));
        }
    };
    let mut pointers = if immediate.is_empty() {
        poll_conversation_for_images(client, auth, base, &conv_id, 180)
            .await
            .map_err(UpstreamError::InvalidResponse)?
    } else {
        immediate
    };
    pointers.truncate(count.max(1));

    // 5. Download each pointer to b64 (empty revised_prompt, like v2).
    let mut items = Vec::new();
    let mut errors = Vec::new();
    for ptr in &pointers {
        match download_image_b64(client, auth, base, ptr).await {
            Ok(b64) => items.push((b64, String::new())),
            Err(e) => errors.push(format!("{}: {e}", ptr.id)),
        }
    }
    if items.is_empty() {
        return Err(UpstreamError::InvalidResponse(format!(
            "no images downloaded ({} pointer(s); errors: {})",
            pointers.len(),
            if errors.is_empty() {
                "none".into()
            } else {
                errors.join(" | ")
            }
        )));
    }

    // 6. Wrap in OpenAI images.response.
    Ok(local_response(
        http::StatusCode::OK,
        build_openai_images_response(items),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_pointers_from_asset_pointer_part() {
        let body = br#"event: delta_encoding
data: "v1"

event: delta
data: {"p":"","o":"add","v":{"message":{"id":"m1","author":{"role":"assistant"},"content":{"content_type":"multimodal_text","parts":[{"asset_pointer":"file-service://file_abc123","size_bytes":100,"width":512,"height":512}]},"status":"finished_successfully"},"conversation_id":"conv-1"},"c":0}

"#;
        let (ptrs, cid) = extract_image_pointers(body);
        assert_eq!(cid.as_deref(), Some("conv-1"));
        assert_eq!(ptrs.len(), 1);
        assert_eq!(ptrs[0].id, "file_abc123");
    }

    #[test]
    fn extracts_pointers_from_text_mentions() {
        let body = br#"event: delta
data: {"v":[{"p":"/message/content/parts/0","o":"append","v":"Here is your image: file-service://file_xyz789"}]}

"#;
        let (ptrs, _) = extract_image_pointers(body);
        assert!(ptrs.iter().any(|p| p.id == "file_xyz789"));
    }

    #[test]
    fn handles_sediment_scheme() {
        let body = br#"event: delta
data: {"p":"","o":"add","v":{"message":{"content":{"content_type":"multimodal_text","parts":[{"asset_pointer":"sediment://sedfoo_bar"}]},"author":{"role":"assistant"}},"conversation_id":"c"},"c":0}

"#;
        let (ptrs, _) = extract_image_pointers(body);
        assert_eq!(ptrs.len(), 1);
        assert_eq!(ptrs[0].id, "sed:sedfoo_bar");
    }
}
