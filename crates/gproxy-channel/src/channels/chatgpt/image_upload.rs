//! Input parsing + 3-step file upload for `/v1/images/edits` and for image
//! attachments on chat turns.
//!
//! Clients send image-edit requests as **multipart/form-data** (`image` +
//! `prompt` parts; OpenAI SDK default) or as **JSON** (`{image, prompt}`
//! where `image` is a `data:<mime>;base64,…` URL). Both flatten into
//! [`ParsedEdit`], whose bytes are uploaded to chatgpt.com via the 3-step
//! files API before a `/f/conversation` body references them via an
//! `image_asset_pointer`.

use gproxy_protocol::{HttpBody, WireResponse, connection::Bytes};
use serde_json::Value;

use std::time::Duration;

use super::auth::Auth;
use super::headers::standard_headers;
use crate::OutboundClient;
use crate::channel::read_body;
use crate::channels::shared::timer;

mod input;

use input::probe_dimensions;
pub(super) use input::{ParsedEdit, parse_edit_body};

/// Server-assigned file id + image dimensions, needed for the conversation
/// body's `image_asset_pointer`.
#[derive(Debug, Clone)]
pub(super) struct UploadResult {
    pub file_id: String,
    pub size_bytes: u64,
    pub width: u32,
    pub height: u32,
    pub filename: String,
    pub mime_type: String,
}

/// Three-step raw-image upload to chatgpt.com's files API:
/// 1. `POST /backend-api/files` → `{upload_url, file_id}` (presigned Azure Blob).
/// 2. `PUT <upload_url>` raw bytes with `x-ms-blob-type: BlockBlob`
///    (+ `x-ms-version`, as the web frontend sends).
/// 3. `POST /backend-api/files/{file_id}/uploaded` `{}` to activate the
///    file (gpt4free's current flow); the v2 `process_upload_stream` call
///    is tried when that is refused.
pub(super) async fn upload(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
    parsed: &ParsedEdit,
) -> Result<UploadResult, String> {
    let (width, height) = probe_dimensions(&parsed.image_bytes).unwrap_or((1024, 1024));
    let size_bytes = parsed.image_bytes.len() as u64;

    // Step 1: request the upload URL.
    let step1_body = serde_json::json!({
        "file_name": parsed.filename,
        "file_size": size_bytes,
        "use_case": "multimodal",
        "timezone_offset_min": -480,
        "reset_rate_limits": false,
        "store_in_library": true,
        "library_persistence_mode": "opportunistic",
    });
    let step1 = post_json(
        client,
        auth,
        base,
        &format!("{base}/backend-api/files"),
        &step1_body,
    )
    .await?;
    if !step1.status.is_success() {
        return Err(format!(
            "upload step1 {}: {}",
            step1.status,
            snip(&step1.body)
        ));
    }
    let s1: Value =
        serde_json::from_slice(&step1.body).map_err(|e| format!("upload step1 decode: {e}"))?;
    let upload_url = s1
        .get("upload_url")
        .and_then(Value::as_str)
        .ok_or("upload step1: missing upload_url")?
        .to_string();
    let file_id = s1
        .get("file_id")
        .and_then(Value::as_str)
        .ok_or("upload step1: missing file_id")?
        .to_string();

    put_blob(
        client,
        base,
        &upload_url,
        &parsed.mime_type,
        Bytes::from(parsed.image_bytes.clone()),
    )
    .await?;

    // Blob writes are eventually consistent; the web client (and
    // gpt4free) waits a beat before activating.
    timer::sleep(Duration::from_secs(1)).await;

    // Step 3: activate via /files/{id}/uploaded (current flow). Fall back
    // to the v2 process_upload_stream call when refused.
    let step3 = post_json(
        client,
        auth,
        base,
        &format!("{base}/backend-api/files/{file_id}/uploaded"),
        &serde_json::json!({}),
    )
    .await?;
    if !step3.status.is_success() {
        let step3_body = serde_json::json!({
            "file_id": file_id,
            "use_case": "multimodal",
            "index_for_retrieval": false,
            "file_name": parsed.filename,
            "library_persistence_mode": "opportunistic",
            "metadata": {"store_in_library": true},
        });
        let fallback = post_json(
            client,
            auth,
            base,
            &format!("{base}/backend-api/files/process_upload_stream"),
            &step3_body,
        )
        .await?;
        if !fallback.status.is_success() {
            return Err(format!(
                "upload step3 {}: {} (fallback {}: {})",
                step3.status,
                snip(&step3.body),
                fallback.status,
                snip(&fallback.body)
            ));
        }
    }

    Ok(UploadResult {
        file_id,
        size_bytes,
        width,
        height,
        filename: parsed.filename.clone(),
        mime_type: parsed.mime_type.clone(),
    })
}

pub(super) async fn put_blob(
    client: &dyn OutboundClient,
    base: &str,
    upload_url: &str,
    mime_type: &str,
    bytes: Bytes,
) -> Result<(), String> {
    // Step 2: PUT raw bytes to Azure Blob.
    let mut put_req = http::Request::put(upload_url)
        .body(HttpBody::Bytes(bytes))
        .map_err(|e| format!("upload step2 build: {e}"))?;
    let h = put_req.headers_mut();
    if let Ok(v) = http::HeaderValue::from_str(mime_type) {
        h.insert(http::header::CONTENT_TYPE, v);
    }
    h.insert(
        http::HeaderName::from_static("x-ms-blob-type"),
        http::HeaderValue::from_static("BlockBlob"),
    );
    h.insert(
        http::HeaderName::from_static("x-ms-version"),
        http::HeaderValue::from_static("2020-04-08"),
    );
    h.insert(
        http::header::ORIGIN,
        http::HeaderValue::from_str(base)
            .unwrap_or_else(|_| http::HeaderValue::from_static("https://chatgpt.com")),
    );
    let step2_resp = client
        .send(put_req)
        .await
        .map_err(|e| format!("upload step2: {e}"))?;
    let step2_body = read_body(step2_resp.body)
        .await
        .map_err(|e| e.to_string())?;
    if !step2_resp.status.is_success() {
        return Err(format!(
            "upload step2 {}: {}",
            step2_resp.status,
            snip(&step2_body)
        ));
    }

    Ok(())
}

struct JsonReply {
    status: http::StatusCode,
    body: Bytes,
}

/// POST a JSON body with the standard chatgpt-web headers.
async fn post_json(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
    url: &str,
    body: &Value,
) -> Result<JsonReply, String> {
    let bytes = serde_json::to_vec(body).map_err(|e| format!("encode: {e}"))?;
    let mut req = http::Request::post(url)
        .body(HttpBody::Bytes(Bytes::from(bytes)))
        .map_err(|e| format!("build: {e}"))?;
    *req.headers_mut() = standard_headers(&auth.access_token, base, auth.build_id());
    let response: WireResponse = client.send(req).await.map_err(|e| format!("send: {e}"))?;
    let status = response.status;
    let body = read_body(response.body).await.map_err(|e| e.to_string())?;
    Ok(JsonReply { status, body })
}

fn snip(body: &[u8]) -> String {
    String::from_utf8_lossy(body).chars().take(200).collect()
}

/// Attach an uploaded image onto the conversation body's single user
/// message: the content becomes `multimodal_text`, `parts[0]` an
/// `image_asset_pointer`, the prompt text `parts[1]`, and
/// `metadata.attachments[0]` describes the file. Multiple uploads append
/// after the first, in order.
pub(super) fn attach_uploaded_image(
    body: &mut serde_json::Map<String, Value>,
    upload: &UploadResult,
) {
    let Some(messages) = body.get_mut("messages").and_then(|m| m.as_array_mut()) else {
        return;
    };
    if messages.is_empty() {
        return;
    }
    let user_msg = &mut messages[0];
    // Latest frontend shape (gpt4free create_messages): a bare
    // file-service:// pointer part (no content_type key) and attachment
    // metadata with camelCase mimeType.
    let asset = serde_json::json!({
        "asset_pointer": format!("file-service://{}", upload.file_id),
        "size_bytes": upload.size_bytes,
        "width": upload.width,
        "height": upload.height,
    });
    let attachment = serde_json::json!({
        "id": upload.file_id,
        "mimeType": upload.mime_type,
        "name": upload.filename,
        "size": upload.size_bytes,
        "width": upload.width,
        "height": upload.height,
    });
    let prompt_text = {
        let content = user_msg.get_mut("content");
        let parts = content
            .and_then(|c| c.get_mut("parts"))
            .and_then(Value::as_array_mut);
        match parts {
            Some(parts) if parts.first().is_some_and(Value::is_object) => {
                // Already multimodal (an earlier attachment): insert the
                // new asset before the trailing prompt text part.
                let at = parts
                    .iter()
                    .position(Value::is_string)
                    .unwrap_or(parts.len());
                parts.insert(at, asset);
                String::new()
            }
            Some(parts) => {
                let text = parts
                    .first()
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                *parts = vec![asset];
                text
            }
            None => String::new(),
        }
    };
    if let Some(obj) = user_msg.get_mut("content").and_then(Value::as_object_mut) {
        obj.insert(
            "content_type".into(),
            Value::String("multimodal_text".into()),
        );
        if !prompt_text.is_empty()
            && let Some(parts) = obj.get_mut("parts").and_then(Value::as_array_mut)
        {
            parts.push(Value::String(prompt_text));
        }
    }
    if let Some(md) = user_msg.get_mut("metadata").and_then(Value::as_object_mut) {
        let attachments = md
            .entry("attachments")
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Some(list) = attachments.as_array_mut() {
            list.push(attachment);
        }
    }
}
