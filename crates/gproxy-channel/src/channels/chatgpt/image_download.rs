//! Conversation polling + image-byte download for the chatgpt image flow.
//!
//! Image generation on chatgpt.com is asynchronous: the `/f/conversation`
//! response only acknowledges the job ("Processing image" tool message);
//! the real `file-service://` / `sediment://` pointers appear later in
//! `GET /backend-api/conversation/{cid}`. [`poll_conversation_for_images`]
//! polls that endpoint until they show up or a deadline passes, then
//! [`download_image_b64`] resolves each pointer to base64 bytes.

use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use gproxy_protocol::{HttpBody, connection::Bytes};
use serde_json::Value;

use super::auth::Auth;
use super::headers::standard_headers;
use super::id;
use super::images::{ImagePointer, collect_pointers_from_parts};
use crate::OutboundClient;
use crate::channel::read_body;
use crate::channels::shared::timer;

/// Build a GET request carrying the standard chatgpt-web headers plus the
/// `oai-device-id`. Used for the authenticated file-service endpoints.
fn authed_get(url: &str, auth: &Auth, base: &str) -> Result<http::Request<HttpBody>, String> {
    let mut req = http::Request::get(url)
        .body(HttpBody::Bytes(Bytes::new()))
        .map_err(|e| format!("build request: {e}"))?;
    *req.headers_mut() = standard_headers(&auth.access_token, base, auth.build_id());
    if let Some(device) = &auth.device_id
        && let Ok(v) = http::HeaderValue::from_str(device)
    {
        req.headers_mut()
            .insert(http::HeaderName::from_static("oai-device-id"), v);
    }
    Ok(req)
}

/// Poll `GET /backend-api/conversation/{cid}` every 3s until image pointers
/// (tool / `image_gen` / `multimodal_text`) appear or `deadline_secs` passes.
pub(super) async fn poll_conversation_for_images(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
    conversation_id: &str,
    deadline_secs: u64,
) -> Result<Vec<ImagePointer>, String> {
    let url = format!("{base}/backend-api/conversation/{conversation_id}");
    let deadline_ms = id::now_ms() + (deadline_secs * 1000) as i64;

    loop {
        let req = authed_get(&url, auth, base)?;
        let resp = client
            .send(req)
            .await
            .map_err(|e| format!("poll conv: {e}"))?;
        let status = resp.status;
        let body = read_body(resp.body).await.map_err(|e| e.to_string())?;
        if !status.is_success() {
            if id::now_ms() >= deadline_ms {
                return Err(format!("poll conv timed out with status {status}"));
            }
            timer::sleep(Duration::from_secs(3)).await;
            continue;
        }
        let json: Value = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(_) => {
                if id::now_ms() >= deadline_ms {
                    return Err("poll conv: bad body".into());
                }
                timer::sleep(Duration::from_secs(3)).await;
                continue;
            }
        };
        let ids = scan_mapping_for_pointers(&json);
        if !ids.is_empty() {
            return Ok(ids
                .into_iter()
                .map(|id| ImagePointer {
                    id,
                    conversation_id: conversation_id.to_string(),
                })
                .collect());
        }
        if id::now_ms() >= deadline_ms {
            return Err("poll conv: no image pointers before deadline".into());
        }
        timer::sleep(Duration::from_secs(3)).await;
    }
}

/// Walk the conversation `mapping` for tool messages of an `image_gen`
/// async task whose content is `multimodal_text`, collecting asset pointers.
fn scan_mapping_for_pointers(json: &Value) -> Vec<String> {
    let mut ids = Vec::new();
    let Some(mapping) = json.get("mapping").and_then(|m| m.as_object()) else {
        return ids;
    };
    for node in mapping.values() {
        let Some(msg) = node.get("message") else {
            continue;
        };
        let role = msg
            .get("author")
            .and_then(|a| a.get("role"))
            .and_then(Value::as_str);
        if role != Some("tool") {
            continue;
        }
        let async_kind = msg
            .get("metadata")
            .and_then(|m| m.get("async_task_type"))
            .and_then(Value::as_str);
        if async_kind != Some("image_gen") {
            continue;
        }
        let content_type = msg
            .get("content")
            .and_then(|c| c.get("content_type"))
            .and_then(Value::as_str);
        if content_type != Some("multimodal_text") {
            continue;
        }
        if let Some(parts) = msg
            .get("content")
            .and_then(|c| c.get("parts"))
            .and_then(Value::as_array)
        {
            collect_pointers_from_parts(parts, &mut ids);
        }
    }
    ids
}

/// Resolve one image pointer to standard-base64 bytes via the 2-step
/// download: step1 (authenticated) yields a presigned `download_url`;
/// step2 fetches that url. Both steps are authenticated (Bearer + device):
/// the resolved url is a SAME-HOST `chatgpt.com/backend-api/estuary/content`
/// endpoint that 403s ("File stream access denied") if fetched without the
/// API auth.
pub(super) async fn download_image_b64(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
    ptr: &ImagePointer,
) -> Result<String, String> {
    let endpoint_id = ptr.id.strip_prefix("sed:").unwrap_or(&ptr.id);
    // Route by ID FORMAT first (the v2 learning: the backend wraps
    // image-gen `file_…` ids in a `sediment://` scheme, but they download
    // via the file-service endpoint; only genuine non-`file_` sediment ids
    // use the attachment endpoint). gpt4free's current routing is by
    // scheme (`/files/{id}/download` for file-service://) — try the other
    // shape when the primary refuses.
    let is_file_service = endpoint_id.starts_with("file_") || endpoint_id.starts_with("file-");
    let attachment_url = format!(
        "{base}/backend-api/conversation/{}/attachment/{}/download",
        ptr.conversation_id, endpoint_id
    );
    let primary = if is_file_service {
        format!(
            "{base}/backend-api/files/download/{}?conversation_id={}&inline=false",
            endpoint_id, ptr.conversation_id
        )
    } else {
        attachment_url.clone()
    };
    let alternate = if ptr.id.starts_with("sed:") {
        attachment_url
    } else {
        format!("{base}/backend-api/files/{endpoint_id}/download")
    };
    let mut candidates = vec![primary];
    if alternate != candidates[0] {
        candidates.push(alternate);
    }
    let mut last_error = String::new();
    let mut download_url = None;
    for url in &candidates {
        match download_step1(client, auth, base, url).await {
            Ok(resolved) => {
                download_url = Some(resolved);
                break;
            }
            Err(error) => last_error = error,
        }
    }
    let download_url = match download_url {
        Some(url) => url,
        None => return Err(last_error),
    };

    // Step 2: fetch the resolved `download_url` with the SAME authenticated
    // header set as step1 (Bearer + device) plus the image `accept` and the
    // conversation `referer` the browser sends — a bare fetch yields 403
    // "File stream access denied".
    let mut step2_req = authed_get(&download_url, auth, base)?;
    let h = step2_req.headers_mut();
    h.insert(
        http::header::ACCEPT,
        http::HeaderValue::from_static(
            "image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8",
        ),
    );
    h.insert(
        http::header::REFERER,
        http::HeaderValue::from_str(&format!("{base}/c/{}", ptr.conversation_id))
            .unwrap_or_else(|_| http::HeaderValue::from_static("https://chatgpt.com/")),
    );
    let step2 = client
        .send(step2_req)
        .await
        .map_err(|e| format!("download step2: {e}"))?;
    let step2_status = step2.status;
    let step2_body = read_body(step2.body).await.map_err(|e| e.to_string())?;
    if !step2_status.is_success() {
        return Err(format!(
            "download step2 {}: {}",
            step2_status,
            snippet(&step2_body)
        ));
    }
    Ok(STANDARD.encode(&step2_body))
}

/// Step 1 of the download: resolve `url` to its presigned `download_url`.
async fn download_step1(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
    url: &str,
) -> Result<String, String> {
    let step1 = client
        .send(authed_get(url, auth, base)?)
        .await
        .map_err(|e| format!("download step1: {e}"))?;
    let status = step1.status;
    let body = read_body(step1.body).await.map_err(|e| e.to_string())?;
    if !status.is_success() {
        return Err(format!("download step1 {}: {}", status, snippet(&body)));
    }
    let parsed: Value =
        serde_json::from_slice(&body).map_err(|e| format!("download step1 decode: {e}"))?;
    parsed
        .get("download_url")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| format!("missing download_url in step1: {}", snippet(&body)))
}

/// First 200 chars of a (possibly non-UTF8) body, for error context.
fn snippet(body: &[u8]) -> String {
    String::from_utf8_lossy(body).chars().take(200).collect()
}
