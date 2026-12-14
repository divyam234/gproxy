//! Project discovery and provisioning.
//!
//! A project is only a conversation container. Per-agent and per-session
//! system prompts and tools are sent natively on the turn; none are stored
//! as shared project instructions or files.
use super::{auth::Auth, id, request};
use crate::{OutboundClient, channel::read_body};
use futures_util::lock::Mutex as AsyncMutex;
use gproxy_protocol::{
    HttpBody,
    capability::{CasResult, StateWrite},
    connection::Bytes,
};
use gproxy_upstream::{UpstreamError, UpstreamState};
use http::{HeaderMap, Method};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

pub(super) fn harness(headers: &HeaderMap) -> Option<&'static str> {
    if let Some(value) = headers.get("x-gproxy-harness") {
        return match value.to_str().ok()?.trim().to_ascii_lowercase().as_str() {
            "opencode" => Some("opencode"),
            "omp" | "oh-my-pi" => Some("omp"),
            _ => None,
        };
    }
    let ua = headers
        .get("user-agent")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_ascii_lowercase();
    if ua.contains("oh-my-pi") || ua.starts_with("omp/") {
        Some("omp")
    } else if headers.contains_key("x-opencode-session-id")
        || headers.contains_key("x-opencode-client")
        || ua.starts_with("opencode/")
    {
        Some("opencode")
    } else {
        None
    }
}

#[derive(Default)]
struct Cache {
    id: String,
    checked: i64,
}
type Slots = HashMap<String, Arc<AsyncMutex<Cache>>>;

#[derive(Clone, Serialize, Deserialize)]
struct ProjectRecord {
    id: String,
    checked_ms: i64,
}

#[derive(Clone, Serialize, Deserialize)]
struct ProjectHealth {
    project: String,
    project_id: String,
    status: String,
    error: String,
    updated_ms: i64,
}

static SLOTS: OnceLock<Mutex<Slots>> = OnceLock::new();
const CACHE_TTL_MS: i64 = 300_000;
const RECORD_TTL_MS: i64 = 30 * 24 * 60 * 60 * 1000;

fn invalid(reason: &str) -> UpstreamError {
    UpstreamError::InvalidResponse(format!("chatgpt project: {reason}"))
}

/// Fixed guidance for a managed harness project, delivered as a native
/// system message. The project stores no instructions and no files.
pub(super) fn managed_system_guidance() -> String {
    "Follow the active chat's instructions and available tools. Only the client executes tools. Never use ChatGPT's built-in web search, code interpreter, Python sandbox, image generation, or other server-side tools; use only the active MCP connector's tools. Never invent results or use another conversation's task context.".to_owned()
}
pub(super) fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}
fn gizmo(v: &Value) -> &Value {
    let v = v.get("resource").unwrap_or(v);
    v.pointer("/gizmo/gizmo")
        .or_else(|| v.get("gizmo"))
        .unwrap_or(v)
}
fn project_id(v: &Value) -> Result<String, UpstreamError> {
    gizmo(v)["id"]
        .as_str()
        .filter(|s| s.starts_with("g-p-") && valid_id(s))
        .map(str::to_owned)
        .ok_or_else(|| invalid("missing project id"))
}
fn expiry_time(ms: i64) -> std::time::SystemTime {
    std::time::UNIX_EPOCH + Duration::from_millis(ms.max(0) as u64)
}
pub(super) fn account_key(auth: &Auth, account_hint: &str) -> String {
    // A refreshed access token must not look like a different account. The
    // credential's stable user id wins, then the preserved device id.
    let source = if !account_hint.trim().is_empty() {
        format!("user:{}", account_hint.trim())
    } else if let Some(device) = auth.device_id.as_deref().filter(|s| !s.trim().is_empty()) {
        format!("device:{device}")
    } else {
        format!("token:{}", auth.access_token)
    };
    request::message_hash("chatgpt-project-account", &source)
}
pub(super) fn state_key(prefix: &str, account: &str, managed: bool, name: &str) -> String {
    format!(
        "chatgpt-project-{prefix}:{}",
        request::message_hash("chatgpt-project", &format!("{account}:{managed}:{name}"),)
    )
}
async fn load_record(state: &Arc<dyn UpstreamState>, key: &str) -> Option<ProjectRecord> {
    let entry = state.get(key).await.ok().flatten()?;
    serde_json::from_slice(&entry.payload).ok()
}
async fn save_record(state: &Arc<dyn UpstreamState>, key: &str, record: &ProjectRecord) {
    let Ok(payload) = serde_json::to_vec(record) else {
        return;
    };
    for _ in 0..3 {
        let expected = match state.get(key).await {
            Ok(entry) => entry.map(|entry| entry.version),
            Err(_) => return,
        };
        let write = StateWrite {
            payload: Bytes::from(payload.clone()),
            expires_at: Some(expiry_time(id::now_ms() + RECORD_TTL_MS)),
        };
        match state.compare_exchange(key, expected, Some(write)).await {
            Ok(CasResult::Applied(_)) => return,
            Ok(CasResult::Conflict) => continue,
            Err(_) => return,
        }
    }
}
async fn save_health(state: &Arc<dyn UpstreamState>, key: &str, mut health: ProjectHealth) {
    for _ in 0..3 {
        health.updated_ms = id::now_ms();
        let Ok(payload) = serde_json::to_vec(&health) else {
            return;
        };
        let expected = match state.get(key).await {
            Ok(entry) => entry.map(|entry| entry.version),
            Err(_) => return,
        };
        let write = StateWrite {
            payload: Bytes::from(payload),
            expires_at: Some(expiry_time(id::now_ms() + RECORD_TTL_MS)),
        };
        match state.compare_exchange(key, expected, Some(write)).await {
            Ok(CasResult::Applied(_)) => return,
            Ok(CasResult::Conflict) => continue,
            Err(_) => return,
        }
    }
}
fn health_error(error: &UpstreamError, token: &str) -> String {
    let mut text = error.to_string();
    if !token.is_empty() {
        text = text.replace(token, "[redacted]");
    }
    text.chars().take(240).collect()
}

struct Api<'a> {
    client: &'a dyn OutboundClient,
    auth: &'a Auth,
    base: &'a str,
}
impl Api<'_> {
    async fn send(&self, method: Method, path: &str, data: Value) -> Result<Bytes, UpstreamError> {
        let bytes = if data.is_null() {
            Bytes::new()
        } else {
            Bytes::from(data.to_string())
        };
        let mut req = http::Request::builder()
            .method(method)
            .uri(format!("{}/backend-api/{path}", self.base))
            .body(HttpBody::Bytes(bytes))
            .map_err(|_| invalid("invalid request"))?;
        self.auth.apply(&mut req, self.base)?;
        let response = self.client.send(req).await?;
        let body = read_body(response.body).await?;
        if !response.status.is_success() {
            return Err(UpstreamError::UpstreamResponse {
                status: response.status,
                body,
            });
        }
        Ok(body)
    }
    async fn json(&self, method: Method, path: &str, data: Value) -> Result<Value, UpstreamError> {
        let bytes = self.send(method, path, data).await?;
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| invalid("invalid JSON"))?;
        if !value["error"].is_null() {
            return Err(invalid("request rejected"));
        }
        Ok(value)
    }
    async fn find(&self, name: &str) -> Result<Option<String>, UpstreamError> {
        let mut path =
            "gizmos/snorlax/sidebar?owned_only=true&conversations_per_gizmo=0&limit=50".to_owned();
        let mut seen = HashSet::new();
        loop {
            let page = self.json(Method::GET, &path, Value::Null).await?;
            for item in page["items"]
                .as_array()
                .ok_or_else(|| invalid("invalid project list"))?
            {
                let g = gizmo(item);
                if g["display"]["name"].as_str() == Some(name) {
                    return project_id(g).map(Some);
                }
                if !g["id"].is_string() {
                    return Err(invalid("unrecognized project entry"));
                }
            }
            let cursor = match &page["cursor"] {
                Value::Null if page["has_more"] != true => return Ok(None),
                Value::Number(n) => n.to_string(),
                Value::String(s) if !s.is_empty() => s.clone(),
                _ => return Err(invalid("invalid project cursor")),
            };
            if !seen.insert(cursor.clone()) || seen.len() > 100 {
                return Err(invalid("project pagination loop"));
            }
            path.truncate(path.find("&cursor=").unwrap_or(path.len()));
            path.push_str("&cursor=");
            for byte in cursor.bytes() {
                path.push_str(&format!("%{byte:02X}"));
            }
        }
    }
}

pub(super) async fn resolve(
    client: &dyn OutboundClient,
    state: &Arc<dyn UpstreamState>,
    auth: &Auth,
    base: &str,
    name: &str,
    managed: bool,
    account_hint: &str,
) -> Result<String, UpstreamError> {
    let account = account_key(auth, account_hint);
    let record_key = state_key("record", &account, managed, name);
    let health_key = state_key("health", &account, managed, name);
    let slot_key = format!("{account}:{managed}:{name}");
    let slot = {
        let mut slots = SLOTS
            .get_or_init(Default::default)
            .lock()
            .map_err(|_| invalid("cache unavailable"))?;
        if slots.len() >= 256 {
            slots.retain(|_, s| Arc::strong_count(s) > 1);
        }
        slots.entry(slot_key).or_default().clone()
    };
    let mut cache = slot.lock().await;
    let api = Api { client, auth, base };
    let result = resolve_inner(&api, state, &record_key, &mut cache, name, managed).await;
    match &result {
        Ok(id) => {
            save_record(
                state,
                &record_key,
                &ProjectRecord {
                    id: id.clone(),
                    checked_ms: cache.checked,
                },
            )
            .await;
            save_health(
                state,
                &health_key,
                ProjectHealth {
                    project: name.to_owned(),
                    project_id: id.clone(),
                    status: "ready".into(),
                    error: String::new(),
                    updated_ms: id::now_ms(),
                },
            )
            .await;
        }
        Err(error) => {
            save_health(
                state,
                &health_key,
                ProjectHealth {
                    project: name.to_owned(),
                    project_id: cache.id.clone(),
                    status: "error".into(),
                    error: health_error(error, &auth.access_token),
                    updated_ms: id::now_ms(),
                },
            )
            .await;
        }
    }
    result
}

async fn resolve_inner(
    api: &Api<'_>,
    state: &Arc<dyn UpstreamState>,
    record_key: &str,
    cache: &mut Cache,
    name: &str,
    managed: bool,
) -> Result<String, UpstreamError> {
    if cache.id.is_empty()
        && let Some(record) = load_record(state, record_key).await
        && valid_id(&record.id)
    {
        cache.id = record.id;
        cache.checked = record.checked_ms;
    }
    if !cache.id.is_empty() && id::now_ms() - cache.checked < CACHE_TTL_MS {
        return Ok(cache.id.clone());
    }

    // Managed projects store no instructions and no files: their fixed
    // guidance is a native system message on the turn itself.
    let instructions = String::new();

    // Revalidate a stale manual project by ID before doing a sidebar scan.
    if !cache.id.is_empty() && !managed {
        let path = format!("gizmos/{}", cache.id);
        if let Ok(detail) = api.json(Method::GET, &path, Value::Null).await
            && project_id(&detail).is_ok_and(|id| id == cache.id)
            && gizmo(&detail)["display"]["name"].as_str() == Some(name)
        {
            cache.checked = id::now_ms();
            return Ok(cache.id.clone());
        }
    }

    let id = match api.find(name).await? {
        Some(id) => id,
        None => {
            let mut data = json!({"name":name,"instructions":instructions});
            if managed {
                data["memory_scope"] = json!("project_v2");
            }
            project_id(&api.json(Method::POST, "projects", data).await?)?
        }
    };

    cache.id = id.clone();
    cache.checked = id::now_ms();
    Ok(id)
}
