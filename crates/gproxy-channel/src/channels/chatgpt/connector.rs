//! Per-harness MCP connector provisioning for the ChatGPT account.
//!
//! When MCP is configured, each harness project gets a custom MCP
//! connector in the ChatGPT account pointing at this gateway's MCP
//! endpoint (`{server}/mcp/{token}`). ChatGPT then calls harness tools
//! natively over MCP; the gateway maps each call to a normal
//! `function_call` for the harness client, which executes it with its
//! native tools (see the `bridge` module).
//!
//! The public server URL comes from an auto-created **static Cloudflare
//! Tunnel** per harness: the only required setting is `mcp_cf_token`.
//! The zone/domain is detected from the Cloudflare token and the request
//! host, the tunnel and proxied DNS CNAME are created/reused, the tunnel
//! connector token is handed to the host's `cloudflared` manager via the
//! bridge registry, and the MCP path token is generated automatically.
//! Undocumented overrides remain for explicit URLs, domains, origins and
//! fixed path tokens; they are not exposed in the console.
//!
//! Wire sequence for the connector itself (verified live, Dec 2026):
//!   1. `POST /aip/connectors/mcp` creates it (backend probes the MCP
//!      server and safety-scans tool descriptions; status ONLY_ME).
//!   2. `POST /aip/connectors/links/noauth` links it — without a link the
//!      model reports the tool unavailable and no call ever arrives.
//!   3. `GET /system_hints?mode=plugins&gizmo_id=<project>` confirms the
//!      catalog hint (`plugin:<connector_id>` for custom connectors).
//!
//! The client toolset is registered under the connector token *before*
//! creation so the creation probe snapshots the real tools. Any
//! provisioning failure degrades the turn to a plain completion (with a
//! one-hour negative cache on the creation path) instead of failing it.
use super::{ChatGptConfig, auth::Auth, bridge, id, project, request};
use crate::{OutboundClient, channel::read_body};
use futures_util::lock::Mutex as AsyncMutex;
use gproxy_protocol::{
    HttpBody,
    capability::{CasResult, StateWrite},
    connection::Bytes,
};
use gproxy_upstream::{UpstreamError, UpstreamState};
use http::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

const CACHE_TTL_MS: i64 = 300_000;
const PLUGIN_CACHE_TTL_MS: i64 = 24 * 60 * 60 * 1000;
const RECORD_TTL_MS: i64 = 30 * 24 * 60 * 60 * 1000;
const FAILURE_TTL_MS: i64 = 60 * 60 * 1000;
const CF_API: &str = "https://api.cloudflare.com/client/v4";
const DOMAIN_TTL_MS: i64 = 6 * 60 * 60 * 1000;
static DOMAIN_CACHE: OnceLock<Mutex<HashMap<String, (String, i64)>>> = OnceLock::new();
static PLUGIN_CACHE: OnceLock<Mutex<HashMap<String, (Vec<Value>, i64)>>> = OnceLock::new();

pub(super) struct ResolvedConnector {
    pub hint: String,
    pub token: String,
    pub lease: Arc<tokio::sync::OwnedMutexGuard<()>>,
    pub pump: Option<Arc<bridge::Pump>>,
}

#[derive(Clone, Serialize, Deserialize)]
struct ConnectorRecord {
    connector_id: String,
    token: String,
    #[serde(default)]
    hint: Option<String>,
    #[serde(default)]
    link_id: Option<String>,
    #[serde(default)]
    tools_hash: String,
    #[serde(default)]
    cf_tunnel_id: Option<String>,
    #[serde(default)]
    cf_hostname: Option<String>,
    #[serde(default)]
    cf_token: Option<String>,
    checked_ms: i64,
}

impl ConnectorRecord {
    /// Restore the process-local manager registry from persisted state.
    /// Invalidate freshness on restart so failed readiness cannot be
    /// bypassed by the next request.
    async fn restore_tunnel(&mut self) -> bool {
        let (Some(hostname), Some(token)) = (&self.cf_hostname, &self.cf_token) else {
            return false;
        };
        let restored = !bridge::tunnel_specs()
            .await
            .iter()
            .any(|spec| spec.hostname == *hostname && spec.token == *token);
        bridge::register_tunnel_spec(bridge::TunnelSpec {
            hostname: hostname.clone(),
            token: token.clone(),
        })
        .await;
        if restored {
            self.checked_ms = 0;
        }
        restored
    }
}

#[derive(Default)]
struct Cache {
    record: Option<ConnectorRecord>,
}

type Slots = HashMap<String, Arc<AsyncMutex<Cache>>>;
static SLOTS: OnceLock<Mutex<Slots>> = OnceLock::new();
static FAILURES: OnceLock<Mutex<HashMap<String, i64>>> = OnceLock::new();

fn invalid(reason: &str) -> UpstreamError {
    UpstreamError::InvalidResponse(format!("chatgpt connector: {reason}"))
}

fn expiry_time(ms: i64) -> std::time::SystemTime {
    std::time::UNIX_EPOCH + Duration::from_millis(ms.max(0) as u64)
}

fn negatively_cached(key: &str) -> bool {
    let Some(map) = FAILURES.get() else {
        return false;
    };
    let Ok(map) = map.lock() else {
        return false;
    };
    map.get(key)
        .is_some_and(|failed_at| id::now_ms() - failed_at < FAILURE_TTL_MS)
}

fn stamp_failure(key: &str) {
    let map = FAILURES.get_or_init(|| Mutex::new(HashMap::new()));
    if let Ok(mut map) = map.lock() {
        if map.len() >= 256 {
            map.retain(|_, at| id::now_ms() - *at < FAILURE_TTL_MS);
        }
        map.insert(key.to_owned(), id::now_ms());
    }
}

fn clear_failure(key: &str) {
    if let Some(map) = FAILURES.get()
        && let Ok(mut map) = map.lock()
    {
        map.remove(key);
    }
}

async fn load_record(state: &Arc<dyn UpstreamState>, key: &str) -> Option<ConnectorRecord> {
    let entry = state.get(key).await.ok().flatten()?;
    serde_json::from_slice(&entry.payload).ok()
}

async fn save_record(state: &Arc<dyn UpstreamState>, key: &str, record: &ConnectorRecord) {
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

struct Api<'a> {
    client: &'a dyn OutboundClient,
    auth: &'a Auth,
    base: &'a str,
}

/// Per-turn selection, never an account-wide plugin setting.
#[derive(Clone)]
pub(super) struct PluginScope {
    hint: String,
    disabled: Vec<String>,
}

impl PluginScope {
    fn from_inventory(entries: &[Value], hint: &str) -> Result<Self, UpstreamError> {
        let selected = hint
            .strip_prefix("plugin:")
            .or_else(|| hint.strip_prefix("connector:"))
            .filter(|id| project::valid_id(id))
            .ok_or_else(|| invalid("invalid harness connector hint"))?;
        let mut found = false;
        let mut disabled = Vec::new();
        for entry in entries {
            let id = entry["id"]
                .as_str()
                .ok_or_else(|| invalid("missing installed plugin id"))?;
            if !project::valid_id(id) {
                return Err(invalid("invalid installed plugin id"));
            }
            if entry["connector_id"].as_str() == Some(selected)
                || entry["canonical_app_id"].as_str() == Some(selected)
            {
                found = true;
            } else if !disabled.iter().any(|other| other == id) {
                disabled.push(id.to_owned());
            }
        }
        if !found {
            return Err(invalid("harness connector missing from installed plugins"));
        }
        Ok(Self {
            hint: hint.to_owned(),
            disabled,
        })
    }

    pub(super) fn apply(&self, body: &mut serde_json::Map<String, Value>) {
        // Replace rather than append: caller-supplied hints must not select
        // another plugin alongside the harness.
        body.insert("system_hints".into(), json!([self.hint]));
        body.insert("disabled_plugin_ids".into(), json!(self.disabled));
        if let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) {
            for message in messages {
                if message.pointer("/author/role").and_then(Value::as_str) == Some("user")
                    && let Some(metadata) =
                        message.get_mut("metadata").and_then(Value::as_object_mut)
                {
                    metadata.insert("system_hints".into(), json!([self.hint]));
                    // These are populated by deep-research mode, which must
                    // not survive selecting a harness-only connector.
                    metadata.remove("selected_mcp_sources");
                    metadata.remove("selected_sources");
                    metadata.remove("caterpillar_selected_sources");
                }
            }
        }
    }

    pub(super) fn permits(&self, connector_id: Option<&str>) -> bool {
        connector_id.is_some_and(|id| {
            self.hint
                .strip_prefix("plugin:")
                .or_else(|| self.hint.strip_prefix("connector:"))
                == Some(id)
        })
    }
}

fn cached_plugin_inventory(key: &str) -> Option<Vec<Value>> {
    let cache = PLUGIN_CACHE.get()?.lock().ok()?;
    let (entries, fetched_ms) = cache.get(key)?;
    (id::now_ms() - *fetched_ms < PLUGIN_CACHE_TTL_MS).then(|| entries.clone())
}

fn store_plugin_inventory(key: &str, entries: &[Value]) {
    let cache = PLUGIN_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Ok(mut cache) = cache.lock() {
        let now = id::now_ms();
        if cache.len() >= 256 {
            cache.retain(|_, (_, at)| now - *at < PLUGIN_CACHE_TTL_MS);
        }
        cache.insert(key.to_owned(), (entries.to_vec(), now));
    }
}

/// Resolve the per-conversation plugin scope from the installed inventory.
/// The inventory is cached per account so ordinary turns do not list every
/// plugin on each request; it refreshes at most once per day.
pub(super) async fn plugin_scope(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
    account_hint: &str,
    hint: &str,
) -> Result<PluginScope, UpstreamError> {
    let account = project::account_key(auth, account_hint);
    let cache_key = request::message_hash(
        "chatgpt-plugin-inventory",
        &format!("{account}:{}", base.trim_end_matches('/')),
    );
    if let Some(entries) = cached_plugin_inventory(&cache_key) {
        return PluginScope::from_inventory(&entries, hint);
    }
    let api = Api { client, auth, base };
    let mut entries = Vec::new();
    let mut cursors = Vec::new();
    let mut path = "ps/plugins/installed?limit=1000&includeExtensions=true".to_owned();
    for _ in 0..64 {
        let page = api.json(Method::GET, &path, Value::Null).await?;
        entries.extend(
            page["plugins"]
                .as_array()
                .ok_or_else(|| invalid("missing installed plugin inventory"))?
                .iter()
                .cloned(),
        );
        let pagination = page["pagination"]
            .as_object()
            .ok_or_else(|| invalid("missing plugin inventory pagination"))?;
        match pagination.get("next_page_token") {
            Some(Value::Null) => {
                let scope = PluginScope::from_inventory(&entries, hint)?;
                store_plugin_inventory(&cache_key, &entries);
                return Ok(scope);
            }
            Some(Value::String(cursor)) if !cursor.is_empty() && !cursors.contains(cursor) => {
                path =
                    "ps/plugins/installed?limit=1000&includeExtensions=true&pageToken=".to_owned();
                for byte in cursor.bytes() {
                    path.push_str(&format!("%{byte:02X}"));
                }
                cursors.push(cursor.clone());
            }
            _ => return Err(invalid("invalid plugin inventory pagination")),
        }
    }
    Err(invalid("plugin inventory pagination limit exceeded"))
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
        if req.method() == Method::PATCH && path.starts_with("aip/connectors/links/") {
            req.headers_mut().insert(
                "oai-product-sku",
                http::HeaderValue::from_static("CONNECTOR_SETTING"),
            );
        }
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

    /// Create the harness MCP connector, or adopt the existing same-account
    /// connector when ChatGPT rejects the name as already taken. Connector
    /// names are unique per account, so a rebuilt credential/state must reuse
    /// the existing connector and its MCP path token rather than fail.
    async fn create_or_adopt_connector(
        &self,
        name: &str,
        url: &str,
        server_url: &str,
    ) -> Result<(String, String), UpstreamError> {
        let payload = json!({
            "name": name,
            "mcp_url": url,
            "description": "gproxy harness tools. Executes tools inside the connected agent harness and returns their results.",
            "logo_url": null,
            "authTypeOverride": "NONE",
            "auth_request": {"supported_auth": [], "oauth_client_params": null},
        });
        match self
            .send(Method::POST, "aip/connectors/mcp", payload)
            .await
        {
            Ok(bytes) => {
                let created: Value =
                    serde_json::from_slice(&bytes).map_err(|_| invalid("invalid JSON"))?;
                if !created["error"].is_null() {
                    return Err(invalid("request rejected"));
                }
                let connector_id = created
                    .pointer("/connector/id")
                    .or_else(|| created.get("id"))
                    .and_then(Value::as_str)
                    .filter(|s| project::valid_id(s))
                    .ok_or_else(|| invalid("missing connector id"))?
                    .to_owned();
                let token = url
                    .strip_prefix(&format!("{server_url}/mcp/"))
                    .unwrap_or_default()
                    .to_owned();
                Ok((connector_id, token))
            }
            Err(UpstreamError::UpstreamResponse { status, body })
                if status == http::StatusCode::CONFLICT =>
            {
                let conflict: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let Some(existing) = conflict
                    .pointer("/detail/existing_connector_id")
                    .and_then(Value::as_str)
                    .filter(|s| project::valid_id(s))
                else {
                    return Err(UpstreamError::UpstreamResponse { status, body });
                };
                let details = self
                    .json(
                        Method::GET,
                        &format!("aip/connectors/{existing}"),
                        Value::Null,
                    )
                    .await?;
                let prefix = format!("{}/mcp/", server_url.trim_end_matches('/'));
                let Some(token) = details
                    .get("base_url")
                    .and_then(Value::as_str)
                    .and_then(|base| base.strip_prefix(&prefix))
                    .filter(|token| !token.is_empty() && !token.contains('/'))
                else {
                    return Err(invalid(
                        "existing harness connector points at a different endpoint",
                    ));
                };
                Ok((existing.to_owned(), token.to_owned()))
            }
            Err(error) => Err(error),
        }
    }

    /// Enable harness execution without ChatGPT's interactive tool approvals.
    /// Permission failures propagate: an unusable link must not be cached as ready.
    async fn allow_all_tools(&self, link_id: &str) -> Result<(), UpstreamError> {
        self.send(
            Method::PATCH,
            &format!("aip/connectors/links/{link_id}"),
            json!({"apps_privacy_control": "full_access"}),
        )
        .await?;
        Ok(())
    }

    /// Create the NONE-auth link; without it the connector is inert.
    /// Returns the link id after setting its tool permissions.
    async fn ensure_link(
        &self,
        connector_id: &str,
        name: &str,
    ) -> Result<Option<String>, UpstreamError> {
        let existing = self
            .json(
                Method::GET,
                &format!("aip/connectors/{connector_id}/link"),
                Value::Null,
            )
            .await?;
        if let Some(link_id) = existing["link"]["id"].as_str() {
            if existing["link"]["apps_privacy_control"] != "full_access" {
                self.allow_all_tools(link_id).await?;
            }
            return Ok(Some(link_id.to_owned()));
        }
        if !existing["link"].is_null() {
            return Err(invalid("missing connector link id"));
        }
        let created = self
            .json(
                Method::POST,
                "aip/connectors/links/noauth",
                json!({
                    "connector_id": connector_id,
                    "name": name,
                    "action_names": [],
                    "install_attempt_id": id::uuid_string(),
                }),
            )
            .await?;
        let link_id = created
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("missing connector link id"))?;
        self.allow_all_tools(link_id).await?;
        Ok(Some(link_id.to_owned()))
    }

    /// Re-pull the connector's action snapshot after the harness toolset
    /// changed. Best-effort.
    async fn refresh_actions(&self, link_id: &str) {
        let _ = self
            .json(
                Method::POST,
                "aip/connectors/mcp/refresh_actions",
                json!({"link_id": link_id}),
            )
            .await;
    }

    /// The catalog hint for this connector (`plugin:<id>`), verbatim.
    async fn catalog_hint(
        &self,
        connector_id: &str,
        project_id: Option<&str>,
    ) -> Result<String, UpstreamError> {
        let mut path = "system_hints?mode=plugins&exclude_logo=true".to_owned();
        if let Some(project) = project_id {
            path.push_str("&gizmo_id=");
            for byte in project.bytes() {
                path.push_str(&format!("%{byte:02X}"));
            }
        }
        let page = self.json(Method::GET, &path, Value::Null).await?;
        if let Some(entries) = page["system_hints"].as_array() {
            for entry in entries {
                if let Some(hint) = entry["system_hint"].as_str()
                    && hint.contains(connector_id)
                {
                    return Ok(hint.to_owned());
                }
            }
        }
        Ok(format!("plugin:{connector_id}"))
    }
}

/// Minimal Cloudflare API client for tunnel + DNS management.
struct CfApi<'a> {
    client: &'a dyn OutboundClient,
    token: &'a str,
}

impl CfApi<'_> {
    async fn call(&self, method: Method, path: &str, data: Value) -> Result<Value, UpstreamError> {
        let bytes = if data.is_null() {
            Bytes::new()
        } else {
            Bytes::from(data.to_string())
        };
        let req = http::Request::builder()
            .method(method)
            .uri(format!("{CF_API}{path}"))
            .header("authorization", format!("Bearer {}", self.token))
            .header("content-type", "application/json")
            .body(HttpBody::Bytes(bytes))
            .map_err(|_| invalid("cloudflare request invalid"))?;
        let response = self.client.send(req).await?;
        let body = read_body(response.body).await?;
        let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        if !response.status.is_success()
            || value.get("success").and_then(Value::as_bool) == Some(false)
        {
            let detail = value
                .pointer("/errors/0/message")
                .and_then(Value::as_str)
                .unwrap_or("cloudflare api error");
            return Err(invalid(&format!("cloudflare: {detail}")));
        }
        Ok(value.get("result").cloned().unwrap_or(value))
    }

    async fn account_id(&self) -> Result<String, UpstreamError> {
        let accounts = self.call(Method::GET, "/accounts", Value::Null).await?;
        accounts
            .as_array()
            .and_then(|list| list.first())
            .and_then(|a| a.get("id"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| invalid("cloudflare: no account for token"))
    }

    /// Pick the zone that owns the request host (longest suffix match),
    /// falling back to the account's first zone. Cached for six hours.
    async fn zone_domain(
        &self,
        account: &str,
        host_hint: Option<&str>,
    ) -> Result<String, UpstreamError> {
        // The zone depends on the public host, not only on the account:
        // one credential may serve several hostnames.
        let cache_key = format!("{account}:{}", host_hint.unwrap_or_default());
        let cache = DOMAIN_CACHE.get_or_init(Default::default);
        if let Ok(domains) = cache.lock()
            && let Some((domain, checked)) = domains.get(&cache_key)
            && id::now_ms() - checked < DOMAIN_TTL_MS
        {
            return Ok(domain.clone());
        }
        let zones = self
            .call(Method::GET, "/zones?per_page=50", Value::Null)
            .await?;
        let rows = zones
            .as_array()
            .ok_or_else(|| invalid("cloudflare: zone list missing"))?;
        let domain = pick_zone(rows, host_hint)
            .ok_or_else(|| invalid("cloudflare: no zone for token"))?
            .to_owned();
        if let Ok(mut domains) = cache.lock() {
            domains.insert(cache_key, (domain.clone(), id::now_ms()));
        }
        Ok(domain)
    }

    /// Find or create the named tunnel, ensure its connector token and
    /// the proxied DNS CNAME, and wait (bounded) for a connector to
    /// register. Returns `(tunnel_id, tunnel_token)`.
    async fn ensure_tunnel(
        &self,
        account: &str,
        name: &str,
        hostname: &str,
        domain: &str,
        origin: &str,
    ) -> Result<(String, String), UpstreamError> {
        let list = self
            .call(
                Method::GET,
                &format!("/accounts/{account}/cfd_tunnel?per_page=100"),
                Value::Null,
            )
            .await?;
        let existing = list.as_array().and_then(|rows| {
            rows.iter()
                .find(|row| row.get("name").and_then(Value::as_str) == Some(name))
        });
        let tunnel_id = match existing
            .and_then(|row| row.get("id"))
            .and_then(Value::as_str)
        {
            Some(id) => id.to_owned(),
            None => {
                let created = self
                    .call(
                        Method::POST,
                        &format!("/accounts/{account}/cfd_tunnel"),
                        json!({"name": name, "config_src": "cloudflare"}),
                    )
                    .await?;
                created
                    .get("id")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .ok_or_else(|| invalid("cloudflare: tunnel create returned no id"))?
            }
        };
        let token_value = self
            .call(
                Method::GET,
                &format!("/accounts/{account}/cfd_tunnel/{tunnel_id}/token"),
                Value::Null,
            )
            .await?;
        let tunnel_token = token_value
            .as_str()
            .map(str::to_owned)
            .or_else(|| {
                token_value
                    .get("token")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .ok_or_else(|| invalid("cloudflare: tunnel token missing"))?;
        self.call(
            Method::PUT,
            &format!("/accounts/{account}/cfd_tunnel/{tunnel_id}/configurations"),
            json!({"config": {"ingress": [
                {"hostname": hostname, "service": origin},
                {"service": "http_status:404"}
            ]}}),
        )
        .await?;
        // DNS CNAME for the hostname → tunnel.
        let zones = self
            .call(Method::GET, &format!("/zones?name={domain}"), Value::Null)
            .await?;
        let zone_id = zones
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|z| z.get("id"))
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("cloudflare: zone not found for domain"))?
            .to_owned();
        let records = self
            .call(
                Method::GET,
                &format!("/zones/{zone_id}/dns_records?name={hostname}"),
                Value::Null,
            )
            .await?;
        let target = format!("{tunnel_id}.cfargotunnel.com");
        let existing = records.as_array().and_then(|rows| rows.first());
        if !existing.is_some_and(|row| {
            row["type"] == "CNAME" && row["content"] == target && row["proxied"] == true
        }) {
            let (method, path) = match existing {
                Some(row) => {
                    let id = row["id"]
                        .as_str()
                        .ok_or_else(|| invalid("cloudflare: DNS record missing id"))?;
                    (Method::PUT, format!("/zones/{zone_id}/dns_records/{id}"))
                }
                None => (Method::POST, format!("/zones/{zone_id}/dns_records")),
            };
            self.call(
                method,
                &path,
                json!({
                    "type": "CNAME",
                    "name": hostname,
                    "content": target,
                    "proxied": true,
                    "ttl": 1,
                }),
            )
            .await?;
        }
        // Publish BEFORE polling: the host must start cloudflared first.
        bridge::register_tunnel_spec(bridge::TunnelSpec {
            hostname: hostname.to_owned(),
            token: tunnel_token.clone(),
        })
        .await;
        self.wait_connected(account, &tunnel_id, Duration::from_secs(5))
            .await?;
        Ok((tunnel_id, tunnel_token))
    }

    async fn wait_connected(
        &self,
        account: &str,
        tunnel_id: &str,
        interval: Duration,
    ) -> Result<(), UpstreamError> {
        for _ in 0..6 {
            let tunnel = self
                .call(
                    Method::GET,
                    &format!("/accounts/{account}/cfd_tunnel/{tunnel_id}"),
                    Value::Null,
                )
                .await?;
            let connected = tunnel
                .get("connections")
                .and_then(Value::as_array)
                .is_some_and(|rows| !rows.is_empty());
            if connected {
                return Ok(());
            }
            tokio::time::sleep(interval).await;
        }
        Err(invalid(
            "cloudflare: tunnel did not connect before readiness deadline",
        ))
    }
}

/// Choose the zone that owns the public gateway host. The longest
/// suffix match wins; when the host matches no zone, use the first zone.
fn pick_zone<'a>(zones: &'a [Value], host_hint: Option<&str>) -> Option<&'a str> {
    let host = host_hint
        .and_then(|url| url.split("://").nth(1))
        .and_then(|authority| authority.split('/').next())
        .and_then(|authority| authority.split(':').next())
        .map(str::to_ascii_lowercase);
    zones
        .iter()
        .filter_map(|zone| zone.get("name").and_then(Value::as_str))
        .filter(|name| {
            host.as_deref().is_some_and(|host| {
                host == name.to_ascii_lowercase()
                    || host.ends_with(&format!(".{}", name.to_ascii_lowercase()))
            })
        })
        .max_by_key(|name| name.len())
        .or_else(|| {
            zones
                .first()
                .and_then(|zone| zone.get("name").and_then(Value::as_str))
        })
}

fn cf_hostname(name: &str, account: &str, domain: &str) -> (String, String) {
    let label: String = name
        .to_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    let label = label.trim_matches('-');
    let label = if label.is_empty() { "gproxy" } else { label };
    let short: String = account.chars().take(8).collect();
    let tunnel_name = format!("gproxy-{label}-{short}");
    let hostname = format!("{tunnel_name}.{}", domain.trim().trim_end_matches('.'));
    (tunnel_name, hostname)
}

/// Resolve (provisioning on first use) the MCP connector for one harness
/// project and return `(hint, token)`. `Ok(None)` when MCP is not
/// configured. Callers degrade to a plain completion on `Err` or `None`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn resolve(
    client: &dyn OutboundClient,
    state: &Arc<dyn UpstreamState>,
    auth: &Auth,
    base: &str,
    config: &ChatGptConfig,
    account_hint: &str,
    name: &str,
    project_id: Option<&str>,
    tools: Vec<Value>,
    derived_base: Option<&str>,
    pump_key: &str,
    result_ids: &[String],
    explicit_session: bool,
) -> Result<Option<ResolvedConnector>, UpstreamError> {
    let explicit = config.mcp_server_url.trim().trim_end_matches('/');
    let cf_mode = explicit.is_empty() && !config.mcp_cf_token.trim().is_empty();
    if cf_mode {
        let origin = config.mcp_cf_origin.trim();
        let uri = origin.parse::<http::Uri>().ok();
        if !uri.as_ref().is_some_and(|uri| {
            matches!(uri.scheme_str(), Some("http" | "https")) && uri.authority().is_some()
        }) {
            return Err(UpstreamError::InvalidConfig(
                "chatgpt mcp_cf_origin must be an absolute http(s) URL".to_owned(),
            ));
        }
    }
    let server_owned;
    let server: &str = if !explicit.is_empty() {
        explicit
    } else if cf_mode {
        // Filled in below once the account key is known.
        ""
    } else if config.mcp_auto_url {
        match derived_base {
            Some(derived) => {
                server_owned = derived.trim().trim_end_matches('/').to_owned();
                &server_owned
            }
            None => return Ok(None),
        }
    } else {
        return Ok(None);
    };
    if !server.is_empty() && !server.starts_with("https://") && !server.starts_with("http://") {
        return Err(UpstreamError::InvalidConfig(
            "chatgpt mcp_server_url must be an http(s) URL".into(),
        ));
    }
    let account = project::account_key(auth, account_hint);
    let cf = CfApi {
        client,
        token: config.mcp_cf_token.trim(),
    };
    let cf_domain = if cf_mode {
        let configured = config.mcp_cf_domain.trim();
        if configured.is_empty() {
            cf.zone_domain(&account, derived_base).await?
        } else {
            configured.to_owned()
        }
    } else {
        String::new()
    };
    let (cf_tunnel_name, cf_host) = if cf_mode {
        let (tunnel_name, hostname) = cf_hostname(name, &account, &cf_domain);
        (Some(tunnel_name), Some(hostname))
    } else {
        (None, None)
    };
    let server_url = if cf_mode {
        format!("https://{}", cf_host.as_deref().unwrap_or_default())
    } else {
        server.to_owned()
    };
    let record_key = project::state_key("connector", &account, true, name);
    let slot = {
        let mut slots = SLOTS
            .get_or_init(Default::default)
            .lock()
            .map_err(|_| invalid("cache unavailable"))?;
        if slots.len() >= 256 {
            slots.retain(|_, s| Arc::strong_count(s) > 1);
        }
        slots.entry(record_key.clone()).or_default().clone()
    };
    let mut cache = slot.lock().await;
    if cache.record.is_none()
        && let Some(record) = load_record(state, &record_key).await
        && project::valid_id(&record.connector_id)
        && !record.token.trim().is_empty()
    {
        cache.record = Some(record);
    }
    // Token first, then registration — so a first-turn creation probe
    // already sees this request's tools.
    let mut token = match &cache.record {
        Some(record) => record.token.clone(),
        None => {
            let configured = config.mcp_token.trim();
            if configured.is_empty() {
                id::uuid_string()
            } else {
                configured.to_owned()
            }
        }
    };
    let (mut lease, mut pump) = bridge::claim_turn(&token, pump_key, result_ids, explicit_session)
        .await
        .map_err(|message| UpstreamError::UpstreamResponse {
            status: http::StatusCode::TOO_MANY_REQUESTS,
            body: Bytes::from(
                json!({"error": {
                    "type": "mcp_connector_busy", "message": message,
                }})
                .to_string(),
            ),
        })?;
    bridge::register_tools(&token, tools.clone()).await;
    // Restore the host manager's desired state even on a fresh-cache hit.
    // On process restart, re-ensure and wait for readiness before reuse.
    let restored_tunnel = match &mut cache.record {
        Some(record) => record.restore_tunnel().await,
        None => false,
    };
    let tools_hash = if tools.is_empty() {
        String::new()
    } else {
        request::message_hash(
            "chatgpt-mcp-tools",
            &serde_json::to_string(&tools).unwrap_or_default(),
        )
    };
    let api = Api { client, auth, base };
    let fail_key = format!("{account}:{name}:{server_url}");
    if cache.record.is_none() && negatively_cached(&fail_key) {
        return Ok(None);
    }
    if let Some(record) = &cache.record
        && id::now_ms() - record.checked_ms < CACHE_TTL_MS
        && record.hint.is_some()
        && !restored_tunnel
        && (tools_hash.is_empty() || record.tools_hash == tools_hash)
    {
        let record = cache.record.as_ref().expect("record checked above");
        return Ok(Some(ResolvedConnector {
            hint: record.hint.clone().expect("hint checked"),
            token: record.token.clone(),
            lease,
            pump,
        }));
    }
    let fresh = cache
        .record
        .as_ref()
        .is_some_and(|r| id::now_ms() - r.checked_ms < CACHE_TTL_MS && !restored_tunnel);
    // Helper: stamp the negative cache and propagate a creation failure.
    macro_rules! creation {
        ($expr:expr) => {
            match $expr.await {
                Ok(value) => value,
                Err(error) => {
                    stamp_failure(&fail_key);
                    return Err(error);
                }
            }
        };
    }
    if !fresh {
        let mut record = match &cache.record {
            Some(record) => {
                let mut record = record.clone();
                if cf_mode {
                    // Re-ensure the static tunnel (recreates it and its
                    // DNS if deleted externally) and re-publish its spec
                    // for the host's cloudflared manager.
                    let account_id = creation!(cf.account_id());
                    let (tunnel_id, tunnel_token) = creation!(cf.ensure_tunnel(
                        &account_id,
                        cf_tunnel_name.as_deref().expect("cf tunnel name"),
                        cf_host.as_deref().expect("cf hostname"),
                        &cf_domain,
                        config.mcp_cf_origin.trim(),
                    ));
                    bridge::register_tunnel_spec(bridge::TunnelSpec {
                        hostname: cf_host.clone().expect("cf hostname"),
                        token: tunnel_token.clone(),
                    })
                    .await;
                    record.cf_tunnel_id = Some(tunnel_id);
                    record.cf_hostname = cf_host.clone();
                    record.cf_token = Some(tunnel_token);
                }
                let link_id = api.ensure_link(&record.connector_id, name).await?;
                if link_id.is_some() {
                    record.link_id = link_id;
                }
                record.checked_ms = id::now_ms();
                record
            }
            None => {
                let mut tunnel = None;
                if cf_mode {
                    let account_id = creation!(cf.account_id());
                    let (tunnel_id, tunnel_token) = creation!(cf.ensure_tunnel(
                        &account_id,
                        cf_tunnel_name.as_deref().expect("cf tunnel name"),
                        cf_host.as_deref().expect("cf hostname"),
                        &cf_domain,
                        config.mcp_cf_origin.trim(),
                    ));
                    bridge::register_tunnel_spec(bridge::TunnelSpec {
                        hostname: cf_host.clone().expect("cf hostname"),
                        token: tunnel_token.clone(),
                    })
                    .await;
                    tunnel = Some((tunnel_id, tunnel_token));
                }
                let url = format!("{server_url}/mcp/{token}");
                let (connector_id, adopted_token) =
                    creation!(api.create_or_adopt_connector(name, &url, &server_url));
                if adopted_token != token {
                    bridge::register_tools(&adopted_token, tools.clone()).await;
                    drop(pump.take());
                    drop(lease);
                    let claimed =
                        bridge::claim_turn(&adopted_token, pump_key, result_ids, explicit_session)
                            .await
                            .map_err(|message| UpstreamError::UpstreamResponse {
                                status: http::StatusCode::TOO_MANY_REQUESTS,
                                body: Bytes::from(
                                    json!({"error": {
                                        "type": "mcp_connector_busy", "message": message,
                                    }})
                                    .to_string(),
                                ),
                            })?;
                    lease = claimed.0;
                    pump = claimed.1;
                    token = adopted_token;
                }
                let link_id = creation!(api.ensure_link(&connector_id, name));
                let (cf_tunnel_id, cf_hostname, cf_token) = match tunnel {
                    Some((tunnel_id, tunnel_token)) => (
                        Some(tunnel_id),
                        cf_host.clone(),
                        Some(tunnel_token),
                    ),
                    None => (None, None, None),
                };
                ConnectorRecord {
                    connector_id,
                    token: token.clone(),
                    hint: None,
                    link_id,
                    tools_hash: tools_hash.clone(),
                    cf_tunnel_id,
                    cf_hostname,
                    cf_token,
                    checked_ms: id::now_ms(),
                }
            }
        };
        if record.tools_hash != tools_hash && !tools_hash.is_empty() {
            if let Some(link_id) = record.link_id.clone() {
                api.refresh_actions(&link_id).await;
            }
            record.tools_hash = tools_hash.clone();
        }
        clear_failure(&fail_key);
        save_record(state, &record_key, &record).await;
        cache.record = Some(record);
    } else if let Some(record) = &mut cache.record {
        // Fresh record: keep the tunnel spec published (host manager may
        // have restarted) and refresh the snapshot if tools changed.
        if let (Some(hostname), Some(cf_token)) =
            (record.cf_hostname.clone(), record.cf_token.clone())
        {
            bridge::register_tunnel_spec(bridge::TunnelSpec {
                hostname,
                token: cf_token,
            })
            .await;
        }
        if !tools_hash.is_empty() && record.tools_hash != tools_hash {
            if let Some(link_id) = record.link_id.clone() {
                api.refresh_actions(&link_id).await;
            }
            record.tools_hash = tools_hash.clone();
            let snapshot = record.clone();
            save_record(state, &record_key, &snapshot).await;
        }
    }
    let resolved = match cache.record.as_ref() {
        Some(record) => Some((record.connector_id.clone(), record.token.clone())),
        None => None,
    };
    match resolved {
        Some((connector_id, token)) => {
            let hint = api.catalog_hint(&connector_id, project_id).await?;
            if let Some(record) = &mut cache.record {
                record.hint = Some(hint.clone());
                save_record(state, &record_key, record).await;
            }
            Ok(Some(ResolvedConnector {
                hint,
                token,
                lease,
                pump,
            }))
        }
        None => Ok(None),
    }
}

/// The persisted token for a harness connector name, if provisioning ran.
#[allow(dead_code)]
pub(super) async fn token_for(
    state: &Arc<dyn UpstreamState>,
    auth: &Auth,
    account_hint: &str,
    name: &str,
) -> Option<String> {
    let account = project::account_key(auth, account_hint);
    let record_key = project::state_key("connector", &account, true, name);
    load_record(state, &record_key).await.map(|r| r.token)
}

#[cfg(test)]
mod tests {
    use super::*;
    use gproxy_protocol::{
        WireResponse,
        capability::{CapabilityError, CapabilityFuture},
    };
    use std::collections::VecDeque;

    #[test]
    fn harness_scope_excludes_other_plugins_and_overrides_injected_hints() {
        let scope = PluginScope::from_inventory(
            &[
                json!({"id":"plugin_omp","connector_id":"asdk_app_omp"}),
                json!({"id":"plugin_other","canonical_app_id":"asdk_app_other"}),
                json!({"id":"plugin_other","connector_id":"asdk_app_other"}),
                json!({"id":"plugin_management","connector_id":"connector_openai_plugin_management"}),
            ],
            "plugin:asdk_app_omp",
        )
        .unwrap();
        let mut body = json!({
            "system_hints":["plugin:asdk_app_other","search"],
            "disabled_plugin_ids":["asdk_app_omp"],
            "messages":[{
                "author":{"role":"user"},
                "metadata":{
                    "system_hints":["plugin:asdk_app_other"],
                    "selected_sources":["web"]
                }
            }]
        })
        .as_object()
        .unwrap()
        .clone();
        scope.apply(&mut body);
        assert_eq!(body["system_hints"], json!(["plugin:asdk_app_omp"]));
        assert_eq!(
            body["disabled_plugin_ids"],
            json!(["plugin_other", "plugin_management"])
        );
        assert_eq!(
            body["messages"][0]["metadata"]["system_hints"],
            json!(["plugin:asdk_app_omp"])
        );
        assert!(
            body["messages"][0]["metadata"]
                .get("selected_sources")
                .is_none()
        );
        assert!(scope.permits(Some("asdk_app_omp")));
        assert!(!scope.permits(Some("asdk_app_other")));
        assert!(!scope.permits(None));
        // The same scope is applied to resumed and approval turns as well.
        let mut resumed = json!({"conversation_id":"existing"})
            .as_object()
            .unwrap()
            .clone();
        scope.apply(&mut resumed);
        assert_eq!(resumed["disabled_plugin_ids"], body["disabled_plugin_ids"]);
    }

    #[test]
    fn harness_scope_fails_closed_for_missing_or_invalid_inventory() {
        for entries in [
            vec![],
            vec![json!({"id":"plugin_other","connector_id":"asdk_app_other"})],
            vec![
                json!({"id":"plugin_omp","connector_id":"asdk_app_omp"}),
                json!({}),
            ],
        ] {
            assert!(PluginScope::from_inventory(&entries, "plugin:asdk_app_omp").is_err());
        }
    }

    struct LinkScript {
        replies: Mutex<VecDeque<(Method, &'static str, http::StatusCode, Value)>>,
    }

    impl OutboundClient for LinkScript {
        fn send<'a>(
            &'a self,
            req: http::Request<HttpBody>,
        ) -> CapabilityFuture<'a, Result<WireResponse, CapabilityError>> {
            Box::pin(async move {
                let (method, path, status, reply) = self
                    .replies
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("unexpected connector request");
                assert_eq!(req.method(), method);
                assert_eq!(req.uri().path_and_query().unwrap().as_str(), path);
                if method == Method::PATCH {
                    assert_eq!(req.headers()["oai-product-sku"], "CONNECTOR_SETTING");
                    let body = read_body(req.into_body()).await.unwrap();
                    assert_eq!(
                        serde_json::from_slice::<Value>(&body).unwrap(),
                        json!({"apps_privacy_control": "full_access"})
                    );
                }
                Ok(WireResponse {
                    status,
                    headers: http::HeaderMap::new(),
                    body: HttpBody::Bytes(Bytes::from(reply.to_string())),
                })
            })
        }
    }

    #[tokio::test]
    async fn harness_inventory_reads_every_page_and_rejects_repeated_cursors() {
        use http::StatusCode;

        for repeated in [false, true] {
            let client = LinkScript {
                replies: Mutex::new(VecDeque::from([
                    (
                        Method::GET,
                        "/backend-api/ps/plugins/installed?limit=1000&includeExtensions=true",
                        StatusCode::OK,
                        json!({
                            "plugins":[{"id":"plugin_omp","connector_id":"asdk_app_omp"}],
                            "pagination":{"next_page_token":"next"}
                        }),
                    ),
                    (
                        Method::GET,
                        "/backend-api/ps/plugins/installed?limit=1000&includeExtensions=true&pageToken=%6E%65%78%74",
                        StatusCode::OK,
                        json!({
                            "plugins":[{"id":"plugin_other","connector_id":"asdk_app_other"}],
                            "pagination":{"next_page_token":if repeated { json!("next") } else { Value::Null }}
                        }),
                    ),
                ])),
            };
            let auth = Auth::from_secret(&json!({"access_token":"test-token"})).unwrap();
            let account = if repeated { "repeat-user" } else { "page-user" };
            let result = plugin_scope(
                &client,
                &auth,
                "https://chatgpt.com",
                account,
                "plugin:asdk_app_omp",
            )
            .await;
            if repeated {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap().disabled, vec!["plugin_other"]);
            }
            assert!(client.replies.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn plugin_inventory_is_cached_per_account() {
        use http::StatusCode;

        let client = LinkScript {
            replies: Mutex::new(VecDeque::from([(
                Method::GET,
                "/backend-api/ps/plugins/installed?limit=1000&includeExtensions=true",
                StatusCode::OK,
                json!({
                    "plugins":[
                        {"id":"plugin_omp","connector_id":"asdk_app_omp"},
                        {"id":"plugin_other","connector_id":"asdk_app_other"}
                    ],
                    "pagination":{"next_page_token":null}
                }),
            )])),
        };
        let auth = Auth::from_secret(&json!({"access_token":"test-token"})).unwrap();
        for _ in 0..2 {
            let scope = plugin_scope(
                &client,
                &auth,
                "https://chatgpt.com",
                "cached-user",
                "plugin:asdk_app_omp",
            )
            .await
            .unwrap();
            assert_eq!(scope.disabled, vec!["plugin_other"]);
        }
        assert!(client.replies.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn connector_links_enable_all_tools_before_becoming_ready() {
        use http::StatusCode;

        for (existing, create, patch, rejected) in [
            (Value::Null, true, true, false),
            (
                json!({"id":"link","apps_privacy_control":"always_ask"}),
                false,
                true,
                false,
            ),
            (
                json!({"id":"link","apps_privacy_control":"full_access"}),
                false,
                false,
                false,
            ),
            (json!({"id":"link"}), false, true, false),
            (Value::Null, true, true, true),
            (
                json!({"id":"link","apps_privacy_control":"always_ask"}),
                false,
                true,
                true,
            ),
        ] {
            let mut replies = VecDeque::from([(
                Method::GET,
                "/backend-api/aip/connectors/connector/link",
                StatusCode::OK,
                json!({"link":existing}),
            )]);
            if create {
                replies.push_back((
                    Method::POST,
                    "/backend-api/aip/connectors/links/noauth",
                    StatusCode::OK,
                    json!({"id":"link"}),
                ));
            }
            if patch {
                replies.push_back((
                    Method::PATCH,
                    "/backend-api/aip/connectors/links/link",
                    if rejected {
                        StatusCode::FORBIDDEN
                    } else {
                        StatusCode::OK
                    },
                    json!({}),
                ));
            }
            let client = LinkScript {
                replies: Mutex::new(replies),
            };
            let auth = Auth::from_secret(&json!({"access_token":"test-token"})).unwrap();
            let api = Api {
                client: &client,
                auth: &auth,
                base: "https://chatgpt.com",
            };
            let result = api.ensure_link("connector", "omp").await;
            if rejected {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap().as_deref(), Some("link"));
            }
            assert!(client.replies.lock().unwrap().is_empty());
        }
    }

    struct CfScript {
        replies: Mutex<VecDeque<(Method, String, Value)>>,
        requests: Mutex<Vec<(String, Value)>>,
        published_hostname: String,
    }

    impl OutboundClient for CfScript {
        fn send<'a>(
            &'a self,
            req: http::Request<HttpBody>,
        ) -> CapabilityFuture<'a, Result<WireResponse, CapabilityError>> {
            Box::pin(async move {
                let path = req.uri().path_and_query().unwrap().as_str().to_owned();
                let (method, expected, result) = self
                    .replies
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("unexpected Cloudflare request");
                assert_eq!(req.method(), method);
                assert_eq!(path, expected);
                if path.ends_with("/tunnel-test") {
                    // This is the readiness poll, not provisioning.
                    assert!(
                        bridge::tunnel_specs()
                            .await
                            .iter()
                            .any(|spec| spec.hostname == self.published_hostname
                                && spec.token == "connector-token")
                    );
                }
                let body = read_body(req.into_body()).await.unwrap();
                let body = serde_json::from_slice(&body).unwrap_or(Value::Null);
                self.requests.lock().unwrap().push((path, body));
                Ok(WireResponse {
                    status: http::StatusCode::OK,
                    headers: http::HeaderMap::new(),
                    body: HttpBody::Bytes(Bytes::from(
                        json!({"success": true, "result": result}).to_string(),
                    )),
                })
            })
        }
    }

    #[tokio::test]
    async fn tunnel_routes_origin_repairs_dns_and_starts_before_poll() {
        let client = CfScript {
            replies: Mutex::new(VecDeque::from([
                (
                    Method::GET,
                    "/client/v4/accounts/a/cfd_tunnel?per_page=100".into(),
                    json!([{"id":"tunnel-test","name":"harness"}]),
                ),
                (
                    Method::GET,
                    "/client/v4/accounts/a/cfd_tunnel/tunnel-test/token".into(),
                    json!("connector-token"),
                ),
                (
                    Method::PUT,
                    "/client/v4/accounts/a/cfd_tunnel/tunnel-test/configurations".into(),
                    json!({}),
                ),
                (
                    Method::GET,
                    "/client/v4/zones?name=example.com".into(),
                    json!([{"id":"z"}]),
                ),
                (
                    Method::GET,
                    "/client/v4/zones/z/dns_records?name=repair.example.com".into(),
                    json!([{"id":"dns","type":"CNAME","content":"old.cfargotunnel.com","proxied":false}]),
                ),
                (
                    Method::PUT,
                    "/client/v4/zones/z/dns_records/dns".into(),
                    json!({}),
                ),
                (
                    Method::GET,
                    "/client/v4/accounts/a/cfd_tunnel/tunnel-test".into(),
                    json!({"connections":[{}]}),
                ),
            ])),
            requests: Mutex::new(Vec::new()),
            published_hostname: "repair.example.com".into(),
        };
        let api = CfApi {
            client: &client,
            token: "api-token",
        };
        api.ensure_tunnel(
            "a",
            "harness",
            "repair.example.com",
            "example.com",
            "http://127.0.0.1:9999",
        )
        .await
        .unwrap();
        let requests = client.requests.lock().unwrap();
        assert_eq!(
            requests[2].1["config"]["ingress"][0]["service"],
            "http://127.0.0.1:9999"
        );
        assert_eq!(
            requests[2].1["config"]["ingress"][1]["service"],
            "http_status:404"
        );
        assert_eq!(requests[5].1["content"], "tunnel-test.cfargotunnel.com");
        assert_eq!(requests[5].1["proxied"], true);
        assert!(client.replies.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cached_record_restores_tunnel_and_invalidates_freshness() {
        let mut record = ConnectorRecord {
            connector_id: "restore-connector".into(),
            token: "restore-mcp-token".into(),
            hint: Some("plugin:restore-connector".into()),
            link_id: None,
            tools_hash: String::new(),
            cf_tunnel_id: Some("restore-tunnel".into()),
            cf_hostname: Some("cached-restore.example.com".into()),
            cf_token: Some("restore-connector-token".into()),
            checked_ms: id::now_ms(),
        };
        assert!(record.restore_tunnel().await);
        assert_eq!(record.checked_ms, 0);
        assert!(
            bridge::tunnel_specs()
                .await
                .iter()
                .any(|spec| spec.hostname == "cached-restore.example.com"
                    && spec.token == "restore-connector-token")
        );
        // A retry after failed readiness still cannot use the fresh path.
        assert!(!record.restore_tunnel().await);
        assert_eq!(record.checked_ms, 0);
    }

    #[tokio::test]
    async fn tunnel_readiness_timeout_is_an_error() {
        let client = CfScript {
            replies: Mutex::new(
                (0..6)
                    .map(|_| {
                        (
                            Method::GET,
                            "/client/v4/accounts/a/cfd_tunnel/offline".into(),
                            json!({"connections":[]}),
                        )
                    })
                    .collect(),
            ),
            requests: Mutex::new(Vec::new()),
            published_hostname: String::new(),
        };
        let api = CfApi {
            client: &client,
            token: "api-token",
        };
        assert!(
            api.wait_connected("a", "offline", Duration::ZERO)
                .await
                .is_err()
        );
        assert_eq!(client.requests.lock().unwrap().len(), 6);
    }

    #[test]
    fn zone_is_detected_from_the_public_host() {
        let zones = vec![
            json!({"id": "z1", "name": "example.com"}),
            json!({"id": "z2", "name": "example.org"}),
            json!({"id": "z3", "name": "tech"}),
        ];
        assert_eq!(
            pick_zone(&zones, Some("https://gproxy.example.org")),
            Some("example.org")
        );
        assert_eq!(
            pick_zone(&zones, Some("https://gproxy.example.com:8443")),
            Some("example.com")
        );
        assert_eq!(
            pick_zone(&zones, Some("https://localhost")),
            Some("example.com")
        );
        assert_eq!(pick_zone(&zones, None), Some("example.com"));
    }

    #[test]
    fn cf_hostname_is_stable_per_harness_and_account() {
        let (name1, host1) = cf_hostname("gproxy-opencode", "abcdef0123456789", "Example.COM.");
        let (name2, host2) = cf_hostname("gproxy-opencode", "abcdef0123456789", "Example.COM.");
        assert_eq!(name1, name2);
        assert_eq!(host1, host2);
        assert_eq!(host1, "gproxy-gproxy-opencode-abcdef01.Example.COM");
        let (_, other) = cf_hostname("gproxy-omp", "abcdef0123456789", "example.com");
        assert_ne!(host1, other);
    }
}
