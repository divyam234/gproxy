//! Native MCP tool mapping for the ChatGPT channel.
//!
//! ChatGPT calls harness tools over MCP (`tools/call` on `/mcp/{token}`,
//! mounted by the host). There is no executor plugin: this registry parks
//! each MCP call, the turn layer delivers it to the harness client as a
//! normal `function_call`, the client executes it with its native tools,
//! and the result — returned on the client's next request — completes the
//! parked MCP call. The upstream SSE stream survives the round trip via a
//! detached pump (see `turn::translate`): a forwarding task keeps reading
//! ChatGPT's stream into a channel stored here while the client executes.
//!
//! Mapping is 1:1 and structured (MCP `tools/call` params ↔ OpenAI
//! `function_call` name/arguments), replacing prompt-emulated markup.
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use gproxy_protocol::connection::{Bytes, TransportError};
use serde_json::{Value, json};
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, mpsc, oneshot};

/// How long a parked `tools/call` waits for the harness client to return
/// its result before the model gets a tool error.
pub const CALL_TIMEOUT: Duration = Duration::from_secs(300);
/// Pump lifetime across client round trips.
const PUMP_TTL: Duration = Duration::from_secs(600);

#[derive(Debug, Clone)]
pub struct PendingCall {
    /// MCP-side call id (internal, generated here).
    pub id: String,
    pub name: String,
    pub arguments: Value,
}

/// Bridge state for one turn, threaded from `turn::start` into
/// `turn::translate`.
#[derive(Clone)]
pub struct BridgeCtx {
    pub token: String,
    pub pump_key: String,
    /// Client call_id → MCP call id carried across continuation legs.
    pub call_map: HashMap<String, String>,
    pub completed_calls: HashSet<String>,
    pub completed_outputs: HashMap<String, String>,
    pub upstream_aborts: Vec<tokio::task::AbortHandle>,
    /// Release the upstream stream from the downstream request's cancellation
    /// token when this turn is detached into an MCP pump.
    pub detach_cancellation: Arc<dyn Fn() + Send + Sync>,
    /// Only one conversation may use a connector at a time: MCP requests
    /// contain no client conversation identifier.
    pub lease: Arc<OwnedMutexGuard<()>>,
}

/// A detached upstream stream: the forwarding task owns the sender, the
/// next client request that attaches takes the receiver.
pub struct Pump {
    pub(super) upstream_abort: Mutex<Vec<tokio::task::AbortHandle>>,
    pub receiver: Mutex<Option<mpsc::Receiver<Result<Bytes, TransportError>>>>,
    pub call_map: Mutex<HashMap<String, String>>,
    pub conversation_id: Option<String>,
    pub created: Instant,
    pub lease: Arc<OwnedMutexGuard<()>>,
    pub(super) web_state: Mutex<Option<super::turn::WebStreamState>>,
    pub(super) completed_calls: Mutex<HashSet<String>>,
    pub(super) completed_outputs: Mutex<HashMap<String, String>>,
}

impl Pump {
    pub fn new(
        rx: mpsc::Receiver<Result<Bytes, TransportError>>,
        conversation_id: Option<String>,
        call_map: HashMap<String, String>,
        lease: Arc<OwnedMutexGuard<()>>,
    ) -> Self {
        Self {
            upstream_abort: Mutex::new(Vec::new()),
            receiver: Mutex::new(Some(rx)),
            call_map: Mutex::new(call_map),
            conversation_id,
            created: Instant::now(),
            lease,
            web_state: Mutex::new(None),
            completed_calls: Mutex::new(HashSet::new()),
            completed_outputs: Mutex::new(HashMap::new()),
        }
    }

    pub async fn record(&self, client_id: String, mcp_id: String) {
        self.call_map.lock().await.insert(client_id, mcp_id);
    }

    pub async fn resolve(&self, client_id: &str) -> Option<String> {
        self.call_map.lock().await.get(client_id).cloned()
    }

    pub async fn call_map_snapshot(&self) -> HashMap<String, String> {
        self.call_map.lock().await.clone()
    }
}

/// Cancel only the exact connector lease bound to this delivery. A stale
/// cancellation must never affect a newer turn using the same session key.
pub(super) async fn cancel_bound_turn(
    token: &str,
    key: &str,
    expected: &std::sync::Weak<OwnedMutexGuard<()>>,
    reason: &str,
) {
    let Some(lease) = expected.upgrade() else {
        return;
    };
    let endpoint = endpoint_for(token).await;
    let mut inner = endpoint.inner.lock().await;
    if let Some(pump) = inner.pumps.get(key) {
        if !Arc::ptr_eq(&lease, &pump.lease) {
            return;
        }
        for abort in pump.upstream_abort.lock().await.drain(..) {
            abort.abort();
        }
        inner.pumps.remove(key);
    }
    inner.pending.clear();
    for (_, sender) in inner.waiters.drain() {
        let _ = sender.send(Err(reason.to_owned()));
    }
}

#[derive(Default)]
struct Inner {
    tools: Vec<Value>,
    pending: VecDeque<PendingCall>,
    waiters: HashMap<String, oneshot::Sender<Result<Value, String>>>,
    pumps: HashMap<String, Arc<Pump>>,
    /// One execution lock per conversation/thread key. Different sessions
    /// (including subagents) may use the same connector concurrently; only
    /// turns on the same key are serialized.
    executions: HashMap<String, Arc<Mutex<()>>>,
}

struct Endpoint {
    inner: Mutex<Inner>,
    notify: Notify,
}

impl Endpoint {
    fn new() -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            notify: Notify::new(),
        }
    }
}

/// Atomically claim a connector, or reclaim this conversation's detached
/// pump. Reject competing turns before they can replace tool schemas or
/// consume another conversation's pending calls.
pub async fn claim_turn(
    token: &str,
    key: &str,
    result_ids: &[String],
    explicit_session: bool,
) -> Result<(Arc<OwnedMutexGuard<()>>, Option<Arc<Pump>>), String> {
    let endpoint = endpoint_for(token).await;
    let mut inner = endpoint.inner.lock().await;
    inner
        .pumps
        .retain(|_, pump| pump.created.elapsed() < PUMP_TTL);
    let can_resume = if let Some(pump) = inner.pumps.get(key) {
        explicit_session || {
            let calls = pump.call_map.lock().await;
            let completed = pump.completed_calls.lock().await;
            result_ids
                .iter()
                .any(|id| calls.contains_key(id) && !completed.contains(id))
        }
    } else {
        false
    };
    if can_resume && let Some(pump) = inner.pumps.remove(key) {
        return Ok((pump.lease.clone(), Some(pump)));
    }
    if !can_resume && result_ids.is_empty() {
        // A retry/new prompt on THIS key with no tool results must not inherit
        // a stale detached pump (and its execution lease). Interrupt only
        // this key's pump; other sessions and subagents keep their pending
        // MCP calls intact.
        if let Some(pump) = inner.pumps.remove(key) {
            for abort in pump.upstream_abort.lock().await.drain(..) {
                abort.abort();
            }
            inner.pending.clear();
            for (_, sender) in inner.waiters.drain() {
                let _ = sender.send(Err("previous harness turn was interrupted".to_owned()));
            }
        }
    }
    if inner.executions.len() >= 256 {
        inner
            .executions
            .retain(|_, lock| Arc::strong_count(lock) > 1);
    }
    let execution = inner
        .executions
        .entry(key.to_owned())
        .or_insert_with(|| Arc::new(Mutex::new(())))
        .clone();
    let lease = execution.try_lock_owned().map_err(|_| {
        "MCP connector is busy with another turn; retry after it completes".to_owned()
    })?;
    // Do not clear shared pending calls here: another session (or a
    // subagent's parent) may still be waiting on its own MCP tool call.
    Ok((Arc::new(lease), None))
}

static ENDPOINTS: OnceLock<Mutex<HashMap<String, Arc<Endpoint>>>> = OnceLock::new();
static CALL_SEQ: AtomicU64 = AtomicU64::new(0);

async fn endpoint_for(token: &str) -> Arc<Endpoint> {
    let map = ENDPOINTS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock().await;
    guard
        .entry(token.to_owned())
        .or_insert_with(|| Arc::new(Endpoint::new()))
        .clone()
}

/// A Cloudflare tunnel the host should keep running: hostname routed to
/// this gateway plus the connector token for `cloudflared tunnel run`.
#[derive(Debug, Clone)]
pub struct TunnelSpec {
    pub hostname: String,
    pub token: String,
}

static TUNNELS: OnceLock<Mutex<HashMap<String, TunnelSpec>>> = OnceLock::new();

/// Publish (or refresh) a tunnel the host-side manager should ensure a
/// `cloudflared` process is running for.
pub async fn register_tunnel_spec(spec: TunnelSpec) {
    let map = TUNNELS.get_or_init(|| Mutex::new(HashMap::new()));
    map.lock().await.insert(spec.hostname.clone(), spec);
}

/// Snapshot of tunnel specs the host manager should keep alive.
pub async fn tunnel_specs() -> Vec<TunnelSpec> {
    let map = TUNNELS.get_or_init(|| Mutex::new(HashMap::new()));
    map.lock().await.values().cloned().collect()
}

/// Register the current client toolset for `tools/list`. Called at turn
/// start with the tools from the client's request.
pub async fn register_tools(token: &str, tools: Vec<Value>) {
    let endpoint = endpoint_for(token).await;
    let mut inner = endpoint.inner.lock().await;
    inner.tools = tools;
}

/// Client request tools → MCP tool definitions. Accepts Chat
/// (`{type:"function",function:{name,description,parameters}}`), Responses
/// (`{type:"function",name,description,parameters}`) and bare
/// `{name,description,input_schema}` shapes.
pub fn tool_defs_from_request(body: &Value) -> Vec<Value> {
    if body.get("tool_choice").and_then(Value::as_str) == Some("none") {
        return Vec::new();
    }
    let Some(tools) = body.get("tools").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for tool in tools {
        let kind = tool
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("function");
        if kind != "function" && kind != "custom" {
            continue;
        }
        let def = tool
            .get("function")
            .filter(|v| v.is_object())
            .unwrap_or(tool);
        let Some(name) = def.get("name").and_then(Value::as_str) else {
            continue;
        };
        if name.trim().is_empty() {
            continue;
        }
        let mut mcp = serde_json::Map::new();
        mcp.insert("name".to_string(), json!(name));
        if let Some(description) = def.get("description") {
            mcp.insert("description".to_string(), description.clone());
        }
        let schema = def
            .get("parameters")
            .or_else(|| def.get("input_schema"))
            .cloned()
            .unwrap_or_else(|| json!({"type": "object", "properties": {}}));
        mcp.insert("inputSchema".to_string(), schema);
        out.push(Value::Object(mcp));
    }
    out
}

pub async fn tools_list(token: &str) -> Vec<Value> {
    let endpoint = endpoint_for(token).await;
    endpoint.inner.lock().await.tools.clone()
}

/// MCP-side `tools/call`: park the call until the turn layer delivers it
/// to the client and a later request completes it via [`complete_call`].
pub async fn call_tool(token: &str, name: &str, arguments: Value) -> Result<Value, String> {
    let endpoint = endpoint_for(token).await;
    let seq = CALL_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let id = format!("mcp-{nanos}-{seq}");
    let (tx, rx) = oneshot::channel();
    {
        let mut inner = endpoint.inner.lock().await;
        if !inner
            .tools
            .iter()
            .any(|tool| tool.get("name").and_then(Value::as_str) == Some(name))
        {
            return Err(format!("unknown tool: {name}"));
        }
        inner.waiters.insert(id.clone(), tx);
        inner.pending.push_back(PendingCall {
            id: id.clone(),
            name: name.to_owned(),
            arguments,
        });
    }
    endpoint.notify.notify_one();
    match tokio::time::timeout(CALL_TIMEOUT, rx).await {
        Ok(Ok(result)) => result,
        Ok(Err(_)) => Err("harness client dropped the tool call".to_owned()),
        Err(_) => {
            let mut inner = endpoint.inner.lock().await;
            inner.waiters.remove(&id);
            if let Some(pos) = inner.pending.iter().position(|call| call.id == id) {
                inner.pending.remove(pos);
            }
            Err("harness client did not return a tool result in time".to_owned())
        }
    }
}

/// Drain every currently parked call (turn interceptor).
pub async fn take_pending(token: &str) -> Vec<PendingCall> {
    let endpoint = endpoint_for(token).await;
    let mut inner = endpoint.inner.lock().await;
    inner.pending.drain(..).collect()
}

/// Complete one parked MCP call with the client's tool result.
pub async fn complete_call(token: &str, mcp_id: &str, result: Result<Value, String>) -> bool {
    let endpoint = endpoint_for(token).await;
    let mut inner = endpoint.inner.lock().await;
    match inner.waiters.remove(mcp_id) {
        Some(sender) => {
            let _ = sender.send(result);
            true
        }
        None => false,
    }
}

/// MCP call ids currently parked waiting for a client result.
pub async fn waiting_calls(token: &str) -> Vec<String> {
    let endpoint = endpoint_for(token).await;
    endpoint
        .inner
        .lock()
        .await
        .waiters
        .keys()
        .cloned()
        .collect()
}

pub async fn store_pump(token: &str, key: &str, pump: Arc<Pump>) {
    let endpoint = endpoint_for(token).await;
    let mut inner = endpoint.inner.lock().await;
    inner
        .pumps
        .retain(|_, existing| existing.created.elapsed() < PUMP_TTL);
    inner.pumps.insert(key.to_owned(), pump);
}

/// Take (remove) a stored pump for continuation on the next client request.
pub async fn take_pump(token: &str, key: &str) -> Option<Arc<Pump>> {
    let endpoint = endpoint_for(token).await;
    let mut inner = endpoint.inner.lock().await;
    match inner.pumps.remove(key) {
        Some(pump) if pump.created.elapsed() < PUMP_TTL => Some(pump),
        _ => None,
    }
}

/// The parked-call queue waiter, for the turn interceptor's poll loop.
pub async fn pending_count(token: &str) -> usize {
    let endpoint = endpoint_for(token).await;
    endpoint.inner.lock().await.pending.len()
}

/// Handle one JSON-RPC message for the ChatGPT-facing MCP endpoint.
/// Returns the response value, or `None` for notifications (202).
pub async fn handle_rpc(token: &str, rpc: &Value) -> Option<Value> {
    let method = rpc.get("method").and_then(Value::as_str).unwrap_or("");
    let params = rpc.get("params").cloned().unwrap_or(Value::Null);
    let id = rpc.get("id").cloned().unwrap_or(Value::Null);
    if method.starts_with("notifications/") {
        return None;
    }
    let result = match method {
        "initialize" => json!({
            "jsonrpc": "2.0", "id": id,
            "result": {
                "protocolVersion": params.get("protocolVersion").cloned().unwrap_or_else(|| json!("2025-03-26")),
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "gproxy-chatgpt-harness", "version": "0.1.0"},
                "instructions": "Tools execute inside the user's agent harness (the client that connected through gproxy). Use them when needed and report results; never invent a tool result that was not returned.",
            },
        }),
        "ping" => json!({"jsonrpc": "2.0", "id": id, "result": {}}),
        "tools/list" => {
            let tools = tools_list(token).await;
            json!({"jsonrpc": "2.0", "id": id, "result": {"tools": tools}})
        }
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("");
            let arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let value = match call_tool(token, name, arguments).await {
                Ok(value) => {
                    if value.get("content").is_some() {
                        value
                    } else {
                        json!({"content": [{"type": "text", "text": value.to_string()}], "isError": false})
                    }
                }
                Err(message) => json!({
                    "content": [{"type": "text", "text": message}],
                    "isError": true,
                }),
            };
            json!({"jsonrpc": "2.0", "id": id, "result": value})
        }
        _ => json!({
            "jsonrpc": "2.0", "id": id,
            "error": {"code": -32601, "message": format!("method not found: {method}")},
        }),
    };
    Some(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancellation_releases_waiters_and_cannot_cancel_a_new_owner() {
        let token = seq_token("cancel-bound");
        register_tools(
            &token,
            vec![json!({"name":"ping","inputSchema":{"type":"object"}})],
        )
        .await;
        let (lease, _) = claim_turn(&token, "owner", &[], true).await.unwrap();
        let weak = Arc::downgrade(&lease);
        let caller_token = token.clone();
        let caller = tokio::spawn(async move { call_tool(&caller_token, "ping", json!({})).await });
        for _ in 0..100 {
            if pending_count(&token).await > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(pending_count(&token).await, 1);
        let (_, rx) = mpsc::channel(1);
        let pump = Arc::new(Pump::new(rx, None, HashMap::new(), lease.clone()));
        store_pump(&token, "owner", pump.clone()).await;
        drop(pump);
        drop(lease);
        cancel_bound_turn(&token, "owner", &weak, "cancelled").await;
        assert_eq!(caller.await.unwrap().unwrap_err(), "cancelled");
        assert!(take_pump(&token, "owner").await.is_none());
        assert!(waiting_calls(&token).await.is_empty());
        assert_eq!(pending_count(&token).await, 0);
        let (new_lease, _) = claim_turn(&token, "new-owner", &[], true).await.unwrap();
        cancel_bound_turn(&token, "owner", &weak, "stale cancellation").await;
        assert!(claim_turn(&token, "competitor", &[], true).await.is_err());
        drop(new_lease);
    }

    fn seq_token(prefix: &str) -> String {
        format!("{prefix}-{}", CALL_SEQ.fetch_add(1, Ordering::Relaxed))
    }

    #[test]
    fn tool_defs_from_request_shapes() {
        let body = json!({"tools": [
            {"type": "function", "function": {"name": "a", "description": "da", "parameters": {"type": "object"}}},
            {"type": "function", "name": "b", "input_schema": {"type": "object", "properties": {"x": {"type": "string"}}}},
            {"type": "web_search_preview"},
            {"type": "function", "function": {"name": ""}},
        ]});
        let defs = tool_defs_from_request(&body);
        assert_eq!(defs.len(), 2);
        assert_eq!(defs[0]["name"], "a");
        assert_eq!(defs[0]["inputSchema"]["type"], "object");
        assert_eq!(defs[1]["name"], "b");
        assert_eq!(defs[1]["inputSchema"]["properties"]["x"]["type"], "string");
        assert!(
            tool_defs_from_request(
                &json!({"tool_choice": "none", "tools": [{"type": "function", "name": "a"}]})
            )
            .is_empty()
        );
    }

    #[tokio::test]
    async fn parked_call_completes_from_client_result() {
        let token = seq_token("park-test");
        register_tools(
            &token,
            vec![json!({"name": "ping", "description": "t", "inputSchema": {"type": "object"}})],
        )
        .await;
        assert_eq!(tools_list(&token).await.len(), 1);

        let call_token = token.clone();
        let caller = tokio::spawn(async move {
            handle_rpc(
                &call_token,
                &json!({"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"ping","arguments":{}}}),
            )
            .await
        });
        // Wait for the park, then act as the turn interceptor + client.
        let mut pending = Vec::new();
        for _ in 0..100 {
            pending = take_pending(&token).await;
            if !pending.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].name, "ping");
        assert!(
            complete_call(
                &token,
                &pending[0].id,
                Ok(json!({"content": [{"type": "text", "text": "pong"}], "isError": false})),
            )
            .await
        );
        let response = caller.await.expect("caller task").expect("rpc response");
        assert_eq!(response["result"]["content"][0]["text"], "pong");
    }

    #[tokio::test]
    async fn connector_lease_excludes_other_sessions_and_resumes_once() {
        let token = seq_token("lease");
        let (lease, resumed) = claim_turn(&token, "session-a", &[], true).await.unwrap();
        assert!(resumed.is_none());
        assert!(claim_turn(&token, "session-b", &[], true).await.is_err());
        let (_, rx) = mpsc::channel(1);
        let pump = Arc::new(Pump::new(rx, None, HashMap::new(), lease.clone()));
        store_pump(&token, "session-a", pump.clone()).await;
        drop(lease);
        drop(pump);
        assert!(claim_turn(&token, "session-b", &[], true).await.is_err());
        // Headerless callers share a fallback key; that alone must not
        // authorize a continuation or interrupt another client's call.
        assert!(claim_turn(&token, "session-a", &[], false).await.is_err());
        let (lease, pump) = claim_turn(&token, "session-a", &[], true).await.unwrap();
        assert!(pump.is_some());
        assert!(claim_turn(&token, "session-a", &[], true).await.is_err());
        drop(pump);
        drop(lease);
        assert!(claim_turn(&token, "session-b", &[], true).await.is_ok());
    }

    #[tokio::test]
    async fn new_owner_cancels_abandoned_calls_before_delivery() {
        let token = seq_token("abandoned");
        let (lease, _) = claim_turn(&token, "session-a", &[], true).await.unwrap();
        let endpoint = endpoint_for(&token).await;
        let (tx, rx) = oneshot::channel();
        {
            let mut inner = endpoint.inner.lock().await;
            inner.waiters.insert("old".into(), tx);
            inner.pending.push_back(PendingCall {
                id: "old".into(),
                name: "ping".into(),
                arguments: json!({}),
            });
        }
        drop(lease);
        let (_lease, _) = claim_turn(&token, "session-b", &[], true).await.unwrap();
        assert!(rx.await.unwrap().is_err());
        assert!(take_pending(&token).await.is_empty());
    }

    #[tokio::test]
    async fn unknown_tool_fails_fast() {
        let token = seq_token("unknown-test");
        register_tools(&token, vec![]).await;
        let response = handle_rpc(
            &token,
            &json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nope","arguments":{}}}),
        )
        .await
        .expect("response");
        assert_eq!(response["result"]["isError"], true);
    }
}
