//! ChatGPT-facing MCP endpoint (`/mcp/{token}`).
//!
//! Thin HTTP adapter over the chatgpt channel's bridge registry
//! (`gproxy_channel::channels::chatgpt::bridge`), which owns the tool
//! mapping: ChatGPT's `tools/call` requests are parked there and delivered
//! to the harness client as normal `function_call`s by the turn layer;
//! the client's results (returned on its next request) complete them.
//! The token in the path is the credential — ChatGPT cannot send custom
//! headers — and is minted per connector at provisioning time.
//!
//! Stateless streamable HTTP: no server-initiated SSE stream (GET answers
//! 405, which ChatGPT accepts for this shape).

use axum::{
    Json, Router,
    extract::Path,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use gproxy_channel::channels::chatgpt::bridge;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    process::{Child, Command, Stdio},
    sync::Once,
    time::Duration,
};

/// Routes for the MCP endpoint, mounted ahead of the data-plane fallback.
pub fn routes<S>() -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    spawn_tunnel_manager();
    Router::new().route("/mcp/{token}", post(mcp_post).get(mcp_get))
}

/// Keep a `cloudflared tunnel run` process alive for every tunnel spec
/// the chatgpt channel publishes (auto-created static tunnels). Dead
/// processes are respawned on the next tick; specs that disappear
/// (connector deleted) have their process killed. The binary comes from
/// `CLOUDFLARED_BIN` or PATH; without it the manager only logs — an
/// operator-run sidecar with the same token works equally well.
fn spawn_tunnel_manager() {
    static STARTED: Once = Once::new();
    STARTED.call_once(|| {
        tokio::spawn(async move {
            let mut children: HashMap<String, (String, Child)> = HashMap::new();
            loop {
                let specs = bridge::tunnel_specs().await;
                let wanted: HashSet<String> =
                    specs.iter().map(|spec| spec.hostname.clone()).collect();
                children.retain(|hostname, (token, child)| {
                    let alive = matches!(child.try_wait(), Ok(None));
                    let unchanged = specs.iter().any(|spec|
                        spec.hostname == *hostname && spec.token == *token);
                    if alive && (!wanted.contains(hostname) || !unchanged) {
                        let _ = child.kill();
                        let _ = child.wait();
                        return false;
                    }
                    alive
                });
                for spec in &specs {
                    if children.contains_key(&spec.hostname) {
                        continue;
                    }
                    let bin = std::env::var("CLOUDFLARED_BIN")
                        .unwrap_or_else(|_| "cloudflared".to_string());
                    match Command::new(&bin)
                        .args(["tunnel", "run", "--token", &spec.token])
                        .stdin(Stdio::null())
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .spawn()
                    {
                        Ok(child) => {
                            tracing::info!(hostname = %spec.hostname, "cloudflared tunnel started");
                            children.insert(spec.hostname.clone(), (spec.token.clone(), child));
                        }
                        Err(error) => {
                            tracing::warn!(hostname = %spec.hostname, %error, "cloudflared spawn failed (is cloudflared installed?)");
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(15)).await;
            }
        });
    });
}

async fn mcp_get() -> StatusCode {
    StatusCode::METHOD_NOT_ALLOWED
}

async fn mcp_post(Path(token): Path<String>, Json(body): Json<Value>) -> Response {
    if let Some(list) = body.as_array() {
        let mut out = Vec::new();
        for rpc in list {
            if let Some(response) = bridge::handle_rpc(&token, rpc).await {
                out.push(response);
            }
        }
        return Json(Value::Array(out)).into_response();
    }
    match bridge::handle_rpc(&token, &body).await {
        Some(response) => Json(response).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}
