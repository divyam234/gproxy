//! Cookie exchange + credential refresh for the chatgpt channel.
//!
//! A pasted browser session `cookie` becomes a working secret through
//! `GET /api/auth/session` (mints `access_token`) and a Cloudflare
//! warmup (captures `__cf_bm`, scrapes the live `data-build`). Refresh
//! re-mints the access token from the cookie once it nears expiry (the
//! session cookie lives far longer than the ~10-day token) and re-warms
//! otherwise. Sentinel tokens are NOT minted here: they are single-use
//! and minted fresh per turn by [`super::sentinel`].

use std::time::Duration;

use gproxy_protocol::{HttpBody, WireResponse, connection::Bytes};
use http::{HeaderValue, Method, StatusCode, header::ACCEPT};
use serde_json::{Map, Value, json};

use super::ChatGpt;
use super::auth;
use super::id;
use super::sentinel;
use crate::OutboundClient;
use crate::channel::read_body;
use crate::channels::shared::timer;
use gproxy_upstream::{
    CredentialRefresh, CredentialUpdate, RefreshContext, UpstreamError, UpstreamFuture,
};

/// Re-mint the `access_token` from the cookie once within this skew of
/// expiry (the access token lasts ~10 days; the session cookie far
/// longer, so this keeps the credential alive without a manual re-paste).
const ACCESS_TOKEN_REFRESH_SKEW_MS: i64 = 60 * 60 * 1000;
/// `__cf_bm` lives ~30min; treat it as good for 25min.
const WARMUP_TTL_MS: i64 = 25 * 60 * 1000;
/// A Cloudflare managed challenge is roughly a per-call coin-flip a
/// non-browser client cannot solve, so the Cloudflare-facing GET is
/// retried.
const COOKIE_MAX_ATTEMPTS: u32 = 5;

/// What one warmup pass captures.
struct Warmup {
    cf_bm: Option<(String, i64)>,
    build_id: Option<String>,
}

/// Exchange a browser session cookie for a plaintext secret + public
/// metadata. `device_id` is preserved across re-exchanges by the caller.
pub(super) async fn exchange(
    client: &dyn OutboundClient,
    base: &str,
    cookie: &str,
    device_id: Option<String>,
) -> Result<(Value, Value), UpstreamError> {
    let cookie = cookie.trim();
    if cookie.is_empty() {
        return Err(UpstreamError::InvalidCredential);
    }
    let session_url = format!("{base}/api/auth/session");
    let body = send_ok(client, || {
        let mut headers = http::HeaderMap::new();
        headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
        headers.insert(
            http::header::COOKIE,
            HeaderValue::from_str(cookie).map_err(|_| UpstreamError::InvalidCredential)?,
        );
        let mut request = http::Request::builder()
            .method(Method::GET)
            .uri(session_url.clone())
            .body(HttpBody::Bytes(Bytes::new()))
            .map_err(|e| UpstreamError::InvalidConfig(format!("session request build: {e}")))?;
        *request.headers_mut() = headers;
        Ok(request)
    })
    .await?;
    let session: Value = serde_json::from_slice(&body)
        .map_err(|e| UpstreamError::InvalidResponse(format!("session response parse: {e}")))?;
    let access_token = session
        .get("accessToken")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            UpstreamError::RefreshRejected(
                "chatgpt.com session has no accessToken (logged out)".into(),
            )
        })?
        .to_owned();

    let mut secret = json!({
        "access_token": access_token,
        "cookie": cookie,
        "device_id": device_id
            .or_else(|| auth::cookie_value(cookie, "oai-did").map(str::to_owned))
            .unwrap_or_else(id::uuid_string),
    });
    let warmup = warmup_capture(client, base, &secret).await;
    apply_warmup(&mut secret, &warmup);

    let mut metadata = Map::new();
    if let Some(user) = session.get("user") {
        if let Some(email) = user.get("email").and_then(Value::as_str) {
            metadata.insert("email".into(), Value::String(email.to_owned()));
        }
        if let Some(name) = user.get("name").and_then(Value::as_str) {
            metadata.insert("name".into(), Value::String(name.to_owned()));
        }
        if let Some(uid) = user.get("id").and_then(Value::as_str) {
            metadata.insert("user_id".into(), Value::String(uid.to_owned()));
        }
    }
    Ok((secret, Value::Object(metadata)))
}

/// Overlay the warmup captures onto `secret`.
fn apply_warmup(secret: &mut Value, warmup: &Warmup) {
    let Some(obj) = secret.as_object_mut() else {
        return;
    };
    if let Some((value, expires_at_ms)) = &warmup.cf_bm {
        obj.insert("cf_bm".into(), Value::String(value.clone()));
        obj.insert("cf_bm_expires_at_ms".into(), Value::from(*expires_at_ms));
    }
    if let Some(build_id) = &warmup.build_id {
        obj.insert("build_id".into(), Value::String(build_id.clone()));
    }
}

/// Warmup the Cloudflare edge by hitting `/` then `/backend-api/me`,
/// capturing the `__cf_bm` cookie from any `Set-Cookie` and the live
/// `data-build` id from the homepage HTML. Best-effort.
async fn warmup_capture(client: &dyn OutboundClient, base: &str, secret: &Value) -> Warmup {
    let mut cf_bm = None;
    let mut build_id = None;
    for path in ["/", "/backend-api/me"] {
        let url = format!("{base}{path}");
        let Ok(mut request) = http::Request::builder()
            .method(Method::GET)
            .uri(url)
            .body(HttpBody::Bytes(Bytes::new()))
        else {
            continue;
        };
        let Ok(auth) = auth::Auth::from_secret(secret) else {
            continue;
        };
        if auth.apply(&mut request, base).is_err() {
            continue;
        }
        let Ok(response) = client.send(request).await else {
            continue;
        };
        if let Some(value) = extract_cf_bm(&response) {
            cf_bm = Some(value);
        }
        let body = read_body(response.body).await.unwrap_or_default();
        if path == "/" && build_id.is_none() {
            build_id = parse_build_id(&body);
        }
    }
    Warmup {
        cf_bm: cf_bm.map(|value| (value, id::now_ms() + WARMUP_TTL_MS)),
        build_id,
    }
}

/// Find a `__cf_bm=<value>` among all `Set-Cookie` headers.
fn extract_cf_bm(response: &WireResponse) -> Option<String> {
    for raw in response.headers.get_all(http::header::SET_COOKIE) {
        let Ok(s) = raw.to_str() else { continue };
        if let Some(rest) = s.strip_prefix("__cf_bm=") {
            let value = rest.split(';').next().unwrap_or(rest).to_string();
            if !value.is_empty() {
                return Some(value);
            }
        }
    }
    None
}

/// The homepage's `data-build="prod-…"` attribute, when present.
fn parse_build_id(html: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(html);
    let start = text.find("data-build=\"")? + "data-build=\"".len();
    let rest = &text[start..];
    let id = rest.split('"').next()?;
    id.starts_with("prod-").then(|| id.to_string())
}

/// Send a Cloudflare-fronted request and return the 2xx body. `build` is
/// invoked once per attempt — `send` consumes the request, so it must be
/// rebuildable. A managed "Just a moment…" challenge is retried up to
/// [`COOKIE_MAX_ATTEMPTS`] times; any other non-2xx fails at once.
async fn send_ok<F>(client: &dyn OutboundClient, build: F) -> Result<Bytes, UpstreamError>
where
    F: Fn() -> Result<http::Request<HttpBody>, UpstreamError>,
{
    let mut last_challenge: Option<(StatusCode, Bytes)> = None;
    for attempt in 0..COOKIE_MAX_ATTEMPTS {
        let response = client.send(build()?).await?;
        let status = response.status;
        let body = read_body(response.body).await?;
        if status.is_success() {
            return Ok(body);
        }
        if is_cloudflare_challenge(status, &body) {
            timer::sleep(Duration::from_millis(200 * (attempt as u64 + 1))).await;
            last_challenge = Some((status, body));
            continue;
        }
        return Err(UpstreamError::UpstreamResponse { status, body });
    }
    let (status, body) = last_challenge.expect("loop only continues on a challenge");
    Err(UpstreamError::UpstreamResponse { status, body })
}

/// Recognise Cloudflare's interstitial managed-challenge response.
fn is_cloudflare_challenge(status: StatusCode, body: &[u8]) -> bool {
    if status != StatusCode::FORBIDDEN && status != StatusCode::SERVICE_UNAVAILABLE {
        return false;
    }
    let head = String::from_utf8_lossy(&body[..body.len().min(1024)]);
    head.contains("Just a moment")
        || head.contains("challenge-platform")
        || head.contains("cf-chl")
        || head.contains("cf_chl")
}

/// When the minted secret next needs refresh: the earliest of the access
/// token (minus its skew) and the `__cf_bm` TTL. Unknown expiries are
/// ignored; the fallback keeps the host polling instead of hot-looping.
fn minted_expiry(secret: &Value, now_ms: i64) -> Option<i64> {
    let mut terms: Vec<i64> = Vec::new();
    if let Some(exp) = secret
        .get("access_token")
        .and_then(Value::as_str)
        .and_then(sentinel::decode_jwt_exp_ms)
    {
        terms.push(exp - ACCESS_TOKEN_REFRESH_SKEW_MS);
    }
    if let Some(exp) = secret
        .get("cf_bm_expires_at_ms")
        .and_then(Value::as_i64)
        .filter(|exp| *exp > 0)
    {
        terms.push(exp);
    }
    let expiry = terms.into_iter().min().unwrap_or(now_ms + WARMUP_TTL_MS);
    Some(if expiry <= now_ms {
        now_ms + 60_000
    } else {
        expiry
    })
}

fn merge_metadata(previous: &Value, delta: &Value) -> Value {
    let mut metadata = previous.as_object().cloned().unwrap_or_default();
    if let Some(fields) = delta.as_object() {
        metadata.extend(fields.clone());
    }
    Value::Object(metadata)
}

impl CredentialRefresh for ChatGpt {
    /// Maintain the access token (re-exchange the cookie near its expiry)
    /// and the warmup captures. A logged-out session is a definitive
    /// rejection; Cloudflare challenges and 5xx are transient.
    fn refresh<'a>(&'a self, context: RefreshContext<'a>) -> UpstreamFuture<'a, CredentialUpdate> {
        Box::pin(async move {
            let secret = context.credential.secret;
            let base = auth::base_url(context.provider);
            let now = id::now_ms();
            let token = auth::field(secret, "access_token").map(str::to_owned);
            let expiring = match token.as_deref().and_then(sentinel::decode_jwt_exp_ms) {
                Some(exp) => now >= exp - ACCESS_TOKEN_REFRESH_SKEW_MS,
                None => true,
            };
            if expiring {
                let cookie = auth::field(secret, "cookie")
                    .and_then(auth::normalize_cookie)
                    .ok_or_else(|| {
                        UpstreamError::RefreshRejected("credential has no session cookie".into())
                    })?;
                let device_id = auth::field(secret, "device_id").map(str::to_owned);
                let (fresh, delta) = exchange(context.client, &base, &cookie, device_id).await?;
                // Overlay fresh mint over the old secret, preserving the
                // original device_id and any operator-set extra fields.
                let mut out = secret.clone();
                if let (Some(out_obj), Some(fresh_obj)) = (out.as_object_mut(), fresh.as_object()) {
                    for (key, value) in fresh_obj {
                        if key != "device_id" || auth::field(secret, "device_id").is_none() {
                            out_obj.insert(key.clone(), value.clone());
                        }
                    }
                }
                let expires_at_ms = minted_expiry(&out, now);
                return Ok(CredentialUpdate {
                    metadata: Some(merge_metadata(context.credential.metadata, &delta)),
                    secret: out,
                    expires_at_ms,
                });
            }
            let warmup = warmup_capture(context.client, &base, secret).await;
            let mut out = secret.clone();
            apply_warmup(&mut out, &warmup);
            let expires_at_ms = minted_expiry(&out, now);
            Ok(CredentialUpdate {
                metadata: None,
                secret: out,
                expires_at_ms,
            })
        })
    }
}
