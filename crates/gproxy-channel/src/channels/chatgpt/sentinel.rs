//! Per-turn sentinel minting for chatgpt.com.
//!
//! The Dec-2026 gpt4free account flow (and the observed web frontend)
//! treats chat-requirements/proof tokens as single-use: every turn runs
//! prepare → solve → finalize with freshly generated browser config.
//! [`mint`] tries the latest algorithm first (gpt4free `new.py` /
//! `proofofwork.py`: 18-slot config, SHA3-512, prepare token *solved* to
//! difficulty `0fffff`, proof token without the `~S` suffix), and falls
//! back to the v2 algorithm this channel shipped with in June 2026
//! (25-slot config, FNV-1a proof-of-work, `~S` suffix) when the latest
//! is refused — the server has rotated these challenges before.
//!
//! Both rounds carry a turnstile token when the prepare response demands
//! one (`turnstile.dx` solved by [`super::turnstile`] with the prepare
//! `p` token as the XOR key).

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use gproxy_protocol::{HttpBody, connection::Bytes};
use serde::Deserialize;
use serde_json::Value;

use super::auth::{Auth, target_headers};
use super::headers::standard_headers;
use super::pow;
use super::pow_new;
use super::sentinel_config::{ConfigOptions, DEFAULT_USER_AGENT, build_prepare_p};
use super::turnstile;
use crate::OutboundClient;
use crate::channel::read_body;
use gproxy_upstream::UpstreamError;

/// Tokens minted for one turn.
#[derive(Debug, Clone)]
pub(super) struct SentinelTokens {
    /// Value for `openai-sentinel-chat-requirements-token`.
    pub chat_req_token: String,
    /// Value for `openai-sentinel-proof-token` ("" when not required).
    pub proof_token: String,
    /// Value for `openai-sentinel-turnstile-token`, when the challenge
    /// demanded one and it solved.
    pub turnstile_token: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PrepareResponse {
    prepare_token: String,
    #[serde(default)]
    proofofwork: Option<ProofOfWorkInfo>,
    #[serde(default)]
    turnstile: Option<TurnstileInfo>,
}

#[derive(Debug, Deserialize)]
struct ProofOfWorkInfo {
    #[serde(default)]
    required: bool,
    seed: Option<String>,
    difficulty: Option<String>,
}

#[derive(Debug, Deserialize)]
struct TurnstileInfo {
    #[serde(default)]
    dx: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FinalizeResponse {
    token: String,
}

/// Mint fresh sentinel tokens for this turn: latest algorithm first, v2
/// algorithm as fallback. If both are refused, the latest error (the
/// more informative one) is returned.
pub(super) async fn mint(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
) -> Result<SentinelTokens, UpstreamError> {
    match mint_latest(client, auth, base).await {
        Ok(tokens) => Ok(tokens),
        Err(first) => match mint_v2(client, auth, base).await {
            Ok(tokens) => Ok(tokens),
            Err(_) => Err(first),
        },
    }
}

/// Latest algorithm: 18-slot config, SHA3-512 prepare (solved) + proof.
async fn mint_latest(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
) -> Result<SentinelTokens, UpstreamError> {
    let user_agent = DEFAULT_USER_AGENT;
    let config = pow_new::build_config(auth.build_id(), user_agent);
    let p = pow_new::solve_prepare_token(&config).map_err(UpstreamError::InvalidResponse)?;
    let prep: PrepareResponse = post_json(
        client,
        auth,
        base,
        &format!("{base}/backend-api/sentinel/chat-requirements/prepare"),
        serde_json::json!({ "p": p }),
    )
    .await?;
    let proof = match &prep.proofofwork {
        Some(info) if info.required => match (&info.seed, &info.difficulty) {
            (Some(seed), Some(difficulty)) => pow_new::solve_proof_token(&config, seed, difficulty),
            _ => String::new(),
        },
        _ => String::new(),
    };
    finalize(
        client,
        auth,
        base,
        &p,
        prep,
        if proof.is_empty() { None } else { Some(proof) },
    )
    .await
}

/// v2 algorithm (June 2026): 25-slot config, unsolved prepare `p`,
/// FNV-1a proof-of-work with the `~S` suffix.
async fn mint_v2(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
) -> Result<SentinelTokens, UpstreamError> {
    let opts = ConfigOptions::browser_default_with_build(auth.build_id());
    let p = build_prepare_p(&opts);
    let prep: PrepareResponse = post_json(
        client,
        auth,
        base,
        &format!("{base}/backend-api/sentinel/chat-requirements/prepare"),
        serde_json::json!({ "p": p }),
    )
    .await?;
    let proof = match &prep.proofofwork {
        Some(info) if info.required => match (&info.seed, &info.difficulty) {
            (Some(seed), Some(difficulty)) => pow::solve_pow(seed, difficulty, &opts),
            _ => String::new(),
        },
        _ => String::new(),
    };
    finalize(
        client,
        auth,
        base,
        &p,
        prep,
        if proof.is_empty() { None } else { Some(proof) },
    )
    .await
}

/// Shared finalize: solve turnstile from `dx` when present (XOR key is
/// the prepare `p` token just sent), then exchange the prepare token for
/// the chat-requirements token.
async fn finalize(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
    p: &str,
    prep: PrepareResponse,
    proof_token: Option<String>,
) -> Result<SentinelTokens, UpstreamError> {
    let turnstile_token = prep
        .turnstile
        .as_ref()
        .and_then(|t| t.dx.as_deref())
        .filter(|dx| !dx.is_empty())
        .map(|dx| turnstile::solve_turnstile(dx, p, DEFAULT_USER_AGENT))
        .filter(|token| !token.is_empty());
    let mut body = serde_json::Map::new();
    body.insert(
        "prepare_token".into(),
        Value::String(prep.prepare_token.clone()),
    );
    if let Some(proof) = &proof_token {
        body.insert("proofofwork".into(), Value::String(proof.clone()));
    }
    if let Some(token) = &turnstile_token {
        body.insert("turnstile".into(), Value::String(token.clone()));
    }
    let fin: FinalizeResponse = post_json(
        client,
        auth,
        base,
        &format!("{base}/backend-api/sentinel/chat-requirements/finalize"),
        Value::Object(body),
    )
    .await?;
    Ok(SentinelTokens {
        chat_req_token: fin.token,
        proof_token: proof_token.unwrap_or_default(),
        turnstile_token,
    })
}

/// POST JSON with the standard chatgpt header set + routing target
/// headers, decoding the reply into `T`. Non-2xx is `UpstreamResponse`
/// so the host classifies it (and the fallback above can retry).
async fn post_json<T: serde::de::DeserializeOwned>(
    client: &dyn OutboundClient,
    auth: &Auth,
    base: &str,
    url: &str,
    body: Value,
) -> Result<T, UpstreamError> {
    let raw = serde_json::to_vec(&body)
        .map_err(|e| UpstreamError::InvalidConfig(format!("sentinel encode: {e}")))?;
    let mut headers = standard_headers(&auth.access_token, base, auth.build_id());
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    target_headers(&mut headers, url);
    // The session cookie + device id ride along when present.
    if let Some(cf_bm) = &auth.cf_bm
        && let Ok(v) = http::HeaderValue::from_str(&format!("__cf_bm={cf_bm}"))
    {
        headers.insert(http::header::COOKIE, v);
    }
    if let Some(device_id) = &auth.device_id
        && let Ok(v) = http::HeaderValue::from_str(device_id)
    {
        headers.insert(http::HeaderName::from_static("oai-device-id"), v);
    }
    let mut request = http::Request::builder()
        .method(http::Method::POST)
        .uri(url)
        .body(HttpBody::Bytes(Bytes::from(raw)))
        .map_err(|e| UpstreamError::InvalidConfig(format!("sentinel request build: {e}")))?;
    *request.headers_mut() = headers;
    let response = client.send(request).await?;
    let status = response.status;
    let bytes = read_body(response.body).await?;
    if !status.is_success() {
        return Err(UpstreamError::UpstreamResponse {
            status,
            body: bytes,
        });
    }
    serde_json::from_slice(&bytes)
        .map_err(|e| UpstreamError::InvalidResponse(format!("sentinel decode: {e}")))
}

/// Decode the `exp` claim from a JWT-shaped token. Returns unix millis.
pub(super) fn decode_jwt_exp_ms(token: &str) -> Option<i64> {
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() < 2 {
        return None;
    }
    let claims = URL_SAFE_NO_PAD.decode(parts[1]).ok()?;
    let v: Value = serde_json::from_slice(&claims).ok()?;
    let exp = v.get("exp")?.as_i64()?;
    Some(exp.saturating_mul(1000))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_jwt_exp() {
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
        let body = URL_SAFE_NO_PAD.encode(br#"{"exp":1700000000}"#);
        let token = format!("{header}.{body}.sig");
        assert_eq!(decode_jwt_exp_ms(&token), Some(1_700_000_000_000));
    }
}
