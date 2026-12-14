//! What a chatgpt credential carries and which headers every call sends.
//!
//! The secret (minted by [`super::refresh`]) holds: `cookie` (the browser
//! session), `access_token` (minted from it), `device_id`, the Cloudflare
//! warmup capture (`cf_bm` + expiry), the scraped `build_id`, and — for
//! back-compat fallback only — sentinel tokens minted by an older refresh.
//! Since the Dec-2026 gpt4free flow, sentinel tokens are single-use and
//! minted fresh per turn (see [`super::sentinel`]); the stored ones are
//! used only when a fresh mint fails.
//!
//! A freshly pasted credential may carry only `cookie`; the host's refresh
//! (expiry 0 at creation) exchanges it before the first request, exactly
//! as `claudeweb` revalidates its cookie at bootstrap.

use gproxy_protocol::HttpBody;
use gproxy_upstream::{CredentialView, ProviderView, UpstreamError};
use http::{HeaderMap, HeaderName, HeaderValue};

use super::headers::standard_headers;
use super::id;
use super::sentinel::SentinelTokens;

pub(super) const DEFAULT_BASE_URL: &str = "https://chatgpt.com";
/// The chatgpt.com session cookie a bare pasted token stands for when
/// wrapped by [`normalize_cookie`].
const SESSION_COOKIE: &str = "__Secure-next-auth.session-token";

/// What the channel needs from a bound credential. `access_token` is
/// required here; a cookie-only secret reaches this point only after the
/// host refresh has minted one.
#[derive(Clone)]
pub(super) struct Auth {
    pub access_token: String,
    pub cookie: Option<String>,
    pub device_id: Option<String>,
    pub cf_bm: Option<String>,
    pub chat_req_token: Option<String>,
    pub proof_token: Option<String>,
    pub build_id: Option<String>,
    /// Fresh per operation (the web frontend mints one per session).
    pub session_id: String,
}

impl Auth {
    pub(super) fn read(credential: &CredentialView<'_>) -> Result<Self, UpstreamError> {
        Self::from_secret(credential.secret)
    }

    pub(super) fn from_secret(secret: &serde_json::Value) -> Result<Self, UpstreamError> {
        let access_token = field(secret, "access_token")
            .ok_or(UpstreamError::InvalidCredential)?
            .to_owned();
        let cookie = field(secret, "cookie").and_then(normalize_cookie);
        Ok(Self {
            access_token,
            device_id: field(secret, "device_id")
                .or_else(|| {
                    cookie
                        .as_deref()
                        .and_then(|cookie| cookie_value(cookie, "oai-did"))
                })
                .map(str::to_owned),
            cookie,
            cf_bm: field(secret, "cf_bm").map(str::to_owned),
            chat_req_token: field(secret, "chat_req_token").map(str::to_owned),
            proof_token: field(secret, "proof_token").map(str::to_owned),
            build_id: field(secret, "build_id").map(str::to_owned),
            session_id: id::uuid_string(),
        })
    }

    /// The scraped homepage build id, or the bundled default.
    pub(super) fn build_id(&self) -> &str {
        self.build_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(super::sentinel_config::DEFAULT_BUILD_ID)
    }

    /// The full header set for one backend-api call: the standard
    /// chatgpt-web set (Bearer + Edge-147 client hints) overlaid with the
    /// `__cf_bm` cookie and device id, plus either the per-turn sentinel
    /// tokens (`sentinel`) or the credential's stored fallback tokens.
    pub(super) fn headers_with(
        &self,
        base: &str,
        sentinel: Option<&SentinelTokens>,
    ) -> Result<HeaderMap, UpstreamError> {
        let mut headers = standard_headers(&self.access_token, base, self.build_id());
        let mut set = |name: &'static str, value: &str| -> Result<(), UpstreamError> {
            headers.insert(
                HeaderName::from_static(name),
                HeaderValue::from_str(value).map_err(|_| UpstreamError::InvalidCredential)?,
            );
            Ok(())
        };
        let mut cookies: Vec<(&str, &str)> = self
            .cookie
            .as_deref()
            .unwrap_or("")
            .split(';')
            .filter_map(|pair| pair.trim().split_once('='))
            .collect();
        for (name, value) in [
            ("__cf_bm", self.cf_bm.as_deref()),
            ("oai-did", self.device_id.as_deref()),
        ] {
            if let Some(value) = value {
                cookies.retain(|(existing, _)| *existing != name);
                cookies.push((name, value));
            }
        }
        if !cookies.is_empty() {
            let cookie = cookies
                .iter()
                .map(|(name, value)| format!("{name}={value}"))
                .collect::<Vec<_>>()
                .join("; ");
            set("cookie", &cookie)?;
        }
        let (chat_req, proof, turnstile) = match sentinel {
            Some(tokens) => (
                Some(tokens.chat_req_token.as_str()),
                Some(tokens.proof_token.as_str()),
                tokens.turnstile_token.as_deref(),
            ),
            None => (
                self.chat_req_token.as_deref(),
                self.proof_token.as_deref(),
                None,
            ),
        };
        if let Some(token) = chat_req.filter(|s| !s.is_empty()) {
            set("openai-sentinel-chat-requirements-token", token)?;
        }
        if let Some(token) = proof.filter(|s| !s.is_empty()) {
            set("openai-sentinel-proof-token", token)?;
        }
        if let Some(token) = turnstile.filter(|s| !s.is_empty()) {
            set("openai-sentinel-turnstile-token", token)?;
        }
        if let Some(id) = &self.device_id {
            set("oai-device-id", id)?;
        }
        set("oai-session-id", &self.session_id)?;
        Ok(headers)
    }

    pub(super) fn headers(&self, base: &str) -> Result<HeaderMap, UpstreamError> {
        self.headers_with(base, None)
    }

    /// Replace a request's headers with [`Self::headers_with`].
    pub(super) fn apply_with(
        &self,
        request: &mut http::Request<HttpBody>,
        base: &str,
        sentinel: Option<&SentinelTokens>,
    ) -> Result<(), UpstreamError> {
        *request.headers_mut() = self.headers_with(base, sentinel)?;
        Ok(())
    }

    pub(super) fn apply(
        &self,
        request: &mut http::Request<HttpBody>,
        base: &str,
    ) -> Result<(), UpstreamError> {
        self.apply_with(request, base, None)
    }
}

/// Routing headers the web frontend adds for its backend paths
/// (gpt4free `_target_headers`): the upstream path/route being called.
pub(super) fn target_headers(headers: &mut HeaderMap, url: &str) {
    let path = url
        .split_once("://")
        .map(|(_, rest)| match rest.find('/') {
            Some(idx) => &rest[idx..],
            None => "/",
        })
        .unwrap_or(url);
    let path = path.split('?').next().unwrap_or(path);
    let mut set = |name: &'static str, value: &str| {
        if let Ok(v) = HeaderValue::from_str(value) {
            headers.insert(HeaderName::from_static(name), v);
        }
    };
    set("x-openai-target-path", path);
    set("x-openai-target-route", path);
    set("x-openai-web-frontend", "core_web");
}

/// The provider's chatgpt.com origin without a trailing slash.
pub(super) fn base_url(provider: ProviderView<'_>) -> String {
    provider
        .base_url
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .unwrap_or(DEFAULT_BASE_URL)
        .trim_end_matches('/')
        .to_owned()
}

pub(super) fn field<'a>(value: &'a serde_json::Value, name: &str) -> Option<&'a str> {
    value
        .get(name)?
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

pub(super) fn cookie_value<'a>(cookie: &'a str, name: &str) -> Option<&'a str> {
    cookie
        .split(';')
        .filter_map(|pair| pair.trim().split_once('='))
        .find_map(|(key, value)| (key == name && !value.is_empty()).then_some(value))
}

/// Accept a pasted `Cookie:` header, a `k=v; k=v` cookie string, or a bare
/// chatgpt session token and return the cookie string to send.
pub(super) fn normalize_cookie(input: &str) -> Option<String> {
    let mut text = input.trim();
    if let Some((name, value)) = text.split_once(':')
        && name.trim().eq_ignore_ascii_case("cookie")
    {
        text = value.trim();
    }
    if text.is_empty() {
        return None;
    }
    if !text.contains('=') && !text.contains([';', ' ', '\t']) {
        // A bare session token.
        return Some(format!("{SESSION_COOKIE}={text}"));
    }
    let pairs = text
        .split(';')
        .map(str::trim)
        .filter(|part| !part.is_empty() && part.contains('='))
        .collect::<Vec<_>>();
    (!pairs.is_empty()).then(|| pairs.join("; "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exported_cookies_and_device_identity_survive_backend_header_construction() {
        let auth = Auth::from_secret(&serde_json::json!({
            "access_token":"test-token",
            "cookie":"__Secure-next-auth.session-token=session; oai-did=browser-device; cf_clearance=clear; __cf_bm=old",
            "cf_bm":"fresh"
        })).unwrap();
        let headers = auth.headers(DEFAULT_BASE_URL).unwrap();
        assert_eq!(headers["oai-device-id"], "browser-device");
        let cookie = headers["cookie"].to_str().unwrap();
        assert_eq!(
            cookie_value(cookie, "__Secure-next-auth.session-token"),
            Some("session")
        );
        assert_eq!(cookie_value(cookie, "cf_clearance"), Some("clear"));
        assert_eq!(cookie_value(cookie, "oai-did"), Some("browser-device"));
        assert_eq!(cookie_value(cookie, "__cf_bm"), Some("fresh"));
        assert_eq!(cookie.matches("__cf_bm=").count(), 1);
    }

    #[test]
    fn normalizes_cookie_forms() {
        assert_eq!(
            normalize_cookie("Cookie: __Secure-next-auth.session-token=abc; other=1").as_deref(),
            Some("__Secure-next-auth.session-token=abc; other=1")
        );
        assert_eq!(
            normalize_cookie("eyJhbGciOiJIUzI1NiJ9").as_deref(),
            Some("__Secure-next-auth.session-token=eyJhbGciOiJIUzI1NiJ9")
        );
        assert_eq!(normalize_cookie("  "), None);
        assert_eq!(normalize_cookie("no-equals-here extra"), None);
    }
}
