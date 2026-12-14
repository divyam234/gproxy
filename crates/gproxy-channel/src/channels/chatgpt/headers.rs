//! Common request headers (non-sentinel) for every chatgpt.com backend-api
//! call: the Edge-147 client-hints set + `authorization: Bearer`. Header
//! values are byte-exact from the v2 channel; they stay in sync with the
//! channel's `edge_147` TLS emulation preset (its generated defaults are
//! replaced by these explicit values where names collide).

use http::{HeaderMap, HeaderName, HeaderValue};

/// Build the recurring "chatgpt web" request header set for `access_token`
/// against `base` (the provider origin, `https://chatgpt.com` by default),
/// stamping `build_id` as the `oai-client-version`.
pub(super) fn standard_headers(access_token: &str, base: &str, build_id: &str) -> HeaderMap {
    let mut map = HeaderMap::new();
    let add = |map: &mut HeaderMap, name: &'static str, value: String| {
        let n = HeaderName::from_static(name);
        if let Ok(v) = HeaderValue::from_str(&value) {
            map.insert(n, v);
        }
    };
    let base = base.trim_end_matches('/');
    add(&mut map, "accept", "*/*".into());
    add(
        &mut map,
        "accept-language",
        "en-US,en;q=0.9,zh-CN;q=0.8,zh;q=0.7".into(),
    );
    add(&mut map, "content-type", "application/json".into());
    add(&mut map, "origin", base.to_string());
    add(&mut map, "referer", format!("{base}/"));
    add(&mut map, "authorization", format!("Bearer {access_token}"));
    add(&mut map, "oai-client-version", build_id.to_string());
    add(&mut map, "oai-language", "en-US".into());
    add(
        &mut map,
        "sec-ch-ua",
        r#""Microsoft Edge";v="147", "Chromium";v="147", "Not_A Brand";v="24""#.into(),
    );
    add(&mut map, "sec-ch-ua-arch", r#""x86""#.into());
    add(&mut map, "sec-ch-ua-bitness", r#""64""#.into());
    add(
        &mut map,
        "sec-ch-ua-full-version",
        r#""147.0.3912.72""#.into(),
    );
    add(
        &mut map,
        "sec-ch-ua-full-version-list",
        r#""Microsoft Edge";v="147.0.3912.72", "Chromium";v="147.0.7727.102""#.into(),
    );
    add(&mut map, "sec-ch-ua-mobile", "?0".into());
    add(&mut map, "sec-ch-ua-model", r#""""#.into());
    add(&mut map, "sec-ch-ua-platform", r#""Windows""#.into());
    add(&mut map, "sec-ch-ua-platform-version", r#""19.0.0""#.into());
    add(&mut map, "sec-fetch-dest", "empty".into());
    add(&mut map, "sec-fetch-mode", "cors".into());
    add(&mut map, "sec-fetch-site", "same-origin".into());
    map
}
