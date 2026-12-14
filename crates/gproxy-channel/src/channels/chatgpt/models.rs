//! Online model list: reshape chatgpt.com's `/backend-api/models/gpts`
//! picker into the OpenAI `{object:"list", data:[...]}` shape. The picker
//! slugs are purely dynamic — whatever the live picker returns for this
//! account (they vary by plan / version / A-B group) is what we surface;
//! an unparseable or empty picker is an error, never a bundled catalogue.
//! The one addition is [`IMAGE_MODELS`]: image slugs never appear in the
//! picker, so the validated set is merged in.

use gproxy_protocol::connection::Bytes;
use serde_json::{Value, json};

use super::id;
use gproxy_upstream::UpstreamError;

/// Image-generation slugs for `picture_v2` turns, merged into every list
/// because the picker never surfaces them. Both live-verified against
/// chatgpt.com (2026-12-12): `gpt-image` is gpt4free's current
/// `default_image_model`; `gpt-image-1` generated successfully too.
const IMAGE_MODELS: &[&str] = &["gpt-image", "gpt-image-1"];

/// Picker slugs the final list must not surface. `gpt-6-2-thinking`
/// is advertised by the picker, but the asli 6.2 model is the bare
/// `gpt-6-2` slug: the final list carries that one, not the
/// thinking variant.
const EXCLUDED_MODELS: &[&str] = &["gpt-6-2-thinking"];

/// The downstream (external) name for a picker slug. Downstream
/// catalogs and clients use dotted model naming, so the bare 6.2
/// picker slug is advertised as `gpt-6.2-sol` (suffixes such as
/// `-instant` carry over). Requests naming it are mapped back to
/// the picker slug in [`super::request::resolve_model`].
fn external_model_id(upstream: &str) -> String {
    let lower = upstream.to_ascii_lowercase();
    if let Some(suffix) = lower.strip_prefix("gpt-6-2") {
        format!("gpt-6.2-sol{suffix}")
    } else {
        upstream.to_string()
    }
}

/// Reshape a `/backend-api/models/gpts` body into the OpenAI model-list
/// shape. Errors when nothing parseable was found.
pub(super) fn reshape_model_list(body: &Bytes) -> Result<Bytes, UpstreamError> {
    reshape(body).ok_or_else(|| {
        UpstreamError::InvalidResponse("chatgpt model picker returned no parseable models".into())
    })
}

/// The picker payload is shaped `{editor: {models_list: [...],
/// models_list_with_custom_actions: [...]}}`. Surface every slug from
/// both lists. `None` if nothing parseable was found.
fn reshape(body: &[u8]) -> Option<Bytes> {
    let raw: Value = serde_json::from_slice(body).ok()?;
    let now = id::now_secs();
    let mut ids: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();

    let pluck = |arr: Option<&Value>, into: &mut std::collections::BTreeSet<String>| {
        if let Some(arr) = arr.and_then(Value::as_array) {
            for s in arr
                .iter()
                .filter_map(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                into.insert(s.to_string());
            }
        }
    };
    let editor = raw.get("editor");
    pluck(editor.and_then(|e| e.get("models_list")), &mut ids);
    pluck(
        editor.and_then(|e| e.get("models_list_with_custom_actions")),
        &mut ids,
    );
    for excluded in EXCLUDED_MODELS {
        ids.remove(*excluded);
    }
    if ids.is_empty() {
        return None;
    }
    let mut ids: std::collections::BTreeSet<String> =
        ids.iter().map(|id| external_model_id(id)).collect();
    for img in IMAGE_MODELS {
        ids.insert((*img).to_string());
    }

    let data: Vec<Value> = ids
        .into_iter()
        .map(|id| json!({ "id": id, "object": "model", "created": now, "owned_by": "openai" }))
        .collect();
    serde_json::to_vec(&json!({ "object": "list", "data": data }))
        .ok()
        .map(Bytes::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reshapes_editor_models_list() {
        let body = Bytes::from_static(
            br#"{"editor":{"models_list":["gpt-5-4","gpt-5-4-thinking"],"models_list_with_custom_actions":["o3"]}}"#,
        );
        let out = reshape_model_list(&body).unwrap();
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["object"], "list");
        let ids: Vec<&str> = v["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["id"].as_str().unwrap())
            .collect();
        // Picker slugs plus the validated image models (the picker never
        // lists those), sorted/deduped.
        assert_eq!(
            ids,
            vec![
                "gpt-5-4",
                "gpt-5-4-thinking",
                "gpt-image",
                "gpt-image-1",
                "o3"
            ]
        );
        // The picker may advertise `gpt-6-2-thinking`, but the final
        // list carries only the asli bare `gpt-6-2` slug.
        let body = Bytes::from_static(
            br#"{"editor":{"models_list":["gpt-6-2","gpt-6-2-thinking","gpt-6-2-instant"]}}"#,
        );
        let out = reshape_model_list(&body).unwrap();
        let v: Value = serde_json::from_slice(&out).unwrap();
        let ids: Vec<&str> = v["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["id"].as_str().unwrap())
            .collect();
        // Downstream naming: the bare picker slug `gpt-6-2` is
        // advertised as `gpt-6.2-sol`, variants carrying over.
        assert_eq!(
            ids,
            vec![
                "gpt-6.2-sol",
                "gpt-6.2-sol-instant",
                "gpt-image",
                "gpt-image-1"
            ]
        );
    }

    #[test]
    fn unparseable_picker_is_an_error() {
        assert!(reshape_model_list(&Bytes::from_static(b"not json")).is_err());
        assert!(
            reshape_model_list(&Bytes::from_static(br#"{"editor":{"models_list":[]}}"#)).is_err()
        );
    }
}
