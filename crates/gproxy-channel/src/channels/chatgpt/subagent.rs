//! Subagent conversation retirement: bindings, durable receipts and cleanup.
//!
//! OMP tags subagent turns with `metadata.gproxy_subagent`. The binding record
//! maps that identity to the ChatGPT conversations created for it in the
//! credential-scoped state where the turn already keeps its thread. A
//! permanent-retirement receipt is stored in provider-scoped state so it
//! survives restarts. Cleanup runs only after the receipt's grace period,
//! re-reads the binding, refuses active/revived bindings, deletes only the
//! bound conversations for the matching credential, and retries failures.
use super::{auth, id, project, request};
use crate::OutboundClient;
use crate::channel::{
    ResourceAccess, ServiceClass, ServiceContext, ServiceRoute, ServiceTransport, read_body,
};
use gproxy_protocol::{
    HttpBody, WireRequest, WireResponse, capability::CasResult, capability::StateWrite,
};
use gproxy_upstream::{CredentialView, ProviderView, UpstreamError, UpstreamFuture, UpstreamState};
use http::{HeaderMap, Method, StatusCode, header};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc, time::Duration};

pub const SERVICE_PATH: &str = "/subagent-lifecycle";
pub const GRACE_MS: i64 = 24 * 60 * 60 * 1000;
const MAX_PENDING: usize = 256;
const RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1000;
const MAX_CONVERSATIONS: usize = 32;
const QUEUE_KEY: &str = "chatgpt-subagent-retirements";

const ROUTES: &[ServiceRoute] = &[ServiceRoute {
    method: Method::POST,
    path_template: SERVICE_PATH,
    transport: ServiceTransport::Http,
    idempotent: true,
    class: ServiceClass::Resource {
        kind: "chatgpt-subagent-lifecycle",
        access: ResourceAccess::Create,
    },
}];

pub(super) fn service_routes() -> &'static [ServiceRoute] {
    ROUTES
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Identity {
    pub version: u8,
    pub kind: String,
    pub session_id: String,
    pub agent_id: String,
    pub parent_agent_id: String,
}

impl Identity {
    fn validate(&self) -> bool {
        self.version == 1
            && self.kind == "sub"
            && [&self.session_id, &self.agent_id, &self.parent_agent_id]
                .into_iter()
                .all(|value| {
                    !value.is_empty()
                        && value.len() <= 128
                        && value.bytes().all(|byte| byte.is_ascii_graphic())
                })
    }

    fn canonical(&self) -> String {
        format!(
            "{}:{}:{}:{}:{}",
            self.version, self.kind, self.session_id, self.agent_id, self.parent_agent_id
        )
    }
}

/// Parse the OMP-only subagent identity attached by the lifecycle extension.
pub(super) fn parse_identity(parsed: &Value, headers: &HeaderMap) -> Option<Identity> {
    if project::harness(headers) != Some("omp") {
        return None;
    }
    let raw = parsed
        .pointer("/metadata/gproxy_subagent")
        .and_then(Value::as_str)?;
    if raw.len() > 512 {
        return None;
    }
    let identity: Identity = serde_json::from_str(raw).ok()?;
    identity.validate().then_some(identity)
}

#[derive(Clone)]
pub(super) struct BindingTarget {
    pub identity: Identity,
    pub credential_id: String,
    pub project_id: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
struct ConversationBinding {
    conversation_id: String,
    project_id: Option<String>,
    first_seen_ms: i64,
    last_seen_ms: i64,
}

#[derive(Clone, Serialize, Deserialize)]
struct BindingRecord {
    version: u8,
    identity: Identity,
    credential_id: String,
    status: String,
    retirement_id: Option<String>,
    retired_at_ms: Option<i64>,
    last_active_ms: i64,
    updated_ms: i64,
    conversations: Vec<ConversationBinding>,
}

fn binding_key(identity: &Identity) -> String {
    format!(
        "chatgpt-subagent-binding:{}",
        request::message_hash("chatgpt-subagent-binding", &identity.canonical())
    )
}

fn expiry(ms: i64) -> std::time::SystemTime {
    std::time::UNIX_EPOCH + Duration::from_millis(ms.max(0) as u64)
}

fn invalid(message: impl Into<String>) -> UpstreamError {
    UpstreamError::InvalidRequest(message.into())
}

fn response(status: StatusCode, value: &Value) -> WireResponse<HttpBody> {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    WireResponse {
        status,
        headers,
        body: HttpBody::Bytes(gproxy_protocol::connection::Bytes::from(value.to_string())),
    }
}

/// Persist (or refresh) the active binding for one subagent conversation.
pub(super) async fn record_binding(
    state: &Arc<dyn UpstreamState>,
    target: &BindingTarget,
    conversation_id: &str,
    now_ms: i64,
) -> Result<(), UpstreamError> {
    if !target.identity.validate()
        || !project::valid_id(conversation_id)
        || target.credential_id.is_empty()
        || target.credential_id.len() > 128
    {
        return Err(invalid("invalid ChatGPT subagent binding"));
    }
    let key = binding_key(&target.identity);
    for _ in 0..8 {
        let entry = match state.get(&key).await {
            Ok(entry) => entry,
            Err(_) => return Err(UpstreamError::Host("state read failed".into())),
        };
        let mut record = match &entry {
            Some(entry) => {
                serde_json::from_slice::<BindingRecord>(&entry.payload).map_err(|_| {
                    UpstreamError::Host("invalid ChatGPT subagent binding state".into())
                })?
            }
            None => BindingRecord {
                version: 1,
                identity: target.identity.clone(),
                credential_id: target.credential_id.clone(),
                status: "active".into(),
                retirement_id: None,
                retired_at_ms: None,
                last_active_ms: now_ms,
                updated_ms: now_ms,
                conversations: Vec::new(),
            },
        };
        if record.version != 1
            || record.identity != target.identity
            || record.credential_id != target.credential_id
        {
            return Err(UpstreamError::Host(
                "ChatGPT subagent binding identity collision".into(),
            ));
        }
        if !record
            .conversations
            .iter()
            .any(|conversation| conversation.conversation_id == conversation_id)
        {
            if record.conversations.len() >= MAX_CONVERSATIONS {
                return Err(UpstreamError::Host(
                    "ChatGPT subagent conversation binding limit reached".into(),
                ));
            }
            record.conversations.push(ConversationBinding {
                conversation_id: conversation_id.to_owned(),
                project_id: target.project_id.clone(),
                first_seen_ms: now_ms,
                last_seen_ms: now_ms,
            });
        } else if let Some(conversation) = record
            .conversations
            .iter_mut()
            .find(|conversation| conversation.conversation_id == conversation_id)
        {
            conversation.last_seen_ms = now_ms;
            if conversation.project_id.is_none() {
                conversation.project_id = target.project_id.clone();
            }
        }
        // Any turn after a retirement proves the subagent was revived; a
        // pending cleanup rechecks this field before deleting anything.
        record.status = "active".into();
        record.retirement_id = None;
        record.retired_at_ms = None;
        record.last_active_ms = record.last_active_ms.max(now_ms);
        record.updated_ms = now_ms;
        let payload = serde_json::to_vec(&record)
            .map_err(|_| UpstreamError::Host("binding serialization failed".into()))?;
        let expected = entry.map(|entry| entry.version);
        match state
            .compare_exchange(
                &key,
                expected,
                Some(StateWrite {
                    payload: gproxy_protocol::connection::Bytes::from(payload),
                    expires_at: Some(expiry(now_ms + RETENTION_MS)),
                }),
            )
            .await
        {
            Ok(CasResult::Applied(_)) => return Ok(()),
            Ok(CasResult::Conflict) => continue,
            Err(_) => return Err(UpstreamError::Host("state write failed".into())),
        }
    }
    Err(UpstreamError::Host("binding update conflicted".into()))
}

async fn mark_binding_retired(
    state: &Arc<dyn UpstreamState>,
    identity: &Identity,
    credential_id: &str,
    retirement_id: &str,
    retired_at_ms: i64,
    now_ms: i64,
) -> Result<BindingRecord, UpstreamError> {
    let key = binding_key(identity);
    for _ in 0..8 {
        let entry = state
            .get(&key)
            .await
            .map_err(|_| UpstreamError::Host("state read failed".into()))?
            .ok_or_else(|| invalid("no ChatGPT conversation binding for subagent"))?;
        let mut record: BindingRecord = serde_json::from_slice(&entry.payload)
            .map_err(|_| UpstreamError::Host("invalid ChatGPT subagent binding state".into()))?;
        if record.version != 1
            || record.identity != *identity
            || record.credential_id != credential_id
        {
            return Err(invalid("subagent binding does not match"));
        }
        if record.status == "active" && record.last_active_ms > retired_at_ms {
            return Err(UpstreamError::UpstreamResponse {
                status: StatusCode::CONFLICT,
                body: gproxy_protocol::connection::Bytes::from_static(
                    b"{\"error\":\"subagent binding is active after retirement\"}",
                ),
            });
        }
        if record.status == "retired" && record.retirement_id.as_deref() == Some(retirement_id) {
            return Ok(record);
        }
        record.status = "retired".into();
        record.retirement_id = Some(retirement_id.to_owned());
        record.retired_at_ms = Some(retired_at_ms);
        record.updated_ms = now_ms;
        let payload = serde_json::to_vec(&record)
            .map_err(|_| UpstreamError::Host("binding serialization failed".into()))?;
        match state
            .compare_exchange(
                &key,
                Some(entry.version),
                Some(StateWrite {
                    payload: gproxy_protocol::connection::Bytes::from(payload),
                    expires_at: Some(expiry(now_ms + RETENTION_MS * 4)),
                }),
            )
            .await
        {
            Ok(CasResult::Applied(_)) => return Ok(record),
            Ok(CasResult::Conflict) => continue,
            Err(_) => return Err(UpstreamError::Host("state write failed".into())),
        }
    }
    Err(UpstreamError::Host("binding update conflicted".into()))
}

#[derive(Clone, Serialize, Deserialize)]
struct RetirementItem {
    retirement_id: String,
    identity: Identity,
    credential_id: String,
    provider_id: String,
    retired_at_ms: i64,
    grace_until_ms: i64,
    status: String,
    attempts: u32,
    next_attempt_ms: i64,
    last_attempt_ms: Option<i64>,
    last_error: Option<String>,
    deleted_conversations: Vec<String>,
    deleted_at_ms: Option<i64>,
    updated_ms: i64,
}

impl RetirementItem {
    fn receipt(&self) -> Value {
        json!({
            "version": 1,
            "accepted": true,
            "retirementId": self.retirement_id,
            "status": self.status,
            "graceUntilMs": self.grace_until_ms,
            "attempts": self.attempts,
            "deletedAtMs": self.deleted_at_ms,
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct RetirementQueue {
    version: u8,
    items: Vec<RetirementItem>,
}

impl Default for RetirementQueue {
    fn default() -> Self {
        Self {
            version: 1,
            items: Vec::new(),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RetirementRequest {
    version: u8,
    event: String,
    retirement_id: String,
    #[serde(rename = "retiredAt")]
    retired_at_ms: i64,
    identity: Identity,
}

fn prune_queue(queue: &mut RetirementQueue, now_ms: i64) {
    queue.items.retain(|item| {
        if item.status == "deleted" || item.status == "cancelled" {
            item.deleted_at_ms
                .or(Some(item.updated_ms))
                .is_some_and(|at| now_ms.saturating_sub(at) < RETENTION_MS)
        } else {
            true
        }
    });
}

/// Accept a retirement receipt from OMP. The durable queue write must succeed
/// before an accepted receipt is returned.
pub(super) fn service_call<'a>(
    ctx: ServiceContext<'a>,
) -> UpstreamFuture<'a, WireResponse<HttpBody>> {
    Box::pin(async move {
        let ServiceContext {
            accounts,
            account_states,
            state,
            request,
            ..
        } = ctx;
        if request.method != Method::POST || request.path != SERVICE_PATH {
            return Err(UpstreamError::UnsupportedService);
        }
        if project::harness(&request.headers) != Some("omp") {
            return Ok(response(
                StatusCode::FORBIDDEN,
                &json!({"error": "subagent lifecycle requires the omp harness"}),
            ));
        }
        let WireRequest { body, .. } = request;
        let bytes = read_body(body).await?;
        let retirement: RetirementRequest = serde_json::from_slice(&bytes)
            .map_err(|_| invalid("invalid subagent retirement body"))?;
        if retirement.version != 1
            || retirement.event != "retired"
            || retirement.retirement_id.is_empty()
            || retirement.retirement_id.len() > 128
            || !retirement
                .retirement_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            || !retirement.identity.validate()
        {
            return Err(invalid("invalid subagent retirement request"));
        }
        let now_ms = id::now_ms();
        if retirement.retired_at_ms <= 0 || retirement.retired_at_ms > now_ms + 5 * 60 * 1000 {
            return Err(invalid("invalid retirement timestamp"));
        }
        // Grace is measured from GProxy's durable receipt, not a client clock.
        let retired_at_ms = now_ms;
        let provider_id = accounts[0].provider.id.to_owned();

        // Locate the exact credential that owns this subagent identity.
        let mut found: Option<(usize, BindingRecord)> = None;
        for (index, (account, account_state)) in
            accounts.iter().zip(account_states.iter()).enumerate()
        {
            let entry = account_state
                .get(&binding_key(&retirement.identity))
                .await
                .map_err(|_| UpstreamError::Host("state read failed".into()))?;
            let Some(entry) = entry else { continue };
            let Ok(record) = serde_json::from_slice::<BindingRecord>(&entry.payload) else {
                return Err(UpstreamError::Host(
                    "invalid ChatGPT subagent binding state".into(),
                ));
            };
            if record.identity == retirement.identity
                && record.credential_id == account.credential.id
            {
                if found.is_some() {
                    return Err(UpstreamError::Host(
                        "ambiguous ChatGPT subagent binding".into(),
                    ));
                }
                found = Some((index, record));
            }
        }
        let Some((account_index, _binding)) = found else {
            return Ok(response(
                StatusCode::NOT_FOUND,
                &json!({"error": "no ChatGPT conversation binding for subagent"}),
            ));
        };
        let credential_id = accounts[account_index].credential.id.to_owned();
        let account_state = &account_states[account_index];

        // Mark the binding retired before queueing; retries are idempotent.
        let binding = mark_binding_retired(
            account_state,
            &retirement.identity,
            &credential_id,
            &retirement.retirement_id,
            retired_at_ms,
            now_ms,
        )
        .await?;

        let mut receipt = None;
        for _ in 0..8 {
            let entry = state
                .get(QUEUE_KEY)
                .await
                .map_err(|_| UpstreamError::Host("state read failed".into()))?;
            let mut queue: RetirementQueue = match &entry {
                Some(entry) => serde_json::from_slice(&entry.payload)
                    .map_err(|_| UpstreamError::Host("invalid retirement queue state".into()))?,
                None => RetirementQueue::default(),
            };
            if queue.version != 1 {
                return Err(UpstreamError::Host("invalid retirement queue state".into()));
            }
            prune_queue(&mut queue, now_ms);
            if let Some(existing) = queue.items.iter().find(|item| {
                item.retirement_id == retirement.retirement_id
                    || (item.identity == retirement.identity
                        && matches!(item.status.as_str(), "scheduled" | "deleting" | "failed"))
            }) {
                receipt = Some(existing.receipt());
                break;
            }
            let pending = queue
                .items
                .iter()
                .filter(|item| matches!(item.status.as_str(), "scheduled" | "deleting" | "failed"))
                .count();
            if pending >= MAX_PENDING {
                return Ok(response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    &json!({"error": "subagent retirement queue is full"}),
                ));
            }
            let grace_until_ms = retired_at_ms.saturating_add(GRACE_MS);
            let item = RetirementItem {
                retirement_id: retirement.retirement_id.clone(),
                identity: retirement.identity.clone(),
                credential_id: credential_id.clone(),
                provider_id: provider_id.clone(),
                retired_at_ms,
                grace_until_ms,
                status: "scheduled".into(),
                attempts: 0,
                next_attempt_ms: grace_until_ms,
                last_attempt_ms: None,
                last_error: None,
                deleted_conversations: Vec::new(),
                deleted_at_ms: None,
                updated_ms: now_ms,
            };
            let receipt_value = item.receipt();
            queue.items.push(item);
            let payload = serde_json::to_vec(&queue)
                .map_err(|_| UpstreamError::Host("queue serialization failed".into()))?;
            let expected = entry.map(|entry| entry.version);
            let write = StateWrite {
                payload: gproxy_protocol::connection::Bytes::from(payload),
                // Pending records are retained well past the grace period.
                expires_at: Some(expiry(now_ms + RETENTION_MS * 4)),
            };
            match state
                .compare_exchange(QUEUE_KEY, expected, Some(write))
                .await
            {
                Ok(CasResult::Applied(_)) => {
                    receipt = Some(receipt_value);
                    break;
                }
                Ok(CasResult::Conflict) => continue,
                Err(_) => return Err(UpstreamError::Host("state write failed".into())),
            }
        }
        let Some(receipt) = receipt else {
            return Err(UpstreamError::Host(
                "retirement queue update conflicted".into(),
            ));
        };
        // If another retirement was already pending for the same identity,
        // keep the binding's retirement id aligned with the queued item.
        if let Some(existing_id) = receipt["retirementId"].as_str()
            && existing_id != retirement.retirement_id
        {
            let _ = mark_binding_retired(
                account_state,
                &retirement.identity,
                &credential_id,
                existing_id,
                binding.retired_at_ms.unwrap_or(retired_at_ms),
                now_ms,
            )
            .await;
        }
        let _ = binding;
        Ok(response(StatusCode::OK, &receipt))
    })
}

fn retry_delay_ms(attempts: u32) -> i64 {
    let exp = attempts.min(8);
    let seconds = 30i64.saturating_mul(1i64 << exp);
    seconds.min(6 * 60 * 60) * 1000
}

fn sanitize_error(error: &str) -> String {
    error.chars().take(160).collect()
}

/// A credential the cleanup worker may delete with. Supplied by the host from
/// the current core snapshot.
pub struct CleanupAccount<'a> {
    pub client: &'a dyn OutboundClient,
    pub credential: CredentialView<'a>,
    pub state: Arc<dyn UpstreamState>,
}

async fn delete_conversation_checked(
    client: &dyn OutboundClient,
    auth: &auth::Auth,
    base: &str,
    conversation_id: &str,
) -> Result<(), UpstreamError> {
    if !project::valid_id(conversation_id) {
        return Err(UpstreamError::Host(
            "invalid bound ChatGPT conversation id".into(),
        ));
    }
    let url = format!("{base}/backend-api/conversation/{conversation_id}");
    let mut req = http::Request::builder()
        .method(Method::PATCH)
        .uri(url.clone())
        .body(HttpBody::Bytes(
            gproxy_protocol::connection::Bytes::from_static(b"{\"is_visible\":false}"),
        ))
        .map_err(|_| UpstreamError::Host("could not build delete request".into()))?;
    auth.apply(&mut req, base)?;
    auth::target_headers(req.headers_mut(), &url);
    let response = client
        .send(req)
        .await
        .map_err(|_| UpstreamError::Host("delete request transport failed".into()))?;
    match response.status.as_u16() {
        200..=299 | 404 | 410 => Ok(()),
        status => Err(UpstreamError::Host(format!(
            "delete request rejected with status {status}"
        ))),
    }
}

/// Delete due bound conversations. Called by the host's background loop.
/// Returns the number of receipt items whose state changed.
pub async fn process_due(
    provider: ProviderView<'_>,
    state: &Arc<dyn UpstreamState>,
    accounts: &HashMap<String, CleanupAccount<'_>>,
    now_ms: i64,
) -> Result<usize, UpstreamError> {
    let Some(entry) = state
        .get(QUEUE_KEY)
        .await
        .map_err(|_| UpstreamError::Host("state read failed".into()))?
    else {
        return Ok(0);
    };
    let mut queue: RetirementQueue = serde_json::from_slice(&entry.payload)
        .map_err(|_| UpstreamError::Host("invalid retirement queue state".into()))?;
    if queue.version != 1 {
        return Err(UpstreamError::Host("invalid retirement queue state".into()));
    }
    let before_prune = queue.items.len();
    prune_queue(&mut queue, now_ms);
    let prune_changed = queue.items.len() != before_prune;
    let due: Vec<String> = queue
        .items
        .iter()
        .filter(|item| {
            matches!(item.status.as_str(), "scheduled" | "deleting" | "failed")
                && now_ms >= item.next_attempt_ms.max(item.grace_until_ms)
        })
        .map(|item| item.retirement_id.clone())
        .collect();
    let mut updates: Vec<RetirementItem> = Vec::new();

    for retirement_id in due {
        let Some(position) = queue
            .items
            .iter()
            .position(|item| item.retirement_id == retirement_id)
        else {
            continue;
        };
        let mut item = queue.items[position].clone();
        item.attempts = item.attempts.saturating_add(1);
        item.last_attempt_ms = Some(now_ms);
        item.updated_ms = now_ms;

        let Some(account) = accounts.get(&item.credential_id) else {
            item.status = "failed".into();
            item.last_error = Some("bound credential is unavailable".into());
            item.next_attempt_ms = now_ms.saturating_add(retry_delay_ms(item.attempts));
            queue.items[position] = item.clone();
            updates.push(item);
            continue;
        };
        let binding_entry = account
            .state
            .get(&binding_key(&item.identity))
            .await
            .map_err(|_| UpstreamError::Host("state read failed".into()))?;
        let Some(binding_entry) = binding_entry else {
            item.status = "failed".into();
            item.last_error = Some("bound ChatGPT conversation record is missing".into());
            item.next_attempt_ms = now_ms.saturating_add(retry_delay_ms(item.attempts));
            queue.items[position] = item.clone();
            updates.push(item);
            continue;
        };
        let binding: BindingRecord = match serde_json::from_slice(&binding_entry.payload) {
            Ok(binding) => binding,
            Err(_) => {
                item.status = "failed".into();
                item.last_error = Some("bound ChatGPT conversation record is invalid".into());
                item.next_attempt_ms = now_ms.saturating_add(retry_delay_ms(item.attempts));
                queue.items[position] = item.clone();
                updates.push(item);
                continue;
            }
        };
        let eligible = binding.version == 1
            && binding.identity == item.identity
            && binding.credential_id == item.credential_id
            && binding.status == "retired"
            && binding.retirement_id.as_deref() == Some(item.retirement_id.as_str())
            && binding
                .retired_at_ms
                .is_some_and(|retired_at| binding.last_active_ms <= retired_at);
        if !eligible {
            // A later turn revived the subagent or rebound the identity.
            item.status = "cancelled".into();
            item.last_error =
                Some("binding is active again or belongs to another retirement".into());
            item.next_attempt_ms = 0;
            item.deleted_at_ms = Some(now_ms);
            queue.items[position] = item.clone();
            updates.push(item);
            continue;
        }
        let Ok(auth) = auth::Auth::read(&account.credential) else {
            item.status = "failed".into();
            item.last_error = Some("bound ChatGPT credential is unavailable".into());
            item.next_attempt_ms = now_ms.saturating_add(retry_delay_ms(item.attempts));
            queue.items[position] = item.clone();
            updates.push(item);
            continue;
        };
        let base = auth::base_url(provider);
        let mut failure = None;
        for conversation in &binding.conversations {
            if item
                .deleted_conversations
                .iter()
                .any(|id| id == &conversation.conversation_id)
            {
                continue;
            }
            match delete_conversation_checked(
                account.client,
                &auth,
                &base,
                &conversation.conversation_id,
            )
            .await
            {
                Ok(()) => item
                    .deleted_conversations
                    .push(conversation.conversation_id.clone()),
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        if let Some(error) = failure {
            item.status = "failed".into();
            item.last_error = Some(sanitize_error(&error.to_string()));
            item.next_attempt_ms = now_ms.saturating_add(retry_delay_ms(item.attempts));
        } else {
            item.status = "deleted".into();
            item.last_error = None;
            item.next_attempt_ms = 0;
            item.deleted_at_ms = Some(now_ms);
        }
        queue.items[position] = item.clone();
        updates.push(item);
    }

    if prune_changed || !updates.is_empty() {
        for _ in 0..8 {
            let Some(entry) = state
                .get(QUEUE_KEY)
                .await
                .map_err(|_| UpstreamError::Host("state read failed".into()))?
            else {
                return Ok(0);
            };
            let mut current: RetirementQueue = serde_json::from_slice(&entry.payload)
                .map_err(|_| UpstreamError::Host("invalid retirement queue state".into()))?;
            if current.version != 1 {
                return Err(UpstreamError::Host("invalid retirement queue state".into()));
            }
            prune_queue(&mut current, now_ms);
            for update in &updates {
                if let Some(item) = current
                    .items
                    .iter_mut()
                    .find(|item| item.retirement_id == update.retirement_id)
                {
                    if update.status == "deleted" || update.status == "cancelled" {
                        *item = update.clone();
                    } else {
                        // Preserve concurrent progress on deleted ids from a
                        // previous attempt if one was recorded.
                        if update.deleted_conversations.len() >= item.deleted_conversations.len() {
                            *item = update.clone();
                        }
                    }
                }
            }
            let payload = serde_json::to_vec(&current)
                .map_err(|_| UpstreamError::Host("queue serialization failed".into()))?;
            let write = StateWrite {
                payload: gproxy_protocol::connection::Bytes::from(payload),
                expires_at: Some(expiry(now_ms + RETENTION_MS * 4)),
            };
            match state
                .compare_exchange(QUEUE_KEY, Some(entry.version), Some(write))
                .await
            {
                Ok(CasResult::Applied(_)) => return Ok(1),
                Ok(CasResult::Conflict) => continue,
                Err(_) => return Err(UpstreamError::Host("state write failed".into())),
            }
        }
    }
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn identity() -> Identity {
        Identity {
            version: 1,
            kind: "sub".into(),
            session_id: "child-session".into(),
            agent_id: "worker".into(),
            parent_agent_id: "Main".into(),
        }
    }

    fn headers() -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("x-gproxy-harness", "omp".parse().unwrap());
        headers
    }

    #[test]
    fn parses_only_well_formed_omp_subagent_identity() {
        let metadata = json!({
            "metadata": {
                "gproxy_subagent": serde_json::to_string(&identity()).unwrap()
            }
        });
        assert_eq!(parse_identity(&metadata, &headers()), Some(identity()));
        assert_eq!(parse_identity(&metadata, &HeaderMap::new()), None);
        let mut wrong_kind = identity();
        wrong_kind.kind = "main".into();
        let body =
            json!({"metadata": {"gproxy_subagent": serde_json::to_string(&wrong_kind).unwrap()}});
        assert_eq!(parse_identity(&body, &headers()), None);
        let extra = json!({"metadata": {"gproxy_subagent": "{\"version\":1}"}});
        assert_eq!(parse_identity(&extra, &headers()), None);
        let oversized = Identity {
            session_id: "a".repeat(129),
            ..identity()
        };
        let body =
            json!({"metadata": {"gproxy_subagent": serde_json::to_string(&oversized).unwrap()}});
        assert_eq!(parse_identity(&body, &headers()), None);
    }

    #[test]
    fn only_valid_bindings_are_recorded_and_retirement_requires_grace() {
        assert!(binding_key(&identity()).starts_with("chatgpt-subagent-binding:"));
        let mut bad = identity();
        bad.parent_agent_id.clear();
        assert!(!bad.validate());
        assert!(GRACE_MS >= 24 * 60 * 60 * 1000);
        assert!(retry_delay_ms(0) > 0);
        assert!(retry_delay_ms(100) <= 6 * 60 * 60 * 1000);
    }

    use crate::channel::ServiceView;
    use gproxy_protocol::{
        capability::{CapabilityError, CapabilityFuture, CapabilityLimits, StateEntry, Version},
        connection::Bytes,
    };
    use gproxy_upstream::{
        CallerIdentity, CallerRole, CallerUsage, CredentialContext, ResourceBindingRecord,
        ServiceCaller,
    };
    use std::{
        collections::HashMap,
        sync::{
            Mutex,
            atomic::{AtomicU64, AtomicUsize, Ordering},
        },
        time::SystemTime,
    };

    type Entry = (Bytes, Version, Option<SystemTime>);

    #[derive(Default)]
    struct MemoryState {
        entries: Mutex<HashMap<String, Entry>>,
        counter: AtomicU64,
    }

    impl UpstreamState for MemoryState {
        fn get<'a>(
            &'a self,
            key: &'a str,
        ) -> CapabilityFuture<'a, Result<Option<StateEntry>, CapabilityError>> {
            Box::pin(async move {
                let entries = self.entries.lock().unwrap();
                Ok(entries
                    .get(key)
                    .filter(|(_, _, expires)| expires.is_none_or(|at| at > SystemTime::now()))
                    .map(|(payload, version, expires_at)| StateEntry {
                        payload: payload.clone(),
                        version: version.clone(),
                        expires_at: *expires_at,
                    }))
            })
        }

        fn compare_exchange<'a>(
            &'a self,
            key: &'a str,
            expected: Option<Version>,
            replacement: Option<StateWrite>,
        ) -> CapabilityFuture<'a, Result<CasResult, CapabilityError>> {
            Box::pin(async move {
                let mut entries = self.entries.lock().unwrap();
                let current = entries.get(key).map(|(_, version, _)| version.clone());
                if current != expected {
                    return Ok(CasResult::Conflict);
                }
                match replacement {
                    Some(write) => {
                        let version = Version::from_bytes(
                            self.counter
                                .fetch_add(1, Ordering::SeqCst)
                                .to_be_bytes()
                                .to_vec(),
                        );
                        entries.insert(
                            key.to_owned(),
                            (write.payload, version.clone(), write.expires_at),
                        );
                        Ok(CasResult::Applied(Some(version)))
                    }
                    None => {
                        entries.remove(key);
                        Ok(CasResult::Applied(None))
                    }
                }
            })
        }

        fn limits(&self) -> CapabilityLimits {
            CapabilityLimits {
                operation_total: Duration::from_secs(600),
                stream_idle: Duration::from_secs(60),
                read_bytes: 0,
                write_bytes: 0,
                ws_frame_bytes: 0,
            }
        }
    }

    #[derive(Default)]
    struct DeleteClient {
        calls: Mutex<Vec<(Method, String, HeaderMap, Vec<u8>)>>,
        fail_next: AtomicUsize,
    }

    impl OutboundClient for DeleteClient {
        fn send<'a>(
            &'a self,
            request: http::Request<HttpBody>,
        ) -> CapabilityFuture<'a, Result<WireResponse<HttpBody>, CapabilityError>> {
            Box::pin(async move {
                let (parts, body) = request.into_parts();
                let bytes = match body {
                    HttpBody::Bytes(bytes) => bytes.to_vec(),
                    HttpBody::Stream(_) => Vec::new(),
                };
                self.calls.lock().unwrap().push((
                    parts.method,
                    parts.uri.to_string(),
                    parts.headers,
                    bytes,
                ));
                let mut left = self.fail_next.load(Ordering::SeqCst);
                let failed = loop {
                    if left == 0 {
                        break false;
                    }
                    match self.fail_next.compare_exchange_weak(
                        left,
                        left - 1,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        Ok(_) => break true,
                        Err(actual) => left = actual,
                    }
                };
                let status = if failed {
                    StatusCode::INTERNAL_SERVER_ERROR
                } else {
                    StatusCode::OK
                };
                Ok(WireResponse {
                    status,
                    headers: HeaderMap::new(),
                    body: HttpBody::Bytes(Bytes::new()),
                })
            })
        }
    }

    struct Caller;

    impl ServiceCaller for Caller {
        fn role(&self) -> CallerRole {
            CallerRole::Member
        }
        fn identity(&self) -> &CallerIdentity {
            static ID: std::sync::OnceLock<CallerIdentity> = std::sync::OnceLock::new();
            ID.get_or_init(|| CallerIdentity {
                id: "caller".into(),
                display_name: None,
            })
        }
        fn usage<'a>(&'a self) -> UpstreamFuture<'a, CallerUsage> {
            Box::pin(async { Ok(CallerUsage::default()) })
        }
        fn find_binding<'a>(
            &'a self,
            _kind: &'a str,
            _id: &'a str,
        ) -> UpstreamFuture<'a, Option<ResourceBindingRecord>> {
            Box::pin(async { Ok(None) })
        }
        fn list_bindings<'a>(
            &'a self,
            _kind: &'a str,
        ) -> UpstreamFuture<'a, Vec<ResourceBindingRecord>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn save_binding<'a>(&'a self, _record: ResourceBindingRecord) -> UpstreamFuture<'a, ()> {
            Box::pin(async { Ok(()) })
        }
        fn delete_binding<'a>(&'a self, _kind: &'a str, _id: &'a str) -> UpstreamFuture<'a, ()> {
            Box::pin(async { Ok(()) })
        }
    }

    fn request_body(identity: &Identity, retirement_id: &str, retired_at: i64) -> HttpBody {
        HttpBody::Bytes(Bytes::from(
            json!({
                "version": 1,
                "event": "retired",
                "retirementId": retirement_id,
                "retiredAt": retired_at,
                "identity": identity,
            })
            .to_string(),
        ))
    }

    async fn receipt(
        identity: &Identity,
        retirement_id: &str,
        retired_at: i64,
        credential_state: &Arc<dyn UpstreamState>,
        provider_state: &Arc<dyn UpstreamState>,
        client: &DeleteClient,
    ) -> WireResponse<HttpBody> {
        let config = json!({});
        let provider = ProviderView {
            id: "chatgpt",
            channel: "chatgpt",
            base_url: Some("https://chatgpt.test"),
            config: &config,
        };
        let secret = json!({"access_token": "access", "cookie": "cookie"});
        let metadata = json!({});
        let credential = CredentialView {
            id: "cred-1",
            provider_id: "chatgpt",
            auth_kind: "cookie",
            secret: &secret,
            metadata: &metadata,
            version: 1,
            expires_at_ms: None,
        };
        let account = CredentialContext {
            provider,
            credential,
            client,
        };
        let caller = Caller;
        let mut headers = headers();
        headers.insert("content-type", "application/json".parse().unwrap());
        let request = WireRequest {
            method: Method::POST,
            path: SERVICE_PATH.into(),
            query: None,
            headers,
            body: request_body(identity, retirement_id, retired_at),
        };
        let state: Arc<dyn UpstreamState> = provider_state.clone();
        let credential_state: Arc<dyn UpstreamState> = credential_state.clone();
        service_call(ServiceContext {
            account,
            accounts: std::slice::from_ref(&account),
            caller: &caller,
            view: ServiceView::Caller,
            request,
            state,
            account_states: vec![credential_state],
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn receipt_is_durable_and_cleanup_waits_for_grace_rechecks_and_retries() {
        let base = id::now_ms();
        let credential_state: Arc<dyn UpstreamState> = Arc::new(MemoryState::default());
        let provider_state: Arc<dyn UpstreamState> = Arc::new(MemoryState::default());
        let client = DeleteClient::default();
        let identity = identity();
        let target = BindingTarget {
            identity: identity.clone(),
            credential_id: "cred-1".into(),
            project_id: Some("g-p-test".into()),
        };
        record_binding(&credential_state, &target, "conv_1", base - 1_000)
            .await
            .unwrap();
        record_binding(&credential_state, &target, "conv_2", base - 500)
            .await
            .unwrap();

        let response = receipt(
            &identity,
            "retire-1",
            base,
            &credential_state,
            &provider_state,
            &client,
        )
        .await;
        assert_eq!(response.status, StatusCode::OK);
        let HttpBody::Bytes(body) = response.body else {
            panic!("json")
        };
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["accepted"], true);
        assert_eq!(value["retirementId"], "retire-1");
        assert_eq!(value["status"], "scheduled");
        let grace = value["graceUntilMs"].as_i64().unwrap();
        assert!(grace > base);

        // A repeated receipt is idempotent and does not duplicate the queue.
        let duplicate = receipt(
            &identity,
            "retire-1",
            base,
            &credential_state,
            &provider_state,
            &client,
        )
        .await;
        assert_eq!(duplicate.status, StatusCode::OK);
        let queue_entry = provider_state.get(QUEUE_KEY).await.unwrap().unwrap();
        let queue: RetirementQueue = serde_json::from_slice(&queue_entry.payload).unwrap();
        assert_eq!(queue.items.len(), 1);

        let config = json!({});
        let provider = ProviderView {
            id: "chatgpt",
            channel: "chatgpt",
            base_url: Some("https://chatgpt.test"),
            config: &config,
        };
        let secret = json!({"access_token": "access", "cookie": "cookie"});
        let metadata = json!({});
        let credential = CredentialView {
            id: "cred-1",
            provider_id: "chatgpt",
            auth_kind: "cookie",
            secret: &secret,
            metadata: &metadata,
            version: 1,
            expires_at_ms: None,
        };
        let provider_dyn: Arc<dyn UpstreamState> = provider_state.clone();
        let credential_dyn: Arc<dyn UpstreamState> = credential_state.clone();
        let accounts = HashMap::from([(
            "cred-1".to_owned(),
            CleanupAccount {
                client: &client,
                credential,
                state: credential_dyn,
            },
        )]);
        assert_eq!(
            process_due(provider, &provider_dyn, &accounts, grace - 1)
                .await
                .unwrap(),
            0
        );
        assert!(client.calls.lock().unwrap().is_empty());

        // A failed deletion stays queued and is retried with backoff.
        client.fail_next.store(1, Ordering::SeqCst);
        process_due(provider, &provider_dyn, &accounts, grace)
            .await
            .unwrap();
        let queue_entry = provider_state.get(QUEUE_KEY).await.unwrap().unwrap();
        let queue: RetirementQueue = serde_json::from_slice(&queue_entry.payload).unwrap();
        assert_eq!(queue.items[0].status, "failed");
        assert_eq!(queue.items[0].attempts, 1);
        assert!(queue.items[0].next_attempt_ms > grace);

        let retry_at = queue.items[0].next_attempt_ms;
        process_due(provider, &provider_dyn, &accounts, retry_at)
            .await
            .unwrap();
        let queue_entry = provider_state.get(QUEUE_KEY).await.unwrap().unwrap();
        let queue: RetirementQueue = serde_json::from_slice(&queue_entry.payload).unwrap();
        assert_eq!(queue.items[0].status, "deleted");
        assert_eq!(
            queue.items[0].deleted_conversations,
            vec!["conv_1", "conv_2"]
        );
        let calls = client.calls.lock().unwrap();
        let deleted: Vec<String> = calls
            .iter()
            .filter(|(method, _, _, _)| *method == Method::PATCH)
            .map(|(_, uri, _, _)| uri.clone())
            .collect();
        assert_eq!(
            deleted,
            vec![
                "https://chatgpt.test/backend-api/conversation/conv_1",
                "https://chatgpt.test/backend-api/conversation/conv_1",
                "https://chatgpt.test/backend-api/conversation/conv_2",
            ]
        );
        let last = calls
            .iter()
            .rev()
            .find(|(method, uri, _, _)| *method == Method::PATCH && uri.ends_with("/conv_2"))
            .unwrap();
        assert_eq!(last.3.as_slice(), br#"{"is_visible":false}"#);
        assert_eq!(last.2.get("authorization").unwrap(), "Bearer access");
    }

    #[tokio::test]
    async fn revival_cancels_pending_cleanup_and_parent_is_never_bound() {
        let base = id::now_ms();
        let credential_state: Arc<dyn UpstreamState> = Arc::new(MemoryState::default());
        let provider_state: Arc<dyn UpstreamState> = Arc::new(MemoryState::default());
        let client = DeleteClient::default();
        let identity = identity();
        let target = BindingTarget {
            identity: identity.clone(),
            credential_id: "cred-1".into(),
            project_id: None,
        };
        record_binding(&credential_state, &target, "conv_1", base - 1_000)
            .await
            .unwrap();
        receipt(
            &identity,
            "retire-1",
            base,
            &credential_state,
            &provider_state,
            &client,
        )
        .await;
        // A later turn proves the subagent was revived/rebound.
        record_binding(&credential_state, &target, "conv_1", base + 60_000)
            .await
            .unwrap();
        let provider = ProviderView {
            id: "chatgpt",
            channel: "chatgpt",
            base_url: Some("https://chatgpt.test"),
            config: &json!({}),
        };
        let secret = json!({"access_token": "access"});
        let metadata = json!({});
        let credential = CredentialView {
            id: "cred-1",
            provider_id: "chatgpt",
            auth_kind: "cookie",
            secret: &secret,
            metadata: &metadata,
            version: 1,
            expires_at_ms: None,
        };
        let provider_dyn: Arc<dyn UpstreamState> = provider_state.clone();
        let credential_dyn: Arc<dyn UpstreamState> = credential_state.clone();
        let accounts = HashMap::from([(
            "cred-1".to_owned(),
            CleanupAccount {
                client: &client,
                credential,
                state: credential_dyn,
            },
        )]);
        let grace = provider_state
            .get(QUEUE_KEY)
            .await
            .unwrap()
            .and_then(|entry| serde_json::from_slice::<RetirementQueue>(&entry.payload).ok())
            .and_then(|queue| queue.items.first().map(|item| item.grace_until_ms))
            .unwrap();
        process_due(provider, &provider_dyn, &accounts, grace)
            .await
            .unwrap();
        assert!(client.calls.lock().unwrap().is_empty());
        let queue_entry = provider_state.get(QUEUE_KEY).await.unwrap().unwrap();
        let queue: RetirementQueue = serde_json::from_slice(&queue_entry.payload).unwrap();
        assert_eq!(queue.items[0].status, "cancelled");

        // A parent/main identity is never accepted as a subagent binding.
        let main = BindingTarget {
            identity: Identity {
                kind: "main".into(),
                ..identity
            },
            credential_id: "cred-1".into(),
            project_id: None,
        };
        assert!(
            record_binding(&credential_state, &main, "parent-chat", 2_000)
                .await
                .is_err()
        );
    }
}
