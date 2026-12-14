//! Process-local delivery journal. Opt in with an Idempotency-Key per API leg.
//! A retry observes the same bytes; dropping an observer never cancels work.
use super::{OperationContext, bridge, id, request};
use futures_util::{
    StreamExt,
    future::{Either, select},
};
use gproxy_protocol::{
    HttpBody, WireResponse,
    connection::{ByteStream, Bytes},
};
use gproxy_upstream::{CredentialView, ProviderView, UpstreamError};
use std::{
    collections::HashMap,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, oneshot};

const TTL: Duration = Duration::from_secs(600);
const MAX_ENTRIES: usize = 256;
const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_TOTAL_BYTES: usize = 64 * 1024 * 1024;
static JOURNAL_BYTES: AtomicUsize = AtomicUsize::new(0);

fn reserve_bytes(counter: &AtomicUsize, amount: usize, limit: usize) -> bool {
    let mut current = counter.load(Ordering::Acquire);
    loop {
        let Some(next) = current.checked_add(amount).filter(|total| *total <= limit) else {
            return false;
        };
        match counter.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(actual) => current = actual,
        }
    }
}
const PRIVATE: &str = "x-gproxy-private-delivery";
#[derive(Clone)]
struct Binding {
    token: String,
    key: String,
    lease: Weak<OwnedMutexGuard<()>>,
    active_lease: Option<Arc<OwnedMutexGuard<()>>>,
    aborts: Vec<tokio::task::AbortHandle>,
}
type Metadata = (http::StatusCode, http::HeaderMap, bool);

#[derive(Default)]
struct Delivery {
    metadata: Option<Metadata>,
    chunks: Vec<Bytes>,
    bytes: usize,
    terminal: Option<Result<(), String>>,
    bindings: Vec<Binding>,
}

struct Entry {
    id: String,
    fingerprint: String,
    created: Instant,
    delivery: Mutex<Delivery>,
    changed: Notify,
    cancel: Mutex<Option<oneshot::Sender<()>>>,
}

static JOURNAL: OnceLock<Mutex<HashMap<String, Arc<Entry>>>> = OnceLock::new();
fn journal() -> &'static Mutex<HashMap<String, Arc<Entry>>> {
    JOURNAL.get_or_init(|| Mutex::new(HashMap::new()))
}

fn failure(status: http::StatusCode, message: &str) -> UpstreamError {
    UpstreamError::UpstreamResponse {
        status,
        body: Bytes::from(
            serde_json::json!({"error":{"message":message,"type":"delivery_error"}}).to_string(),
        ),
    }
}

pub(super) async fn bind(headers: &http::HeaderMap, ctx: Option<&bridge::BridgeCtx>) {
    let (Some(key), Some(ctx)) = (headers.get(PRIVATE).and_then(|v| v.to_str().ok()), ctx) else {
        return;
    };
    let entry = journal()
        .lock()
        .await
        .values()
        .find(|entry| entry.id == key)
        .cloned();
    if let Some(entry) = entry {
        entry.delivery.lock().await.bindings.push(Binding {
            token: ctx.token.clone(),
            key: ctx.pump_key.clone(),
            lease: Arc::downgrade(&ctx.lease),
            active_lease: Some(ctx.lease.clone()),
            aborts: ctx.upstream_aborts.clone(),
        });
    }
}

async fn terminate(entry: &Entry, reason: &str) {
    let bindings = {
        let mut delivery = entry.delivery.lock().await;
        // Even a completed API leg may still own a parked tool pump.
        delivery.terminal = Some(Err(reason.to_owned()));
        delivery.chunks.clear();
        JOURNAL_BYTES.fetch_sub(delivery.bytes, Ordering::AcqRel);
        delivery.bytes = 0;
        std::mem::take(&mut delivery.bindings)
    };
    if let Some(cancel) = entry.cancel.lock().await.take() {
        let _ = cancel.send(());
    }
    for binding in bindings {
        let _keep_alive = binding.lease.upgrade();
        for abort in &binding.aborts {
            abort.abort();
        }
        bridge::cancel_bound_turn(&binding.token, &binding.key, &binding.lease, reason).await;
    }
    entry.changed.notify_waiters();
}

/// Clone borrowed configuration into the task, never into the journal.
struct Owned {
    provider_id: String,
    channel: String,
    base: Option<String>,
    config: serde_json::Value,
    credential_id: String,
    credential_provider: String,
    auth_kind: String,
    secret: serde_json::Value,
    metadata: serde_json::Value,
    version: i64,
    expires: Option<i64>,
    endpoint: Option<String>,
}

impl Owned {
    fn new(ctx: &OperationContext<'_>) -> Self {
        Self {
            provider_id: ctx.provider.id.into(),
            channel: ctx.provider.channel.into(),
            base: ctx.provider.base_url.map(str::to_owned),
            config: ctx.provider.config.clone(),
            credential_id: ctx.credential.id.into(),
            credential_provider: ctx.credential.provider_id.into(),
            auth_kind: ctx.credential.auth_kind.into(),
            secret: ctx.credential.secret.clone(),
            metadata: ctx.credential.metadata.clone(),
            version: ctx.credential.version,
            expires: ctx.credential.expires_at_ms,
            endpoint: ctx.endpoint_override.map(str::to_owned),
        }
    }
}

pub(super) async fn generate(
    mut ctx: OperationContext<'_>,
    streaming: bool,
) -> Result<WireResponse<HttpBody>, UpstreamError> {
    ctx.request.headers.remove(PRIVATE); // never trust a caller's internal binding
    let action = ctx.request.headers.remove("x-gproxy-turn-action");
    let key = ctx.request.headers.remove("idempotency-key");
    if key.is_none() {
        if action.is_some() {
            return Err(UpstreamError::InvalidRequest(
                "turn actions require Idempotency-Key".into(),
            ));
        }
        return super::generate_unjournaled(ctx, streaming).await;
    }
    let key = key
        .unwrap()
        .to_str()
        .ok()
        .filter(|key| !key.is_empty() && key.len() <= 256)
        .ok_or_else(|| UpstreamError::InvalidRequest("invalid Idempotency-Key".into()))?
        .to_owned();
    let scope = serde_json::json!([ctx.provider.id, ctx.credential.id, key]).to_string();
    let body = crate::channel::read_body(ctx.request.body).await?;
    let parsed: serde_json::Value = serde_json::from_slice(&body)
        .map_err(|_| UpstreamError::InvalidRequest("invalid delivery request JSON".into()))?;
    ctx.request.body = HttpBody::Bytes(body);
    let config: super::ChatGptConfig = serde_json::from_value(ctx.provider.config.clone())
        .map_err(|e| UpstreamError::InvalidConfig(e.to_string()))?;
    let (session, _) = super::turn::thread_key_for(&ctx.request.headers, &config);
    let fingerprint = request::message_hash(
        "delivery",
        &serde_json::json!([
            format!("{:?}", ctx.dialect),
            streaming,
            ctx.request.path,
            parsed,
            session,
            ctx.provider.config,
            ctx.provider.base_url,
            ctx.endpoint_override
        ])
        .to_string(),
    );
    let action = action
        .as_ref()
        .and_then(|value| value.to_str().ok())
        .unwrap_or("observe");
    if !matches!(action, "observe" | "cancel") {
        return Err(UpstreamError::InvalidRequest(
            "unknown x-gproxy-turn-action".into(),
        ));
    }
    let (entry, fresh) = {
        let mut entries = journal().lock().await;
        // The persistent reservation remains after the transient payload goes.
        // A missing entry can therefore never silently execute an old key.
        entries.retain(|_, entry| entry.created.elapsed() < TTL);
        if let Some(entry) = entries.get(&scope) {
            if entry.fingerprint != fingerprint {
                return Err(failure(
                    http::StatusCode::CONFLICT,
                    "Idempotency-Key is bound to another request",
                ));
            }
            (entry.clone(), false)
        } else {
            if action == "cancel" {
                return Err(failure(
                    http::StatusCode::NOT_FOUND,
                    "delivery not found on this gateway instance",
                ));
            }
            // Never evict a key and silently execute its side effects again.
            if entries.len() >= MAX_ENTRIES {
                return Err(failure(
                    http::StatusCode::SERVICE_UNAVAILABLE,
                    "delivery journal capacity reached",
                ));
            }
            let entry = Arc::new(Entry {
                id: id::uuid()?,
                fingerprint,
                created: Instant::now(),
                delivery: Mutex::new(Delivery::default()),
                changed: Notify::new(),
                cancel: Mutex::new(None),
            });
            // Persist only an operational reservation, never response bytes or
            // conversation history. A restart/other host must fail closed rather
            // than recreate a potentially side-effecting request.
            let state_key = format!(
                "chatgpt-delivery:{}",
                request::message_hash("scope", &scope)
            );
            let reservation = gproxy_protocol::capability::StateWrite {
                payload: Bytes::from(
                    serde_json::json!({
                        "instance_id":ctx.instance_id.as_ref(),
                        "delivery_id":entry.id,
                        "fingerprint":entry.fingerprint,
                    })
                    .to_string(),
                ),
                expires_at: None,
            };
            match ctx
                .state
                .compare_exchange(&state_key, None, Some(reservation))
                .await
                .map_err(|_| UpstreamError::Host("could not reserve delivery identity".into()))?
            {
                gproxy_protocol::capability::CasResult::Applied(_) => (),
                gproxy_protocol::capability::CasResult::Conflict => {
                    return Err(failure(
                        http::StatusCode::GONE,
                        "delivery was reserved elsewhere or before a gateway restart; do not recreate side effects",
                    ));
                }
            }
            entries.insert(scope, entry.clone());
            (entry, true)
        }
    };
    if action == "cancel" {
        terminate(&entry, "turn explicitly cancelled").await;
        return Ok(super::local_response(
            "application/json",
            Bytes::from_static(b"{\"cancelled\":true}"),
        ));
    }
    if entry.created.elapsed() >= TTL {
        terminate(
            &entry,
            "delivery expired; do not retry side effects with a new key",
        )
        .await;
        return Err(failure(http::StatusCode::GONE, "delivery expired"));
    }
    if fresh {
        let owned = Owned::new(&ctx);
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let delivery = entry.delivery.lock().await;
        if let Some(Err(reason)) = &delivery.terminal {
            return Err(failure(http::StatusCode::GONE, reason));
        }
        *entry.cancel.lock().await = Some(cancel_tx);
        drop(delivery);
        ctx.request.headers.insert(
            PRIVATE,
            http::HeaderValue::from_str(&entry.id)
                .map_err(|_| UpstreamError::Host("invalid delivery identity".into()))?,
        );
        let request = ctx.request;
        let client = ctx.client;
        let state = ctx.state;
        let instance_id = ctx.instance_id;
        let dialect = ctx.dialect;
        let worker = entry.clone();
        tokio::spawn(async move {
            let context = OperationContext {
                provider: ProviderView {
                    id: &owned.provider_id,
                    channel: &owned.channel,
                    base_url: owned.base.as_deref(),
                    config: &owned.config,
                },
                credential: CredentialView {
                    id: &owned.credential_id,
                    provider_id: &owned.credential_provider,
                    auth_kind: &owned.auth_kind,
                    secret: &owned.secret,
                    metadata: &owned.metadata,
                    version: owned.version,
                    expires_at_ms: owned.expires,
                },
                dialect,
                request,
                client,
                state,
                instance_id,
                endpoint_override: owned.endpoint.as_deref(),
            };
            let run = async {
                let response = super::generate_unjournaled(context, streaming)
                    .await
                    .map_err(|e| e.to_string())?;
                let is_stream = matches!(&response.body, HttpBody::Stream(_));
                worker.delivery.lock().await.metadata =
                    Some((response.status, response.headers, is_stream));
                worker.changed.notify_waiters();
                let mut stream: ByteStream = match response.body {
                    HttpBody::Stream(stream) => stream,
                    HttpBody::Bytes(bytes) => Box::pin(futures_util::stream::iter([Ok(bytes)])),
                };
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.map_err(|e| e.to_string())?;
                    let mut delivery = worker.delivery.lock().await;
                    if delivery.bytes.saturating_add(chunk.len()) > MAX_BYTES {
                        return Err("delivery journal exceeded byte limit".to_owned());
                    }
                    if !reserve_bytes(&JOURNAL_BYTES, chunk.len(), MAX_TOTAL_BYTES) {
                        return Err("delivery journals exceeded total byte limit".to_owned());
                    }
                    delivery.bytes += chunk.len();
                    delivery.chunks.push(chunk);
                    drop(delivery);
                    worker.changed.notify_waiters();
                }
                Ok::<(), String>(())
            };
            let result = match select(
                Box::pin(cancel_rx),
                Box::pin(tokio::time::timeout(TTL, run)),
            )
            .await
            {
                Either::Left(_) => Err("turn explicitly cancelled".to_owned()),
                Either::Right((Ok(result), _)) => result,
                Either::Right((Err(_), _)) => Err("delivery deadline exceeded".to_owned()),
            };
            if let Err(reason) = result {
                terminate(&worker, &reason).await;
            } else {
                let mut delivery = worker.delivery.lock().await;
                for binding in &mut delivery.bindings {
                    binding.active_lease = None;
                }
                if delivery.terminal.is_none() {
                    delivery.terminal = Some(Ok(()));
                }
                drop(delivery);
                worker.changed.notify_waiters();
            }
        });
        let expiry = entry.clone();
        tokio::spawn(async move {
            tokio::time::sleep(TTL.saturating_sub(expiry.created.elapsed())).await;
            terminate(
                &expiry,
                "delivery expired; do not retry side effects with a new key",
            )
            .await;
        });
    }
    loop {
        let notified = entry.changed.notified();
        let delivery = entry.delivery.lock().await;
        if let Some(Err(reason)) = &delivery.terminal {
            return Err(failure(http::StatusCode::GONE, reason));
        }
        if let Some((status, headers, is_stream)) = &delivery.metadata {
            let (status, mut headers, is_stream) = (*status, headers.clone(), *is_stream);
            headers.insert(
                "x-gproxy-delivery-id",
                http::HeaderValue::from_str(&entry.id)
                    .map_err(|_| UpstreamError::Host("invalid delivery identity".into()))?,
            );
            drop(delivery);
            let stream = observe(entry.clone());
            let body = if is_stream {
                HttpBody::Stream(stream)
            } else {
                HttpBody::Bytes(crate::channel::read_body(HttpBody::Stream(stream)).await?)
            };
            return Ok(WireResponse {
                status,
                headers,
                body,
            });
        }
        drop(delivery);
        notified.await;
    }
}

fn observe(entry: Arc<Entry>) -> ByteStream {
    Box::pin(async_stream::try_stream! {
        let mut index = 0;
        loop {
            let notified = entry.changed.notified();
            let delivery = entry.delivery.lock().await;
            if let Some(Err(reason)) = &delivery.terminal {
                Err(reason.clone())?;
            }
            if let Some(chunk) = delivery.chunks.get(index).cloned() {
                index += 1;
                drop(delivery);
                yield chunk;
                continue;
            }
            if delivery.terminal.is_some() { break; }
            drop(delivery);
            notified.await;
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_reservations_reject_limit_and_integer_overflow_without_mutation() {
        let counter = AtomicUsize::new(3);
        assert!(reserve_bytes(&counter, 5, 8));
        assert!(!reserve_bytes(&counter, 1, 8));
        assert_eq!(counter.load(Ordering::Acquire), 8);
        let counter = AtomicUsize::new(usize::MAX);
        assert!(!reserve_bytes(&counter, 1, usize::MAX));
        assert_eq!(counter.load(Ordering::Acquire), usize::MAX);
    }

    #[tokio::test]
    async fn expiry_discards_payload_but_preserves_failure_for_retries() {
        JOURNAL_BYTES.fetch_add(7, Ordering::AcqRel);
        let (tx, rx) = oneshot::channel();
        let entry = Arc::new(Entry {
            id: "expiry".into(),
            fingerprint: "fingerprint".into(),
            created: Instant::now() - TTL,
            delivery: Mutex::new(Delivery {
                chunks: vec![Bytes::from_static(b"partial")],
                bytes: 7,
                ..Delivery::default()
            }),
            changed: Notify::new(),
            cancel: Mutex::new(Some(tx)),
        });
        drop(observe(entry.clone()));
        assert!(entry.delivery.lock().await.terminal.is_none());
        terminate(&entry, "expired").await;
        rx.await.unwrap();
        let delivery = entry.delivery.lock().await;
        assert!(delivery.chunks.is_empty());
        assert_eq!(delivery.terminal, Some(Err("expired".to_owned())));
        drop(delivery);
        assert!(observe(entry).next().await.unwrap().is_err());
    }
}
