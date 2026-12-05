//! `v0.1` base 10 MCP tool definitions, input validation, and Hub REST dispatch
//! (`interface_contract.md` §4, `ADR-004`, `BR-007`, `TASK-011`).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime};

use nexus_protocol::mcp::{McpMilestoneGate, McpToolDefinition};
use nexus_protocol::{
    AcquireLockRequest, AcquireLockResponse, CancelLockWaitResponse, ConfirmLockDeliveryRequest,
    ConfirmLockDeliveryResponse, ConfirmLockStage, DomainError, ErrorCode, LeaderType,
    LockListResponse, MessageDto, MessageListResponse, PostMessageRequest, ReleaseLockRequest,
    ReleaseLockResponse, RenewLockRequest, ResourceLockDto, RoomListResponse, RoomSummary,
    SecretToken, TransferLeaderRequest, WorkerListResponse, new_uuid_v7,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::McpToolRegistry;
use crate::client::{
    BOUNDED_WAIT_TIMEOUT_MARGIN, DEFAULT_REST_TIMEOUT, HubRestClient, validate_path_segment,
};
use crate::session::McpSessionHandle;

const MAX_POST_BODY_BYTES: usize = 256 * 1024;
const MAX_SLUG_BYTES: usize = 64;
const MAX_LOCK_REASON_BYTES: usize = 512;
const SLUG_JSON_PATTERN: &str = "^[a-z0-9][a-z0-9_-]{0,63}$";
const NO_NUL_JSON_PATTERN: &str = "^[^\\u0000]*$";
const MIN_LOCK_TTL_SEC: u64 = 10;
const MAX_LOCK_TTL_SEC: u64 = 3_600;
const DEFAULT_WAIT_TIMEOUT_SEC: u64 = 30;
const MAX_WAIT_TIMEOUT_SEC: u64 = 120;
const MIN_QUEUE_TIMEOUT_SEC: u64 = 10;
const MAX_QUEUE_TIMEOUT_SEC: u64 = 3_600;
const MAX_INBOX_LIMIT: usize = 200;
const ROLLBACK_MAX_ATTEMPTS: usize = 3;
const ROLLBACK_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(1_200);
const ROLLBACK_RETRY_BASE_BACKOFF: Duration = Duration::from_millis(100);
const CONFIRM_MAX_ATTEMPTS: usize = 3;
const CONFIRM_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(1_200);

/// Tracks stdout-confirmed delivered leases and overlapping undelivered references to the same
/// `(resource, lease_id)` within an MCP session (`REQ-058 R1`).
///
/// Prevents a cancelled earlier acquisition `A` from releasing a `lease_id` that was already
/// delivered to the host via a concurrent/subsequent call `B` (or is still awaiting emission in `B`),
/// while still releasing the lease via all collected `origin_request_ids` if every overlapping call
/// is cancelled or fails before stdout delivery.
#[derive(Debug, Default)]
pub(crate) struct LockDeliveryLedger {
    inner: StdMutex<LockLedgerInner>,
}

#[derive(Debug, Default)]
struct LockLedgerInner {
    delivered: HashSet<(String, u64)>,
    pending: HashMap<(String, u64), PendingLeaseGroup>,
}

#[derive(Debug, Default)]
struct PendingLeaseGroup {
    active_count: usize,
    origin_request_ids: Vec<String>,
}

#[derive(Debug, Clone)]
struct LockRollbackPlan {
    request_ids: Vec<String>,
    release_if_acquired: bool,
}

impl LockDeliveryLedger {
    pub(crate) fn register_acquired(&self, resource: &str, lease_id: u64, request_id: &str) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let group = inner
            .pending
            .entry((resource.to_owned(), lease_id))
            .or_default();
        group.active_count = group.active_count.saturating_add(1);
        if !group.origin_request_ids.iter().any(|rid| rid == request_id) {
            group.origin_request_ids.push(request_id.to_owned());
        }
    }

    pub(crate) fn mark_delivered(&self, resource: &str, lease_id: u64) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let key = (resource.to_owned(), lease_id);
        inner.delivered.insert(key.clone());
        if let Some(group) = inner.pending.get_mut(&key) {
            group.active_count = group.active_count.saturating_sub(1);
            if group.active_count == 0 {
                inner.pending.remove(&key);
            }
        }
    }

    pub(crate) fn clear_released(&self, resource: &str, lease_id: u64) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.delivered.remove(&(resource.to_owned(), lease_id));
    }

    fn resolve_rollback_plan(&self, pending: &PendingLockAcquisition) -> LockRollbackPlan {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(lease_id) = pending.acquired_lease_id else {
            return LockRollbackPlan {
                request_ids: vec![pending.request_id.clone()],
                release_if_acquired: true,
            };
        };

        let key = (pending.resource.clone(), lease_id);
        if let Some(group) = inner.pending.get_mut(&key) {
            group.active_count = group.active_count.saturating_sub(1);
        }
        let already_delivered = inner.delivered.contains(&key);
        let remaining_active = inner.pending.get(&key).map_or(0, |g| g.active_count);
        if already_delivered || remaining_active > 0 {
            return LockRollbackPlan {
                request_ids: vec![pending.request_id.clone()],
                release_if_acquired: false,
            };
        }

        let mut ids = inner
            .pending
            .remove(&key)
            .map(|g| g.origin_request_ids)
            .unwrap_or_default();
        if !ids.iter().any(|rid| rid == &pending.request_id) {
            ids.push(pending.request_id.clone());
        }
        LockRollbackPlan {
            request_ids: ids,
            release_if_acquired: true,
        }
    }
}

/// Identifies an `acquire_lock` call whose response has not yet been confirmed written to stdio
/// (`REQ-057 R1/R2`, `REQ-058 R1/R3`, `REQ-063 R2/R3`).
#[derive(Debug, Clone)]
pub(crate) struct PendingLockAcquisition {
    pub(crate) resource: String,
    pub(crate) request_id: String,
    pub(crate) conn_token: SecretToken,
    pub(crate) acquired_lease_id: Option<u64>,
    pub(crate) expires_at: Option<SystemTime>,
}

/// Atomically rolls back any hub lock waiter or unpublished lease attributed to `pending`
/// (`REQ-057 R1/R2`, `REQ-058 R1/R3`, `REQ-060 R1/R2`).
///
/// When `rollback_confirmed` is `true`, also authorizes the hub to roll back a lease whose
/// `0 -> 1` confirmation was performed by the same `request_id` (`confirmed_by_request_id`),
/// while preserving any lease already confirmed by an earlier session, REST caller, or other request.
///
/// Returns `true` when every required hub rollback request was authoritatively confirmed; returns
/// `false` if any rollback remained unconfirmed after retries (caller MUST terminate the session so
/// hub WS disconnect cleanup releases any remaining `delivery_confirmed = 0` leases).
pub(crate) async fn rollback_pending_lock_acquisition(
    rest: &HubRestClient,
    ledger: &LockDeliveryLedger,
    pending: &PendingLockAcquisition,
    rollback_confirmed: bool,
) -> bool {
    let plan = ledger.resolve_rollback_plan(pending);
    let allow_confirmed = rollback_confirmed && plan.release_if_acquired;
    let mut set: JoinSet<bool> = JoinSet::new();
    for rid in plan.request_ids {
        let rest_i = rest.clone();
        let resource = pending.resource.clone();
        let token = pending.conn_token.clone();
        let release_if_acquired = plan.release_if_acquired;
        set.spawn(async move {
            delete_lock_wait_with_retries(
                &rest_i,
                &resource,
                &rid,
                release_if_acquired,
                allow_confirmed,
                &token,
            )
            .await
        });
    }

    let mut all_confirmed = true;
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok(true) => {}
            Ok(false) | Err(_) => all_confirmed = false,
        }
    }
    if !all_confirmed {
        tracing::error!(
            resource = %pending.resource,
            request_id = %pending.request_id,
            release_if_acquired = plan.release_if_acquired,
            rollback_confirmed = allow_confirmed,
            "hub lock rollback remained unconfirmed after retries"
        );
    }
    all_confirmed
}

/// Executes multiple pending lock rollbacks concurrently (`REQ-058 R3`, `REQ-060 R1/R2`) and
/// returns `true` only if every rollback was confirmed by the hub.
pub(crate) async fn rollback_many_pending_locks(
    rest: &HubRestClient,
    ledger: &LockDeliveryLedger,
    pendings: Vec<PendingLockAcquisition>,
    rollback_confirmed: bool,
) -> bool {
    if pendings.is_empty() {
        return true;
    }
    let plans: Vec<(String, SecretToken, LockRollbackPlan)> = pendings
        .into_iter()
        .map(|p| {
            let plan = ledger.resolve_rollback_plan(&p);
            (p.resource, p.conn_token, plan)
        })
        .collect();

    let mut set: JoinSet<bool> = JoinSet::new();
    for (resource, token, plan) in plans {
        let allow_confirmed = rollback_confirmed && plan.release_if_acquired;
        for rid in plan.request_ids {
            let rest_i = rest.clone();
            let res_i = resource.clone();
            let tok_i = token.clone();
            let rel = plan.release_if_acquired;
            set.spawn(async move {
                delete_lock_wait_with_retries(&rest_i, &res_i, &rid, rel, allow_confirmed, &tok_i)
                    .await
            });
        }
    }

    let mut all_confirmed = true;
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok(true) => {}
            Ok(false) | Err(_) => all_confirmed = false,
        }
    }
    all_confirmed
}

async fn delete_lock_wait_with_retries(
    rest: &HubRestClient,
    resource: &str,
    request_id: &str,
    release_if_acquired: bool,
    rollback_confirmed: bool,
    conn_token: &SecretToken,
) -> bool {
    let no_cancel = CancellationToken::new();
    let release_flag = if release_if_acquired { "true" } else { "false" };
    let mut query: Vec<(&str, String)> = vec![
        ("request_id", request_id.to_owned()),
        ("release_if_acquired", release_flag.to_owned()),
    ];
    if rollback_confirmed {
        query.push(("rollback_confirmed", "true".to_owned()));
    }
    for attempt in 1..=ROLLBACK_MAX_ATTEMPTS {
        let res = rest
            .delete_json_with_query::<CancelLockWaitResponse>(
                &["api", "v1", "locks", resource, "wait"],
                &query,
                conn_token,
                ROLLBACK_ATTEMPT_TIMEOUT,
                &no_cancel,
            )
            .await;
        match res {
            Ok(_) => return true,
            Err(err) => {
                tracing::warn!(
                    resource = %resource,
                    request_id = %request_id,
                    attempt,
                    error_code = %err.code.as_str(),
                    error = %err.message,
                    "hub lock rollback attempt failed"
                );
                if matches!(
                    err.code,
                    ErrorCode::ErrValidation
                        | ErrorCode::ErrUnauthorized
                        | ErrorCode::ErrHumanPrivilegeRequired
                ) {
                    return false;
                }
                if attempt < ROLLBACK_MAX_ATTEMPTS {
                    tokio::time::sleep(ROLLBACK_RETRY_BASE_BACKOFF * attempt as u32).await;
                }
            }
        }
    }
    false
}

/// Authoritative outcome of pre-publish hub delivery confirmation (`REQ-059 R3`, `REQ-060 R1/R3`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConfirmOutcome {
    /// Hub returned HTTP 200 with `confirmed: true` (or no lease needed confirmation).
    Confirmed,
    /// Caller's cancellation token fired while waiting for confirmation.
    Cancelled,
    /// Hub returned HTTP 200 with `confirmed: false` (lease no longer active/owned).
    Rejected,
    /// Confirm REST failed after retries (transport/5xx/lost response; hub may have committed).
    TransportError,
}

/// Aggregated outcome of confirming all acquired leases in a batch frame outside `writer_task`
/// (`REQ-059 R3`, `REQ-060 R1/R3`, `REQ-062 R2`, `REQ-063 R2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BatchConfirmOutcome {
    /// Every requested lease in the batch was confirmed (`confirmed: true`) on the hub, carrying
    /// the exact monotonic instant each individual lease completed confirmation.
    AllConfirmed(HashMap<String, tokio::time::Instant>),
    /// At least one item was cancelled before/during confirm (no transport error).
    SomeCancelled,
    /// One or more leases returned `confirmed: false` (identified by `request_id`).
    Rejected(HashSet<String>),
    /// At least one confirm call failed with a transport/5xx error after retries.
    TransportError,
}

/// Pre-publish hub confirmation (`stage = publishing`, `POST /api/v1/locks/{resource}/confirm`,
/// `REQ-058 R1/R3`, `REQ-059 R3`, `REQ-060 R1/R2/R3`, `REQ-061 R1/R2`): transitions the lease
/// into bounded `Publishing` (`delivery_state = 1`) while keeping `request_id` in
/// `lock_request_refs` and verifying `resp.confirmed == true`.
pub(crate) async fn confirm_delivered_lock_acquisition(
    rest: &HubRestClient,
    pending: &PendingLockAcquisition,
    req_cancel: &CancellationToken,
) -> ConfirmOutcome {
    let Some(lease_id) = pending.acquired_lease_id else {
        return ConfirmOutcome::Confirmed;
    };
    if req_cancel.is_cancelled() {
        return ConfirmOutcome::Cancelled;
    }
    let req = ConfirmLockDeliveryRequest {
        lease_id,
        request_id: Some(pending.request_id.clone()),
        stage: ConfirmLockStage::Publishing,
    };
    for attempt in 1..=CONFIRM_MAX_ATTEMPTS {
        let res = rest
            .post_json::<ConfirmLockDeliveryRequest, ConfirmLockDeliveryResponse>(
                &["api", "v1", "locks", &pending.resource, "confirm"],
                &req,
                &pending.conn_token,
                CONFIRM_ATTEMPT_TIMEOUT,
                req_cancel,
            )
            .await;
        if req_cancel.is_cancelled() {
            return ConfirmOutcome::Cancelled;
        }
        match res {
            Ok(resp) if resp.confirmed => return ConfirmOutcome::Confirmed,
            Ok(_) => {
                tracing::warn!(
                    resource = %pending.resource,
                    lease_id,
                    request_id = %pending.request_id,
                    "hub rejected lock delivery confirmation (confirmed=false)"
                );
                return ConfirmOutcome::Rejected;
            }
            Err(err) => {
                tracing::warn!(
                    resource = %pending.resource,
                    lease_id,
                    attempt,
                    error_code = %err.code.as_str(),
                    error = %err.message,
                    "hub lock delivery confirmation attempt failed"
                );
                if matches!(
                    err.code,
                    ErrorCode::ErrValidation
                        | ErrorCode::ErrUnauthorized
                        | ErrorCode::ErrHumanPrivilegeRequired
                ) {
                    return ConfirmOutcome::TransportError;
                }
                if attempt < CONFIRM_MAX_ATTEMPTS {
                    let backoff = ROLLBACK_RETRY_BASE_BACKOFF * attempt as u32;
                    tokio::select! {
                        biased;
                        () = req_cancel.cancelled() => return ConfirmOutcome::Cancelled,
                        () = tokio::time::sleep(backoff) => {}
                    }
                }
            }
        }
    }
    ConfirmOutcome::TransportError
}

/// Confirms all unconfirmed acquired leases in a batch concurrently inside the batch task
/// (`REQ-059 R3`, `REQ-060 R1/R3`) so slow hub confirms never stall `writer_task` for other calls.
pub(crate) async fn confirm_many_locks_strict(
    rest: &HubRestClient,
    items: &[(PendingLockAcquisition, CancellationToken)],
) -> BatchConfirmOutcome {
    let mut set: JoinSet<(String, ConfirmOutcome, tokio::time::Instant)> = JoinSet::new();
    for (pending, cancel_tok) in items {
        if pending.acquired_lease_id.is_some() {
            let rest_i = rest.clone();
            let pending_i = pending.clone();
            let cancel_i = cancel_tok.clone();
            set.spawn(async move {
                let rid = pending_i.request_id.clone();
                let outcome =
                    confirm_delivered_lock_acquisition(&rest_i, &pending_i, &cancel_i).await;
                (rid, outcome, tokio::time::Instant::now())
            });
        }
    }

    let mut confirmed = HashMap::new();
    let mut rejected = HashSet::new();
    let mut had_cancelled = false;
    let mut had_transport_error = false;
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok((rid, ConfirmOutcome::Confirmed, completed_at)) => {
                confirmed.insert(rid, completed_at);
            }
            Ok((_, ConfirmOutcome::Cancelled, _)) => {
                had_cancelled = true;
            }
            Ok((rid, ConfirmOutcome::Rejected, _)) => {
                rejected.insert(rid);
            }
            Ok((_, ConfirmOutcome::TransportError, _)) | Err(_) => {
                had_transport_error = true;
            }
        }
    }

    if had_transport_error {
        BatchConfirmOutcome::TransportError
    } else if !rejected.is_empty() {
        BatchConfirmOutcome::Rejected(rejected)
    } else if had_cancelled {
        BatchConfirmOutcome::SomeCancelled
    } else {
        BatchConfirmOutcome::AllConfirmed(confirmed)
    }
}

/// Outcome of post-newline `stage = published` finalization (`REQ-062 R1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FinalizePublishOutcome {
    /// Hub confirmed `delivery_state = 2` (`Published`).
    Confirmed,
    /// Hub authoritatively returned `confirmed: false` or permanent auth/validation rejection.
    Rejected,
    /// Transient transport/5xx failure after fast retries; caller should keep retrying while the
    /// live WS session remains open.
    TransientError,
}

/// Post-newline publication finalization (`stage = published`, `delivery_state = 2`,
/// `REQ-061 R1/R2`, `REQ-062 R1`) executed outside `writer_task` with an uncancelled token so an
/// immediate client EOF after receiving the success line still promotes the lease to permanent
/// `Published`.
pub(crate) async fn finalize_published_lock_acquisition(
    rest: &HubRestClient,
    pending: &PendingLockAcquisition,
) -> FinalizePublishOutcome {
    let Some(lease_id) = pending.acquired_lease_id else {
        return FinalizePublishOutcome::Confirmed;
    };
    let no_cancel = CancellationToken::new();
    let req = ConfirmLockDeliveryRequest {
        lease_id,
        request_id: Some(pending.request_id.clone()),
        stage: ConfirmLockStage::Published,
    };
    for attempt in 1..=CONFIRM_MAX_ATTEMPTS {
        let res = rest
            .post_json::<ConfirmLockDeliveryRequest, ConfirmLockDeliveryResponse>(
                &["api", "v1", "locks", &pending.resource, "confirm"],
                &req,
                &pending.conn_token,
                CONFIRM_ATTEMPT_TIMEOUT,
                &no_cancel,
            )
            .await;
        match res {
            Ok(resp) if resp.confirmed => return FinalizePublishOutcome::Confirmed,
            Ok(_) => return FinalizePublishOutcome::Rejected,
            Err(err) => {
                tracing::warn!(
                    resource = %pending.resource,
                    lease_id,
                    attempt,
                    error_code = %err.code.as_str(),
                    error = %err.message,
                    "hub lock publish finalization attempt failed"
                );
                if matches!(
                    err.code,
                    ErrorCode::ErrValidation
                        | ErrorCode::ErrUnauthorized
                        | ErrorCode::ErrHumanPrivilegeRequired
                ) {
                    return FinalizePublishOutcome::Rejected;
                }
                if attempt < CONFIRM_MAX_ATTEMPTS {
                    tokio::time::sleep(ROLLBACK_RETRY_BASE_BACKOFF * attempt as u32).await;
                }
            }
        }
    }
    FinalizePublishOutcome::TransientError
}

/// Maximum concurrent deduplicated background `stage = published` finalization tasks per MCP
/// session (`REQ-063 R3`).
const MAX_CONCURRENT_PUBLISH_RETRIES: usize = 64;

#[derive(Debug)]
struct PublishRetryEntry {
    task_id: u64,
    cancel: CancellationToken,
    expires_at: Option<SystemTime>,
}

/// Session-scoped registry of active background `stage = published` retry tasks (`REQ-063 R1/R3`).
///
/// Guarantees:
/// 1. At most ONE active retry task per `(resource, lease_id)` (deduplicated on reacquisition).
/// 2. Immediate cancellation when the lease is explicitly released or renewed (`release_lock` /
///    `renew_lock`), and automatic stop once the lease's `expires_at` passes.
/// 3. Clean-shutdown draining (`wait_until_drained`) BEFORE tearing down the hub WS session so
///    transient 503 bursts finish finalizing `Published (2)` even on immediate stdin EOF.
#[derive(Debug, Default)]
pub(crate) struct PublishFinalizerPool {
    inner: StdMutex<PublishFinalizerInner>,
    drained_notify: tokio::sync::Notify,
}

#[derive(Debug, Default)]
struct PublishFinalizerInner {
    next_task_id: u64,
    active: HashMap<(String, u64), PublishRetryEntry>,
}

impl PublishFinalizerPool {
    /// Ensures a single deduplicated background retry task is running for `pending`'s
    /// `(resource, lease_id)` until confirmed, rejected, released/renewed, expired, or stopped.
    pub(crate) fn ensure_retry(
        self: &Arc<Self>,
        rest: Arc<HubRestClient>,
        session: Arc<McpSessionHandle>,
        ready_timeout: Duration,
        pending: PendingLockAcquisition,
        stop_token: CancellationToken,
    ) {
        let Some(lease_id) = pending.acquired_lease_id else {
            return;
        };
        if let Some(exp) = pending.expires_at {
            if SystemTime::now() >= exp {
                return;
            }
        }

        let key = (pending.resource.clone(), lease_id);
        let (task_id, entry_cancel) = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            // Prune any already-expired entries before checking cap.
            let now = SystemTime::now();
            inner.active.retain(|_, entry| {
                let expired = entry.expires_at.is_some_and(|exp| now >= exp);
                if expired {
                    entry.cancel.cancel();
                }
                !expired
            });

            if let Some(existing) = inner.active.get_mut(&key) {
                if let Some(new_exp) = pending.expires_at {
                    existing.expires_at = Some(match existing.expires_at {
                        Some(old_exp) => old_exp.max(new_exp),
                        None => new_exp,
                    });
                }
                return;
            }
            if inner.active.len() >= MAX_CONCURRENT_PUBLISH_RETRIES {
                tracing::warn!(
                    resource = %pending.resource,
                    lease_id,
                    cap = MAX_CONCURRENT_PUBLISH_RETRIES,
                    "background publish finalizer pool reached capacity; skipping extra task"
                );
                return;
            }
            inner.next_task_id = inner.next_task_id.wrapping_add(1);
            let tid = inner.next_task_id;
            let cancel = stop_token.child_token();
            inner.active.insert(
                key.clone(),
                PublishRetryEntry {
                    task_id: tid,
                    cancel: cancel.clone(),
                    expires_at: pending.expires_at,
                },
            );
            (tid, cancel)
        };

        let pool = Arc::clone(self);
        tokio::spawn(async move {
            let mut backoff = Duration::from_millis(250);
            let max_backoff = Duration::from_millis(1_000);
            loop {
                let current_expires = pool.entry_expires_at(&key, task_id);
                if current_expires.is_some_and(|exp| SystemTime::now() >= exp) {
                    break;
                }
                tokio::select! {
                    biased;
                    () = entry_cancel.cancelled() => break,
                    () = tokio::time::sleep(backoff) => {}
                }
                if entry_cancel.is_cancelled() {
                    break;
                }
                let current_expires = pool.entry_expires_at(&key, task_id);
                if current_expires.is_some_and(|exp| SystemTime::now() >= exp) {
                    break;
                }

                let conn_token = session
                    .wait_for_conn_token(ready_timeout.min(Duration::from_secs(2)), &entry_cancel)
                    .await
                    .unwrap_or_else(|_| pending.conn_token.clone());
                let req = ConfirmLockDeliveryRequest {
                    lease_id,
                    request_id: Some(pending.request_id.clone()),
                    stage: ConfirmLockStage::Published,
                };
                match rest
                    .post_json::<ConfirmLockDeliveryRequest, ConfirmLockDeliveryResponse>(
                        &["api", "v1", "locks", &pending.resource, "confirm"],
                        &req,
                        &conn_token,
                        CONFIRM_ATTEMPT_TIMEOUT,
                        &entry_cancel,
                    )
                    .await
                {
                    Ok(_) => break,
                    Err(err) => {
                        if matches!(
                            err.code,
                            ErrorCode::ErrValidation
                                | ErrorCode::ErrUnauthorized
                                | ErrorCode::ErrHumanPrivilegeRequired
                        ) {
                            break;
                        }
                        backoff = (backoff * 2).min(max_backoff);
                    }
                }
            }
            pool.finish_entry(&key, task_id);
        });
    }

    /// Cancels and removes any active background retry for `(resource, lease_id)` (called on
    /// explicit `release_lock` or `renew_lock`, `REQ-063 R3`).
    pub(crate) fn cancel_lease(&self, resource: &str, lease_id: u64) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(entry) = inner.active.remove(&(resource.to_owned(), lease_id)) {
            entry.cancel.cancel();
            if inner.active.is_empty() {
                self.drained_notify.notify_waiters();
            }
        }
    }

    /// Waits up to `timeout` for all active background `stage = published` retries to complete
    /// before tearing down the hub WS session on shutdown (`REQ-063 R1`).
    pub(crate) async fn wait_until_drained(&self, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.drained_notify.notified();
            {
                let inner = self
                    .inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if inner.active.is_empty() {
                    return;
                }
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return;
            }
            if tokio::time::timeout(remaining, notified).await.is_err() {
                return;
            }
        }
    }

    fn entry_expires_at(&self, key: &(String, u64), task_id: u64) -> Option<SystemTime> {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner
            .active
            .get(key)
            .filter(|e| e.task_id == task_id)
            .and_then(|e| e.expires_at)
    }

    fn finish_entry(&self, key: &(String, u64), task_id: u64) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let matches = inner.active.get(key).is_some_and(|e| e.task_id == task_id);
        if matches {
            inner.active.remove(key);
            if inner.active.is_empty() {
                self.drained_notify.notify_waiters();
            }
        }
    }
}

/// Finalizes all published acquired leases in a batch concurrently outside `writer_task`
/// (`REQ-061 R1/R2`, `REQ-062 R1`), returning any leases that hit transient transport/5xx errors
/// so the caller can continue retrying them while the session remains live.
pub(crate) async fn finalize_many_published_locks(
    rest: &HubRestClient,
    pendings: Vec<PendingLockAcquisition>,
) -> Vec<PendingLockAcquisition> {
    let mut set: JoinSet<(PendingLockAcquisition, FinalizePublishOutcome)> = JoinSet::new();
    for pending in pendings {
        if pending.acquired_lease_id.is_some() {
            let rest_i = rest.clone();
            set.spawn(async move {
                let outcome = finalize_published_lock_acquisition(&rest_i, &pending).await;
                (pending, outcome)
            });
        }
    }
    let mut transient_failures = Vec::new();
    while let Some(joined) = set.join_next().await {
        if let Ok((pending, FinalizePublishOutcome::TransientError)) = joined {
            transient_failures.push(pending);
        }
    }
    transient_failures
}

/// Outcome classification for executing a registered MCP tool.
#[derive(Debug)]
pub(crate) enum ToolExecError {
    /// Caller supplied malformed or out-of-range tool arguments (`JSON-RPC -32602`).
    InvalidParams(String),
    /// Hub returned a domain/authorization/state error (`CallToolResult { isError: true }`).
    HubError(DomainError),
}

/// Builds the authoritative `v0.1` base (`McpMilestoneGate::V0_1Base`) registry containing
/// exactly the 10 approved collaboration and lock tools from `interface_contract.md` §4.
///
/// Future-milestone tools (`list_threads`, `read_thread`, `upsert_mission_task`,
/// `conclude_thread`, `list_skills`) and all Human/Admin controls (`BR-007`) are strictly absent.
pub fn build_v0_1_base_registry() -> Result<McpToolRegistry, DomainError> {
    let mut registry = McpToolRegistry::new(McpMilestoneGate::V0_1Base);
    for def in v0_1_base_tool_definitions() {
        registry.register(def)?;
    }
    Ok(registry)
}

/// Canonical JSON Schemas for the 10 `v0.1` `MS-3` (`TASK-011`) MCP tools.
#[must_use]
pub fn v0_1_base_tool_definitions() -> Vec<McpToolDefinition> {
    vec![
        McpToolDefinition {
            name: "post".to_owned(),
            description: "Post a Markdown message to a hub room or thread (subject to same-room validation)."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "room_id": { "type": "string", "minLength": 1, "maxLength": 64, "pattern": SLUG_JSON_PATTERN, "description": "Target room slug (e.g. 'general')." },
                    "body_md": { "type": "string", "minLength": 1, "maxLength": 262144, "description": "Markdown message body (<= 256 KiB)." },
                    "thread_id": { "type": "string", "description": "Optional thread ID within the same room." }
                },
                "required": ["room_id", "body_md"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "read_inbox".to_owned(),
            description: "Read ordered messages from a hub room or thread (BlindGuard applied for workers)."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "room_id": { "type": "string", "minLength": 1, "maxLength": 64, "pattern": SLUG_JSON_PATTERN, "description": "Target room slug." },
                    "after_seq": { "type": "integer", "minimum": 0, "description": "Return messages strictly after this sequence ID." },
                    "thread_id": { "type": "string", "description": "Optional thread ID within the same room." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 200, "description": "Maximum number of messages (1..=200)." }
                },
                "required": ["room_id"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "list_rooms".to_owned(),
            description: "List available hub rooms including active leader, turn budget, and Kill Switch status."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "acquire_lock".to_owned(),
            description: "Acquire a shared resource lock atomically or wait in the server FIFO queue with Bounded Wait and Fencing Token (lease_id)."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "resource": { "type": "string", "minLength": 1, "maxLength": 64, "pattern": SLUG_JSON_PATTERN, "description": "Shared resource slug (e.g. 'docker', 'build')." },
                    "reason": { "type": "string", "pattern": NO_NUL_JSON_PATTERN, "description": "Optional human-readable reason for holding the lock (no NUL characters; server trims leading/trailing whitespace and enforces <= 512 UTF-8 bytes)." },
                    "ttl_sec": { "type": "integer", "minimum": 10, "maximum": 3600, "description": "Lock TTL in seconds (default 300)." },
                    "wait_timeout_sec": { "type": "integer", "minimum": 0, "maximum": 120, "description": "Bounded wait duration in seconds when queued (default 30)." },
                    "queue_timeout_sec": { "type": "integer", "minimum": 10, "maximum": 3600, "description": "FIFO queue residency timeout in seconds (default 600)." }
                },
                "required": ["resource"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "cancel_lock_wait".to_owned(),
            description: "Voluntarily cancel this worker's pending FIFO wait entry for a shared resource."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "resource": { "type": "string", "minLength": 1, "maxLength": 64, "pattern": SLUG_JSON_PATTERN, "description": "Shared resource slug." }
                },
                "required": ["resource"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "renew_lock".to_owned(),
            description: "Extend the TTL of a currently owned lock, verified by owner and Fencing Token (lease_id)."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "resource": { "type": "string", "minLength": 1, "maxLength": 64, "pattern": SLUG_JSON_PATTERN, "description": "Shared resource slug." },
                    "lease_id": { "type": "integer", "minimum": 1, "description": "Monotonic Fencing Token returned by acquire_lock." },
                    "ttl_sec": { "type": "integer", "minimum": 10, "maximum": 3600, "description": "Updated TTL in seconds (default 300)." }
                },
                "required": ["resource", "lease_id"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "release_lock".to_owned(),
            description: "Release a currently owned lock using its Fencing Token (lease_id), atomically promoting the next FIFO waiter."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "resource": { "type": "string", "minLength": 1, "maxLength": 64, "pattern": SLUG_JSON_PATTERN, "description": "Shared resource slug." },
                    "lease_id": { "type": "integer", "minimum": 1, "description": "Monotonic Fencing Token returned by acquire_lock." }
                },
                "required": ["resource", "lease_id"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "list_locks".to_owned(),
            description: "List all active shared resource locks, FIFO waiters, and monotonic lock revision."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "transfer_leader".to_owned(),
            description: "Transfer dynamic room leadership to another worker or human (allowed only for the current room leader)."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "room_id": { "type": "string", "minLength": 1, "maxLength": 64, "pattern": SLUG_JSON_PATTERN, "description": "Target room slug." },
                    "target_type": { "type": "string", "enum": ["worker", "human"], "description": "Leader target kind ('worker' or 'human')." },
                    "target_id": { "type": "string", "minLength": 1, "maxLength": 64, "pattern": SLUG_JSON_PATTERN, "description": "Target worker_id or human_id." },
                    "reason": { "type": "string", "description": "Optional handoff reason." }
                },
                "required": ["room_id", "target_type", "target_id"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "list_workers".to_owned(),
            description: "List registered workers with status, adapter kind, model, and context usage metrics."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }),
        },
    ]
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyArgs {}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PostArgs {
    room_id: String,
    body_md: String,
    #[serde(default)]
    thread_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReadInboxArgs {
    room_id: String,
    #[serde(default)]
    after_seq: Option<i64>,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AcquireLockArgs {
    resource: String,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    ttl_sec: Option<u64>,
    #[serde(default)]
    wait_timeout_sec: Option<u64>,
    #[serde(default)]
    queue_timeout_sec: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CancelLockWaitArgs {
    resource: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RenewLockArgs {
    resource: String,
    lease_id: u64,
    #[serde(default)]
    ttl_sec: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReleaseLockArgs {
    resource: String,
    lease_id: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TransferLeaderArgs {
    room_id: String,
    target_type: LeaderType,
    target_id: String,
    #[serde(default)]
    reason: Option<String>,
}

fn parse_args<T: for<'de> Deserialize<'de>>(raw: Value) -> Result<T, ToolExecError> {
    serde_json::from_value::<T>(raw)
        .map_err(|err| ToolExecError::InvalidParams(format!("Invalid tool arguments: {err}")))
}

/// Validates a canonical hub slug (`^[a-z0-9][a-z0-9_-]{0,63}$`, matching `nexus-core`'s
/// `validate_slug` and `validate_lock_resource_name`, `REQ-056 R6`).
fn validate_slug_param(name: &str, value: &str) -> Result<(), ToolExecError> {
    validate_path_segment(value).map_err(|err| {
        ToolExecError::InvalidParams(format!("Invalid '{name}': {}", err.message))
    })?;
    if value.is_empty() || value.len() > MAX_SLUG_BYTES {
        return Err(ToolExecError::InvalidParams(format!(
            "Invalid '{name}': must be between 1 and {MAX_SLUG_BYTES} characters."
        )));
    }
    let starts_alnum = value
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    let all_valid = value
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
    if !starts_alnum || !all_valid {
        return Err(ToolExecError::InvalidParams(format!(
            "Invalid '{name}': must start with a lowercase ASCII letter or digit and use only [a-z0-9-_]."
        )));
    }
    Ok(())
}

/// Validates lock reason text identically to `nexus-core`'s `validate_lock_reason` (`REQ-056 R6`).
fn validate_lock_reason_param(raw: &str) -> Result<(), ToolExecError> {
    if raw.contains('\0') {
        return Err(ToolExecError::InvalidParams(
            "Invalid 'reason': lock reason must not contain NUL characters.".to_owned(),
        ));
    }
    if raw.trim().len() > MAX_LOCK_REASON_BYTES {
        return Err(ToolExecError::InvalidParams(format!(
            "Invalid 'reason': lock reason must be at most {MAX_LOCK_REASON_BYTES} bytes."
        )));
    }
    Ok(())
}

/// Validates arguments for one of the 10 `v0.1` base tools BEFORE waiting for the WS session
/// (so malformed requests fail fast with JSON-RPC `-32602` even while connecting).
pub(crate) fn parse_and_validate_tool_call(
    tool_name: &str,
    raw_args: Value,
) -> Result<ValidatedToolCall, ToolExecError> {
    match tool_name {
        "post" => {
            let args: PostArgs = parse_args(raw_args)?;
            validate_slug_param("room_id", &args.room_id)?;
            if args.body_md.trim().is_empty() {
                return Err(ToolExecError::InvalidParams(
                    "'body_md' must not be empty.".to_owned(),
                ));
            }
            if args.body_md.len() > MAX_POST_BODY_BYTES {
                return Err(ToolExecError::InvalidParams(format!(
                    "'body_md' exceeds maximum length of {MAX_POST_BODY_BYTES} bytes."
                )));
            }
            if let Some(tid) = args.thread_id.as_deref() {
                if tid.trim().is_empty() {
                    return Err(ToolExecError::InvalidParams(
                        "'thread_id' must not be blank when provided.".to_owned(),
                    ));
                }
            }
            Ok(ValidatedToolCall::Post(args))
        }
        "read_inbox" => {
            let args: ReadInboxArgs = parse_args(raw_args)?;
            validate_slug_param("room_id", &args.room_id)?;
            if let Some(after) = args.after_seq {
                if after < 0 {
                    return Err(ToolExecError::InvalidParams(
                        "'after_seq' must be >= 0.".to_owned(),
                    ));
                }
            }
            if let Some(limit) = args.limit {
                if limit == 0 || limit > MAX_INBOX_LIMIT {
                    return Err(ToolExecError::InvalidParams(format!(
                        "'limit' must be between 1 and {MAX_INBOX_LIMIT}."
                    )));
                }
            }
            if let Some(tid) = args.thread_id.as_deref() {
                if tid.trim().is_empty() {
                    return Err(ToolExecError::InvalidParams(
                        "'thread_id' must not be blank when provided.".to_owned(),
                    ));
                }
            }
            Ok(ValidatedToolCall::ReadInbox(args))
        }
        "list_rooms" => {
            let _: EmptyArgs = parse_args(raw_args)?;
            Ok(ValidatedToolCall::ListRooms)
        }
        "acquire_lock" => {
            let args: AcquireLockArgs = parse_args(raw_args)?;
            validate_slug_param("resource", &args.resource)?;
            if let Some(reason) = args.reason.as_deref() {
                validate_lock_reason_param(reason)?;
            }
            if let Some(ttl) = args.ttl_sec {
                if !(MIN_LOCK_TTL_SEC..=MAX_LOCK_TTL_SEC).contains(&ttl) {
                    return Err(ToolExecError::InvalidParams(format!(
                        "'ttl_sec' must be between {MIN_LOCK_TTL_SEC} and {MAX_LOCK_TTL_SEC}."
                    )));
                }
            }
            if let Some(wait) = args.wait_timeout_sec {
                if wait > MAX_WAIT_TIMEOUT_SEC {
                    return Err(ToolExecError::InvalidParams(format!(
                        "'wait_timeout_sec' must be between 0 and {MAX_WAIT_TIMEOUT_SEC}."
                    )));
                }
            }
            if let Some(q) = args.queue_timeout_sec {
                if !(MIN_QUEUE_TIMEOUT_SEC..=MAX_QUEUE_TIMEOUT_SEC).contains(&q) {
                    return Err(ToolExecError::InvalidParams(format!(
                        "'queue_timeout_sec' must be between {MIN_QUEUE_TIMEOUT_SEC} and {MAX_QUEUE_TIMEOUT_SEC}."
                    )));
                }
            }
            Ok(ValidatedToolCall::AcquireLock(args))
        }
        "cancel_lock_wait" => {
            let args: CancelLockWaitArgs = parse_args(raw_args)?;
            validate_slug_param("resource", &args.resource)?;
            Ok(ValidatedToolCall::CancelLockWait(args))
        }
        "renew_lock" => {
            let args: RenewLockArgs = parse_args(raw_args)?;
            validate_slug_param("resource", &args.resource)?;
            if args.lease_id == 0 {
                return Err(ToolExecError::InvalidParams(
                    "'lease_id' must be >= 1.".to_owned(),
                ));
            }
            if let Some(ttl) = args.ttl_sec {
                if !(MIN_LOCK_TTL_SEC..=MAX_LOCK_TTL_SEC).contains(&ttl) {
                    return Err(ToolExecError::InvalidParams(format!(
                        "'ttl_sec' must be between {MIN_LOCK_TTL_SEC} and {MAX_LOCK_TTL_SEC}."
                    )));
                }
            }
            Ok(ValidatedToolCall::RenewLock(args))
        }
        "release_lock" => {
            let args: ReleaseLockArgs = parse_args(raw_args)?;
            validate_slug_param("resource", &args.resource)?;
            if args.lease_id == 0 {
                return Err(ToolExecError::InvalidParams(
                    "'lease_id' must be >= 1.".to_owned(),
                ));
            }
            Ok(ValidatedToolCall::ReleaseLock(args))
        }
        "list_locks" => {
            let _: EmptyArgs = parse_args(raw_args)?;
            Ok(ValidatedToolCall::ListLocks)
        }
        "transfer_leader" => {
            let args: TransferLeaderArgs = parse_args(raw_args)?;
            validate_slug_param("room_id", &args.room_id)?;
            if args.target_type == LeaderType::None {
                return Err(ToolExecError::InvalidParams(
                    "'target_type' must be 'worker' or 'human'.".to_owned(),
                ));
            }
            validate_slug_param("target_id", &args.target_id)?;
            Ok(ValidatedToolCall::TransferLeader(args))
        }
        "list_workers" => {
            let _: EmptyArgs = parse_args(raw_args)?;
            Ok(ValidatedToolCall::ListWorkers)
        }
        other => Err(ToolExecError::InvalidParams(format!(
            "Unsupported v0.1 base tool '{other}'."
        ))),
    }
}

/// Typed validated invocation for one of the 10 `v0.1` base MCP tools.
#[derive(Debug)]
pub(crate) enum ValidatedToolCall {
    Post(PostArgs),
    ReadInbox(ReadInboxArgs),
    ListRooms,
    AcquireLock(AcquireLockArgs),
    CancelLockWait(CancelLockWaitArgs),
    RenewLock(RenewLockArgs),
    ReleaseLock(ReleaseLockArgs),
    ListLocks,
    TransferLeader(TransferLeaderArgs),
    ListWorkers,
}

/// Executes a pre-validated MCP tool call against the hub REST API using ONLY `conn_token` (`dnx_c_`).
///
/// For `acquire_lock`, also returns a [`PendingLockAcquisition`] handle so the stdio server can
/// confirm delivery after stdout flush or atomically roll back on cancellation/failure (`REQ-058`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_validated_tool_call(
    call: ValidatedToolCall,
    rest: &HubRestClient,
    conn_token: &SecretToken,
    ledger: &LockDeliveryLedger,
    finalizers: &PublishFinalizerPool,
    req_cancel: &CancellationToken,
    server_shutdown: &CancellationToken,
) -> Result<(Value, Option<PendingLockAcquisition>), ToolExecError> {
    match call {
        ValidatedToolCall::Post(args) => {
            let req = PostMessageRequest {
                body_md: args.body_md,
                thread_id: args.thread_id,
                attachment_ids: Vec::new(),
            };
            let msg: MessageDto = rest
                .post_json(
                    &["api", "v1", "rooms", &args.room_id, "messages"],
                    &req,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            Ok((
                json!({
                    "message_id": msg.message_id,
                    "seq_id": msg.seq_id,
                    "room_id": msg.room_id,
                    "thread_id": msg.thread_id,
                    "created_at": msg.created_at,
                }),
                None,
            ))
        }
        ValidatedToolCall::ReadInbox(args) => {
            let mut query: Vec<(&str, String)> = Vec::new();
            if let Some(after) = args.after_seq {
                query.push(("after_seq", after.to_string()));
            }
            if let Some(tid) = args.thread_id {
                query.push(("thread_id", tid));
            }
            if let Some(limit) = args.limit {
                query.push(("limit", limit.to_string()));
            }
            let resp: MessageListResponse = rest
                .get_json(
                    &["api", "v1", "rooms", &args.room_id, "messages"],
                    &query,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            let latest_seq = resp
                .messages
                .last()
                .map(|m| m.seq_id)
                .or(args.after_seq)
                .unwrap_or(0);
            Ok((
                json!({
                    "messages": resp.messages,
                    "latest_seq": latest_seq,
                    "next_seq": resp.next_seq,
                    "has_more": resp.has_more,
                }),
                None,
            ))
        }
        ValidatedToolCall::ListRooms => {
            let resp: RoomListResponse = rest
                .get_json(
                    &["api", "v1", "rooms"],
                    &[],
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            let val = serde_json::to_value(resp).map_err(|err| {
                ToolExecError::HubError(DomainError::new(
                    nexus_protocol::ErrorCode::ErrInternal,
                    format!("Failed to serialize list_rooms response: {err}"),
                ))
            })?;
            Ok((val, None))
        }
        ValidatedToolCall::AcquireLock(args) => {
            execute_acquire_lock_with_request_id(
                args,
                rest,
                conn_token,
                ledger,
                req_cancel,
                server_shutdown,
            )
            .await
        }
        ValidatedToolCall::CancelLockWait(args) => {
            let resp: CancelLockWaitResponse = rest
                .delete_json(
                    &["api", "v1", "locks", &args.resource, "wait"],
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            let val = serde_json::to_value(resp).map_err(|err| {
                ToolExecError::HubError(DomainError::new(
                    nexus_protocol::ErrorCode::ErrInternal,
                    format!("Failed to serialize cancel_lock_wait response: {err}"),
                ))
            })?;
            Ok((val, None))
        }
        ValidatedToolCall::RenewLock(args) => {
            let req = RenewLockRequest {
                lease_id: args.lease_id,
                ttl_sec: args.ttl_sec,
            };
            let lock: ResourceLockDto = rest
                .post_json(
                    &["api", "v1", "locks", &args.resource, "renew"],
                    &req,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            // `renew_lock` promotes the lease to `Published (2)` on the hub, so any pending
            // background `stage = published` retry for this lease is no longer needed (`REQ-063 R3`).
            finalizers.cancel_lease(&args.resource, args.lease_id);
            Ok((json!({ "lock": lock }), None))
        }
        ValidatedToolCall::ReleaseLock(args) => {
            let req = ReleaseLockRequest {
                lease_id: args.lease_id,
            };
            let resp: ReleaseLockResponse = rest
                .post_json(
                    &["api", "v1", "locks", &args.resource, "release"],
                    &req,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            if resp.released {
                ledger.clear_released(&args.resource, args.lease_id);
                finalizers.cancel_lease(&args.resource, args.lease_id);
            }
            let val = serde_json::to_value(resp).map_err(|err| {
                ToolExecError::HubError(DomainError::new(
                    nexus_protocol::ErrorCode::ErrInternal,
                    format!("Failed to serialize release_lock response: {err}"),
                ))
            })?;
            Ok((val, None))
        }
        ValidatedToolCall::ListLocks => {
            let resp: LockListResponse = rest
                .get_json(
                    &["api", "v1", "locks"],
                    &[],
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            let val = serde_json::to_value(resp).map_err(|err| {
                ToolExecError::HubError(DomainError::new(
                    nexus_protocol::ErrorCode::ErrInternal,
                    format!("Failed to serialize list_locks response: {err}"),
                ))
            })?;
            Ok((val, None))
        }
        ValidatedToolCall::TransferLeader(args) => {
            let req = TransferLeaderRequest {
                target_type: args.target_type,
                target_id: args.target_id,
                reason: args.reason,
            };
            let room: RoomSummary = rest
                .post_json(
                    &["api", "v1", "rooms", &args.room_id, "leader", "transfer"],
                    &req,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            Ok((json!({ "room": room }), None))
        }
        ValidatedToolCall::ListWorkers => {
            let resp: WorkerListResponse = rest
                .get_json(
                    &["api", "v1", "workers"],
                    &[],
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            let val = serde_json::to_value(resp).map_err(|err| {
                ToolExecError::HubError(DomainError::new(
                    nexus_protocol::ErrorCode::ErrInternal,
                    format!("Failed to serialize list_workers response: {err}"),
                ))
            })?;
            Ok((val, None))
        }
    }
}

/// Executes `acquire_lock` with a fresh per-call `request_id` and `require_delivery_ack = true`
/// (`REQ-057 R1/R2`, `REQ-058 R1/R3`).
///
/// Rolls back via `request_id` both on explicit cancellation AND on ambiguous transport/timeout
/// failures where the hub may have committed the lock before the HTTP response was lost.
async fn execute_acquire_lock_with_request_id(
    args: AcquireLockArgs,
    rest: &HubRestClient,
    conn_token: &SecretToken,
    ledger: &LockDeliveryLedger,
    req_cancel: &CancellationToken,
    server_shutdown: &CancellationToken,
) -> Result<(Value, Option<PendingLockAcquisition>), ToolExecError> {
    if req_cancel.is_cancelled() {
        return Err(ToolExecError::HubError(DomainError::new(
            ErrorCode::ErrStaleConnection,
            "MCP acquire_lock request cancelled prior to hub submission.",
        )));
    }

    let request_id = new_uuid_v7();
    let wait_sec = args.wait_timeout_sec.unwrap_or(DEFAULT_WAIT_TIMEOUT_SEC);
    let http_timeout = Duration::from_secs(wait_sec) + BOUNDED_WAIT_TIMEOUT_MARGIN;
    let resource = args.resource;
    let mut pending = PendingLockAcquisition {
        resource: resource.clone(),
        request_id: request_id.clone(),
        conn_token: conn_token.clone(),
        acquired_lease_id: None,
        expires_at: None,
    };
    let req = AcquireLockRequest {
        reason: args.reason,
        ttl_sec: args.ttl_sec,
        wait_timeout_sec: args.wait_timeout_sec,
        queue_timeout_sec: args.queue_timeout_sec,
        request_id: Some(request_id),
        require_delivery_ack: true,
    };

    let acquire_segments = ["api", "v1", "locks", resource.as_str(), "acquire"];
    let outcome = rest
        .post_json::<AcquireLockRequest, AcquireLockResponse>(
            &acquire_segments,
            &req,
            conn_token,
            http_timeout,
            req_cancel,
        )
        .await;

    if req_cancel.is_cancelled() {
        // Whether `POST /acquire` reached the hub before or after this cancellation, roll back
        // via `request_id` (`rollback_confirmed = true` is safe because `Published` leases are
        // permanently protected on the hub, while shared `Pending`/`Publishing` refs drop cleanly).
        let confirmed = rollback_pending_lock_acquisition(rest, ledger, &pending, true).await;
        if !confirmed {
            server_shutdown.cancel();
        }
        return Err(ToolExecError::HubError(DomainError::new(
            ErrorCode::ErrStaleConnection,
            "MCP acquire_lock request cancelled by client.",
        )));
    }

    let resp = match outcome {
        Ok(resp) => resp,
        Err(err) => {
            // If the HTTP response was lost or timed out after the hub may have committed the
            // lock, roll back via `request_id` even though `req_cancel` was not triggered
            // (`REQ-058 R3`, `REQ-061 R1`).
            if matches!(
                err.code,
                ErrorCode::ErrInternal | ErrorCode::ErrStaleConnection
            ) {
                let confirmed =
                    rollback_pending_lock_acquisition(rest, ledger, &pending, true).await;
                if !confirmed {
                    server_shutdown.cancel();
                }
            }
            return Err(ToolExecError::HubError(err));
        }
    };

    if let AcquireLockResponse::Acquired { ref lock } = resp {
        pending.acquired_lease_id = Some(lock.lease_id);
        pending.expires_at = Some(SystemTime::from(lock.expires_at));
        ledger.register_acquired(&resource, lock.lease_id, &pending.request_id);
    }

    let val = serde_json::to_value(resp).map_err(|err| {
        ToolExecError::HubError(DomainError::new(
            ErrorCode::ErrInternal,
            format!("Failed to serialize acquire_lock response: {err}"),
        ))
    })?;
    Ok((val, Some(pending)))
}
