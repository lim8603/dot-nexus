//! `v0.1` base 10 MCP tool definitions, input validation, and Hub REST dispatch
//! (`interface_contract.md` §4, `ADR-004`, `BR-007`, `TASK-011`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime};

use nexus_protocol::mcp::{McpMilestoneGate, McpToolDefinition};
use nexus_protocol::{
    AcquireLockRequest, AcquireLockResponse, CancelLockWaitResponse, ConfirmLockDeliveryRequest,
    ConfirmLockDeliveryResponse, ConfirmLockStage, CreateMissionTaskRequest, DomainError,
    ErrorCode, LeaderType, LockListResponse, MessageDto, MessageListResponse,
    MissionTaskMutationResponse, MissionTaskStatus, PostMessageRequest, ReleaseLockRequest,
    ReleaseLockResponse, RenewLockRequest, ResourceLockDto, RoomListResponse, RoomSummary,
    SecretToken, ThreadStatus, ThreadSummary, TransferLeaderRequest, UpdateMissionTaskRequest,
    WorkerListResponse, new_uuid_v7,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::McpToolRegistry;
use crate::client::{
    BOUNDED_WAIT_TIMEOUT_MARGIN, DEFAULT_REST_TIMEOUT, HubRestClient, validate_path_segment,
};
use crate::session::{FreshTokenWait, McpSessionHandle, McpSessionState};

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
/// (`REQ-057 R1/R2`, `REQ-058 R1/R3`, `REQ-063 R2/R3`, `REQ-064 R2`).
#[derive(Debug, Clone)]
pub(crate) struct PendingLockAcquisition {
    pub(crate) resource: String,
    pub(crate) request_id: String,
    pub(crate) conn_token: SecretToken,
    pub(crate) acquired_lease_id: Option<u64>,
    /// Conservative local monotonic deadline derived from the hub's authoritative
    /// `remaining_ttl_ms` on `POST /confirm` (`attempt_started + remaining_ttl_ms`, `REQ-064 R2`).
    pub(crate) lease_deadline: Option<tokio::time::Instant>,
    /// Fallback wall-clock expiration from `ResourceLockDto` used ONLY when a legacy/mock confirm
    /// response omits `remaining_ttl_ms`.
    pub(crate) fallback_expires_at: Option<SystemTime>,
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

/// Authoritative outcome of pre-publish hub delivery confirmation (`REQ-059 R3`, `REQ-060 R1/R3`,
/// `REQ-064 R2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConfirmOutcome {
    /// Hub returned HTTP 200 with `confirmed: true` (or no lease needed confirmation), carrying
    /// the conservative local monotonic deadline derived from hub `remaining_ttl_ms`.
    Confirmed {
        lease_deadline: Option<tokio::time::Instant>,
    },
    /// Caller's cancellation token fired while waiting for confirmation.
    Cancelled,
    /// Hub returned HTTP 200 with `confirmed: false` (lease no longer active/owned).
    Rejected,
    /// Confirm REST failed after retries (transport/5xx/lost response; hub may have committed).
    TransportError,
}

/// Per-lease confirmation timestamps returned by [`confirm_many_locks_strict`] (`REQ-063 R2`,
/// `REQ-064 R2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ConfirmedLeaseStamp {
    pub(crate) confirmed_at: tokio::time::Instant,
    pub(crate) lease_deadline: Option<tokio::time::Instant>,
}

/// Aggregated outcome of confirming all acquired leases in a batch frame outside `writer_task`
/// (`REQ-059 R3`, `REQ-060 R1/R3`, `REQ-062 R2`, `REQ-063 R2`, `REQ-064 R2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BatchConfirmOutcome {
    /// Every requested lease in the batch was confirmed (`confirmed: true`) on the hub, carrying
    /// the exact monotonic instant and conservative lease deadline for each individual lease.
    AllConfirmed(HashMap<String, ConfirmedLeaseStamp>),
    /// At least one item was cancelled before/during confirm (no transport error).
    SomeCancelled,
    /// One or more leases returned `confirmed: false` (identified by `request_id`).
    Rejected(HashSet<String>),
    /// At least one confirm call failed with a transport/5xx error after retries.
    TransportError,
}

/// Pre-publish hub confirmation (`stage = publishing`, `POST /api/v1/locks/{resource}/confirm`,
/// `REQ-058 R1/R3`, `REQ-059 R3`, `REQ-060 R1/R2/R3`, `REQ-061 R1/R2`, `REQ-064 R2`): transitions
/// the lease into bounded `Publishing` (`delivery_state = 1`) while keeping `request_id` in
/// `lock_request_refs`, verifying `resp.confirmed == true`, and computing a local monotonic
/// deadline from the hub's authoritative `remaining_ttl_ms`.
pub(crate) async fn confirm_delivered_lock_acquisition(
    rest: &HubRestClient,
    pending: &PendingLockAcquisition,
    req_cancel: &CancellationToken,
) -> ConfirmOutcome {
    let Some(lease_id) = pending.acquired_lease_id else {
        return ConfirmOutcome::Confirmed {
            lease_deadline: None,
        };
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
        let attempt_started = tokio::time::Instant::now();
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
            Ok(resp) if resp.confirmed => {
                let lease_deadline = match resp.remaining_ttl_ms {
                    Some(ms) => Some(attempt_started + Duration::from_millis(ms)),
                    None => pending.fallback_expires_at.map(|wall| {
                        let rem = wall
                            .duration_since(SystemTime::now())
                            .unwrap_or(Duration::ZERO);
                        tokio::time::Instant::now() + rem
                    }),
                };
                return ConfirmOutcome::Confirmed { lease_deadline };
            }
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
/// (`REQ-059 R3`, `REQ-060 R1/R3`, `REQ-064 R2`) so slow hub confirms never stall `writer_task`
/// for other calls.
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
            Ok((rid, ConfirmOutcome::Confirmed { lease_deadline }, completed_at)) => {
                confirmed.insert(
                    rid,
                    ConfirmedLeaseStamp {
                        confirmed_at: completed_at,
                        lease_deadline,
                    },
                );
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

/// Maximum concurrent in-flight `stage = published` finalization HTTP attempts per MCP session
/// (`REQ-063 R3`, `REQ-064 R1`, `REQ-065 R2`). The cap applies strictly to individual active HTTP
/// attempts (never backoff sleep intervals), so retrying leases release their slot immediately
/// after a transient failure and never starve newly published healthy leases.
const MAX_CONCURRENT_PUBLISH_WORKERS: usize = 64;

/// Maximum consecutive fresh (`attempt == 0`) dispatches before guaranteeing a slot for
/// `retry_queue` (`REQ-066 R2`): keeps fresh locks responsive while ensuring retrying leases
/// always receive at least 25% of concurrency capacity and never starve during shutdown drain.
const MAX_CONSECUTIVE_FRESH_BEFORE_RETRY: usize = 3;

/// Bounded capacity of the per-session tombstone set recording `(resource, lease_id)` pairs
/// already finalized via explicit `release_lock` or `renew_lock` (`REQ-064 R4`).
const MAX_SUPERSEDED_LEASE_TOMBSTONES: usize = 4_096;

/// Bounded wait window for a 401-rejected `dnx_c_` token to be replaced by a WS reconnect before
/// terminating an unchanged-token rejection as permanent (`REQ-070 R1`). When a live WS loop is
/// active, `notify_token_unauthorized` drops a half-open socket into `Connecting` immediately so
/// hub-restart recovery continues across the entire 5-second boot grace (up to `lease_deadline`).
const SAME_TOKEN_UNAUTHORIZED_MAX_WAIT: Duration = Duration::from_millis(1_500);

/// Maximum lifetime authentication-recovery rotations allowed per `PublishEntry` (`REQ-071 R2`):
/// covers single (and even back-to-back) hub restarts while preventing a permanently-401 lock
/// entry from repeatedly cycling the shared WS session and disrupting other tools or locks.
const MAX_UNAUTHORIZED_RECOVERIES_PER_ENTRY: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublishEntryState {
    /// Queued in `fresh_queue` or `retry_queue`, ready for the next free attempt slot.
    Ready,
    /// Executing a single HTTP `stage = published` attempt (occupies 1 concurrency slot).
    InFlight,
    /// Waiting for its backoff timer to fire (occupies 0 concurrency slots, `REQ-065 R2`).
    BackingOff,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptOutcome {
    /// Confirmed (`Ok(_)`) or permanent auth/validation failure: remove entry.
    Finished,
    /// Cancelled explicitly (`release_lock`/`renew_lock`/shutdown): remove entry.
    Cancelled,
    /// Transient transport/5xx error: release slot and back off unless expired/cancelled.
    TransientFailure,
    /// Monotonic `lease_deadline` elapsed during wait or HTTP I/O: re-check latest deadline
    /// (in case overlapping re-acquisition extended it) before removing or rescheduling (`REQ-065 R3`).
    DeadlineReached,
}

#[derive(Debug)]
struct PublishEntry {
    task_id: u64,
    pending: PendingLockAcquisition,
    state: PublishEntryState,
    attempt: usize,
    drain_woken: bool,
    cancel: CancellationToken,
    lease_deadline: Option<tokio::time::Instant>,
    /// Last `dnx_c_` token that received HTTP 401 on this entry (`REQ-069 R1`, `REQ-070 R1`):
    /// retries wait for a fresh token instead of immediately hammering the hub with the same
    /// rejected token, while an unchanged token terminates after `SAME_TOKEN_UNAUTHORIZED_MAX_WAIT`.
    last_unauthorized_token: Option<SecretToken>,
    last_unauthorized_since: Option<tokio::time::Instant>,
    /// Lifetime count of HTTP 401 auth-recovery cycles consumed by this entry across token
    /// generations (`REQ-071 R2`): capped at [`MAX_UNAUTHORIZED_RECOVERIES_PER_ENTRY`] so a
    /// persistent REST 401 never repeatedly tears down the shared WS session.
    unauthorized_recoveries: usize,
}

/// Session-scoped coordinator for ALL post-newline `stage = published` finalizations — from the
/// very first attempt through per-attempt bounded-concurrency retries and clean-shutdown draining
/// (`REQ-063 R1/R3`, `REQ-064 R1/R2/R4`, `REQ-065 R2/R3`).
///
/// Guarantees:
/// 1. **Per-attempt concurrency cap & zero starvation (`REQ-064 R1`, `REQ-065 R2`):** At most
///    [`MAX_CONCURRENT_PUBLISH_WORKERS`] (`64`) HTTP attempts run simultaneously. Transient
///    failures immediately release their slot while backing off, and fresh (`attempt == 0`) leases
///    are scheduled ahead of retrying leases so 64 failing leases never starve a healthy 65th lock.
/// 2. **Per-lease deduplication (`REQ-063 R3`):** At most one entry exists per
///    `(resource, lease_id)`; overlapping reacquisitions extend its monotonic `lease_deadline` and
///    refresh `request_id`/`conn_token` without spawning a duplicate attempt.
/// 3. **Immediate & late-registration cancellation (`REQ-064 R4`):** Explicit `release_lock` or
///    `renew_lock` records `(resource, lease_id)` in `superseded_leases` AND cancels any ready,
///    backing-off, or in-flight entry immediately.
/// 4. **End-to-end monotonic clock enforcement (`REQ-064 R2`, `REQ-065 R3`):** Backoff sleep,
///    reconnect token wait, and the HTTP request itself are all bounded by the same hub-derived
///    monotonic `lease_deadline`, re-checked immediately before starting HTTP I/O and upon
///    overlapping deadline extensions.
#[derive(Debug, Default)]
pub(crate) struct PublishFinalizerPool {
    inner: StdMutex<PublishFinalizerInner>,
    drained_notify: tokio::sync::Notify,
    drain_wake: tokio::sync::Notify,
    draining: AtomicBool,
}

#[derive(Debug, Default)]
struct PublishFinalizerInner {
    next_task_id: u64,
    entries: HashMap<(String, u64), PublishEntry>,
    /// Priority queue for brand-new (`attempt == 0`) published leases (`REQ-065 R2`).
    fresh_queue: VecDeque<(String, u64)>,
    /// Fair FIFO round-robin queue for retrying (`attempt >= 1`) leases (`REQ-065 R2`, `REQ-066 R2`).
    retry_queue: VecDeque<(String, u64)>,
    /// Consecutive `fresh_queue` dispatches since the last `retry_queue` dispatch (`REQ-066 R2`).
    fresh_burst_count: usize,
    /// Number of active `PublishEntryState::InFlight` single-attempt tasks (`<= 64`).
    running_count: usize,
    superseded_leases: HashSet<(String, u64)>,
    superseded_order: VecDeque<(String, u64)>,
}

type SpawnAttemptPlan = ((String, u64), u64, usize, CancellationToken);

impl PublishFinalizerPool {
    /// Registers an already-visible lease for immediate `stage = published` finalization and
    /// per-attempt bounded-concurrency retrying until confirmed, rejected, released/renewed,
    /// expired, or session shutdown.
    pub(crate) fn submit(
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
        if stop_token.is_cancelled() {
            return;
        }
        let now = tokio::time::Instant::now();
        if pending.lease_deadline.is_some_and(|dl| now >= dl) {
            return;
        }

        let key = (pending.resource.clone(), lease_id);
        let to_spawn = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());

            // Never start or re-register finalization for a lease already released or promoted to
            // `Published (2)` via `renew_lock` (`REQ-064 R4`).
            if inner.superseded_leases.contains(&key) {
                prune_expired_locked(&mut inner, now);
                return;
            }

            // Apply a newly extended deadline to an existing LIVE (non-cancelled) entry BEFORE
            // running `prune_expired_locked` so overlapping re-acquisition is never cancelled by
            // an older deadline (`REQ-066 R3`). If the existing entry was ALREADY cancelled, do
            // NOT merge into it — replace it below with a fresh `task_id` and cancel token so the
            // retiring worker's `finish_attempt` cannot delete the newly published lease!
            let mut merged_into_live = false;
            if let Some(existing) = inner.entries.get_mut(&key) {
                if !existing.cancel.is_cancelled() {
                    if let Some(new_dl) = pending.lease_deadline {
                        existing.lease_deadline = Some(match existing.lease_deadline {
                            Some(old_dl) => old_dl.max(new_dl),
                            None => new_dl,
                        });
                    }
                    existing.pending.request_id = pending.request_id.clone();
                    if existing.pending.conn_token.expose() != pending.conn_token.expose() {
                        existing.last_unauthorized_token = None;
                        existing.last_unauthorized_since = None;
                    }
                    existing.pending.conn_token = pending.conn_token.clone();
                    existing.pending.lease_deadline = existing.lease_deadline;
                    merged_into_live = true;
                }
            }
            prune_expired_locked(&mut inner, now);
            if merged_into_live {
                return;
            }

            inner.next_task_id = inner.next_task_id.wrapping_add(1);
            let tid = inner.next_task_id;
            let cancel = stop_token.child_token();
            let lease_deadline = pending.lease_deadline;
            let drain_woken = self.draining.load(Ordering::SeqCst);
            inner.entries.insert(
                key.clone(),
                PublishEntry {
                    task_id: tid,
                    pending,
                    state: PublishEntryState::Ready,
                    attempt: 0,
                    drain_woken,
                    cancel,
                    lease_deadline,
                    last_unauthorized_token: None,
                    last_unauthorized_since: None,
                    unauthorized_recoveries: 0,
                },
            );
            inner.fresh_queue.push_back(key);

            pop_ready_up_to_cap_locked(&mut inner, now, &stop_token)
        };

        for (spawn_key, task_id, attempt, entry_cancel) in to_spawn {
            self.spawn_attempt(
                spawn_key,
                task_id,
                attempt,
                entry_cancel,
                Arc::clone(&rest),
                Arc::clone(&session),
                ready_timeout,
                stop_token.clone(),
            );
        }
    }

    /// Registers a batch of already-visible leases for bounded-concurrency `stage = published`
    /// finalization.
    pub(crate) fn submit_many(
        self: &Arc<Self>,
        rest: &Arc<HubRestClient>,
        session: &Arc<McpSessionHandle>,
        ready_timeout: Duration,
        pendings: Vec<PendingLockAcquisition>,
        stop_token: &CancellationToken,
    ) {
        for pending in pendings {
            self.submit(
                Arc::clone(rest),
                Arc::clone(session),
                ready_timeout,
                pending,
                stop_token.clone(),
            );
        }
    }

    /// Executes exactly ONE `stage = published` attempt (occupying 1 slot only for the duration of
    /// this attempt) and enforces the hub-derived monotonic `lease_deadline` across reconnect token
    /// waiting and the HTTP round-trip itself (`REQ-065 R2/R3`).
    #[allow(clippy::too_many_arguments)]
    fn spawn_attempt(
        self: &Arc<Self>,
        key: (String, u64),
        task_id: u64,
        attempt: usize,
        entry_cancel: CancellationToken,
        rest: Arc<HubRestClient>,
        session: Arc<McpSessionHandle>,
        ready_timeout: Duration,
        stop_token: CancellationToken,
    ) {
        let pool = Arc::clone(self);
        let lease_id = key.1;
        let resource = key.0.clone();
        tokio::spawn(async move {
            let outcome = async {
                if entry_cancel.is_cancelled() {
                    return AttemptOutcome::Cancelled;
                }
                let Some((_, fallback_token, initial_deadline)) =
                    pool.snapshot_entry(&key, task_id)
                else {
                    return AttemptOutcome::Cancelled;
                };
                let now = tokio::time::Instant::now();
                let initial_remaining =
                    initial_deadline.map(|dl| dl.saturating_duration_since(now));
                if initial_remaining.is_some_and(|rem| rem.is_zero()) {
                    return AttemptOutcome::DeadlineReached;
                }

                // Step 1: Resolve connection token (always prefer the latest live WS `dnx_c_`
                // token when connected; if a previous attempt received 401 on `stale_tok`, wait
                // for token replacement / WS reconnect instead of immediately resending the same
                // rejected token, `REQ-065 R3`, `REQ-069 R1`, `REQ-070 R1`).
                let conn_token = if let Some((stale_tok, stale_since)) =
                    pool.snapshot_unauthorized_token(&key, task_id)
                {
                    let wait_budget = ready_timeout.min(Duration::from_secs(2));
                    let remaining_same_wait =
                        SAME_TOKEN_UNAUTHORIZED_MAX_WAIT.saturating_sub(stale_since.elapsed());
                    let bounded_wait = initial_remaining
                        .map_or(wait_budget, |rem| wait_budget.min(rem))
                        .min(remaining_same_wait.max(Duration::from_millis(50)));
                    let wait_cancel = entry_cancel.child_token();
                    let wait_outcome = tokio::select! {
                        biased;
                        () = entry_cancel.cancelled() => {
                            wait_cancel.cancel();
                            return AttemptOutcome::Cancelled;
                        }
                        () = sleep_until_opt(initial_deadline), if initial_deadline.is_some() => {
                            wait_cancel.cancel();
                            return AttemptOutcome::DeadlineReached;
                        }
                        res = session.wait_for_fresh_conn_token_after(
                            &stale_tok,
                            bounded_wait,
                            &wait_cancel,
                        ) => res,
                    };
                    match wait_outcome {
                        FreshTokenWait::Fresh(tok) => {
                            pool.clear_unauthorized_token(&key, task_id);
                            tok
                        }
                        FreshTokenWait::ConnectingTimeout => {
                            // Background WS already transitioned to `Connecting` (e.g. hub
                            // restart in progress): release slot and retry within `lease_deadline`.
                            return AttemptOutcome::TransientFailure;
                        }
                        FreshTokenWait::UnchangedTimeout => {
                            if stale_since.elapsed() >= SAME_TOKEN_UNAUTHORIZED_MAX_WAIT {
                                return AttemptOutcome::Finished;
                            }
                            session.notify_token_unauthorized(&stale_tok);
                            return AttemptOutcome::TransientFailure;
                        }
                        FreshTokenWait::FatalOrStopped => return AttemptOutcome::Finished,
                        FreshTokenWait::Cancelled => return AttemptOutcome::Cancelled,
                    }
                } else if attempt == 0 {
                    match session.current_state() {
                        McpSessionState::Connected(active) => active.conn_token,
                        _ => fallback_token,
                    }
                } else {
                    let wait_budget = ready_timeout.min(Duration::from_secs(2));
                    let bounded_wait =
                        initial_remaining.map_or(wait_budget, |rem| wait_budget.min(rem));
                    let wait_cancel = entry_cancel.child_token();
                    let wait_res = tokio::select! {
                        biased;
                        () = entry_cancel.cancelled() => {
                            wait_cancel.cancel();
                            return AttemptOutcome::Cancelled;
                        }
                        () = sleep_until_opt(initial_deadline), if initial_deadline.is_some() => {
                            wait_cancel.cancel();
                            return AttemptOutcome::DeadlineReached;
                        }
                        res = session.wait_for_conn_token(bounded_wait, &wait_cancel) => res,
                    };
                    match wait_res {
                        Ok(tok) => tok,
                        Err(_) => match session.current_state() {
                            McpSessionState::Fatal(_) | McpSessionState::Stopped => {
                                return AttemptOutcome::Finished;
                            }
                            McpSessionState::Connecting | McpSessionState::Connected(_) => {
                                return AttemptOutcome::TransientFailure;
                            }
                        },
                    }
                };

                // Step 2: Re-check cancellation and latest `lease_deadline` right before starting
                // HTTP I/O (`REQ-065 R3`).
                if entry_cancel.is_cancelled() {
                    return AttemptOutcome::Cancelled;
                }
                let Some((request_id, _, current_deadline)) = pool.snapshot_entry(&key, task_id)
                else {
                    return AttemptOutcome::Cancelled;
                };
                let now_http = tokio::time::Instant::now();
                let http_remaining =
                    current_deadline.map(|dl| dl.saturating_duration_since(now_http));
                if http_remaining.is_some_and(|rem| rem.is_zero()) {
                    return AttemptOutcome::DeadlineReached;
                }
                let http_timeout = http_remaining.map_or(CONFIRM_ATTEMPT_TIMEOUT, |rem| {
                    CONFIRM_ATTEMPT_TIMEOUT.min(rem)
                });

                // Step 3: Execute the single HTTP confirmation bounded by BOTH `entry_cancel` AND
                // `current_deadline` so stalled responses release their slot on deadline (`REQ-065 R3`).
                let req = ConfirmLockDeliveryRequest {
                    lease_id,
                    request_id: Some(request_id),
                    stage: ConfirmLockStage::Published,
                };
                let confirm_segments = ["api", "v1", "locks", resource.as_str(), "confirm"];
                let http_cancel = entry_cancel.child_token();
                let http_res = tokio::select! {
                    biased;
                    () = entry_cancel.cancelled() => {
                        http_cancel.cancel();
                        return AttemptOutcome::Cancelled;
                    }
                    () = sleep_until_opt(current_deadline), if current_deadline.is_some() => {
                        http_cancel.cancel();
                        return AttemptOutcome::DeadlineReached;
                    }
                    res = rest.post_json::<ConfirmLockDeliveryRequest, ConfirmLockDeliveryResponse>(
                        &confirm_segments,
                        &req,
                        &conn_token,
                        http_timeout,
                        &http_cancel,
                    ) => res,
                };

                match http_res {
                    Ok(_) => AttemptOutcome::Finished,
                    Err(err) => {
                        tracing::warn!(
                            resource = %resource,
                            lease_id,
                            attempt = attempt + 1,
                            error_code = %err.code.as_str(),
                            error = %err.message,
                            "hub lock publish finalization attempt failed"
                        );
                        match err.code {
                            ErrorCode::ErrValidation | ErrorCode::ErrHumanPrivilegeRequired => {
                                AttemptOutcome::Finished
                            }
                            ErrorCode::ErrUnauthorized => match session.current_state() {
                                McpSessionState::Fatal(_) | McpSessionState::Stopped => {
                                    AttemptOutcome::Finished
                                }
                                McpSessionState::Connecting => {
                                    if pool.begin_unauthorized_recovery(
                                        &key,
                                        task_id,
                                        &conn_token,
                                        true,
                                    ) {
                                        AttemptOutcome::TransientFailure
                                    } else {
                                        tracing::error!(
                                            resource = %resource,
                                            lease_id,
                                            "publish finalization exhausted unauthorized recovery budget; stopping retries"
                                        );
                                        AttemptOutcome::Finished
                                    }
                                }
                                McpSessionState::Connected(active) => {
                                    if active.conn_token.expose() != conn_token.expose() {
                                        // Already superseded by a fresh WS `dnx_c_` token: retry
                                        // without triggering another WS reconnect, bounded by the
                                        // per-entry lifetime recovery budget (`REQ-071 R2`).
                                        if pool.begin_unauthorized_recovery(
                                            &key,
                                            task_id,
                                            &conn_token,
                                            false,
                                        ) {
                                            AttemptOutcome::TransientFailure
                                        } else {
                                            tracing::error!(
                                                resource = %resource,
                                                lease_id,
                                                "publish finalization exhausted unauthorized recovery budget across token rotations; stopping retries"
                                            );
                                            AttemptOutcome::Finished
                                        }
                                    } else if pool.begin_unauthorized_recovery(
                                        &key,
                                        task_id,
                                        &conn_token,
                                        true,
                                    ) {
                                        // Prompt the background WS loop to drop a half-open
                                        // pre-restart socket immediately (`REQ-070 R1`, `REQ-071 R1/R2`)
                                        // ONLY while this entry still has auth-recovery budget.
                                        session.notify_token_unauthorized(&conn_token);
                                        AttemptOutcome::TransientFailure
                                    } else {
                                        tracing::error!(
                                            resource = %resource,
                                            lease_id,
                                            "publish finalization exhausted unauthorized recovery budget; preserving shared WS session and stopping retries"
                                        );
                                        AttemptOutcome::Finished
                                    }
                                }
                            },
                            _ => AttemptOutcome::TransientFailure,
                        }
                    }
                }
            }
            .await;

            pool.finish_attempt(
                &key,
                task_id,
                outcome,
                &rest,
                &session,
                ready_timeout,
                &stop_token,
            );
        });
    }

    /// Schedules a lightweight, zero-slot backoff wake for a `BackingOff` entry (`REQ-065 R2/R3`).
    #[allow(clippy::too_many_arguments)]
    fn schedule_retry_wake(
        self: &Arc<Self>,
        key: (String, u64),
        task_id: u64,
        backoff: Duration,
        entry_cancel: CancellationToken,
        rest: Arc<HubRestClient>,
        session: Arc<McpSessionHandle>,
        ready_timeout: Duration,
        stop_token: CancellationToken,
    ) {
        let pool = Arc::clone(self);
        tokio::spawn(async move {
            let next_retry_at = tokio::time::Instant::now() + backoff;
            loop {
                if entry_cancel.is_cancelled() || stop_token.is_cancelled() {
                    pool.remove_backing_off_entry(&key, task_id);
                    return;
                }
                let Some((current_deadline, already_drain_woken)) =
                    pool.snapshot_backoff_entry(&key, task_id)
                else {
                    return;
                };
                let now = tokio::time::Instant::now();
                if current_deadline.is_some_and(|dl| now >= dl) {
                    pool.remove_backing_off_entry(&key, task_id);
                    return;
                }
                if now >= next_retry_at {
                    break;
                }

                let drain_notified = pool.drain_wake.notified();
                let woke_by_drain = tokio::select! {
                    biased;
                    () = entry_cancel.cancelled() => {
                        pool.remove_backing_off_entry(&key, task_id);
                        return;
                    }
                    () = sleep_until_opt(current_deadline), if current_deadline.is_some() => {
                        // Re-check latest deadline in case overlapping re-acquisition extended it
                        // (`REQ-065 R3`).
                        continue;
                    }
                    () = drain_notified, if !already_drain_woken => true,
                    () = tokio::time::sleep_until(next_retry_at) => false,
                };
                if woke_by_drain {
                    pool.mark_drain_woken(&key, task_id);
                    break;
                }
                break;
            }

            pool.promote_backoff_to_ready(
                &key,
                task_id,
                &rest,
                &session,
                ready_timeout,
                &stop_token,
            );
        });
    }

    /// Cancels and removes any ready, backing-off, or in-flight `stage = published` finalization
    /// for `(resource, lease_id)` AND records a session tombstone so any late post-write
    /// submission cannot start retries after explicit `release_lock` or `renew_lock` (`REQ-063 R3`,
    /// `REQ-064 R4`).
    pub(crate) fn cancel_lease(&self, resource: &str, lease_id: u64) {
        let key = (resource.to_owned(), lease_id);
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if inner.superseded_leases.insert(key.clone()) {
            inner.superseded_order.push_back(key.clone());
            while inner.superseded_order.len() > MAX_SUPERSEDED_LEASE_TOMBSTONES {
                if let Some(evicted) = inner.superseded_order.pop_front() {
                    inner.superseded_leases.remove(&evicted);
                }
            }
        }
        if let Some(entry) = inner.entries.remove(&key) {
            entry.cancel.cancel();
            if inner.entries.is_empty() && inner.running_count == 0 {
                self.drained_notify.notify_waiters();
            }
        }
    }

    /// Waits up to `timeout` for ALL ready, backing-off, AND in-flight `stage = published`
    /// finalizations to complete before tearing down the hub WS session on shutdown (`REQ-063 R1`,
    /// `REQ-064 R1`, `REQ-065 R2`).
    pub(crate) async fn wait_until_drained(&self, timeout: Duration) {
        self.draining.store(true, Ordering::SeqCst);
        self.drain_wake.notify_waiters();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.drained_notify.notified();
            {
                let mut inner = self
                    .inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                prune_expired_locked(&mut inner, tokio::time::Instant::now());
                if inner.entries.is_empty() && inner.running_count == 0 {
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

    fn snapshot_entry(
        &self,
        key: &(String, u64),
        task_id: u64,
    ) -> Option<(String, SecretToken, Option<tokio::time::Instant>)> {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner
            .entries
            .get(key)
            .filter(|e| e.task_id == task_id)
            .map(|e| {
                (
                    e.pending.request_id.clone(),
                    e.pending.conn_token.clone(),
                    e.lease_deadline,
                )
            })
    }

    fn snapshot_backoff_entry(
        &self,
        key: &(String, u64),
        task_id: u64,
    ) -> Option<(Option<tokio::time::Instant>, bool)> {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner
            .entries
            .get(key)
            .filter(|e| e.task_id == task_id && e.state == PublishEntryState::BackingOff)
            .map(|e| (e.lease_deadline, e.drain_woken))
    }

    fn mark_drain_woken(&self, key: &(String, u64), task_id: u64) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(entry) = inner.entries.get_mut(key).filter(|e| e.task_id == task_id) {
            entry.drain_woken = true;
        }
    }

    fn snapshot_unauthorized_token(
        &self,
        key: &(String, u64),
        task_id: u64,
    ) -> Option<(SecretToken, tokio::time::Instant)> {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner
            .entries
            .get(key)
            .filter(|e| e.task_id == task_id)
            .and_then(|e| {
                Some((
                    e.last_unauthorized_token.clone()?,
                    e.last_unauthorized_since?,
                ))
            })
    }

    /// Consumes one lifetime auth-recovery budget unit for this entry (`REQ-070 R1`, `REQ-071 R2`).
    /// Returns `false` once [`MAX_UNAUTHORIZED_RECOVERIES_PER_ENTRY`] is exhausted so persistent
    /// REST 401s stop retrying and NEVER keep cycling the shared WS session.
    fn begin_unauthorized_recovery(
        &self,
        key: &(String, u64),
        task_id: u64,
        conn_token: &SecretToken,
        wait_for_rotation: bool,
    ) -> bool {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(entry) = inner.entries.get_mut(key).filter(|e| e.task_id == task_id) else {
            return false;
        };
        if entry.unauthorized_recoveries >= MAX_UNAUTHORIZED_RECOVERIES_PER_ENTRY {
            return false;
        }
        entry.unauthorized_recoveries = entry.unauthorized_recoveries.saturating_add(1);
        if wait_for_rotation {
            let same = entry
                .last_unauthorized_token
                .as_ref()
                .is_some_and(|prev| prev.expose() == conn_token.expose());
            if !same {
                entry.last_unauthorized_token = Some(conn_token.clone());
                entry.last_unauthorized_since = Some(tokio::time::Instant::now());
            }
        } else {
            entry.last_unauthorized_token = None;
            entry.last_unauthorized_since = None;
        }
        true
    }

    fn clear_unauthorized_token(&self, key: &(String, u64), task_id: u64) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(entry) = inner.entries.get_mut(key).filter(|e| e.task_id == task_id) {
            entry.last_unauthorized_token = None;
            entry.last_unauthorized_since = None;
        }
    }

    fn remove_backing_off_entry(&self, key: &(String, u64), task_id: u64) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let matches = inner
            .entries
            .get(key)
            .is_some_and(|e| e.task_id == task_id && e.state == PublishEntryState::BackingOff);
        if matches {
            if let Some(entry) = inner.entries.remove(key) {
                entry.cancel.cancel();
            }
            if inner.entries.is_empty() && inner.running_count == 0 {
                self.drained_notify.notify_waiters();
            }
        }
    }

    fn promote_backoff_to_ready(
        self: &Arc<Self>,
        key: &(String, u64),
        task_id: u64,
        rest: &Arc<HubRestClient>,
        session: &Arc<McpSessionHandle>,
        ready_timeout: Duration,
        stop_token: &CancellationToken,
    ) {
        let to_spawn =
            {
                let mut inner = self
                    .inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let now = tokio::time::Instant::now();
                prune_expired_locked(&mut inner, now);

                let should_requeue = inner.entries.get(key).is_some_and(|e| {
                    e.task_id == task_id
                        && e.state == PublishEntryState::BackingOff
                        && !e.cancel.is_cancelled()
                        && !stop_token.is_cancelled()
                        && !e.lease_deadline.is_some_and(|dl| now >= dl)
                });

                if should_requeue {
                    if let Some(entry) = inner.entries.get_mut(key) {
                        entry.state = PublishEntryState::Ready;
                    }
                    inner.retry_queue.push_back(key.clone());
                } else if inner.entries.get(key).is_some_and(|e| {
                    e.task_id == task_id && e.state == PublishEntryState::BackingOff
                }) {
                    if let Some(entry) = inner.entries.remove(key) {
                        entry.cancel.cancel();
                    }
                }

                let spawns = pop_ready_up_to_cap_locked(&mut inner, now, stop_token);
                if inner.entries.is_empty() && inner.running_count == 0 {
                    self.drained_notify.notify_waiters();
                }
                spawns
            };

        for (spawn_key, spawn_tid, spawn_attempt, spawn_cancel) in to_spawn {
            self.spawn_attempt(
                spawn_key,
                spawn_tid,
                spawn_attempt,
                spawn_cancel,
                Arc::clone(rest),
                Arc::clone(session),
                ready_timeout,
                stop_token.clone(),
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_attempt(
        self: &Arc<Self>,
        key: &(String, u64),
        task_id: u64,
        outcome: AttemptOutcome,
        rest: &Arc<HubRestClient>,
        session: &Arc<McpSessionHandle>,
        ready_timeout: Duration,
        stop_token: &CancellationToken,
    ) {
        let (schedule_backoff, to_spawn) = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            inner.running_count = inner.running_count.saturating_sub(1);
            let now = tokio::time::Instant::now();
            let mut backoff_plan: Option<(Duration, CancellationToken)> = None;

            let matches = inner.entries.get(key).is_some_and(|e| e.task_id == task_id);
            if matches {
                match outcome {
                    AttemptOutcome::Finished | AttemptOutcome::Cancelled => {
                        if let Some(entry) = inner.entries.remove(key) {
                            entry.cancel.cancel();
                        }
                    }
                    AttemptOutcome::TransientFailure | AttemptOutcome::DeadlineReached => {
                        // Always re-check the LATEST `lease_deadline` under the lock so an
                        // overlapping re-acquisition that extended the lease is respected
                        // (`REQ-065 R3`).
                        let still_valid = inner.entries.get(key).is_some_and(|e| {
                            !e.cancel.is_cancelled()
                                && !stop_token.is_cancelled()
                                && !e.lease_deadline.is_some_and(|dl| now >= dl)
                        });
                        if !still_valid {
                            if let Some(entry) = inner.entries.remove(key) {
                                entry.cancel.cancel();
                            }
                        } else if matches!(outcome, AttemptOutcome::DeadlineReached) {
                            // Extended after old deadline fired: re-queue immediately without
                            // burning a backoff interval (`REQ-065 R3`).
                            if let Some(entry) = inner.entries.get_mut(key) {
                                entry.state = PublishEntryState::Ready;
                            }
                            inner.retry_queue.push_back(key.clone());
                        } else if let Some(entry) = inner.entries.get_mut(key) {
                            entry.attempt = entry.attempt.saturating_add(1);
                            entry.state = PublishEntryState::BackingOff;
                            let backoff = publish_retry_backoff(entry.attempt);
                            backoff_plan = Some((backoff, entry.cancel.clone()));
                        }
                    }
                }
            }

            prune_expired_locked(&mut inner, now);
            let spawns = pop_ready_up_to_cap_locked(&mut inner, now, stop_token);
            if inner.entries.is_empty() && inner.running_count == 0 {
                self.drained_notify.notify_waiters();
            }
            (backoff_plan, spawns)
        };

        if let Some((backoff, entry_cancel)) = schedule_backoff {
            self.schedule_retry_wake(
                key.clone(),
                task_id,
                backoff,
                entry_cancel,
                Arc::clone(rest),
                Arc::clone(session),
                ready_timeout,
                stop_token.clone(),
            );
        }

        for (spawn_key, spawn_tid, spawn_attempt, spawn_cancel) in to_spawn {
            self.spawn_attempt(
                spawn_key,
                spawn_tid,
                spawn_attempt,
                spawn_cancel,
                Arc::clone(rest),
                Arc::clone(session),
                ready_timeout,
                stop_token.clone(),
            );
        }
    }
}

fn publish_retry_backoff(attempt: usize) -> Duration {
    match attempt {
        1 => Duration::from_millis(100),
        2 => Duration::from_millis(200),
        3 => Duration::from_millis(250),
        4 => Duration::from_millis(500),
        _ => Duration::from_millis(1_000),
    }
}

fn prune_expired_locked(inner: &mut PublishFinalizerInner, now: tokio::time::Instant) {
    let mut expired_non_inflight = Vec::new();
    for (key, entry) in &inner.entries {
        if entry.lease_deadline.is_some_and(|dl| now >= dl) {
            entry.cancel.cancel();
            if entry.state != PublishEntryState::InFlight {
                expired_non_inflight.push(key.clone());
            }
        }
    }
    for key in expired_non_inflight {
        inner.entries.remove(&key);
    }
}

fn pop_ready_up_to_cap_locked(
    inner: &mut PublishFinalizerInner,
    now: tokio::time::Instant,
    stop_token: &CancellationToken,
) -> Vec<SpawnAttemptPlan> {
    let mut plans = Vec::new();
    if stop_token.is_cancelled() {
        return plans;
    }
    while inner.running_count < MAX_CONCURRENT_PUBLISH_WORKERS {
        let (from_fresh, next_key) = if inner.fresh_burst_count
            >= MAX_CONSECUTIVE_FRESH_BEFORE_RETRY
            && !inner.retry_queue.is_empty()
        {
            (false, inner.retry_queue.pop_front())
        } else if let Some(k) = inner.fresh_queue.pop_front() {
            (true, Some(k))
        } else {
            (false, inner.retry_queue.pop_front())
        };
        let Some(next_key) = next_key else {
            break;
        };
        let should_drop = match inner.entries.get(&next_key) {
            None => true,
            Some(entry) if entry.state != PublishEntryState::Ready => false,
            Some(entry)
                if entry.cancel.is_cancelled()
                    || entry.lease_deadline.is_some_and(|dl| now >= dl) =>
            {
                true
            }
            Some(_) => false,
        };
        if should_drop {
            if let Some(entry) = inner.entries.get(&next_key) {
                if entry.state == PublishEntryState::Ready {
                    entry.cancel.cancel();
                    inner.entries.remove(&next_key);
                }
            }
            continue;
        }
        if let Some(entry) = inner.entries.get_mut(&next_key) {
            if entry.state != PublishEntryState::Ready {
                continue;
            }
            entry.state = PublishEntryState::InFlight;
            inner.running_count = inner.running_count.saturating_add(1);
            if from_fresh {
                inner.fresh_burst_count = inner.fresh_burst_count.saturating_add(1);
            } else {
                inner.fresh_burst_count = 0;
            }
            plans.push((next_key, entry.task_id, entry.attempt, entry.cancel.clone()));
        }
    }
    plans
}

async fn sleep_until_opt(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(dl) => tokio::time::sleep_until(dl).await,
        None => std::future::pending::<()>().await,
    }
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
    build_tool_registry(McpMilestoneGate::V0_1Base)
}

pub(crate) fn build_tool_registry(gate: McpMilestoneGate) -> Result<McpToolRegistry, DomainError> {
    let mut registry = McpToolRegistry::new(gate);
    for def in v0_1_base_tool_definitions() {
        registry.register(def)?;
    }
    if gate >= McpMilestoneGate::V0_1Threads {
        registry.register(McpToolDefinition {
            name: "list_threads".to_owned(),
            description: "List Parallel Ask threads and visible participant progress.".to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "room_id": { "type": "string", "minLength": 1, "maxLength": 64, "pattern": SLUG_JSON_PATTERN },
                    "status": { "type": "string", "enum": [
                        "open", "planning", "awaiting_approval", "executing", "summarizing",
                        "paused", "completed", "budget_exhausted", "timed_out", "cancelled"
                    ] }
                },
                "required": ["room_id"],
                "additionalProperties": false
            }),
        })?;
        registry.register(McpToolDefinition {
            name: "read_thread".to_owned(),
            description: "Read a thread question and replies visible to this worker.".to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": { "thread_id": { "type": "string", "minLength": 1 } },
                "required": ["thread_id"],
                "additionalProperties": false
            }),
        })?;
    }
    if gate >= McpMilestoneGate::V0_2MissionTasks {
        registry.register(McpToolDefinition {
            name: "upsert_mission_task".to_owned(),
            description: "Create or edit a checklist task as the mission moderator. A done report requires a successful run for the current task revision.".to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "thread_id": { "type": "string", "minLength": 1 },
                    "task_id": { "type": "string", "minLength": 1 },
                    "title": { "type": "string", "minLength": 1, "maxLength": MAX_POST_BODY_BYTES },
                    "description": { "type": "string", "maxLength": MAX_POST_BODY_BYTES },
                    "assignee_worker_id": { "type": ["string", "null"] },
                    "status": { "type": "string", "enum": ["todo", "in_progress", "done", "blocked", "cancelled"] },
                    "result_message_id": { "type": ["string", "null"] },
                    "completed_run_id": { "type": "string", "minLength": 1 }
                },
                "required": ["thread_id", "title"],
                "additionalProperties": false
            }),
        })?;
    }
    if gate >= McpMilestoneGate::V0_2Orchestration {
        registry.register(McpToolDefinition {
            name: "conclude_thread".to_owned(),
            description: "Submit the structured conclusion of a summarizing mission or debate as its moderator.".to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "thread_id": { "type": "string", "minLength": 1 },
                    "summary_md": { "type": "string", "minLength": 1, "maxLength": MAX_POST_BODY_BYTES },
                    "consensus_md": { "type": "string", "maxLength": MAX_POST_BODY_BYTES },
                    "conclusion_md": { "type": "string", "minLength": 1, "maxLength": MAX_POST_BODY_BYTES }
                },
                "required": ["thread_id", "summary_md", "conclusion_md"],
                "additionalProperties": false
            }),
        })?;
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
pub(crate) struct ListThreadsArgs {
    room_id: String,
    status: Option<ThreadStatus>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadThreadArgs {
    thread_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UpsertMissionTaskArgs {
    thread_id: String,
    task_id: Option<String>,
    title: String,
    description: Option<String>,
    #[serde(default, deserialize_with = "explicit_nullable_field")]
    assignee_worker_id: Option<Option<String>>,
    status: Option<MissionTaskStatus>,
    #[serde(default, deserialize_with = "explicit_nullable_field")]
    result_message_id: Option<Option<String>>,
    completed_run_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ConcludeThreadArgs {
    thread_id: String,
    summary_md: String,
    consensus_md: Option<String>,
    conclusion_md: String,
}

fn explicit_nullable_field<'de, D, T>(input: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(input).map(Some)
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
        "list_threads" => {
            let args: ListThreadsArgs = parse_args(raw_args)?;
            validate_slug_param("room_id", &args.room_id)?;
            Ok(ValidatedToolCall::ListThreads(args))
        }
        "read_thread" => {
            let args: ReadThreadArgs = parse_args(raw_args)?;
            validate_path_segment(&args.thread_id)
                .map_err(|err| ToolExecError::InvalidParams(err.message))?;
            Ok(ValidatedToolCall::ReadThread(args.thread_id))
        }
        "upsert_mission_task" => {
            let args: UpsertMissionTaskArgs = parse_args(raw_args)?;
            validate_path_segment(&args.thread_id)
                .map_err(|err| ToolExecError::InvalidParams(err.message))?;
            if args.task_id.is_none()
                && (args
                    .status
                    .is_some_and(|status| status != MissionTaskStatus::Todo)
                    || args.result_message_id.is_some()
                    || args.completed_run_id.is_some())
            {
                return Err(ToolExecError::InvalidParams(
                    "Execution fields require an existing task_id.".to_owned(),
                ));
            }
            Ok(ValidatedToolCall::UpsertMissionTask(args))
        }
        "conclude_thread" => {
            let args: ConcludeThreadArgs = parse_args(raw_args)?;
            validate_path_segment(&args.thread_id)
                .map_err(|err| ToolExecError::InvalidParams(err.message))?;
            for (name, text) in [
                ("summary_md", Some(&args.summary_md)),
                ("conclusion_md", Some(&args.conclusion_md)),
                ("consensus_md", args.consensus_md.as_ref()),
            ] {
                if text.is_some_and(|text| text.len() > MAX_POST_BODY_BYTES) {
                    return Err(ToolExecError::InvalidParams(format!(
                        "'{name}' exceeds maximum length of {MAX_POST_BODY_BYTES} bytes."
                    )));
                }
            }
            if args.summary_md.trim().is_empty() || args.conclusion_md.trim().is_empty() {
                return Err(ToolExecError::InvalidParams(
                    "'summary_md' and 'conclusion_md' must not be empty.".to_owned(),
                ));
            }
            Ok(ValidatedToolCall::ConcludeThread(args))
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
    ListThreads(ListThreadsArgs),
    ReadThread(String),
    UpsertMissionTask(UpsertMissionTaskArgs),
    ConcludeThread(ConcludeThreadArgs),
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
        ValidatedToolCall::ListThreads(args) => {
            let status = json!(args.status);
            let query: Vec<_> = status
                .as_str()
                .map(|status| ("status", status.to_owned()))
                .into_iter()
                .collect();
            let result = rest
                .get_json(
                    &["api", "v1", "rooms", &args.room_id, "threads"],
                    &query,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            Ok((result, None))
        }
        ValidatedToolCall::ReadThread(thread_id) => {
            let result = rest
                .get_json(
                    &["api", "v1", "threads", &thread_id],
                    &[],
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            Ok((result, None))
        }
        ValidatedToolCall::UpsertMissionTask(args) => {
            let path = ["api", "v1", "threads", &args.thread_id, "tasks"];
            let response: MissionTaskMutationResponse = if let Some(task_id) = args.task_id {
                let request = UpdateMissionTaskRequest {
                    task_id,
                    title: Some(args.title),
                    description: args.description,
                    assignee_worker_id: args.assignee_worker_id,
                    seq: None,
                    status: args.status,
                    result_message_id: args.result_message_id,
                    completed_run_id: args.completed_run_id,
                };
                rest.patch_json(
                    &path,
                    &request,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
            } else {
                let request = CreateMissionTaskRequest {
                    title: args.title,
                    description: args.description.unwrap_or_default(),
                    assignee_worker_id: args.assignee_worker_id.flatten(),
                    seq: None,
                };
                rest.post_json(
                    &path,
                    &request,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
            }
            .map_err(ToolExecError::HubError)?;
            Ok((json!(response), None))
        }
        ValidatedToolCall::ConcludeThread(args) => {
            let mut body = json!({
                "summary_md": args.summary_md,
                "conclusion_md": args.conclusion_md,
            });
            if let Some(consensus) = args.consensus_md {
                body["consensus_md"] = json!(consensus);
            }
            let thread: ThreadSummary = rest
                .post_json(
                    &["api", "v1", "threads", &args.thread_id, "conclude"],
                    &body,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    req_cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            let conclusion_message_id = thread
                .debate
                .as_ref()
                .and_then(|info| info.conclusion_message_id.clone());
            Ok((
                json!({ "thread": thread, "conclusion_message_id": conclusion_message_id }),
                None,
            ))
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
        lease_deadline: None,
        fallback_expires_at: None,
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
        pending.fallback_expires_at = Some(SystemTime::from(lock.expires_at));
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn req066_r3_cancelled_inflight_entry_is_replaced_not_merged_and_survives_old_finish() {
        // Real production-path regression (`REQ-066 R3`, `REQ-067 R3`):
        // Exercises actual `PublishFinalizerPool::submit`, `prune_expired_locked`,
        // `spawn_attempt`, `finish_attempt`, and `wait_until_drained` against a local mock HTTP
        // server.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock confirm server");
        let addr = listener.local_addr().expect("mock addr");

        let old_arrived = Arc::new(tokio::sync::Notify::new());
        let release_old = Arc::new(tokio::sync::Notify::new());
        let old_hits = Arc::new(AtomicUsize::new(0));
        let new_hits = Arc::new(AtomicUsize::new(0));
        let new_confirmed = Arc::new(AtomicBool::new(false));

        let old_arr_c = Arc::clone(&old_arrived);
        let rel_old_c = Arc::clone(&release_old);
        let old_hits_c = Arc::clone(&old_hits);
        let new_hits_c = Arc::clone(&new_hits);
        let new_conf_c = Arc::clone(&new_confirmed);
        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let old_arr_i = Arc::clone(&old_arr_c);
                let rel_old_i = Arc::clone(&rel_old_c);
                let old_hits_i = Arc::clone(&old_hits_c);
                let new_hits_i = Arc::clone(&new_hits_c);
                let new_conf_i = Arc::clone(&new_conf_c);
                tokio::spawn(async move {
                    let mut head = Vec::with_capacity(1024);
                    let mut byte = [0u8; 1];
                    while head.len() < 8192 {
                        match stream.read(&mut byte).await {
                            Ok(0) | Err(_) => return,
                            Ok(_) => {
                                head.push(byte[0]);
                                if head.ends_with(b"\r\n\r\n") {
                                    break;
                                }
                            }
                        }
                    }
                    let head_str = String::from_utf8_lossy(&head);
                    let content_len: usize = head_str
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            if k.eq_ignore_ascii_case("content-length") {
                                v.trim().parse().ok()
                            } else {
                                None
                            }
                        })
                        .unwrap_or(0);
                    let mut body = vec![0u8; content_len];
                    if content_len > 0 && stream.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    let body_str = String::from_utf8_lossy(&body);

                    if body_str.contains("\"req-old\"") {
                        old_hits_i.fetch_add(1, Ordering::SeqCst);
                        old_arr_i.notify_waiters();
                        let _ = tokio::time::timeout(Duration::from_secs(5), rel_old_i.notified())
                            .await;
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                        let _ = stream.shutdown().await;
                        return;
                    }

                    if body_str.contains("\"req-new\"") {
                        new_hits_i.fetch_add(1, Ordering::SeqCst);
                        let resp_body = r#"{"confirmed":true,"remaining_ttl_ms":300000}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                            resp_body.len()
                        );
                        if stream.write_all(resp.as_bytes()).await.is_ok() {
                            new_conf_i.store(true, Ordering::SeqCst);
                        }
                        let _ = stream.shutdown().await;
                    }
                });
            }
        });

        let rest = Arc::new(
            HubRestClient::try_new(&format!("http://{addr}"), true, None, None)
                .expect("rest client"),
        );
        let session = Arc::new(McpSessionHandle::for_test_connected(SecretToken::from(
            "dnx_c_test".to_owned(),
        )));
        let pool = Arc::new(PublishFinalizerPool::default());
        let stop_token = CancellationToken::new();
        let key = ("res-r66-r3".to_owned(), 42_u64);

        // 1. Submit the first acquisition through the real production `pool.submit` and wait until
        //    its spawned worker is actively `InFlight` against the mock HTTP server.
        let now = tokio::time::Instant::now();
        let old_pending = PendingLockAcquisition {
            resource: key.0.clone(),
            request_id: "req-old".to_owned(),
            conn_token: SecretToken::from("dnx_c_old".to_owned()),
            acquired_lease_id: Some(key.1),
            lease_deadline: Some(now + Duration::from_secs(5)),
            fallback_expires_at: None,
        };
        pool.submit(
            Arc::clone(&rest),
            Arc::clone(&session),
            Duration::from_secs(2),
            old_pending,
            stop_token.clone(),
        );
        tokio::time::timeout(Duration::from_secs(5), old_arrived.notified())
            .await
            .expect("req-old must reach mock confirm server and enter InFlight");

        // 2. Expire the in-flight `req-old` entry and invoke production `prune_expired_locked`,
        //    leaving the cancelled `InFlight` entry (`task_id == 1`) in `entries` before the
        //    retiring worker runs `finish_attempt`.
        let old_task_id = {
            let mut inner = pool.inner.lock().unwrap();
            let entry = inner
                .entries
                .get_mut(&key)
                .expect("req-old entry must exist");
            assert_eq!(entry.state, PublishEntryState::InFlight);
            let expired = tokio::time::Instant::now()
                .checked_sub(Duration::from_millis(5))
                .unwrap_or_else(tokio::time::Instant::now);
            entry.lease_deadline = Some(expired);
            entry.pending.lease_deadline = Some(expired);
            let tid = entry.task_id;
            prune_expired_locked(&mut inner, tokio::time::Instant::now());
            assert!(
                inner.entries.get(&key).unwrap().cancel.is_cancelled(),
                "prune_expired_locked must cancel expired InFlight entry"
            );
            tid
        };

        // 3. Immediately (without yielding to the retiring worker yet) call production
        //    `pool.submit` for the newly re-acquired lease (`req-new`, 300s TTL): it MUST replace
        //    the cancelled entry with a fresh `task_id` and non-cancelled token rather than
        //    merging into the dead entry.
        let new_deadline = tokio::time::Instant::now() + Duration::from_secs(300);
        let new_pending = PendingLockAcquisition {
            resource: key.0.clone(),
            request_id: "req-new".to_owned(),
            conn_token: SecretToken::from("dnx_c_new".to_owned()),
            acquired_lease_id: Some(key.1),
            lease_deadline: Some(new_deadline),
            fallback_expires_at: None,
        };
        pool.submit(
            Arc::clone(&rest),
            Arc::clone(&session),
            Duration::from_secs(2),
            new_pending,
            stop_token.clone(),
        );

        {
            let inner = pool.inner.lock().unwrap();
            let replacement = inner
                .entries
                .get(&key)
                .expect("replacement entry must exist immediately after submit");
            assert_ne!(
                replacement.task_id, old_task_id,
                "cancelled InFlight entry MUST be replaced with a new task_id"
            );
            assert!(
                !replacement.cancel.is_cancelled(),
                "replacement entry MUST have a fresh live cancel token"
            );
            assert_eq!(replacement.pending.request_id, "req-new");
            assert_eq!(replacement.lease_deadline, Some(new_deadline));
        }

        // 4. Release the stalled `req-old` HTTP handler so the retiring worker executes real
        //    `finish_attempt(old_task_id, Cancelled)` concurrently while `req-new` executes its
        //    real HTTP finalization and drains cleanly.
        release_old.notify_waiters();
        pool.wait_until_drained(Duration::from_secs(5)).await;

        assert!(
            old_hits.load(Ordering::SeqCst) >= 1,
            "req-old must have executed its first attempt"
        );
        assert_eq!(
            new_hits.load(Ordering::SeqCst),
            1,
            "replacement req-new MUST execute its own published confirmation via production pool"
        );
        assert!(
            new_confirmed.load(Ordering::SeqCst),
            "replacement req-new MUST complete 200 OK finalization and survive old worker finish_attempt"
        );
        assert!(
            pool.inner.lock().unwrap().entries.is_empty(),
            "pool entries must be empty after clean drain"
        );

        server_task.abort();
    }

    #[test]
    fn req068_r2_weighted_fair_scheduler_dispatches_retry_every_three_fresh_under_saturation() {
        // Deterministic scheduler-level regression (`REQ-066 R2`, `REQ-068 R2`):
        // Saturates all 64 worker slots, queues BOTH `fresh_queue` (12 items) and `retry_queue`
        // (4 items) simultaneously, then frees one slot at a time and calls production
        // `pop_ready_up_to_cap_locked`, asserting exact 3:1 fresh-to-retry dispatch order.
        let now = tokio::time::Instant::now();
        let deadline = now + Duration::from_secs(300);
        let stop_token = CancellationToken::new();
        let mut inner = PublishFinalizerInner {
            running_count: MAX_CONCURRENT_PUBLISH_WORKERS,
            ..PublishFinalizerInner::default()
        };

        for idx in 0..12_u64 {
            let key = (format!("fresh-{idx:02}"), 100 + idx);
            inner.next_task_id += 1;
            let tid = inner.next_task_id;
            inner.entries.insert(
                key.clone(),
                PublishEntry {
                    task_id: tid,
                    pending: PendingLockAcquisition {
                        resource: key.0.clone(),
                        request_id: format!("req-fresh-{idx:02}"),
                        conn_token: SecretToken::from("dnx_c_test".to_owned()),
                        acquired_lease_id: Some(key.1),
                        lease_deadline: Some(deadline),
                        fallback_expires_at: None,
                    },
                    state: PublishEntryState::Ready,
                    attempt: 0,
                    drain_woken: false,
                    cancel: stop_token.child_token(),
                    lease_deadline: Some(deadline),
                    last_unauthorized_token: None,
                    last_unauthorized_since: None,
                    unauthorized_recoveries: 0,
                },
            );
            inner.fresh_queue.push_back(key);
        }

        for idx in 0..4_u64 {
            let key = (format!("retry-{idx:02}"), 200 + idx);
            inner.next_task_id += 1;
            let tid = inner.next_task_id;
            inner.entries.insert(
                key.clone(),
                PublishEntry {
                    task_id: tid,
                    pending: PendingLockAcquisition {
                        resource: key.0.clone(),
                        request_id: format!("req-retry-{idx:02}"),
                        conn_token: SecretToken::from("dnx_c_test".to_owned()),
                        acquired_lease_id: Some(key.1),
                        lease_deadline: Some(deadline),
                        fallback_expires_at: None,
                    },
                    state: PublishEntryState::Ready,
                    attempt: 1,
                    drain_woken: false,
                    cancel: stop_token.child_token(),
                    lease_deadline: Some(deadline),
                    last_unauthorized_token: None,
                    last_unauthorized_since: None,
                    unauthorized_recoveries: 0,
                },
            );
            inner.retry_queue.push_back(key);
        }

        // While all 64 slots remain occupied, scheduler must dispatch nothing.
        assert!(pop_ready_up_to_cap_locked(&mut inner, now, &stop_token).is_empty());
        assert_eq!(inner.fresh_queue.len(), 12);
        assert_eq!(inner.retry_queue.len(), 4);

        // Free 1 slot at a time while both queues hold live entries -> MUST follow exact 3:1 order!
        let mut dispatched_kinds = Vec::with_capacity(16);
        for _ in 0..16 {
            inner.running_count = MAX_CONCURRENT_PUBLISH_WORKERS - 1;
            let plans = pop_ready_up_to_cap_locked(&mut inner, now, &stop_token);
            assert_eq!(plans.len(), 1);
            let ((res, _), _, attempt, _) = &plans[0];
            if res.starts_with("retry-") {
                assert_eq!(*attempt, 1);
                dispatched_kinds.push("retry");
            } else {
                assert_eq!(*attempt, 0);
                dispatched_kinds.push("fresh");
            }
        }

        assert_eq!(
            dispatched_kinds,
            vec![
                "fresh", "fresh", "fresh", "retry", "fresh", "fresh", "fresh", "retry", "fresh",
                "fresh", "fresh", "retry", "fresh", "fresh", "fresh", "retry",
            ],
            "weighted fair scheduler MUST guarantee a retry_queue slot after every 3 fresh_queue dispatches"
        );
    }

    #[tokio::test]
    async fn req069_r1_authoritative_same_token_401_terminates_without_infinite_retry() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock 401 server");
        let addr = listener.local_addr().expect("mock addr");
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_c = Arc::clone(&hits);
        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let hits_i = Arc::clone(&hits_c);
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let _ = stream.read(&mut buf).await;
                    hits_i.fetch_add(1, Ordering::SeqCst);
                    let body = r#"{"error":{"code":"ERR_UNAUTHORIZED","message":"rejected"}}"#;
                    let resp = format!(
                        "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        let rest = Arc::new(
            HubRestClient::try_new(&format!("http://{addr}"), true, None, None)
                .expect("rest client"),
        );
        let same_tok = SecretToken::from("dnx_c_same_rejected".to_owned());
        let session = Arc::new(McpSessionHandle::for_test_connected(same_tok.clone()));
        let pool = Arc::new(PublishFinalizerPool::default());
        let stop_token = CancellationToken::new();

        pool.submit(
            Arc::clone(&rest),
            Arc::clone(&session),
            Duration::from_secs(2),
            PendingLockAcquisition {
                resource: "res-r69-401".to_owned(),
                request_id: "req-r69-401".to_owned(),
                conn_token: same_tok,
                acquired_lease_id: Some(77),
                lease_deadline: Some(tokio::time::Instant::now() + Duration::from_secs(300)),
                fallback_expires_at: None,
            },
            stop_token,
        );

        let t0 = tokio::time::Instant::now();
        pool.wait_until_drained(Duration::from_secs(4)).await;
        let elapsed = t0.elapsed();
        assert!(
            pool.inner.lock().unwrap().entries.is_empty(),
            "unchanged-token 401 without session token replacement must terminate cleanly after bounded wait (elapsed={elapsed:?})"
        );
        assert!(
            elapsed >= Duration::from_millis(1_300) && elapsed < Duration::from_secs(3),
            "unchanged-token 401 must wait the bounded SAME_TOKEN_UNAUTHORIZED_MAX_WAIT window before terminating (elapsed={elapsed:?})"
        );
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "same-token 401 must wait for token replacement rather than hammering the hub with duplicate stale-token requests"
        );
        server_task.abort();
    }
}
