//! Shared resource lock, monotonic Fencing Token (`lease_id`), server-side FIFO waiter queue,
//! atomic promotion, TTL/disconnect/restart recovery, and bounded wait service
//! (`ADR-004`, `BR-004`, `US-003`, `TASK-006`, `REQ-034 R1~R3`, `REQ-035 R1~R2`, `REQ-036 R1`,
//! `interface_contract.md` §2.4 & §2.6).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, Utc};
use nexus_protocol::{
    AcquireLockRequest, AcquireLockResponse, CancelLockWaitResponse, ConfirmLockDeliveryRequest,
    ConfirmLockDeliveryResponse, ConfirmLockStage, DomainError, ErrorCode, LockListResponse,
    LockWaiterDto, MessageDto, ReleaseLockRequest, ReleaseLockResponse, RenewLockRequest,
    ResourceLockDto, SenderType, new_uuid_v7,
};
use rusqlite::{OptionalExtension, Transaction, params};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::domain::auth::validate_worker_id;
use crate::domain::mention::validate_slug;
use crate::domain::model::{
    ActorContext, DEFAULT_LOCK_PUBLISHING_GRACE_SEC, DEFAULT_LOCK_QUEUE_TIMEOUT_SEC,
    DEFAULT_LOCK_TTL_SEC, DEFAULT_LOCK_WAIT_TIMEOUT_SEC, DEFAULT_ROOM_ID, DomainEvent,
    LOCK_SWEEP_INTERVAL_SEC, MAX_LOCK_QUEUE_TIMEOUT_SEC, MAX_LOCK_REASON_BYTES, MAX_LOCK_TTL_SEC,
    MAX_LOCK_WAIT_TIMEOUT_SEC, MIN_LOCK_QUEUE_TIMEOUT_SEC, MIN_LOCK_TTL_SEC,
};
use crate::infra::store::{HubStore, format_utc_ts};
use crate::ports::{Clock, EventPublisher};

/// Maximum accepted UTF-8 byte length for caller-provided lock `request_id` (`REQ-057 R1`).
const MAX_LOCK_REQUEST_ID_BYTES: usize = 128;
/// Retention TTL for per-request lock cancellation tombstones (`15` minutes, `REQ-057 R1`).
const LOCK_CANCELLED_REQUEST_TTL_SEC: i64 = 900;
/// `locks.delivery_state`: acquired/promoted with `require_delivery_ack = true`, pre-publish confirm not yet called.
const DELIVERY_STATE_PENDING: i64 = 0;
/// `locks.delivery_state`: pre-publish `confirm(stage="publishing")` committed; bounded by `publish_grace_until`.
const DELIVERY_STATE_PUBLISHING: i64 = 1;
/// `locks.delivery_state`: response published (`confirm(stage="published")`, `renew`, or `require_delivery_ack = false`).
const DELIVERY_STATE_PUBLISHED: i64 = 2;

#[derive(Debug)]
struct NotifierEntry {
    notify: Arc<Notify>,
    active_waiters: usize,
}

/// Shared per-resource `tokio::sync::Notify` registry allowing bounded-wait callers to wake
/// immediately upon atomic FIFO promotion, cancellation, expiry, or disconnect (`ADR-004`).
///
/// Entries are strictly scoped to live bounded-wait subscriptions via RAII [`LockNotifierGuard`]
/// (`REQ-035 R2`): when the last waiter for a resource exits (promotion, timeout, error, cancel,
/// or dropped future), the entry is removed immediately while keeping concurrent waiters and
/// in-flight notifications free of lost wakeups.
#[derive(Debug, Clone, Default)]
pub(crate) struct LockNotifierRegistry {
    notifiers: Arc<StdMutex<HashMap<String, NotifierEntry>>>,
}

/// RAII subscription guard retaining a resource's `Notify` entry for the duration of a single
/// bounded-wait loop (`REQ-035 R2`).
pub(crate) struct LockNotifierGuard {
    registry: LockNotifierRegistry,
    resource_name: String,
    notify: Arc<Notify>,
}

impl LockNotifierGuard {
    /// Returns the shared `Notify` handle for this waiter's resource.
    pub(crate) fn notify(&self) -> &Notify {
        &self.notify
    }
}

impl Drop for LockNotifierGuard {
    fn drop(&mut self) {
        let mut guard = self
            .registry
            .notifiers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let should_remove = guard.get_mut(&self.resource_name).is_some_and(|entry| {
            if Arc::ptr_eq(&entry.notify, &self.notify) {
                entry.active_waiters = entry.active_waiters.saturating_sub(1);
                entry.active_waiters == 0
            } else {
                false
            }
        });
        if should_remove {
            guard.remove(&self.resource_name);
            if guard.is_empty() && guard.capacity() > 64 {
                guard.shrink_to_fit();
            }
        }
    }
}

impl LockNotifierRegistry {
    /// Registers an active bounded-wait subscription for `resource_name` and returns an RAII
    /// guard that reclaims the entry once the last active waiter for that resource exits.
    pub(crate) fn subscribe(&self, resource_name: &str) -> LockNotifierGuard {
        let notify = {
            let mut guard = self
                .notifiers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(entry) = guard.get_mut(resource_name) {
                entry.active_waiters = entry.active_waiters.saturating_add(1);
                Arc::clone(&entry.notify)
            } else {
                let created = Arc::new(Notify::new());
                guard.insert(
                    resource_name.to_owned(),
                    NotifierEntry {
                        notify: Arc::clone(&created),
                        active_waiters: 1,
                    },
                );
                created
            }
        };
        LockNotifierGuard {
            registry: self.clone(),
            resource_name: resource_name.to_owned(),
            notify,
        }
    }

    /// Wakes all bounded-wait tasks currently subscribed to any resource in `resources`.
    pub(crate) fn notify_resources<'a>(&self, resources: impl IntoIterator<Item = &'a str>) {
        let targets: Vec<Arc<Notify>> = {
            let guard = self
                .notifiers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            resources
                .into_iter()
                .filter_map(|res| guard.get(res).map(|entry| Arc::clone(&entry.notify)))
                .collect()
        };
        for notify in targets {
            notify.notify_waiters();
        }
    }

    /// Returns the number of distinct resources currently tracked with >= 1 active waiter.
    pub(crate) fn active_resource_count(&self) -> usize {
        self.notifiers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }
}

/// Summary of mutations committed during an expiry sweep (`ADR-004`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LockSweepReport {
    /// Expired `lock_waiters` rows removed.
    pub expired_waiters: usize,
    /// Disconnected/stale `lock_waiters` pruned during promotion checks.
    pub pruned_disconnected_waiters: usize,
    /// Queued waiters pruned during promotion because they entered a gated mission
    /// `Planning`/`AwaitingApproval` phase (`REQ-034 R3`, `R5`).
    pub pruned_plan_blocked_waiters: usize,
    /// Expired `locks` rows removed.
    pub expired_locks: usize,
    /// Active FIFO waiters atomically promoted to lock owners.
    pub promoted_waiters: usize,
}

impl LockSweepReport {
    /// Returns `true` if any lock or waiter row changed during the sweep.
    #[must_use]
    pub const fn any_changed(self) -> bool {
        self.expired_waiters > 0
            || self.pruned_disconnected_waiters > 0
            || self.pruned_plan_blocked_waiters > 0
            || self.expired_locks > 0
            || self.promoted_waiters > 0
    }
}

/// Service coordinating exclusive resource locks, Fencing Tokens (`lease_id`), and FIFO promotion.
#[derive(Clone)]
pub struct LockService {
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
    notifiers: LockNotifierRegistry,
    publishing_grace_sec: u64,
}

impl LockService {
    /// Creates a new `LockService` with the default publishing grace period (`5s`, `REQ-061 R2`).
    #[must_use]
    pub fn new(
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
    ) -> Self {
        Self::with_publishing_grace_sec(store, clock, events, DEFAULT_LOCK_PUBLISHING_GRACE_SEC)
    }

    /// Creates a new `LockService` with an explicit grace period (in seconds, clamped to `>= 1`)
    /// for reclaiming unfinalized `Publishing` (`delivery_state = 1`) locks (`REQ-061 R2`).
    #[must_use]
    pub fn with_publishing_grace_sec(
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
        publishing_grace_sec: u64,
    ) -> Self {
        Self {
            store,
            clock,
            events,
            notifiers: LockNotifierRegistry::default(),
            publishing_grace_sec: publishing_grace_sec.max(1),
        }
    }

    /// Returns the configured grace window (seconds) before a disconnected `Publishing` lock
    /// is reclaimed by the expiry sweeper (`REQ-061 R2`, `REQ-062 R1`).
    #[must_use]
    pub const fn publishing_grace_sec(&self) -> u64 {
        self.publishing_grace_sec
    }

    /// Returns a reference to the backing `HubStore`.
    #[must_use]
    pub fn store(&self) -> &Arc<HubStore> {
        &self.store
    }

    /// Returns a reference to the injected `Clock`.
    #[must_use]
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Returns a reference to the injected `EventPublisher`.
    #[must_use]
    pub fn events(&self) -> &Arc<dyn EventPublisher> {
        &self.events
    }

    /// Returns a clone of the shared per-resource notifier registry so `AuthService` can wake
    /// bounded-wait callers immediately when a worker disconnects or is kicked.
    #[must_use]
    pub(crate) fn notifier_registry(&self) -> LockNotifierRegistry {
        self.notifiers.clone()
    }

    /// Returns the number of distinct resources currently holding an active bounded-wait
    /// notifier entry (`REQ-035 R2`). Always drops to `0` once all bounded waits finish.
    #[must_use]
    pub fn active_wait_notifier_count(&self) -> usize {
        self.notifiers.active_resource_count()
    }

    /// Spawns the 1-second background lock/waiter expiry sweeper (`ADR-004` §Decision #1).
    #[must_use]
    pub fn spawn_expiry_sweeper(&self, shutdown: CancellationToken) -> tokio::task::JoinHandle<()> {
        let svc = self.clone();
        tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(StdDuration::from_secs(LOCK_SWEEP_INTERVAL_SEC));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Skip immediate first tick so first sweep fires after 1 second (boot recovery ran at startup).
            interval.tick().await;
            loop {
                tokio::select! {
                    biased;
                    () = shutdown.cancelled() => return,
                    _ = interval.tick() => {
                        if let Err(err) = svc.sweep_expired().await {
                            tracing::warn!(error = %err, "background lock expiry sweep failed");
                        }
                    }
                }
            }
        })
    }

    /// Runs a single atomic `BEGIN IMMEDIATE` expiry sweep: reads `Clock::now_utc` inside the
    /// serialized writer transaction (`REQ-034 R1`), removes expired waiters, expires stale locks,
    /// atomically promotes the head eligible active FIFO waiter for each vacated resource, records
    /// persistent `lock_leases` transitions & system events, and publishes domain events.
    pub async fn sweep_expired(&self) -> Result<LockSweepReport, DomainError> {
        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let notifiers_post = self.notifiers.clone();

        let bundle = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);
                    let mut side_effects = TxSideEffects::default();
                    let report = sweep_expired_in_tx(tx, now, &now_str, &mut side_effects)?;
                    let snapshot = if report.any_changed() {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };
                    Ok((report, snapshot, side_effects))
                },
                move |(report, snapshot, side_effects)| {
                    commit_post_effects(
                        &events_post,
                        &notifiers_post,
                        snapshot.as_ref(),
                        side_effects,
                    );
                    if report.any_changed() {
                        tracing::debug!(
                            expired_waiters = report.expired_waiters,
                            pruned_waiters = report.pruned_disconnected_waiters,
                            pruned_plan_waiters = report.pruned_plan_blocked_waiters,
                            expired_locks = report.expired_locks,
                            promoted_waiters = report.promoted_waiters,
                            "lock expiry sweep committed"
                        );
                    }
                },
            )
            .await?;

        Ok(bundle.0)
    }

    /// Lists all active shared resource locks and FIFO queue waiters after running a lazy expiry
    /// sweep inside the serialized transaction (`GET /api/v1/locks`, `ADR-004`).
    pub async fn list_locks(&self, _actor: &ActorContext) -> Result<LockListResponse, DomainError> {
        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let notifiers_post = self.notifiers.clone();

        let (snapshot, _, _) = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);
                    let mut side_effects = TxSideEffects::default();
                    let report = sweep_expired_in_tx(tx, now, &now_str, &mut side_effects)?;
                    let snapshot = if report.any_changed() {
                        bump_and_query_lock_snapshot_in_tx(tx, &now_str)?
                    } else {
                        query_lock_snapshot_in_tx(tx)?
                    };
                    Ok((snapshot, report, side_effects))
                },
                move |(snapshot, report, side_effects)| {
                    let publish_snap = report.any_changed().then_some(snapshot);
                    commit_post_effects(&events_post, &notifiers_post, publish_snap, side_effects);
                },
            )
            .await?;

        Ok(snapshot)
    }

    /// Acquires (or idempotently renews / queues for) a named shared resource lock using server-
    /// derived worker identity (`POST /api/v1/locks/{resource}/acquire`, `ADR-004`, `BR-004`).
    pub async fn acquire_lock(
        &self,
        actor: &ActorContext,
        resource: &str,
        req: AcquireLockRequest,
    ) -> Result<AcquireLockResponse, DomainError> {
        self.acquire_lock_with_cancel(actor, resource, req, None)
            .await
    }

    /// Acquires a named shared resource lock with an optional connection cancellation token so
    /// bounded wait aborts immediately if the worker's WebSocket session is disconnected or kicked.
    pub async fn acquire_lock_with_cancel(
        &self,
        actor: &ActorContext,
        resource: &str,
        req: AcquireLockRequest,
        connection_cancel: Option<CancellationToken>,
    ) -> Result<AcquireLockResponse, DomainError> {
        let (worker_id, connection_id, conn_epoch) = require_worker_actor(actor)?;
        validate_lock_resource_name(resource)?;
        let reason_opt = match req.reason.as_deref() {
            Some(raw) => Some(validate_lock_reason(raw)?),
            None => None,
        };
        let ttl_sec = validate_ttl_sec(req.ttl_sec.unwrap_or(DEFAULT_LOCK_TTL_SEC))?;
        let queue_timeout_sec = validate_queue_timeout_sec(
            req.queue_timeout_sec
                .unwrap_or(DEFAULT_LOCK_QUEUE_TIMEOUT_SEC),
        )?;
        let wait_timeout_sec = validate_wait_timeout_sec(
            req.wait_timeout_sec
                .unwrap_or(DEFAULT_LOCK_WAIT_TIMEOUT_SEC),
        )?;
        let request_id_opt = match req.request_id.as_deref() {
            Some(raw) => Some(validate_lock_request_id(raw)?),
            None => None,
        };
        let require_delivery_ack = req.require_delivery_ack;

        let initial = self
            .try_acquire_once(
                worker_id,
                connection_id,
                conn_epoch,
                resource,
                reason_opt,
                ttl_sec,
                queue_timeout_sec,
                request_id_opt.as_deref(),
                require_delivery_ack,
            )
            .await?;

        match initial {
            AcquireLockResponse::Acquired { lock } => {
                return Ok(AcquireLockResponse::Acquired { lock });
            }
            queued @ AcquireLockResponse::Queued { .. } if wait_timeout_sec == 0 => {
                return Ok(queued);
            }
            AcquireLockResponse::Queued { .. } => {}
        }

        let wait_deadline = tokio::time::Instant::now() + StdDuration::from_secs(wait_timeout_sec);
        let notifier = self.notifiers.subscribe(resource);

        loop {
            // Register notification BEFORE inspecting SQLite so no concurrent promotion/cancel
            // can slip between our DB read and waiting (lost-wakeup prevention).
            let notified = notifier.notify().notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let current_queued = match self
                .inspect_wait_state(
                    worker_id,
                    connection_id,
                    conn_epoch,
                    resource,
                    request_id_opt.as_deref(),
                )
                .await?
            {
                WaitInspectOutcome::Promoted(lock) => {
                    return Ok(AcquireLockResponse::Acquired { lock });
                }
                WaitInspectOutcome::StillQueued {
                    position,
                    owner,
                    expires_at,
                } => AcquireLockResponse::Queued {
                    position,
                    owner,
                    expires_at,
                },
                WaitInspectOutcome::Removed => {
                    return Err(DomainError::not_found(format!(
                        "Lock wait entry for resource '{resource}' was cancelled or expired before acquisition."
                    )));
                }
            };

            // Guard against a cancelled token spinning in `select!` if cancellation was signalled
            // externally before the SQLite disconnect transaction became visible.
            if connection_cancel
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
            {
                return Err(DomainError::new(
                    ErrorCode::ErrStaleConnection,
                    "Worker connection was cancelled while waiting for resource lock.",
                ));
            }

            let now_instant = tokio::time::Instant::now();
            if now_instant >= wait_deadline {
                return Ok(current_queued);
            }
            let remaining = wait_deadline.saturating_duration_since(now_instant);
            let sleep_dur = remaining.min(StdDuration::from_secs(LOCK_SWEEP_INTERVAL_SEC));

            match &connection_cancel {
                Some(cancel) => {
                    tokio::select! {
                        biased;
                        () = cancel.cancelled() => {
                            // Loop once more so `inspect_wait_state` can report promotion if it
                            // committed just before cancellation, or `409 ERR_STALE_CONNECTION`.
                        }
                        () = notified => {}
                        () = tokio::time::sleep(sleep_dur) => {}
                    }
                }
                None => {
                    tokio::select! {
                        biased;
                        () = notified => {}
                        () = tokio::time::sleep(sleep_dur) => {}
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn try_acquire_once(
        &self,
        worker_id: &str,
        connection_id: &str,
        conn_epoch: u64,
        resource: &str,
        reason_opt: Option<String>,
        ttl_sec: u64,
        queue_timeout_sec: u64,
        request_id: Option<&str>,
        require_delivery_ack: bool,
    ) -> Result<AcquireLockResponse, DomainError> {
        let worker_id_owned = worker_id.to_owned();
        let conn_id_owned = connection_id.to_owned();
        let resource_owned = resource.to_owned();
        let request_id_owned = request_id.map(str::to_owned);
        let ttl_i64 = i64::try_from(ttl_sec).unwrap_or(DEFAULT_LOCK_TTL_SEC as i64);
        let queue_timeout_i64 =
            i64::try_from(queue_timeout_sec).unwrap_or(DEFAULT_LOCK_QUEUE_TIMEOUT_SEC as i64);

        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let notifiers_post = self.notifiers.clone();

        let tx_res = self
            .store
            .write_with_post_commit(
                move |tx| {
                    // Read authoritative clock INSIDE `BEGIN IMMEDIATE` (`REQ-034 R1`).
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);
                    let mut side_effects = TxSideEffects::default();
                    let sweep = sweep_expired_in_tx(tx, now, &now_str, &mut side_effects)?;
                    let mut changed = sweep.any_changed();

                    let outcome: Result<AcquireLockResponse, DomainError> =
                        match (|| -> Result<BusinessCheck<AcquireLockResponse>, DomainError> {
                            if let BusinessCheck::Rejected(err) = verify_worker_connection_in_tx(
                                tx,
                                &worker_id_owned,
                                &conn_id_owned,
                                conn_epoch,
                            )? {
                                return Ok(BusinessCheck::Rejected(err));
                            }

                            if let Some(rid) = request_id_owned.as_deref() {
                                if is_request_cancelled_in_tx(
                                    tx,
                                    &worker_id_owned,
                                    &resource_owned,
                                    rid,
                                    &now_str,
                                )? {
                                    return Ok(BusinessCheck::Rejected(DomainError::not_found(
                                        format!(
                                            "Lock acquire request '{rid}' for resource '{resource_owned}' was already cancelled."
                                        ),
                                    )));
                                }
                            }

                            if is_worker_plan_locked_in_tx(tx, &worker_id_owned)? {
                                // Also remove any pre-existing waiter entry for this resource so a
                                // worker entering Planning/AwaitingApproval cannot stay queued (`REQ-034 R3`).
                                let pruned = tx
                                    .execute(
                                        "DELETE FROM lock_waiters
                                         WHERE resource_name = ?1 AND worker_id = ?2",
                                        params![resource_owned, worker_id_owned],
                                    )
                                    .map_err(map_sqlite_err)?;
                                if pruned > 0 {
                                    changed = true;
                                    side_effects
                                        .notify_resources
                                        .insert(resource_owned.clone());
                                }
                                return Ok(BusinessCheck::Rejected(DomainError::new(
                                    ErrorCode::ErrPlanLocked,
                                    "Lock acquisition is blocked by a mission in Planning or AwaitingApproval.",
                                )));
                            }

                            if let Some(existing) = query_lock_by_resource_in_tx(tx, &resource_owned)?
                            {
                                if existing.owner_worker_id == worker_id_owned {
                                    // Idempotent renewal preserving the existing Fencing Token (`lease_id`, `ADR-004`).
                                    let new_expires = now + Duration::seconds(ttl_i64);
                                    let new_expires_str = format_utc_ts(new_expires);
                                    let next_reason = reason_opt
                                        .clone()
                                        .unwrap_or_else(|| existing.reason.clone());
                                    tx.execute(
                                        "UPDATE locks
                                         SET owner_connection_id = ?1,
                                             reason = ?2,
                                             ttl_sec = ?3,
                                             expires_at = ?4,
                                             updated_at = ?5,
                                             delivery_confirmed = CASE WHEN ?6 = 0 THEN 1 ELSE delivery_confirmed END,
                                             delivery_state = CASE WHEN ?6 = 0 THEN 2 ELSE delivery_state END,
                                             publish_grace_until = CASE WHEN ?6 = 0 THEN NULL ELSE publish_grace_until END
                                         WHERE resource_name = ?7",
                                        params![
                                            conn_id_owned,
                                            next_reason,
                                            ttl_i64,
                                            new_expires_str,
                                            now_str,
                                            i64::from(require_delivery_ack),
                                            resource_owned
                                        ],
                                    )
                                    .map_err(map_sqlite_err)?;
                                    if !require_delivery_ack {
                                        tx.execute(
                                            "DELETE FROM lock_request_refs WHERE resource_name = ?1",
                                            params![resource_owned],
                                        )
                                        .map_err(map_sqlite_err)?;
                                    } else if let Some(rid) = request_id_owned.as_deref() {
                                        // Register this overlapping re-acquisition's `request_id`
                                        // whenever the lease is not yet `Published` (`delivery_state < 2`,
                                        // i.e., `Pending` OR `Publishing`) so a delayed rollback of an
                                        // earlier request cannot release a lease still held by this
                                        // concurrent call (`REQ-059 R1`, `REQ-061 R1`).
                                        let not_yet_published: bool = tx
                                            .query_row(
                                                "SELECT delivery_state < 2
                                                 FROM locks
                                                 WHERE resource_name = ?1",
                                                params![resource_owned],
                                                |r| r.get::<_, i64>(0).map(|v| v != 0),
                                            )
                                            .optional()
                                            .map_err(map_sqlite_err)?
                                            .unwrap_or(false);
                                        if not_yet_published {
                                            let lease_i64 =
                                                i64::try_from(existing.lease_id).unwrap_or(i64::MAX);
                                            tx.execute(
                                                "INSERT OR IGNORE INTO lock_request_refs (
                                                     resource_name, lease_id, request_id
                                                 ) VALUES (?1, ?2, ?3)",
                                                params![resource_owned, lease_i64, rid],
                                            )
                                            .map_err(map_sqlite_err)?;
                                        }
                                    }
                                    changed = true;
                                    return Ok(BusinessCheck::Allowed(
                                        AcquireLockResponse::Acquired {
                                            lock: ResourceLockDto {
                                                resource_name: existing.resource_name,
                                                owner_worker_id: existing.owner_worker_id,
                                                lease_id: existing.lease_id,
                                                reason: next_reason,
                                                acquired_at: existing.acquired_at,
                                                expires_at: new_expires,
                                            },
                                        },
                                    ));
                                }

                                // Another worker owns the lock: preserve existing queue position or enqueue at tail.
                                let queued = enqueue_or_preserve_waiter_in_tx(
                                    tx,
                                    &resource_owned,
                                    &worker_id_owned,
                                    &conn_id_owned,
                                    reason_opt.as_deref().unwrap_or(""),
                                    ttl_i64,
                                    now,
                                    &now_str,
                                    queue_timeout_i64,
                                    request_id_owned.as_deref(),
                                    require_delivery_ack,
                                )?;
                                if queued.inserted {
                                    changed = true;
                                }
                                return Ok(BusinessCheck::Allowed(AcquireLockResponse::Queued {
                                    position: queued.position,
                                    owner: existing,
                                    expires_at: queued.expires_at,
                                }));
                            }

                            // No active owner exists; double-check no eligible waiter was left behind so
                            // a fresh caller can never jump ahead of an existing FIFO waiter (`BR-004`).
                            let has_waiter: bool = tx
                                .query_row(
                                    "SELECT EXISTS(SELECT 1 FROM lock_waiters WHERE resource_name = ?1)",
                                    params![resource_owned],
                                    |row| row.get::<_, i64>(0).map(|v| v != 0),
                                )
                                .map_err(map_sqlite_err)?;
                            if has_waiter {
                                let promo = promote_head_waiter_counting_in_tx(
                                    tx,
                                    &resource_owned,
                                    now,
                                    &now_str,
                                    &mut side_effects,
                                )?;
                                if promo.any_pruned() || promo.promoted.is_some() {
                                    changed = true;
                                }
                                if let Some(promoted) = promo.promoted {
                                    if promoted.worker_id == worker_id_owned {
                                        return Ok(BusinessCheck::Allowed(
                                            AcquireLockResponse::Acquired {
                                                lock: promoted.lock,
                                            },
                                        ));
                                    }
                                    let queued = enqueue_or_preserve_waiter_in_tx(
                                        tx,
                                        &resource_owned,
                                        &worker_id_owned,
                                        &conn_id_owned,
                                        reason_opt.as_deref().unwrap_or(""),
                                        ttl_i64,
                                        now,
                                        &now_str,
                                        queue_timeout_i64,
                                        request_id_owned.as_deref(),
                                        require_delivery_ack,
                                    )?;
                                    return Ok(BusinessCheck::Allowed(
                                        AcquireLockResponse::Queued {
                                            position: queued.position,
                                            owner: promoted.lock,
                                            expires_at: queued.expires_at,
                                        },
                                    ));
                                }
                            }

                            // Resource is free and queue is empty: grant immediately with fresh `lease_id`.
                            let lease_id = allocate_lease_id_in_tx(tx, &now_str)?;
                            let expires_at = now + Duration::seconds(ttl_i64);
                            let expires_str = format_utc_ts(expires_at);
                            let reason_str = reason_opt.unwrap_or_default();
                            insert_active_lock_and_lease_in_tx(
                                tx,
                                &resource_owned,
                                lease_id,
                                &worker_id_owned,
                                &conn_id_owned,
                                &reason_str,
                                ttl_i64,
                                &now_str,
                                &expires_str,
                                request_id_owned.as_deref(),
                                !require_delivery_ack,
                            )?;
                            changed = true;
                            Ok(BusinessCheck::Allowed(AcquireLockResponse::Acquired {
                                lock: ResourceLockDto {
                                    resource_name: resource_owned,
                                    owner_worker_id: worker_id_owned,
                                    lease_id,
                                    reason: reason_str,
                                    acquired_at: now,
                                    expires_at,
                                },
                            }))
                        })()? {
                            BusinessCheck::Allowed(resp) => Ok(resp),
                            BusinessCheck::Rejected(err) => Err(err),
                        };

                    let snapshot = if changed {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };
                    Ok(TxCommitEnvelope {
                        outcome,
                        snapshot,
                        side_effects,
                    })
                },
                move |env| {
                    commit_post_effects(
                        &events_post,
                        &notifiers_post,
                        env.snapshot.as_ref(),
                        &env.side_effects,
                    );
                },
            )
            .await?;

        tx_res.outcome
    }

    async fn inspect_wait_state(
        &self,
        worker_id: &str,
        connection_id: &str,
        conn_epoch: u64,
        resource: &str,
        request_id: Option<&str>,
    ) -> Result<WaitInspectOutcome, DomainError> {
        let worker_id_owned = worker_id.to_owned();
        let conn_id_owned = connection_id.to_owned();
        let resource_owned = resource.to_owned();
        let request_id_owned = request_id.map(str::to_owned);

        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let notifiers_post = self.notifiers.clone();

        let tx_res = self
            .store
            .write_with_post_commit(
                move |tx| {
                    // Read authoritative clock INSIDE `BEGIN IMMEDIATE` (`REQ-034 R1`).
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);
                    let mut side_effects = TxSideEffects::default();
                    let sweep = sweep_expired_in_tx(tx, now, &now_str, &mut side_effects)?;
                    let mut changed = sweep.any_changed();

                    let outcome: Result<WaitInspectOutcome, DomainError> =
                        match (|| -> Result<BusinessCheck<WaitInspectOutcome>, DomainError> {
                            if let BusinessCheck::Rejected(err) = verify_worker_connection_in_tx(
                                tx,
                                &worker_id_owned,
                                &conn_id_owned,
                                conn_epoch,
                            )? {
                                return Ok(BusinessCheck::Rejected(err));
                            }

                            if let Some(rid) = request_id_owned.as_deref() {
                                if is_request_cancelled_in_tx(
                                    tx,
                                    &worker_id_owned,
                                    &resource_owned,
                                    rid,
                                    &now_str,
                                )? {
                                    return Ok(BusinessCheck::Allowed(WaitInspectOutcome::Removed));
                                }
                            }

                            // Promotion eligibility (including the gated mission
                            // `Planning`/`AwaitingApproval` ban) is enforced atomically at the
                            // promotion commit point (`promote_head_waiter_counting_in_tx`).
                            // Once ownership has already committed while the worker was eligible,
                            // `locks`, `lock_leases`, `ReleaseLockResponse`, and
                            // `DomainEvent::LockPromoted` all reflect this worker as the active
                            // owner; therefore we MUST check ownership first and return
                            // `Promoted(lock)` even if the worker subsequently started a planning
                            // run before this inspection executed (`REQ-035 R1`).
                            let current_lock = query_lock_by_resource_in_tx(tx, &resource_owned)?;
                            let other_owner_lock = match current_lock {
                                Some(lock) if lock.owner_worker_id == worker_id_owned => {
                                    return Ok(BusinessCheck::Allowed(
                                        WaitInspectOutcome::Promoted(lock),
                                    ));
                                }
                                other => other,
                            };

                            // Still not the active owner: if the waiting worker entered a gated
                            // mission `Planning`/`AwaitingApproval` phase, purge any remaining wait
                            // entry and abort bounded wait with `409 ERR_PLAN_LOCKED`
                            // (`REQ-034 R3`, `REQ-035 R1`, `R5`).
                            if is_worker_plan_locked_in_tx(tx, &worker_id_owned)? {
                                let pruned = tx
                                    .execute(
                                        "DELETE FROM lock_waiters
                                         WHERE resource_name = ?1 AND worker_id = ?2",
                                        params![resource_owned, worker_id_owned],
                                    )
                                    .map_err(map_sqlite_err)?;
                                if pruned > 0 {
                                    changed = true;
                                    side_effects
                                        .notify_resources
                                        .insert(resource_owned.clone());
                                }
                                return Ok(BusinessCheck::Rejected(DomainError::new(
                                    ErrorCode::ErrPlanLocked,
                                    "Lock wait aborted because worker entered a gated mission Planning or AwaitingApproval phase.",
                                )));
                            }

                            if let Some(lock) = other_owner_lock {
                                if let Some((seq, exp_str)) = tx
                                    .query_row(
                                        "SELECT seq, expires_at
                                         FROM lock_waiters
                                         WHERE resource_name = ?1 AND worker_id = ?2",
                                        params![resource_owned, worker_id_owned],
                                        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
                                    )
                                    .optional()
                                    .map_err(map_sqlite_err)?
                                {
                                    let pos_i64: i64 = tx
                                        .query_row(
                                            "SELECT COUNT(*)
                                             FROM lock_waiters
                                             WHERE resource_name = ?1 AND seq <= ?2",
                                            params![resource_owned, seq],
                                            |row| row.get(0),
                                        )
                                        .map_err(map_sqlite_err)?;
                                    let expires_at = parse_utc_ts(&exp_str)?;
                                    return Ok(BusinessCheck::Allowed(
                                        WaitInspectOutcome::StillQueued {
                                            position: usize::try_from(pos_i64).unwrap_or(1),
                                            owner: lock,
                                            expires_at,
                                        },
                                    ));
                                }
                            }

                            Ok(BusinessCheck::Allowed(WaitInspectOutcome::Removed))
                        })()? {
                            BusinessCheck::Allowed(resp) => Ok(resp),
                            BusinessCheck::Rejected(err) => Err(err),
                        };

                    let snapshot = if changed {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };
                    Ok(TxCommitEnvelope {
                        outcome,
                        snapshot,
                        side_effects,
                    })
                },
                move |env| {
                    commit_post_effects(
                        &events_post,
                        &notifiers_post,
                        env.snapshot.as_ref(),
                        &env.side_effects,
                    );
                },
            )
            .await?;

        tx_res.outcome
    }

    /// Renews an active lock lease after verifying `(resource, authenticated_worker_id, lease_id)`
    /// inside a single `BEGIN IMMEDIATE` transaction (`POST /api/v1/locks/{resource}/renew`, `R3`,
    /// `REQ-034 R1/R2`).
    pub async fn renew_lock(
        &self,
        actor: &ActorContext,
        resource: &str,
        req: RenewLockRequest,
    ) -> Result<ResourceLockDto, DomainError> {
        let (worker_id, connection_id, conn_epoch) = require_worker_actor(actor)?;
        validate_lock_resource_name(resource)?;
        if req.lease_id == 0 {
            return Err(DomainError::validation(
                "lease_id must be a positive integer (>= 1).",
            ));
        }
        let ttl_sec = validate_ttl_sec(req.ttl_sec.unwrap_or(DEFAULT_LOCK_TTL_SEC))?;
        let ttl_i64 = i64::try_from(ttl_sec).unwrap_or(DEFAULT_LOCK_TTL_SEC as i64);

        let worker_id_owned = worker_id.to_owned();
        let conn_id_owned = connection_id.to_owned();
        let resource_owned = resource.to_owned();
        let requested_lease = req.lease_id;

        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let notifiers_post = self.notifiers.clone();

        let tx_res = self
            .store
            .write_with_post_commit(
                move |tx| {
                    // Read authoritative clock INSIDE `BEGIN IMMEDIATE` (`REQ-034 R1`).
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);
                    let mut side_effects = TxSideEffects::default();
                    let sweep = sweep_expired_in_tx(tx, now, &now_str, &mut side_effects)?;
                    let mut changed = sweep.any_changed();

                    let outcome: Result<ResourceLockDto, DomainError> =
                        match (|| -> Result<BusinessCheck<ResourceLockDto>, DomainError> {
                            if let BusinessCheck::Rejected(err) = verify_worker_connection_in_tx(
                                tx,
                                &worker_id_owned,
                                &conn_id_owned,
                                conn_epoch,
                            )? {
                                return Ok(BusinessCheck::Rejected(err));
                            }

                            let current = query_lock_by_resource_in_tx(tx, &resource_owned)?;
                            let lock = match verify_lease_ownership_in_tx(
                                tx,
                                current,
                                &resource_owned,
                                &worker_id_owned,
                                requested_lease,
                            )? {
                                BusinessCheck::Allowed(lock) => lock,
                                BusinessCheck::Rejected(err) => {
                                    return Ok(BusinessCheck::Rejected(err));
                                }
                            };

                            let new_expires = now + Duration::seconds(ttl_i64);
                            let new_expires_str = format_utc_ts(new_expires);
                            tx.execute(
                                "UPDATE locks
                                 SET owner_connection_id = ?1,
                                     ttl_sec = ?2,
                                     expires_at = ?3,
                                     updated_at = ?4,
                                     delivery_confirmed = 1,
                                     delivery_state = 2,
                                     publish_grace_until = NULL
                                 WHERE resource_name = ?5
                                   AND owner_worker_id = ?6
                                   AND lease_id = ?7",
                                params![
                                    conn_id_owned,
                                    ttl_i64,
                                    new_expires_str,
                                    now_str,
                                    resource_owned,
                                    worker_id_owned,
                                    i64::try_from(requested_lease).unwrap_or(i64::MAX)
                                ],
                            )
                            .map_err(map_sqlite_err)?;
                            tx.execute(
                                "DELETE FROM lock_request_refs WHERE resource_name = ?1",
                                params![resource_owned],
                            )
                            .map_err(map_sqlite_err)?;
                            changed = true;

                            Ok(BusinessCheck::Allowed(ResourceLockDto {
                                resource_name: lock.resource_name,
                                owner_worker_id: lock.owner_worker_id,
                                lease_id: lock.lease_id,
                                reason: lock.reason,
                                acquired_at: lock.acquired_at,
                                expires_at: new_expires,
                            }))
                        })()? {
                            BusinessCheck::Allowed(resp) => Ok(resp),
                            BusinessCheck::Rejected(err) => Err(err),
                        };

                    let snapshot = if changed {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };
                    Ok(TxCommitEnvelope {
                        outcome,
                        snapshot,
                        side_effects,
                    })
                },
                move |env| {
                    commit_post_effects(
                        &events_post,
                        &notifiers_post,
                        env.snapshot.as_ref(),
                        &env.side_effects,
                    );
                },
            )
            .await?;

        tx_res.outcome
    }

    /// Releases an active lock lease owned by the authenticated worker and atomically promotes the
    /// head eligible active FIFO waiter in the same `BEGIN IMMEDIATE` transaction
    /// (`POST /api/v1/locks/{resource}/release`, `ADR-004`, `R3`, `REQ-034 R1~R3`).
    pub async fn release_lock(
        &self,
        actor: &ActorContext,
        resource: &str,
        req: ReleaseLockRequest,
    ) -> Result<ReleaseLockResponse, DomainError> {
        let (worker_id, connection_id, conn_epoch) = require_worker_actor(actor)?;
        validate_lock_resource_name(resource)?;
        if req.lease_id == 0 {
            return Err(DomainError::validation(
                "lease_id must be a positive integer (>= 1).",
            ));
        }

        let worker_id_owned = worker_id.to_owned();
        let conn_id_owned = connection_id.to_owned();
        let resource_owned = resource.to_owned();
        let requested_lease = req.lease_id;

        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let notifiers_post = self.notifiers.clone();

        let tx_res = self
            .store
            .write_with_post_commit(
                move |tx| {
                    // Read authoritative clock INSIDE `BEGIN IMMEDIATE` (`REQ-034 R1`).
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);
                    let mut side_effects = TxSideEffects::default();
                    let sweep = sweep_expired_in_tx(tx, now, &now_str, &mut side_effects)?;
                    let mut changed = sweep.any_changed();

                    let outcome: Result<ReleaseLockResponse, DomainError> =
                        match (|| -> Result<BusinessCheck<ReleaseLockResponse>, DomainError> {
                            if let BusinessCheck::Rejected(err) = verify_worker_connection_in_tx(
                                tx,
                                &worker_id_owned,
                                &conn_id_owned,
                                conn_epoch,
                            )? {
                                return Ok(BusinessCheck::Rejected(err));
                            }

                            let current = query_lock_by_resource_in_tx(tx, &resource_owned)?;
                            let lock = match verify_lease_ownership_in_tx(
                                tx,
                                current,
                                &resource_owned,
                                &worker_id_owned,
                                requested_lease,
                            )? {
                                BusinessCheck::Allowed(lock) => lock,
                                BusinessCheck::Rejected(err) => {
                                    return Ok(BusinessCheck::Rejected(err));
                                }
                            };

                            let lease_i64 = i64::try_from(lock.lease_id).unwrap_or(i64::MAX);
                            tx.execute(
                                "DELETE FROM locks
                                 WHERE resource_name = ?1
                                   AND owner_worker_id = ?2
                                   AND lease_id = ?3",
                                params![resource_owned, worker_id_owned, lease_i64],
                            )
                            .map_err(map_sqlite_err)?;
                            tx.execute(
                                "DELETE FROM lock_request_refs WHERE resource_name = ?1",
                                params![resource_owned],
                            )
                            .map_err(map_sqlite_err)?;

                            mark_lease_ended_in_tx(tx, lock.lease_id, "released", &now_str)?;
                            side_effects.notify_resources.insert(resource_owned.clone());
                            changed = true;

                            let promo = promote_head_waiter_counting_in_tx(
                                tx,
                                &resource_owned,
                                now,
                                &now_str,
                                &mut side_effects,
                            )?;

                            let (promoted_worker_id, promoted_lease_id) = match promo.promoted {
                                Some(p) => {
                                    let msg_text = format!(
                                        "Lock '{}' released by @{}; promoted @{} (lease #{}).",
                                        resource_owned,
                                        worker_id_owned,
                                        p.worker_id,
                                        p.lock.lease_id
                                    );
                                    if let Some(msg) = insert_lock_system_event_in_tx(
                                        tx, &msg_text, now, &now_str,
                                    )? {
                                        side_effects.system_messages.push(msg);
                                    }
                                    (Some(p.worker_id), Some(p.lock.lease_id))
                                }
                                None => (None, None),
                            };

                            Ok(BusinessCheck::Allowed(ReleaseLockResponse {
                                released: true,
                                promoted_worker_id,
                                promoted_lease_id,
                            }))
                        })()? {
                            BusinessCheck::Allowed(resp) => Ok(resp),
                            BusinessCheck::Rejected(err) => Err(err),
                        };

                    let snapshot = if changed {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };
                    Ok(TxCommitEnvelope {
                        outcome,
                        snapshot,
                        side_effects,
                    })
                },
                move |env| {
                    commit_post_effects(
                        &events_post,
                        &notifiers_post,
                        env.snapshot.as_ref(),
                        &env.side_effects,
                    );
                },
            )
            .await?;

        tx_res.outcome
    }

    /// Cancels the authenticated worker's own FIFO wait entry for `resource`
    /// (`DELETE /api/v1/locks/{resource}/wait`, `interface_contract.md` §2.4).
    pub async fn cancel_lock_wait(
        &self,
        actor: &ActorContext,
        resource: &str,
    ) -> Result<CancelLockWaitResponse, DomainError> {
        let (worker_id, connection_id, conn_epoch) = require_worker_actor(actor)?;
        validate_lock_resource_name(resource)?;

        let worker_id_owned = worker_id.to_owned();
        let conn_id_owned = connection_id.to_owned();
        let resource_owned = resource.to_owned();

        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let notifiers_post = self.notifiers.clone();

        let tx_res = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);
                    let mut side_effects = TxSideEffects::default();
                    let sweep = sweep_expired_in_tx(tx, now, &now_str, &mut side_effects)?;
                    let mut changed = sweep.any_changed();

                    let outcome: Result<CancelLockWaitResponse, DomainError> =
                        match (|| -> Result<BusinessCheck<CancelLockWaitResponse>, DomainError> {
                            if let BusinessCheck::Rejected(err) = verify_worker_connection_in_tx(
                                tx,
                                &worker_id_owned,
                                &conn_id_owned,
                                conn_epoch,
                            )? {
                                return Ok(BusinessCheck::Rejected(err));
                            }

                            let deleted = tx
                                .execute(
                                    "DELETE FROM lock_waiters
                                     WHERE resource_name = ?1 AND worker_id = ?2",
                                    params![resource_owned, worker_id_owned],
                                )
                                .map_err(map_sqlite_err)?;

                            if deleted > 0 {
                                changed = true;
                                side_effects.notify_resources.insert(resource_owned);
                            }
                            Ok(BusinessCheck::Allowed(CancelLockWaitResponse {
                                cancelled: deleted > 0,
                            }))
                        })()? {
                            BusinessCheck::Allowed(resp) => Ok(resp),
                            BusinessCheck::Rejected(err) => Err(err),
                        };

                    let snapshot = if changed {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };
                    Ok(TxCommitEnvelope {
                        outcome,
                        snapshot,
                        side_effects,
                    })
                },
                move |env| {
                    commit_post_effects(
                        &events_post,
                        &notifiers_post,
                        env.snapshot.as_ref(),
                        &env.side_effects,
                    );
                },
            )
            .await?;

        tx_res.outcome
    }

    /// Atomically cancels only lock state attributed to `request_id` for the authenticated worker
    /// inside a single `BEGIN IMMEDIATE` transaction (`DELETE /api/v1/locks/{resource}/wait?request_id=...`,
    /// `REQ-057 R1`):
    ///
    /// 1. Records a bounded cancellation tombstone so any late-arriving `POST /acquire` carrying
    ///    the same `request_id` is rejected without mutating DB state.
    /// 2. Deletes `lock_waiters` ONLY if `origin_request_id = request_id` (preserving any earlier
    ///    queued turn created by a prior call).
    /// 3. When `release_if_acquired` is `true`, releases `locks` ONLY if `acquired_request_id = request_id`
    ///    (preserving any lock already owned prior to this call) and atomically promotes the next
    ///    eligible FIFO waiter.
    /// 4. Wakes bounded-wait subscribers on `resource` so an in-flight call with `request_id` exits
    ///    immediately even when an earlier waiter row was preserved.
    pub async fn cancel_lock_wait_for_request(
        &self,
        actor: &ActorContext,
        resource: &str,
        request_id: &str,
        release_if_acquired: bool,
    ) -> Result<CancelLockWaitResponse, DomainError> {
        self.cancel_lock_wait_for_request_with_options(
            actor,
            resource,
            request_id,
            release_if_acquired,
            false,
        )
        .await
    }

    /// Extended request-scoped cancellation supporting `rollback_confirmed` (`REQ-060 R1/R2`):
    ///
    /// When `release_if_acquired` AND `rollback_confirmed` are both `true`, also releases an
    /// active `delivery_confirmed = 1` lock ONLY if `confirmed_by_request_id == request_id` (i.e.,
    /// this exact request transitioned the lease from `0 -> 1` during pre-publish confirm and
    /// failed before the success line became visible to the host), while ALWAYS preserving locks
    /// already confirmed by prior sessions, REST callers, or other requests.
    pub async fn cancel_lock_wait_for_request_with_options(
        &self,
        actor: &ActorContext,
        resource: &str,
        request_id: &str,
        release_if_acquired: bool,
        rollback_confirmed: bool,
    ) -> Result<CancelLockWaitResponse, DomainError> {
        let (worker_id, connection_id, conn_epoch) = require_worker_actor(actor)?;
        validate_lock_resource_name(resource)?;
        let validated_rid = validate_lock_request_id(request_id)?;

        let worker_id_owned = worker_id.to_owned();
        let conn_id_owned = connection_id.to_owned();
        let resource_owned = resource.to_owned();

        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let notifiers_post = self.notifiers.clone();

        let tx_res = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);
                    let tombstone_expires_str =
                        format_utc_ts(now + Duration::seconds(LOCK_CANCELLED_REQUEST_TTL_SEC));
                    let mut side_effects = TxSideEffects::default();
                    let sweep = sweep_expired_in_tx(tx, now, &now_str, &mut side_effects)?;
                    let mut changed = sweep.any_changed();

                    let outcome: Result<CancelLockWaitResponse, DomainError> =
                        match (|| -> Result<BusinessCheck<CancelLockWaitResponse>, DomainError> {
                            if let BusinessCheck::Rejected(err) = verify_worker_connection_in_tx(
                                tx,
                                &worker_id_owned,
                                &conn_id_owned,
                                conn_epoch,
                            )? {
                                return Ok(BusinessCheck::Rejected(err));
                            }

                            tx.execute(
                                "INSERT OR REPLACE INTO lock_cancelled_requests (
                                     worker_id, resource_name, request_id, cancelled_at, expires_at
                                 ) VALUES (?1, ?2, ?3, ?4, ?5)",
                                params![
                                    worker_id_owned,
                                    resource_owned,
                                    validated_rid,
                                    now_str,
                                    tombstone_expires_str
                                ],
                            )
                            .map_err(map_sqlite_err)?;

                            let deleted_waiters = tx
                                .execute(
                                    "DELETE FROM lock_waiters
                                     WHERE resource_name = ?1
                                       AND worker_id = ?2
                                       AND origin_request_id = ?3",
                                    params![resource_owned, worker_id_owned, validated_rid],
                                )
                                .map_err(map_sqlite_err)?;

                            let mut released_lock = false;
                            if release_if_acquired {
                                let owner_row: Option<(i64, Option<String>, i64)> = tx
                                    .query_row(
                                        "SELECT lease_id, acquired_request_id, delivery_state
                                         FROM locks
                                         WHERE resource_name = ?1
                                           AND owner_worker_id = ?2",
                                        params![resource_owned, worker_id_owned],
                                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                                    )
                                    .optional()
                                    .map_err(map_sqlite_err)?;

                                if let Some((lease_i64, acquired_rid, delivery_state)) = owner_row {
                                    // `Published` (`delivery_state = 2`) leases are permanently
                                    // protected against all request-scoped rollbacks (prior
                                    // sessions, REST, or concurrent re-acquisitions that already
                                    // published to the host, `REQ-060 R2`, `REQ-061 R1`).
                                    // For `Pending` (`0`) and `Publishing` (`1`), remove this
                                    // request's reference from `lock_request_refs` and release
                                    // ONLY when zero active references remain (and for `Publishing`,
                                    // only when `rollback_confirmed = true`).
                                    let should_release = if delivery_state == DELIVERY_STATE_PUBLISHED {
                                        false
                                    } else {
                                        let removed_ref = tx
                                            .execute(
                                                "DELETE FROM lock_request_refs
                                                 WHERE resource_name = ?1
                                                   AND lease_id = ?2
                                                   AND request_id = ?3",
                                                params![resource_owned, lease_i64, validated_rid],
                                            )
                                            .map_err(map_sqlite_err)?;
                                        let matches_origin =
                                            acquired_rid.as_deref() == Some(validated_rid.as_str());
                                        let allowed_for_state = delivery_state
                                            == DELIVERY_STATE_PENDING
                                            || (delivery_state == DELIVERY_STATE_PUBLISHING
                                                && rollback_confirmed);
                                        if allowed_for_state && (removed_ref > 0 || matches_origin)
                                        {
                                            let remaining_refs: i64 = tx
                                                .query_row(
                                                    "SELECT COUNT(*)
                                                     FROM lock_request_refs
                                                     WHERE resource_name = ?1
                                                       AND lease_id = ?2",
                                                    params![resource_owned, lease_i64],
                                                    |r| r.get(0),
                                                )
                                                .map_err(map_sqlite_err)?;
                                            remaining_refs == 0
                                        } else {
                                            false
                                        }
                                    };

                                    if should_release {
                                        let lease_id = u64::try_from(lease_i64).unwrap_or(1);
                                        tx.execute(
                                            "DELETE FROM locks WHERE resource_name = ?1",
                                            params![resource_owned],
                                        )
                                        .map_err(map_sqlite_err)?;
                                        tx.execute(
                                            "DELETE FROM lock_request_refs WHERE resource_name = ?1",
                                            params![resource_owned],
                                        )
                                        .map_err(map_sqlite_err)?;
                                        mark_lease_ended_in_tx(tx, lease_id, "released", &now_str)?;
                                        let _promo = promote_head_waiter_counting_in_tx(
                                            tx,
                                            &resource_owned,
                                            now,
                                            &now_str,
                                            &mut side_effects,
                                        )?;
                                        released_lock = true;
                                        changed = true;
                                    }
                                }
                            }

                            if deleted_waiters > 0 {
                                changed = true;
                            }
                            side_effects.notify_resources.insert(resource_owned);

                            Ok(BusinessCheck::Allowed(CancelLockWaitResponse {
                                cancelled: deleted_waiters > 0 || released_lock,
                            }))
                        })()? {
                            BusinessCheck::Allowed(resp) => Ok(resp),
                            BusinessCheck::Rejected(err) => Err(err),
                        };

                    let snapshot = if changed {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };
                    Ok(TxCommitEnvelope {
                        outcome,
                        snapshot,
                        side_effects,
                    })
                },
                move |env| {
                    commit_post_effects(
                        &events_post,
                        &notifiers_post,
                        env.snapshot.as_ref(),
                        &env.side_effects,
                    );
                },
            )
            .await?;

        tx_res.outcome
    }

    /// Advances a lock's delivery lifecycle (`POST /api/v1/locks/{resource}/confirm`,
    /// `REQ-058 R1/R3`, `REQ-060 R1/R2`, `REQ-061 R1/R2`, `REQ-062 R1/R3`):
    ///
    /// - `stage = publishing`: transitions `Pending (0) -> Publishing (1)` on an active worker
    ///   connection (`publish_grace_until = NULL` while the WS session remains live; the grace
    ///   timer begins ONLY if the connection drops or the hub restarts before `Published`).
    ///   When `request_id` is supplied, rejects cancelled requests (`lock_cancelled_requests`)
    ///   and refuses to resurrect removed `lock_request_refs` (`REQ-062 R3`). Preserves already-
    ///   `Published (2)` leases untouched.
    /// - `stage = published` (default): transitions the lease to `Published (2)`, clears
    ///   `publish_grace_until` and `lock_request_refs`, and permanently preserves the lease across
    ///   WS disconnects and restarts until TTL expiry or explicit release (`ADR-004`).
    pub async fn confirm_lock_delivery(
        &self,
        actor: &ActorContext,
        resource: &str,
        req: ConfirmLockDeliveryRequest,
    ) -> Result<ConfirmLockDeliveryResponse, DomainError> {
        let (worker_id, connection_id, conn_epoch) = require_worker_actor(actor)?;
        validate_lock_resource_name(resource)?;
        if req.lease_id == 0 {
            return Err(DomainError::validation(
                "lease_id must be a positive integer (>= 1).",
            ));
        }
        let request_id_opt = match req.request_id.as_deref() {
            Some(raw) => Some(validate_lock_request_id(raw)?),
            None => None,
        };
        let stage = req.stage;

        let worker_id_owned = worker_id.to_owned();
        let conn_id_owned = connection_id.to_owned();
        let resource_owned = resource.to_owned();
        let lease_i64 = i64::try_from(req.lease_id).unwrap_or(i64::MAX);

        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let notifiers_post = self.notifiers.clone();

        let tx_res = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);
                    let mut side_effects = TxSideEffects::default();
                    let sweep = sweep_expired_in_tx(tx, now, &now_str, &mut side_effects)?;
                    let changed = sweep.any_changed();

                    let outcome: Result<ConfirmLockDeliveryResponse, DomainError> =
                        match (|| -> Result<BusinessCheck<ConfirmLockDeliveryResponse>, DomainError> {
                            if let BusinessCheck::Rejected(err) = verify_worker_connection_in_tx(
                                tx,
                                &worker_id_owned,
                                &conn_id_owned,
                                conn_epoch,
                            )? {
                                return Ok(BusinessCheck::Rejected(err));
                            }

                            let existing_row: Option<(i64, Option<String>, String)> = tx
                                .query_row(
                                    "SELECT delivery_state, acquired_request_id, expires_at
                                     FROM locks
                                     WHERE resource_name = ?1
                                       AND owner_worker_id = ?2
                                       AND lease_id = ?3",
                                    params![resource_owned, worker_id_owned, lease_i64],
                                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                                )
                                .optional()
                                .map_err(map_sqlite_err)?;

                            let Some((cur_state, _acquired_rid, expires_at_str)) = existing_row
                            else {
                                return Ok(BusinessCheck::Allowed(ConfirmLockDeliveryResponse {
                                    confirmed: false,
                                    remaining_ttl_ms: None,
                                }));
                            };
                            let expires_at = parse_utc_ts(&expires_at_str)?;
                            let remaining_ttl_ms =
                                u64::try_from((expires_at - now).num_milliseconds().max(0))
                                    .unwrap_or(0);

                            match stage {
                                ConfirmLockStage::Publishing => {
                                    if let Some(rid) = request_id_opt.as_deref() {
                                        // Reject delayed `publishing` confirmations from already-
                                        // cancelled requests (`REQ-062 R3`).
                                        let is_cancelled: bool = tx
                                            .query_row(
                                                "SELECT 1
                                                 FROM lock_cancelled_requests
                                                 WHERE worker_id = ?1
                                                   AND resource_name = ?2
                                                   AND request_id = ?3
                                                   AND expires_at > ?4",
                                                params![
                                                    worker_id_owned,
                                                    resource_owned,
                                                    rid,
                                                    now_str
                                                ],
                                                |_| Ok(true),
                                            )
                                            .optional()
                                            .map_err(map_sqlite_err)?
                                            .unwrap_or(false);
                                        if is_cancelled {
                                            return Ok(BusinessCheck::Allowed(
                                                ConfirmLockDeliveryResponse {
                                                    confirmed: false,
                                                    remaining_ttl_ms: None,
                                                },
                                            ));
                                        }
                                        // For non-Published leases, require an active ref in
                                        // `lock_request_refs` so a delayed confirm can NEVER
                                        // resurrect a deleted/cancelled reference (`REQ-062 R3`).
                                        if cur_state < DELIVERY_STATE_PUBLISHED {
                                            let has_ref: bool = tx
                                                .query_row(
                                                    "SELECT 1
                                                     FROM lock_request_refs
                                                     WHERE resource_name = ?1
                                                       AND lease_id = ?2
                                                       AND request_id = ?3",
                                                    params![resource_owned, lease_i64, rid],
                                                    |_| Ok(true),
                                                )
                                                .optional()
                                                .map_err(map_sqlite_err)?
                                                .unwrap_or(false);
                                            if !has_ref {
                                                return Ok(BusinessCheck::Allowed(
                                                    ConfirmLockDeliveryResponse {
                                                        confirmed: false,
                                                        remaining_ttl_ms: None,
                                                    },
                                                ));
                                            }
                                        }
                                    }

                                    if cur_state < DELIVERY_STATE_PUBLISHED {
                                        // Keep `publish_grace_until = NULL` while the owning WS
                                        // connection stays live (`REQ-062 R1`); the bounded grace
                                        // countdown starts ONLY upon WS disconnect or hub restart.
                                        tx.execute(
                                            "UPDATE locks
                                             SET confirmed_by_request_id = CASE
                                                     WHEN delivery_state = 0 THEN ?1
                                                     ELSE confirmed_by_request_id
                                                 END,
                                                 owner_connection_id = ?2,
                                                 delivery_confirmed = 1,
                                                 delivery_state = 1,
                                                 publish_grace_until = NULL,
                                                 updated_at = ?3
                                             WHERE resource_name = ?4
                                               AND owner_worker_id = ?5
                                               AND lease_id = ?6",
                                            params![
                                                request_id_opt,
                                                conn_id_owned,
                                                now_str,
                                                resource_owned,
                                                worker_id_owned,
                                                lease_i64
                                            ],
                                        )
                                        .map_err(map_sqlite_err)?;
                                    }
                                }
                                ConfirmLockStage::Published => {
                                    tx.execute(
                                        "UPDATE locks
                                         SET delivery_confirmed = 1,
                                             delivery_state = 2,
                                             publish_grace_until = NULL,
                                             updated_at = ?1
                                         WHERE resource_name = ?2
                                           AND owner_worker_id = ?3
                                           AND lease_id = ?4",
                                        params![now_str, resource_owned, worker_id_owned, lease_i64],
                                    )
                                    .map_err(map_sqlite_err)?;
                                    tx.execute(
                                        "DELETE FROM lock_request_refs
                                         WHERE resource_name = ?1 AND lease_id = ?2",
                                        params![resource_owned, lease_i64],
                                    )
                                    .map_err(map_sqlite_err)?;
                                }
                            }

                            Ok(BusinessCheck::Allowed(ConfirmLockDeliveryResponse {
                                confirmed: true,
                                remaining_ttl_ms: Some(remaining_ttl_ms),
                            }))
                        })()? {
                            BusinessCheck::Allowed(resp) => Ok(resp),
                            BusinessCheck::Rejected(err) => Err(err),
                        };

                    let snapshot = if changed {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };
                    Ok(TxCommitEnvelope {
                        outcome,
                        snapshot,
                        side_effects,
                    })
                },
                move |env| {
                    commit_post_effects(
                        &events_post,
                        &notifiers_post,
                        env.snapshot.as_ref(),
                        &env.side_effects,
                    );
                },
            )
            .await?;

        tx_res.outcome
    }

    /// Admin-only forced release of an active shared resource lock with atomic FIFO promotion
    /// (`POST /api/v1/admin/locks/{resource}/force-release`, `BR-004`, `BR-007`).
    pub async fn force_release_lock(
        &self,
        actor: &ActorContext,
        resource: &str,
    ) -> Result<ReleaseLockResponse, DomainError> {
        actor.require_admin()?;
        validate_lock_resource_name(resource)?;
        let admin_id = match actor {
            ActorContext::Human { human_id, .. } => human_id.clone(),
            ActorContext::Worker { .. } => {
                return Err(DomainError::new(
                    ErrorCode::ErrHumanPrivilegeRequired,
                    "This endpoint requires Human Admin privileges.",
                ));
            }
        };

        let resource_owned = resource.to_owned();
        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let notifiers_post = self.notifiers.clone();

        let tx_res = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);
                    let mut side_effects = TxSideEffects::default();
                    let sweep = sweep_expired_in_tx(tx, now, &now_str, &mut side_effects)?;
                    let mut changed = sweep.any_changed();

                    let outcome: Result<ReleaseLockResponse, DomainError> =
                        match (|| -> Result<BusinessCheck<ReleaseLockResponse>, DomainError> {
                            let Some(existing) = query_lock_by_resource_in_tx(tx, &resource_owned)?
                            else {
                                return Ok(BusinessCheck::Rejected(DomainError::not_found(
                                    format!("No active lock found for resource '{resource_owned}'."),
                                )));
                            };

                            tx.execute(
                                "DELETE FROM locks WHERE resource_name = ?1",
                                params![resource_owned],
                            )
                            .map_err(map_sqlite_err)?;
                            tx.execute(
                                "DELETE FROM lock_request_refs WHERE resource_name = ?1",
                                params![resource_owned],
                            )
                            .map_err(map_sqlite_err)?;

                            mark_lease_ended_in_tx(
                                tx,
                                existing.lease_id,
                                "force_released",
                                &now_str,
                            )?;
                            side_effects.notify_resources.insert(resource_owned.clone());
                            changed = true;

                            let promo = promote_head_waiter_counting_in_tx(
                                tx,
                                &resource_owned,
                                now,
                                &now_str,
                                &mut side_effects,
                            )?;

                            let (promoted_worker_id, promoted_lease_id, msg_text) =
                                match promo.promoted {
                                    Some(p) => {
                                        let text = format!(
                                            "Lock '{}' force-released by Admin ({}; previous owner @{}); promoted @{} (lease #{}).",
                                            resource_owned,
                                            admin_id,
                                            existing.owner_worker_id,
                                            p.worker_id,
                                            p.lock.lease_id
                                        );
                                        (Some(p.worker_id), Some(p.lock.lease_id), text)
                                    }
                                    None => {
                                        let text = format!(
                                            "Lock '{}' force-released by Admin ({}; previous owner @{}).",
                                            resource_owned, admin_id, existing.owner_worker_id
                                        );
                                        (None, None, text)
                                    }
                                };

                            if let Some(msg) =
                                insert_lock_system_event_in_tx(tx, &msg_text, now, &now_str)?
                            {
                                side_effects.system_messages.push(msg);
                            }

                            Ok(BusinessCheck::Allowed(ReleaseLockResponse {
                                released: true,
                                promoted_worker_id,
                                promoted_lease_id,
                            }))
                        })()? {
                            BusinessCheck::Allowed(resp) => Ok(resp),
                            BusinessCheck::Rejected(err) => Err(err),
                        };

                    let snapshot = if changed {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };
                    Ok(TxCommitEnvelope {
                        outcome,
                        snapshot,
                        side_effects,
                    })
                },
                move |env| {
                    commit_post_effects(
                        &events_post,
                        &notifiers_post,
                        env.snapshot.as_ref(),
                        &env.side_effects,
                    );
                },
            )
            .await?;

        tx_res.outcome
    }

    /// Admin-only forced removal of a specific queued FIFO waiter
    /// (`DELETE /api/v1/admin/locks/{resource}/waiters/{worker_id}`, `interface_contract.md` §2.6).
    pub async fn admin_remove_waiter(
        &self,
        actor: &ActorContext,
        resource: &str,
        worker_id: &str,
    ) -> Result<CancelLockWaitResponse, DomainError> {
        actor.require_admin()?;
        validate_lock_resource_name(resource)?;
        validate_worker_id(worker_id)?;

        let resource_owned = resource.to_owned();
        let worker_id_owned = worker_id.to_owned();
        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let notifiers_post = self.notifiers.clone();

        let tx_res = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);
                    let mut side_effects = TxSideEffects::default();
                    let sweep = sweep_expired_in_tx(tx, now, &now_str, &mut side_effects)?;
                    let mut changed = sweep.any_changed();

                    let outcome: Result<CancelLockWaitResponse, DomainError> =
                        match (|| -> Result<BusinessCheck<CancelLockWaitResponse>, DomainError> {
                            let deleted = tx
                                .execute(
                                    "DELETE FROM lock_waiters
                                     WHERE resource_name = ?1 AND worker_id = ?2",
                                    params![resource_owned, worker_id_owned],
                                )
                                .map_err(map_sqlite_err)?;

                            if deleted == 0 {
                                return Ok(BusinessCheck::Rejected(DomainError::not_found(
                                    format!(
                                        "Waiter '@{worker_id_owned}' is not queued for resource '{resource_owned}'."
                                    ),
                                )));
                            }

                            changed = true;
                            side_effects.notify_resources.insert(resource_owned);
                            Ok(BusinessCheck::Allowed(CancelLockWaitResponse {
                                cancelled: true,
                            }))
                        })()? {
                            BusinessCheck::Allowed(resp) => Ok(resp),
                            BusinessCheck::Rejected(err) => Err(err),
                        };

                    let snapshot = if changed {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };
                    Ok(TxCommitEnvelope {
                        outcome,
                        snapshot,
                        side_effects,
                    })
                },
                move |env| {
                    commit_post_effects(
                        &events_post,
                        &notifiers_post,
                        env.snapshot.as_ref(),
                        &env.side_effects,
                    );
                },
            )
            .await?;

        tx_res.outcome
    }

    /// Removes all FIFO waiter entries bound to a disconnected worker `connection_id` without
    /// releasing any active locks held by that worker (locks persist until TTL expiry or explicit
    /// release per `data_model.md` §1.12, `US-003 AC-2`).
    pub async fn remove_waiters_for_connection(
        &self,
        connection_id: &str,
    ) -> Result<usize, DomainError> {
        let conn_owned = connection_id.to_owned();
        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let notifiers_post = self.notifiers.clone();

        let (removed, _, _) = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);
                    let mut side_effects = TxSideEffects::default();
                    let sweep = sweep_expired_in_tx(tx, now, &now_str, &mut side_effects)?;

                    let affected = collect_waiter_resources_by_conn_in_tx(tx, &conn_owned)?;
                    let deleted = tx
                        .execute(
                            "DELETE FROM lock_waiters WHERE connection_id = ?1",
                            params![conn_owned],
                        )
                        .map_err(map_sqlite_err)?;

                    for res in affected {
                        side_effects.notify_resources.insert(res);
                    }
                    let changed = sweep.any_changed() || deleted > 0;
                    let snapshot = if changed {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };
                    Ok((deleted, snapshot, side_effects))
                },
                move |(_, snapshot, side_effects)| {
                    commit_post_effects(
                        &events_post,
                        &notifiers_post,
                        snapshot.as_ref(),
                        side_effects,
                    );
                },
            )
            .await?;

        Ok(removed)
    }
}

/// Validates a shared resource lock name slug (`[a-z0-9-_]`, 1..=64 chars, path traversal blocked).
pub fn validate_lock_resource_name(raw: &str) -> Result<(), DomainError> {
    validate_slug(raw, "resource")
}

fn validate_lock_reason(raw: &str) -> Result<String, DomainError> {
    if raw.contains('\0') {
        return Err(DomainError::validation(
            "Lock reason must not contain NUL characters.",
        ));
    }
    let trimmed = raw.trim();
    if trimmed.len() > MAX_LOCK_REASON_BYTES {
        return Err(DomainError::validation(format!(
            "Lock reason must be at most {MAX_LOCK_REASON_BYTES} bytes."
        )));
    }
    Ok(trimmed.to_owned())
}

fn validate_lock_request_id(raw: &str) -> Result<String, DomainError> {
    if raw.is_empty() || raw.len() > MAX_LOCK_REQUEST_ID_BYTES {
        return Err(DomainError::validation(format!(
            "request_id must be between 1 and {MAX_LOCK_REQUEST_ID_BYTES} bytes."
        )));
    }
    if raw.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(DomainError::validation(
            "request_id must not contain whitespace or control characters.",
        ));
    }
    Ok(raw.to_owned())
}

fn is_request_cancelled_in_tx(
    tx: &Transaction<'_>,
    worker_id: &str,
    resource_name: &str,
    request_id: &str,
    now_str: &str,
) -> Result<bool, DomainError> {
    tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM lock_cancelled_requests
             WHERE worker_id = ?1
               AND resource_name = ?2
               AND request_id = ?3
               AND expires_at > ?4
         )",
        params![worker_id, resource_name, request_id, now_str],
        |row| row.get::<_, i64>(0).map(|v| v != 0),
    )
    .map_err(map_sqlite_err)
}

fn validate_ttl_sec(ttl_sec: u64) -> Result<u64, DomainError> {
    if !(MIN_LOCK_TTL_SEC..=MAX_LOCK_TTL_SEC).contains(&ttl_sec) {
        return Err(DomainError::validation(format!(
            "ttl_sec must be between {MIN_LOCK_TTL_SEC} and {MAX_LOCK_TTL_SEC}."
        )));
    }
    Ok(ttl_sec)
}

fn validate_queue_timeout_sec(queue_timeout_sec: u64) -> Result<u64, DomainError> {
    if !(MIN_LOCK_QUEUE_TIMEOUT_SEC..=MAX_LOCK_QUEUE_TIMEOUT_SEC).contains(&queue_timeout_sec) {
        return Err(DomainError::validation(format!(
            "queue_timeout_sec must be between {MIN_LOCK_QUEUE_TIMEOUT_SEC} and {MAX_LOCK_QUEUE_TIMEOUT_SEC}."
        )));
    }
    Ok(queue_timeout_sec)
}

fn validate_wait_timeout_sec(wait_timeout_sec: u64) -> Result<u64, DomainError> {
    if wait_timeout_sec > MAX_LOCK_WAIT_TIMEOUT_SEC {
        return Err(DomainError::validation(format!(
            "wait_timeout_sec must be between 0 and {MAX_LOCK_WAIT_TIMEOUT_SEC}."
        )));
    }
    Ok(wait_timeout_sec)
}

fn require_worker_actor(actor: &ActorContext) -> Result<(&str, &str, u64), DomainError> {
    match actor {
        ActorContext::Worker {
            worker_id,
            connection_id,
            conn_epoch,
        } => Ok((worker_id.as_str(), connection_id.as_str(), *conn_epoch)),
        ActorContext::Human { .. } => Err(DomainError::validation(
            "Lock acquire/renew/release/wait operations require an authenticated Worker connection (dnx_c_); Humans inspect locks via GET /api/v1/locks and manage them via Admin endpoints.",
        )),
    }
}

enum WaitInspectOutcome {
    Promoted(ResourceLockDto),
    StillQueued {
        position: usize,
        owner: ResourceLockDto,
        expires_at: DateTime<Utc>,
    },
    Removed,
}

struct PromotedLease {
    worker_id: String,
    connection_id: String,
    resource_name: String,
    lock: ResourceLockDto,
}

struct PromotionAttempt {
    promoted: Option<PromotedLease>,
    pruned_disconnected: usize,
    pruned_plan_blocked: usize,
}

impl PromotionAttempt {
    const fn any_pruned(&self) -> bool {
        self.pruned_disconnected > 0 || self.pruned_plan_blocked > 0
    }
}

#[derive(Default)]
struct TxSideEffects {
    promoted: Vec<PromotedLease>,
    system_messages: Vec<MessageDto>,
    notify_resources: HashSet<String>,
}

/// Distinguishes intentional business-rule rejections (which preserve pre-request lazy expiry
/// sweeps) from SQL/storage failures (`Err(DomainError)`), which MUST bubble out of
/// `write_with_post_commit` so SQLite rolls back the entire transaction and suppresses all
/// post-commit events (`REQ-036 R1`).
enum BusinessCheck<T> {
    Allowed(T),
    Rejected(DomainError),
}

struct TxCommitEnvelope<T> {
    outcome: Result<T, DomainError>,
    snapshot: Option<LockListResponse>,
    side_effects: TxSideEffects,
}

fn commit_post_effects(
    events: &Arc<dyn EventPublisher>,
    notifiers: &LockNotifierRegistry,
    snapshot: Option<&LockListResponse>,
    side_effects: &TxSideEffects,
) {
    if let Some(snap) = snapshot {
        events.publish(DomainEvent::LockStateChanged {
            locks: snap.locks.clone(),
            waiters: snap.waiters.clone(),
            revision: snap.revision,
        });
    }

    for promoted in &side_effects.promoted {
        events.publish(DomainEvent::LockPromoted {
            worker_id: promoted.worker_id.clone(),
            connection_id: promoted.connection_id.clone(),
            resource_name: promoted.resource_name.clone(),
            lock: promoted.lock.clone(),
        });
    }

    for msg in &side_effects.system_messages {
        events.publish(DomainEvent::MessagePosted(msg.clone()));
    }

    if !side_effects.notify_resources.is_empty() {
        notifiers.notify_resources(side_effects.notify_resources.iter().map(String::as_str));
    }
}

fn verify_worker_connection_in_tx(
    tx: &Transaction<'_>,
    worker_id: &str,
    connection_id: &str,
    conn_epoch: u64,
) -> Result<BusinessCheck<()>, DomainError> {
    let row: Option<(String, Option<String>, i64)> = tx
        .query_row(
            "SELECT status, connection_id, conn_epoch FROM workers WHERE worker_id = ?1",
            params![worker_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(map_sqlite_err)?;

    let active_match = matches!(
        row,
        Some((status, Some(db_cid), db_epoch))
            if status != "offline"
                && db_cid == connection_id
                && u64::try_from(db_epoch).ok() == Some(conn_epoch)
    );

    if !active_match {
        return Ok(BusinessCheck::Rejected(DomainError::new(
            ErrorCode::ErrStaleConnection,
            "Worker connection has been superseded, kicked, or disconnected.",
        )));
    }

    Ok(BusinessCheck::Allowed(()))
}

fn is_worker_plan_locked_in_tx(tx: &Transaction<'_>, worker_id: &str) -> Result<bool, DomainError> {
    tx.query_row(
        "SELECT EXISTS(
            SELECT 1
            FROM worker_runs wr
            JOIN threads t ON t.thread_id = wr.thread_id
            WHERE wr.worker_id = ?1
              AND wr.status = 'running'
              AND wr.trigger_kind = 'mission'
              AND (
                  wr.mission_phase = 'planning'
                  OR t.status IN ('planning', 'awaiting_approval')
              )
        ) OR EXISTS(
            SELECT 1
            FROM threads t
            WHERE t.kind = 'mission'
              AND t.require_plan_approval = 1
              AND t.status IN ('planning', 'awaiting_approval')
              AND (
                  (t.moderator_type = 'worker' AND t.moderator_id = ?1)
                  OR EXISTS (
                      SELECT 1 FROM thread_participants p
                      WHERE p.thread_id = t.thread_id AND p.worker_id = ?1
                  )
              )
        )",
        params![worker_id],
        |row| row.get::<_, i64>(0).map(|v| v != 0),
    )
    .map_err(map_sqlite_err)
}

#[allow(clippy::too_many_arguments)]
fn insert_active_lock_and_lease_in_tx(
    tx: &Transaction<'_>,
    resource_name: &str,
    lease_id: u64,
    owner_worker_id: &str,
    owner_connection_id: &str,
    reason: &str,
    ttl_sec: i64,
    now_str: &str,
    expires_str: &str,
    acquired_request_id: Option<&str>,
    delivery_confirmed: bool,
) -> Result<(), DomainError> {
    let lease_i64 = i64::try_from(lease_id).unwrap_or(i64::MAX);
    let delivery_state = if delivery_confirmed {
        DELIVERY_STATE_PUBLISHED
    } else {
        DELIVERY_STATE_PENDING
    };
    tx.execute(
        "INSERT INTO locks (
            resource_name, lease_id, owner_worker_id, owner_connection_id,
            reason, ttl_sec, acquired_at, expires_at, updated_at,
            acquired_request_id, delivery_confirmed, delivery_state, publish_grace_until
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?7, ?9, ?10, ?11, NULL)",
        params![
            resource_name,
            lease_i64,
            owner_worker_id,
            owner_connection_id,
            reason,
            ttl_sec,
            now_str,
            expires_str,
            acquired_request_id,
            i64::from(delivery_confirmed),
            delivery_state
        ],
    )
    .map_err(map_sqlite_err)?;
    tx.execute(
        "DELETE FROM lock_request_refs WHERE resource_name = ?1",
        params![resource_name],
    )
    .map_err(map_sqlite_err)?;
    if !delivery_confirmed {
        if let Some(rid) = acquired_request_id {
            tx.execute(
                "INSERT OR IGNORE INTO lock_request_refs (
                     resource_name, lease_id, request_id
                 ) VALUES (?1, ?2, ?3)",
                params![resource_name, lease_i64, rid],
            )
            .map_err(map_sqlite_err)?;
        }
    }

    tx.execute(
        "INSERT INTO lock_leases (
            lease_id, resource_name, owner_worker_id, status, acquired_at, ended_at
         ) VALUES (?1, ?2, ?3, 'active', ?4, NULL)",
        params![lease_i64, resource_name, owner_worker_id, now_str],
    )
    .map_err(map_sqlite_err)?;

    Ok(())
}

fn mark_lease_ended_in_tx(
    tx: &Transaction<'_>,
    lease_id: u64,
    ended_status: &str,
    now_str: &str,
) -> Result<(), DomainError> {
    let lease_i64 = i64::try_from(lease_id).unwrap_or(i64::MAX);
    tx.execute(
        "UPDATE lock_leases
         SET status = ?1, ended_at = ?2
         WHERE lease_id = ?3",
        params![ended_status, now_str, lease_i64],
    )
    .map_err(map_sqlite_err)?;
    Ok(())
}

/// Authoritative Fencing Token validation backed by persistent `lock_leases` (`REQ-034 R2`, `R3`).
///
/// Survives hub restarts and arbitrary lease volumes without in-memory eviction:
/// - Same owner with stale `lease_id` -> `409 ERR_STALE_LEASE`
/// - Previous owner of an expired/released/force-released `lease_id` -> `409 ERR_STALE_LEASE`
/// - Non-owner attempting to renew/release another worker's lock -> `403 ERR_NOT_LOCK_OWNER`
/// - Unknown/never-held lease on a free resource -> `404 ERR_NOT_FOUND`
fn verify_lease_ownership_in_tx(
    tx: &Transaction<'_>,
    current: Option<ResourceLockDto>,
    resource: &str,
    worker_id: &str,
    requested_lease: u64,
) -> Result<BusinessCheck<ResourceLockDto>, DomainError> {
    let lease_i64 = i64::try_from(requested_lease).unwrap_or(i64::MAX);
    let lease_row: Option<(String, String, String)> = tx
        .query_row(
            "SELECT resource_name, owner_worker_id, status
             FROM lock_leases
             WHERE lease_id = ?1",
            params![lease_i64],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(map_sqlite_err)?;

    let is_ended_owner_lease = matches!(
        lease_row,
        Some((ref rec_res, ref rec_owner, ref rec_status))
            if rec_res == resource && rec_owner == worker_id && rec_status != "active"
    );

    match current {
        Some(lock) if lock.owner_worker_id == worker_id => {
            if lock.lease_id == requested_lease {
                Ok(BusinessCheck::Allowed(lock))
            } else {
                Ok(BusinessCheck::Rejected(DomainError::new(
                    ErrorCode::ErrStaleLease,
                    format!(
                        "Lease #{requested_lease} for resource '{resource}' is stale; current active lease is #{}.",
                        lock.lease_id
                    ),
                )))
            }
        }
        Some(lock) => {
            if is_ended_owner_lease {
                Ok(BusinessCheck::Rejected(DomainError::new(
                    ErrorCode::ErrStaleLease,
                    format!(
                        "Lease #{requested_lease} for resource '{resource}' has expired or been released; resource is now held by @{} (lease #{}).",
                        lock.owner_worker_id, lock.lease_id
                    ),
                )))
            } else {
                Ok(BusinessCheck::Rejected(DomainError::new(
                    ErrorCode::ErrNotLockOwner,
                    format!(
                        "Worker '@{worker_id}' does not own resource lock '{resource}' (held by @{}).",
                        lock.owner_worker_id
                    ),
                )))
            }
        }
        None => {
            if is_ended_owner_lease {
                Ok(BusinessCheck::Rejected(DomainError::new(
                    ErrorCode::ErrStaleLease,
                    format!(
                        "Lease #{requested_lease} for resource '{resource}' has already expired or been released."
                    ),
                )))
            } else {
                Ok(BusinessCheck::Rejected(DomainError::not_found(format!(
                    "No active lock found for resource '{resource}'."
                ))))
            }
        }
    }
}

fn sweep_expired_in_tx(
    tx: &Transaction<'_>,
    now: DateTime<Utc>,
    now_str: &str,
    side_effects: &mut TxSideEffects,
) -> Result<LockSweepReport, DomainError> {
    let mut report = LockSweepReport::default();

    // 0. Prune expired per-request cancellation tombstones without bumping lock snapshot revision.
    tx.execute(
        "DELETE FROM lock_cancelled_requests WHERE expires_at <= ?1",
        params![now_str],
    )
    .map_err(map_sqlite_err)?;

    // 1. Delete expired waiters FIRST so expired entries can never be promoted below (`ADR-004`).
    {
        let mut stmt = tx
            .prepare("SELECT DISTINCT resource_name FROM lock_waiters WHERE expires_at <= ?1")
            .map_err(map_sqlite_err)?;
        let rows = stmt
            .query_map(params![now_str], |r| r.get::<_, String>(0))
            .map_err(map_sqlite_err)?;
        for row in rows {
            side_effects
                .notify_resources
                .insert(row.map_err(map_sqlite_err)?);
        }
    }
    report.expired_waiters = tx
        .execute(
            "DELETE FROM lock_waiters WHERE expires_at <= ?1",
            params![now_str],
        )
        .map_err(map_sqlite_err)?;

    // 2. Expire overdue locks (TTL expired OR disconnected/restarted `Publishing` grace expired,
    //    `REQ-061 R2`, `REQ-062 R1`) and atomically promote the head eligible active FIFO waiter.
    let expired_locks: Vec<(String, u64, String, bool)> = {
        let mut stmt = tx
            .prepare(
                "SELECT resource_name, lease_id, owner_worker_id,
                        (expires_at <= ?1) AS ttl_expired
                 FROM locks
                 WHERE expires_at <= ?1
                    OR (
                        delivery_state = 1
                        AND publish_grace_until IS NOT NULL
                        AND publish_grace_until <= ?1
                    )
                 ORDER BY resource_name ASC",
            )
            .map_err(map_sqlite_err)?;
        let rows = stmt
            .query_map(params![now_str], |r| {
                let lease_i64: i64 = r.get(1)?;
                Ok((
                    r.get::<_, String>(0)?,
                    u64::try_from(lease_i64).unwrap_or(1),
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)? != 0,
                ))
            })
            .map_err(map_sqlite_err)?;
        let mut list = Vec::new();
        for row in rows {
            list.push(row.map_err(map_sqlite_err)?);
        }
        list
    };

    for (res_name, lease_id, prev_owner, ttl_expired) in expired_locks {
        tx.execute(
            "DELETE FROM locks WHERE resource_name = ?1",
            params![res_name],
        )
        .map_err(map_sqlite_err)?;
        tx.execute(
            "DELETE FROM lock_request_refs WHERE resource_name = ?1",
            params![res_name],
        )
        .map_err(map_sqlite_err)?;
        mark_lease_ended_in_tx(tx, lease_id, "expired", now_str)?;
        report.expired_locks += 1;
        side_effects.notify_resources.insert(res_name.clone());

        let promo = promote_head_waiter_counting_in_tx(tx, &res_name, now, now_str, side_effects)?;
        report.pruned_disconnected_waiters += promo.pruned_disconnected;
        report.pruned_plan_blocked_waiters += promo.pruned_plan_blocked;

        let reason_label = if ttl_expired {
            "TTL expired"
        } else {
            "publish confirmation grace expired"
        };
        let msg_text = match promo.promoted {
            Some(p) => {
                report.promoted_waiters += 1;
                format!(
                    "Lock '{}' {} (previous owner @{}); promoted @{} (lease #{}).",
                    res_name, reason_label, prev_owner, p.worker_id, p.lock.lease_id
                )
            }
            None => format!(
                "Lock '{}' {} (previous owner @{}).",
                res_name, reason_label, prev_owner
            ),
        };
        if let Some(msg) = insert_lock_system_event_in_tx(tx, &msg_text, now, now_str)? {
            side_effects.system_messages.push(msg);
        }
    }

    // 3. Defensively promote any orphaned waiters whose resource currently has no active owner.
    let unowned_waiter_resources: Vec<String> = {
        let mut stmt = tx
            .prepare(
                "SELECT DISTINCT w.resource_name
                 FROM lock_waiters w
                 LEFT JOIN locks l ON l.resource_name = w.resource_name
                 WHERE l.resource_name IS NULL
                 ORDER BY w.resource_name ASC",
            )
            .map_err(map_sqlite_err)?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(map_sqlite_err)?;
        let mut list = Vec::new();
        for row in rows {
            list.push(row.map_err(map_sqlite_err)?);
        }
        list
    };

    for res_name in unowned_waiter_resources {
        let promo = promote_head_waiter_counting_in_tx(tx, &res_name, now, now_str, side_effects)?;
        report.pruned_disconnected_waiters += promo.pruned_disconnected;
        report.pruned_plan_blocked_waiters += promo.pruned_plan_blocked;
        if let Some(p) = promo.promoted {
            report.promoted_waiters += 1;
            let msg_text = format!(
                "Lock '{}' promoted @{} (lease #{}).",
                res_name, p.worker_id, p.lock.lease_id
            );
            if let Some(msg) = insert_lock_system_event_in_tx(tx, &msg_text, now, now_str)? {
                side_effects.system_messages.push(msg);
            }
        }
    }

    Ok(report)
}

/// Promotes the earliest eligible active FIFO waiter on `resource_name`:
/// - Prunes any candidate whose WS `connection_id` is offline or superseded (`US-003 AC-2`).
/// - Prunes any candidate currently executing a gated mission in `Planning` or `AwaitingApproval`
///   so queued waiters cannot bypass the read-only plan phase lock ban (`REQ-034 R3`, `R5`),
///   and immediately advances to the next eligible FIFO waiter.
fn promote_head_waiter_counting_in_tx(
    tx: &Transaction<'_>,
    resource_name: &str,
    now: DateTime<Utc>,
    now_str: &str,
    side_effects: &mut TxSideEffects,
) -> Result<PromotionAttempt, DomainError> {
    struct WaiterCandidate {
        seq: i64,
        worker_id: String,
        connection_id: String,
        reason: String,
        requested_ttl_sec: i64,
        origin_request_id: Option<String>,
        require_delivery_ack: bool,
    }

    let candidates: Vec<WaiterCandidate> = {
        let mut stmt = tx
            .prepare(
                "SELECT seq, worker_id, connection_id, reason, requested_ttl_sec,
                        origin_request_id, require_delivery_ack
                 FROM lock_waiters
                 WHERE resource_name = ?1
                 ORDER BY seq ASC",
            )
            .map_err(map_sqlite_err)?;
        let rows = stmt
            .query_map(params![resource_name], |r| {
                Ok(WaiterCandidate {
                    seq: r.get(0)?,
                    worker_id: r.get(1)?,
                    connection_id: r.get(2)?,
                    reason: r.get(3)?,
                    requested_ttl_sec: r.get(4)?,
                    origin_request_id: r.get(5)?,
                    require_delivery_ack: r.get::<_, i64>(6)? != 0,
                })
            })
            .map_err(map_sqlite_err)?;
        let mut list = Vec::new();
        for row in rows {
            list.push(row.map_err(map_sqlite_err)?);
        }
        list
    };

    let mut pruned_disconnected = 0_usize;
    let mut pruned_plan_blocked = 0_usize;

    for candidate in candidates {
        // 1. Cross-check live worker connection (`US-003 AC-2`).
        let worker_live: bool = tx
            .query_row(
                "SELECT status, connection_id FROM workers WHERE worker_id = ?1",
                params![candidate.worker_id],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
            )
            .optional()
            .map_err(map_sqlite_err)?
            .is_some_and(|(status, cid)| {
                status != "offline" && cid.as_deref() == Some(candidate.connection_id.as_str())
            });

        tx.execute(
            "DELETE FROM lock_waiters WHERE seq = ?1",
            params![candidate.seq],
        )
        .map_err(map_sqlite_err)?;

        if !worker_live {
            pruned_disconnected += 1;
            side_effects
                .notify_resources
                .insert(resource_name.to_owned());
            continue;
        }

        // 2. Re-check gated mission `Planning`/`AwaitingApproval` restriction at promotion time (`REQ-034 R3`).
        if is_worker_plan_locked_in_tx(tx, &candidate.worker_id)? {
            pruned_plan_blocked += 1;
            side_effects
                .notify_resources
                .insert(resource_name.to_owned());
            continue;
        }

        // 3. Defense-in-depth: skip any waiter whose originating `request_id` was cancelled (`REQ-057 R1`).
        if let Some(rid) = candidate.origin_request_id.as_deref() {
            if is_request_cancelled_in_tx(tx, &candidate.worker_id, resource_name, rid, now_str)? {
                side_effects
                    .notify_resources
                    .insert(resource_name.to_owned());
                continue;
            }
        }

        let lease_id = allocate_lease_id_in_tx(tx, now_str)?;
        let ttl_clamped = candidate
            .requested_ttl_sec
            .clamp(MIN_LOCK_TTL_SEC as i64, MAX_LOCK_TTL_SEC as i64);
        let expires_at = now + Duration::seconds(ttl_clamped);
        let expires_str = format_utc_ts(expires_at);

        insert_active_lock_and_lease_in_tx(
            tx,
            resource_name,
            lease_id,
            &candidate.worker_id,
            &candidate.connection_id,
            &candidate.reason,
            ttl_clamped,
            now_str,
            &expires_str,
            candidate.origin_request_id.as_deref(),
            !candidate.require_delivery_ack,
        )?;

        let lock_dto = ResourceLockDto {
            resource_name: resource_name.to_owned(),
            owner_worker_id: candidate.worker_id.clone(),
            lease_id,
            reason: candidate.reason,
            acquired_at: now,
            expires_at,
        };
        let promoted = PromotedLease {
            worker_id: candidate.worker_id,
            connection_id: candidate.connection_id,
            resource_name: resource_name.to_owned(),
            lock: lock_dto.clone(),
        };
        side_effects.promoted.push(PromotedLease {
            worker_id: promoted.worker_id.clone(),
            connection_id: promoted.connection_id.clone(),
            resource_name: promoted.resource_name.clone(),
            lock: lock_dto,
        });
        side_effects
            .notify_resources
            .insert(resource_name.to_owned());
        return Ok(PromotionAttempt {
            promoted: Some(promoted),
            pruned_disconnected,
            pruned_plan_blocked,
        });
    }

    Ok(PromotionAttempt {
        promoted: None,
        pruned_disconnected,
        pruned_plan_blocked,
    })
}

struct EnqueuedWaiter {
    position: usize,
    expires_at: DateTime<Utc>,
    inserted: bool,
}

#[allow(clippy::too_many_arguments)]
fn enqueue_or_preserve_waiter_in_tx(
    tx: &Transaction<'_>,
    resource_name: &str,
    worker_id: &str,
    connection_id: &str,
    reason: &str,
    requested_ttl_sec: i64,
    now: DateTime<Utc>,
    now_str: &str,
    queue_timeout_sec: i64,
    origin_request_id: Option<&str>,
    require_delivery_ack: bool,
) -> Result<EnqueuedWaiter, DomainError> {
    let existing: Option<(i64, String)> = tx
        .query_row(
            "SELECT seq, expires_at
             FROM lock_waiters
             WHERE resource_name = ?1 AND worker_id = ?2",
            params![resource_name, worker_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(map_sqlite_err)?;

    let (seq, expires_at, inserted) = match existing {
        Some((seq, exp_str)) => {
            // Preserve original FIFO `seq`, expiration, and `origin_request_id` (`ADR-004`,
            // `REQ-057 R1`), while refreshing `connection_id` in case the worker reconnected.
            tx.execute(
                "UPDATE lock_waiters SET connection_id = ?1 WHERE seq = ?2",
                params![connection_id, seq],
            )
            .map_err(map_sqlite_err)?;
            (seq, parse_utc_ts(&exp_str)?, false)
        }
        None => {
            let expires_at = now + Duration::seconds(queue_timeout_sec);
            let expires_str = format_utc_ts(expires_at);
            tx.execute(
                "INSERT INTO lock_waiters (
                    resource_name, worker_id, connection_id, reason,
                    requested_ttl_sec, enqueued_at, expires_at,
                    origin_request_id, require_delivery_ack
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    resource_name,
                    worker_id,
                    connection_id,
                    reason,
                    requested_ttl_sec,
                    now_str,
                    expires_str,
                    origin_request_id,
                    i64::from(require_delivery_ack)
                ],
            )
            .map_err(map_sqlite_err)?;
            let seq = tx.last_insert_rowid();
            (seq, expires_at, true)
        }
    };

    let pos_i64: i64 = tx
        .query_row(
            "SELECT COUNT(*)
             FROM lock_waiters
             WHERE resource_name = ?1 AND seq <= ?2",
            params![resource_name, seq],
            |r| r.get(0),
        )
        .map_err(map_sqlite_err)?;

    Ok(EnqueuedWaiter {
        position: usize::try_from(pos_i64).unwrap_or(1),
        expires_at,
        inserted,
    })
}

fn allocate_lease_id_in_tx(tx: &Transaction<'_>, now_str: &str) -> Result<u64, DomainError> {
    let next_opt: Option<i64> = tx
        .query_row(
            "SELECT next_lease_id FROM hub_state WHERE id = 1",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_sqlite_err)?;

    match next_opt {
        Some(current) if current >= 1 => {
            let next_val = current.checked_add(1).ok_or_else(|| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    "Monotonic lock lease_id counter overflowed.",
                )
            })?;
            tx.execute(
                "UPDATE hub_state SET next_lease_id = ?1, updated_at = ?2 WHERE id = 1",
                params![next_val, now_str],
            )
            .map_err(map_sqlite_err)?;
            Ok(u64::try_from(current).unwrap_or(1))
        }
        _ => {
            tx.execute(
                "INSERT OR REPLACE INTO hub_state
                    (id, global_kill_switch, kill_reason, next_lease_id, updated_at)
                 VALUES (1, 0, NULL, 2, ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_err)?;
            Ok(1)
        }
    }
}

fn insert_lock_system_event_in_tx(
    tx: &Transaction<'_>,
    body_md: &str,
    now: DateTime<Utc>,
    now_str: &str,
) -> Result<Option<MessageDto>, DomainError> {
    let general_exists: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
            params![DEFAULT_ROOM_ID],
            |r| r.get::<_, i64>(0).map(|v| v != 0),
        )
        .map_err(map_sqlite_err)?;

    if !general_exists {
        return Ok(None);
    }

    let message_id = new_uuid_v7();
    tx.execute(
        "INSERT INTO messages (
            message_id, room_id, thread_id, sender_type, sender_id,
            kind, body_md, mentions_json, auto_fanout_used, created_at
         ) VALUES (?1, ?2, NULL, 'system', 'system', 'system_event', ?3, '[]', 0, ?4)",
        params![message_id, DEFAULT_ROOM_ID, body_md, now_str],
    )
    .map_err(map_sqlite_err)?;
    let seq_id = tx.last_insert_rowid();

    Ok(Some(MessageDto {
        is_interjection: false,
        message_id,
        room_id: DEFAULT_ROOM_ID.to_owned(),
        thread_id: None,
        seq_id,
        sender_type: SenderType::System,
        sender_id: "system".to_owned(),
        sender_display_name: "System".to_owned(),
        body_md: body_md.to_owned(),
        attachments: Vec::new(),
        created_at: now,
    }))
}

fn query_lock_by_resource_in_tx(
    tx: &Transaction<'_>,
    resource_name: &str,
) -> Result<Option<ResourceLockDto>, DomainError> {
    tx.query_row(
        "SELECT resource_name, owner_worker_id, lease_id, reason, acquired_at, expires_at
         FROM locks
         WHERE resource_name = ?1",
        params![resource_name],
        map_lock_row,
    )
    .optional()
    .map_err(map_sqlite_err)
}

/// Increments `hub_state.lock_revision` inside an active write transaction and returns the
/// matching `(locks, waiters, revision)` snapshot (`REQ-045 R2`).
pub(crate) fn bump_and_query_lock_snapshot_in_tx(
    tx: &Transaction<'_>,
    now_str: &str,
) -> Result<LockListResponse, DomainError> {
    tx.execute(
        "UPDATE hub_state
         SET lock_revision = lock_revision + 1,
             updated_at = ?1
         WHERE id = 1",
        params![now_str],
    )
    .map_err(map_sqlite_err)?;
    query_lock_snapshot_in_tx(tx)
}

/// Queries the complete ordered `(locks, waiters, revision)` snapshot inside an active SQLite
/// transaction.
pub(crate) fn query_lock_snapshot_in_tx(
    tx: &Transaction<'_>,
) -> Result<LockListResponse, DomainError> {
    let locks = {
        let mut stmt = tx
            .prepare(
                "SELECT resource_name, owner_worker_id, lease_id, reason, acquired_at, expires_at
                 FROM locks
                 ORDER BY resource_name ASC",
            )
            .map_err(map_sqlite_err)?;
        let rows = stmt.query_map([], map_lock_row).map_err(map_sqlite_err)?;
        let mut list = Vec::new();
        for row in rows {
            list.push(row.map_err(map_sqlite_err)?);
        }
        list
    };

    let waiters = {
        let mut stmt = tx
            .prepare(
                "SELECT resource_name, seq, worker_id, expires_at
                 FROM lock_waiters
                 ORDER BY resource_name ASC, seq ASC",
            )
            .map_err(map_sqlite_err)?;
        let rows = stmt.query_map([], map_waiter_row).map_err(map_sqlite_err)?;
        let mut list = Vec::new();
        for row in rows {
            list.push(row.map_err(map_sqlite_err)?);
        }
        list
    };

    let revision: u64 = tx
        .query_row(
            "SELECT lock_revision FROM hub_state WHERE id = 1",
            [],
            |r| r.get::<_, i64>(0).map(|v| u64::try_from(v).unwrap_or(0)),
        )
        .optional()
        .map_err(map_sqlite_err)?
        .unwrap_or(0);

    Ok(LockListResponse {
        locks,
        waiters,
        revision,
    })
}

pub(crate) fn collect_waiter_resources_by_conn_in_tx(
    tx: &Transaction<'_>,
    connection_id: &str,
) -> Result<Vec<String>, DomainError> {
    let mut stmt = tx
        .prepare("SELECT DISTINCT resource_name FROM lock_waiters WHERE connection_id = ?1")
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map(params![connection_id], |r| r.get::<_, String>(0))
        .map_err(map_sqlite_err)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row.map_err(map_sqlite_err)?);
    }
    Ok(out)
}

pub(crate) fn collect_waiter_resources_by_worker_in_tx(
    tx: &Transaction<'_>,
    worker_id: &str,
) -> Result<Vec<String>, DomainError> {
    let mut stmt = tx
        .prepare("SELECT DISTINCT resource_name FROM lock_waiters WHERE worker_id = ?1")
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map(params![worker_id], |r| r.get::<_, String>(0))
        .map_err(map_sqlite_err)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row.map_err(map_sqlite_err)?);
    }
    Ok(out)
}

/// Selector specifying which unconfirmed (`delivery_confirmed = 0`) locks belong to a closing or
/// superseded worker session (`REQ-058 R3`).
pub(crate) enum UnconfirmedLockSelector<'a> {
    /// All unconfirmed locks bound to a specific closing `connection_id`.
    Connection(&'a str),
    /// All unconfirmed locks owned by a kicked/revoked worker.
    Worker(&'a str),
    /// All unconfirmed locks owned by `worker_id` on connections other than `active_connection_id`.
    WorkerExceptConnection {
        worker_id: &'a str,
        active_connection_id: &'a str,
    },
}

/// Post-commit side effects returned by [`release_unconfirmed_locks_in_tx`].
#[derive(Debug, Default)]
pub(crate) struct UnconfirmedLockCleanupEffects {
    /// Number of unconfirmed locks released.
    pub(crate) released_count: usize,
    /// Resources whose lock/waiter state changed and require bounded-wait notification.
    pub(crate) affected_resources: Vec<String>,
    /// FIFO waiters atomically promoted upon releasing unconfirmed locks (`worker_id`, `connection_id`, `lock`).
    pub(crate) promoted: Vec<(String, String, ResourceLockDto)>,
}

/// Atomically releases all `Pending` (`delivery_state = 0`) and already-expired `Publishing`
/// (`delivery_state = 1 AND publish_grace_until <= now`) locks matching `selector` inside the
/// caller's `BEGIN IMMEDIATE` transaction and promotes the next eligible FIFO waiter for each
/// released resource (`REQ-058 R3`, `REQ-061 R2`, `REQ-062 R1`).
///
/// For any `Publishing` (`delivery_state = 1`) lock whose grace timer has not yet started
/// (`publish_grace_until IS NULL`), starts its bounded grace window (`now + publishing_grace_sec`)
/// upon disconnect so abandoned or crashed publishers auto-reclaim without cutting off live
/// sessions. `Published` (`delivery_state = 2`) locks are NEVER touched.
pub(crate) fn release_unconfirmed_locks_in_tx(
    tx: &Transaction<'_>,
    selector: UnconfirmedLockSelector<'_>,
    now: DateTime<Utc>,
    now_str: &str,
    publishing_grace_sec: u64,
) -> Result<UnconfirmedLockCleanupEffects, DomainError> {
    let grace_sec = i64::try_from(publishing_grace_sec.max(1)).unwrap_or(5);
    let grace_until_str = format_utc_ts(now + Duration::seconds(grace_sec));

    let targets: Vec<(String, u64)> = match selector {
        UnconfirmedLockSelector::Connection(conn_id) => {
            tx.execute(
                "UPDATE locks
                 SET publish_grace_until = ?1,
                     updated_at = ?2
                 WHERE owner_connection_id = ?3
                   AND delivery_state = 1
                   AND publish_grace_until IS NULL",
                params![grace_until_str, now_str, conn_id],
            )
            .map_err(map_sqlite_err)?;

            let mut stmt = tx
                .prepare(
                    "SELECT resource_name, lease_id
                     FROM locks
                     WHERE owner_connection_id = ?1
                       AND (
                           delivery_state = 0
                           OR (
                               delivery_state = 1
                               AND publish_grace_until IS NOT NULL
                               AND publish_grace_until <= ?2
                           )
                       )
                     ORDER BY resource_name ASC",
                )
                .map_err(map_sqlite_err)?;
            let rows = stmt
                .query_map(params![conn_id, now_str], |r| {
                    let lease_i64: i64 = r.get(1)?;
                    Ok((
                        r.get::<_, String>(0)?,
                        u64::try_from(lease_i64).unwrap_or(1),
                    ))
                })
                .map_err(map_sqlite_err)?;
            let mut list = Vec::new();
            for row in rows {
                list.push(row.map_err(map_sqlite_err)?);
            }
            list
        }
        UnconfirmedLockSelector::Worker(worker_id) => {
            tx.execute(
                "UPDATE locks
                 SET publish_grace_until = ?1,
                     updated_at = ?2
                 WHERE owner_worker_id = ?3
                   AND delivery_state = 1
                   AND publish_grace_until IS NULL",
                params![grace_until_str, now_str, worker_id],
            )
            .map_err(map_sqlite_err)?;

            let mut stmt = tx
                .prepare(
                    "SELECT resource_name, lease_id
                     FROM locks
                     WHERE owner_worker_id = ?1
                       AND (
                           delivery_state = 0
                           OR (
                               delivery_state = 1
                               AND publish_grace_until IS NOT NULL
                               AND publish_grace_until <= ?2
                           )
                       )
                     ORDER BY resource_name ASC",
                )
                .map_err(map_sqlite_err)?;
            let rows = stmt
                .query_map(params![worker_id, now_str], |r| {
                    let lease_i64: i64 = r.get(1)?;
                    Ok((
                        r.get::<_, String>(0)?,
                        u64::try_from(lease_i64).unwrap_or(1),
                    ))
                })
                .map_err(map_sqlite_err)?;
            let mut list = Vec::new();
            for row in rows {
                list.push(row.map_err(map_sqlite_err)?);
            }
            list
        }
        UnconfirmedLockSelector::WorkerExceptConnection {
            worker_id,
            active_connection_id,
        } => {
            tx.execute(
                "UPDATE locks
                 SET publish_grace_until = ?1,
                     updated_at = ?2
                 WHERE owner_worker_id = ?3
                   AND (owner_connection_id IS NULL OR owner_connection_id != ?4)
                   AND delivery_state = 1
                   AND publish_grace_until IS NULL",
                params![grace_until_str, now_str, worker_id, active_connection_id],
            )
            .map_err(map_sqlite_err)?;

            let mut stmt = tx
                .prepare(
                    "SELECT resource_name, lease_id
                     FROM locks
                     WHERE owner_worker_id = ?1
                       AND (owner_connection_id IS NULL OR owner_connection_id != ?2)
                       AND (
                           delivery_state = 0
                           OR (
                               delivery_state = 1
                               AND publish_grace_until IS NOT NULL
                               AND publish_grace_until <= ?3
                           )
                       )
                     ORDER BY resource_name ASC",
                )
                .map_err(map_sqlite_err)?;
            let rows = stmt
                .query_map(params![worker_id, active_connection_id, now_str], |r| {
                    let lease_i64: i64 = r.get(1)?;
                    Ok((
                        r.get::<_, String>(0)?,
                        u64::try_from(lease_i64).unwrap_or(1),
                    ))
                })
                .map_err(map_sqlite_err)?;
            let mut list = Vec::new();
            for row in rows {
                list.push(row.map_err(map_sqlite_err)?);
            }
            list
        }
    };

    let mut effects = UnconfirmedLockCleanupEffects::default();
    if targets.is_empty() {
        return Ok(effects);
    }

    let mut side_effects = TxSideEffects::default();
    for (resource_name, lease_id) in targets {
        tx.execute(
            "DELETE FROM locks WHERE resource_name = ?1",
            params![resource_name],
        )
        .map_err(map_sqlite_err)?;
        tx.execute(
            "DELETE FROM lock_request_refs WHERE resource_name = ?1",
            params![resource_name],
        )
        .map_err(map_sqlite_err)?;
        mark_lease_ended_in_tx(tx, lease_id, "released", now_str)?;
        effects.released_count += 1;
        side_effects.notify_resources.insert(resource_name.clone());
        let _promo = promote_head_waiter_counting_in_tx(
            tx,
            &resource_name,
            now,
            now_str,
            &mut side_effects,
        )?;
    }

    effects.affected_resources = side_effects.notify_resources.into_iter().collect();
    effects.promoted = side_effects
        .promoted
        .into_iter()
        .map(|p| (p.worker_id, p.connection_id, p.lock))
        .collect();
    Ok(effects)
}

fn map_lock_row(row: &rusqlite::Row<'_>) -> Result<ResourceLockDto, rusqlite::Error> {
    let acq_s: String = row.get(4)?;
    let exp_s: String = row.get(5)?;
    Ok(ResourceLockDto {
        resource_name: row.get(0)?,
        owner_worker_id: row.get(1)?,
        lease_id: u64::try_from(row.get::<_, i64>(2)?).unwrap_or(1),
        reason: row.get(3)?,
        acquired_at: parse_utc_ts_sql(&acq_s, 4)?,
        expires_at: parse_utc_ts_sql(&exp_s, 5)?,
    })
}

fn map_waiter_row(row: &rusqlite::Row<'_>) -> Result<LockWaiterDto, rusqlite::Error> {
    let exp_s: String = row.get(3)?;
    Ok(LockWaiterDto {
        resource_name: row.get(0)?,
        seq: row.get(1)?,
        worker_id: row.get(2)?,
        expires_at: parse_utc_ts_sql(&exp_s, 3)?,
    })
}

fn parse_utc_ts(raw: &str) -> Result<DateTime<Utc>, DomainError> {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Invalid persisted lock UTC timestamp '{raw}': {err}"),
            )
        })
}

fn parse_utc_ts_sql(raw: &str, col: usize) -> Result<DateTime<Utc>, rusqlite::Error> {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|err| {
            rusqlite::Error::FromSqlConversionFailure(
                col,
                rusqlite::types::Type::Text,
                Box::new(err),
            )
        })
}

fn map_sqlite_err(err: rusqlite::Error) -> DomainError {
    DomainError::new(
        ErrorCode::ErrInternal,
        format!("Lock database operation failed: {err}"),
    )
}
