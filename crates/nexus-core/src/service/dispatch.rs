//! Dispatch serialization (`DispatchFence` + per-worker `WorkerOutboundGate`) and Admin Kill
//! Switch / Resume coordinator (`ADR-006`, `BR-006`, `BR-007`, `REQ-009 R2`, `REQ-010 R1`,
//! `TASK-007`).
//!
//! # Unidirectional Lock Hierarchy (Deadlock-Free)
//!
//! `DispatchFence (tokio::sync::RwLock)` -> `WorkerOutboundGate (tokio::sync::Mutex)` ->
//! `HubStore` (single SQLite writer thread; leaf lock).
//!
//! Actual WebSocket I/O runs outside all locks in a dedicated per-connection outbound task
//! draining the worker's single FIFO `mpsc::Receiver<WorkerServerFrame>`.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use chrono::{DateTime, Utc};
use nexus_protocol::ws::{
    CancelReason, DispatchCancelPayload, DispatchRequestPayload, WorkerServerFrame,
};
use nexus_protocol::{
    AdapterKind, DomainError, ErrorCode, InternalReasonCode, KillSwitchRequest, KillSwitchResponse,
    KillSwitchScope, KillSwitchStateDto, LeaderType, MessageDto, MissionPhase, MissionTaskOutcome,
    ResumeKillSwitchRequest, RoomSummary, RunTriggerKind, SenderType, ThreadKind, ThreadStatus,
    ThreadSummary, WorkerRunDto, WorkerRunStatus, WorkerSummary, new_uuid_v7,
};
use rusqlite::{OptionalExtension, Transaction, params};
use tokio::sync::{Mutex as AsyncMutex, Notify, RwLock as AsyncRwLock};
use tokio_util::sync::CancellationToken;

use crate::domain::model::{ActorContext, DEFAULT_ROOM_ID, DomainEvent};
use crate::infra::fs::NexusDataDir;
use crate::infra::store::{HubStore, format_utc_ts};
use crate::ports::{Clock, EventPublisher};
use crate::service::room::query_worker_by_id;

/// Bounded single-FIFO outbound queue capacity per connected worker WebSocket (`REQ-009 R2`).
pub const WORKER_OUTBOUND_QUEUE_CAPACITY: usize = 256;

/// Bounded per-worker tombstone set size preventing late `dispatch.request` enqueue after
/// cancellation (`REQ-009 R2`, `REQ-010 R1`).
const MAX_CANCELLED_RUN_TOMBSTONES: usize = 4096;

/// Maximum UTF-8 byte length for a Kill Switch reason note.
const MAX_KILL_REASON_BYTES: usize = 512;

/// Outcome of a single `DispatchService::dispatch_start` attempt (`REQ-009 R2`, `REQ-010 R1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchStartOutcome {
    /// Atomically transitioned `queued -> running` in SQLite and enqueued `dispatch.request`
    /// onto the worker's single FIFO outbound channel.
    Dispatched,
    /// Skipped because the run was already cancelled (via Kill Switch, timeout, or thread cancel)
    /// either in `WorkerOutboundGate` or in SQLite; zero `dispatch.request` frames were sent.
    SkippedCancelled,
    /// Skipped because the run was marked `blocked_budget`.
    SkippedBlockedBudget,
    /// Skipped because the run was no longer in `queued` state.
    SkippedNotQueued,
    /// Worker outbound channel was detached, closed, or saturated; run was persisted as
    /// `failed (ERR_DISPATCH_SEND_FAILED)` with zero automatic retries (`ADR-006` §4).
    SendFailed,
}

/// Outcome of draining the next eligible queued run for a single worker (`REQ-047 R1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchNextOutcome {
    /// Atomically promoted the oldest eligible `queued` run to `running` and enqueued
    /// `dispatch.request` onto the worker's single FIFO outbound channel.
    Dispatched,
    /// Worker already has an active `running` execution; queued runs remain ordered in SQLite.
    Busy,
    /// No eligible `queued` runs exist for this worker.
    Empty,
    /// Worker currently has no live attached WS connection; queued runs remain `queued`.
    NotConnected,
    /// Post-CAS outbound FIFO push failed (closed/full); run was marked `failed (ERR_DISPATCH_SEND_FAILED)`.
    SendFailed,
}

#[derive(Debug, Default)]
struct CancelledRunSet {
    set: HashSet<String>,
    order: VecDeque<String>,
}

impl CancelledRunSet {
    fn insert(&mut self, run_id: &str) {
        if self.set.contains(run_id) {
            return;
        }
        if self.order.len() >= MAX_CANCELLED_RUN_TOMBSTONES {
            if let Some(oldest) = self.order.pop_front() {
                self.set.remove(&oldest);
            }
        }
        self.set.insert(run_id.to_owned());
        self.order.push_back(run_id.to_owned());
    }

    fn contains(&self, run_id: &str) -> bool {
        self.set.contains(run_id)
    }
}

/// Insertion-order-preserving deduplicated set of unsent `DispatchRequest` run IDs whose
/// `running -> failed (ERR_DISPATCH_SEND_FAILED)` SQLite transition has not yet committed.
///
/// Entries are NEVER dropped before SQLite `COMMIT` succeeds (`REQ-041 R1`).
#[derive(Debug, Default)]
struct PendingSendFailSet {
    set: HashSet<String>,
    order: VecDeque<String>,
}

impl PendingSendFailSet {
    fn insert(&mut self, run_id: String) {
        if self.set.insert(run_id.clone()) {
            self.order.push_back(run_id);
        }
    }

    fn extend<I: IntoIterator<Item = String>>(&mut self, iter: I) {
        for run_id in iter {
            self.insert(run_id);
        }
    }

    fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    fn len(&self) -> usize {
        self.order.len()
    }

    fn snapshot(&self) -> Vec<String> {
        self.order.iter().cloned().collect()
    }

    fn remove_all(&mut self, committed: &[String]) {
        if committed.is_empty() {
            return;
        }
        let mut removed_any = false;
        for rid in committed {
            if self.set.remove(rid) {
                removed_any = true;
            }
        }
        if removed_any {
            self.order.retain(|rid| self.set.contains(rid));
        }
    }
}

/// Non-blocking receive error from [`WorkerOutboundReceiver`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerRecvError {
    /// No frame is currently queued, while the worker outbound channel remains open.
    Empty,
    /// The worker outbound channel was closed (detached or forcibly disconnected on saturation).
    Disconnected,
}

#[derive(Debug)]
struct OutboundQueueInner {
    queue: VecDeque<WorkerServerFrame>,
    /// Unsent `DispatchRequest` run IDs preserved across synchronous receiver drop until a
    /// `DispatchService` cleanup path marks them `failed (ERR_DISPATCH_SEND_FAILED)` (`REQ-040 R1`).
    pending_fail_run_ids: Vec<String>,
    request_capacity: usize,
    closed: bool,
    receiver_alive: bool,
}

impl OutboundQueueInner {
    /// Moves any unsent `DispatchRequest` run IDs still in `queue` into `pending_fail_run_ids`
    /// and clears `queue`. Already-popped frames are never touched.
    fn move_unsent_to_pending(&mut self) {
        for queued in self.queue.drain(..) {
            if let WorkerServerFrame::DispatchRequest(req) = queued {
                self.pending_fail_run_ids.push(req.run_id);
            }
        }
    }

    /// Takes ownership of all unsent `DispatchRequest` run IDs from BOTH `pending_fail_run_ids`
    /// and `queue` (marking the queue closed and empty) so every termination path hands them off
    /// to `mark_purged_runs_send_failed` exactly once (`REQ-040 R1`).
    fn close_and_take_unsent_locked(&mut self) -> Vec<String> {
        self.move_unsent_to_pending();
        self.closed = true;
        std::mem::take(&mut self.pending_fail_run_ids)
    }
}

#[derive(Debug, Clone)]
struct OutboundQueueShared {
    inner: Arc<StdMutex<OutboundQueueInner>>,
    notify: Arc<Notify>,
    disconnect_token: CancellationToken,
}

impl OutboundQueueShared {
    fn new(request_capacity: usize, disconnect_token: CancellationToken) -> Self {
        Self {
            inner: Arc::new(StdMutex::new(OutboundQueueInner {
                queue: VecDeque::new(),
                pending_fail_run_ids: Vec::new(),
                request_capacity: request_capacity.max(1),
                closed: false,
                receiver_alive: true,
            })),
            notify: Arc::new(Notify::new()),
            disconnect_token,
        }
    }

    fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    fn is_live(&self) -> bool {
        if self.disconnect_token.is_cancelled() {
            return false;
        }
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        !guard.closed && guard.receiver_alive
    }

    fn try_send_request(&self, frame: WorkerServerFrame) -> GateSendOutcome {
        if self.disconnect_token.is_cancelled() {
            return GateSendOutcome::Closed;
        }
        let outcome = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if guard.closed || !guard.receiver_alive {
                GateSendOutcome::Closed
            } else if guard.queue.len() >= guard.request_capacity {
                GateSendOutcome::Full
            } else {
                guard.queue.push_back(frame);
                GateSendOutcome::Sent
            }
        };
        if outcome == GateSendOutcome::Sent {
            self.notify.notify_one();
        }
        outcome
    }

    /// Enqueues a `DispatchCancel` onto the single FIFO if capacity permits; if the channel is
    /// already closed or saturated (`len >= request_capacity`), purges all unsent queued frames so
    /// no stale `DispatchRequest` can be delivered, marks the channel closed, cancels the
    /// mandatory `disconnect_token` (forcing immediate WS teardown so any already-sent running
    /// execution is cancelled), and returns `Some(purged_request_run_ids)` (`REQ-039 R1`,
    /// `REQ-040 R1`).
    fn enqueue_cancel_or_purge_disconnect(&self, frame: WorkerServerFrame) -> Option<Vec<String>> {
        let mut purged_request_run_ids = Vec::new();
        let saturated_or_closed = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if !guard.closed
                && guard.receiver_alive
                && !self.disconnect_token.is_cancelled()
                && guard.queue.len() < guard.request_capacity
            {
                guard.queue.push_back(frame);
                false
            } else {
                purged_request_run_ids = guard.close_and_take_unsent_locked();
                true
            }
        };
        if saturated_or_closed {
            self.disconnect_token.cancel();
            self.notify.notify_waiters();
            Some(purged_request_run_ids)
        } else {
            self.notify.notify_one();
            None
        }
    }

    /// Closes the channel, cancels its `disconnect_token`, and takes ownership of every unsent
    /// `DispatchRequest` run ID (from both `queue` and `pending_fail_run_ids`) (`REQ-040 R1`).
    fn close_and_disconnect(&self) -> Vec<String> {
        let purged = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.close_and_take_unsent_locked()
        };
        self.disconnect_token.cancel();
        self.notify.notify_waiters();
        purged
    }

    /// Synchronously marks the receiver as dropped while preserving unsent `DispatchRequest` run
    /// IDs inside `pending_fail_run_ids` until a `DispatchService` cleanup path flushes them to
    /// SQLite (`REQ-040 R1`). Returns `true` if any unsent run IDs need DB failure rollup.
    fn mark_receiver_dropped_preserving_unsent(&self) -> bool {
        let has_pending = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.receiver_alive = false;
            guard.closed = true;
            guard.move_unsent_to_pending();
            !guard.pending_fail_run_ids.is_empty()
        };
        self.notify.notify_waiters();
        has_pending
    }
}

/// Gate-owned single-FIFO receiver drained by a worker's WebSocket outbound pump (`REQ-009 R2`,
/// `REQ-010 R1`, `REQ-039 R1`, `REQ-040 R1`, `REQ-042 R2`).
///
/// Paired with a mandatory [`CancellationToken`] and the hub's Tokio [`tokio::runtime::Handle`]
/// so saturation, detach, replacement, or receiver drop (even on a non-Tokio OS thread) uniformly
/// purges unsent requests and transitions their DB rows to `failed (ERR_DISPATCH_SEND_FAILED)`.
pub struct WorkerOutboundReceiver {
    worker_id: String,
    shared: OutboundQueueShared,
    service: DispatchService,
    runtime_handle: tokio::runtime::Handle,
}

impl std::fmt::Debug for WorkerOutboundReceiver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerOutboundReceiver")
            .field("worker_id", &self.worker_id)
            .field("shared", &self.shared)
            .finish()
    }
}

impl WorkerOutboundReceiver {
    /// Attempts to pop the next frame from the worker's single FIFO without blocking.
    pub fn try_recv(&mut self) -> Result<WorkerServerFrame, WorkerRecvError> {
        let mut guard = self
            .shared
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(frame) = guard.queue.pop_front() {
            Ok(frame)
        } else if guard.closed {
            Err(WorkerRecvError::Disconnected)
        } else {
            Err(WorkerRecvError::Empty)
        }
    }

    /// Awaits the next FIFO frame, returning `None` once the channel is detached or forcibly closed.
    pub async fn recv(&mut self) -> Option<WorkerServerFrame> {
        loop {
            let notified = self.shared.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut guard = self
                    .shared
                    .inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if let Some(frame) = guard.queue.pop_front() {
                    return Some(frame);
                }
                if guard.closed {
                    return None;
                }
            }
            notified.await;
        }
    }

    /// Gracefully closes this receiver and awaits failure rollup (`ERR_DISPATCH_SEND_FAILED`) for
    /// any unsent `DispatchRequest` frames still buffered in the FIFO (`REQ-040 R1`, `REQ-041 R1`).
    ///
    /// If the SQLite transition rolls back or fails, the unsent run IDs remain retained in the
    /// worker's `WorkerOutboundGate` pending failure queue for retry and the error is returned to
    /// the caller.
    pub async fn close(self) -> Result<(), DomainError> {
        let _ = self.shared.mark_receiver_dropped_preserving_unsent();
        self.service
            .finalize_closed_outbound(&self.worker_id, &self.shared)
            .await
    }

    /// Returns `true` if this outbound channel has been closed or disconnected.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        !self.shared.is_live()
    }

    /// Returns the mandatory disconnect token associated with this worker connection.
    #[must_use]
    pub fn disconnect_token(&self) -> &CancellationToken {
        &self.shared.disconnect_token
    }
}

impl Drop for WorkerOutboundReceiver {
    fn drop(&mut self) {
        let has_pending = self.shared.mark_receiver_dropped_preserving_unsent();
        if has_pending {
            let service = self.service.clone();
            let worker_id = self.worker_id.clone();
            let shared = self.shared.clone();
            let rt = self.runtime_handle.clone();
            // Always schedule on the captured hub Tokio runtime handle so dropping this receiver
            // outside a Tokio thread context (e.g. `std::thread::spawn`) still runs cleanup and
            // background reconciliation (`REQ-042 R2`).
            self.runtime_handle.spawn(async move {
                if let Err(err) = service.finalize_closed_outbound(&worker_id, &shared).await {
                    tracing::warn!(
                        worker_id = %worker_id,
                        error = %err,
                        "unsent dispatch failure cleanup after receiver drop failed; scheduling background reconciliation"
                    );
                    service.spawn_pending_send_failure_retry_on(&rt);
                }
            });
        }
    }
}

/// Per-worker outbound serialization gate holding the single FIFO WS frame channel, cancelled
/// run tombstones, and durable retryable pending send-failure run IDs (`REQ-009 R2`, `REQ-010 R1`,
/// `REQ-039 R1`, `REQ-041 R1`).
#[derive(Debug, Default)]
struct WorkerGateState {
    connection_id: Option<String>,
    outbound: Option<OutboundQueueShared>,
    cancelled_run_ids: CancelledRunSet,
    /// Unsent `DispatchRequest` run IDs whose `running -> failed (ERR_DISPATCH_SEND_FAILED)` DB
    /// transition has not yet committed. Cleared ONLY after SQLite `COMMIT` succeeds (`REQ-041 R1`).
    pending_send_fail_run_ids: PendingSendFailSet,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GateSendOutcome {
    Sent,
    Full,
    Closed,
}

impl WorkerGateState {
    fn is_cancelled(&self, run_id: &str) -> bool {
        self.cancelled_run_ids.contains(run_id)
    }

    fn mark_cancelled(&mut self, run_id: &str) {
        self.cancelled_run_ids.insert(run_id);
    }

    fn record_pending_send_failures<I: IntoIterator<Item = String>>(&mut self, run_ids: I) {
        self.pending_send_fail_run_ids.extend(run_ids);
    }

    fn harvest_dead_outbound(&mut self) {
        if self.outbound.as_ref().is_some_and(|o| !o.is_live()) {
            self.connection_id = None;
            if let Some(dead) = self.outbound.take() {
                let purged = dead.close_and_disconnect();
                self.record_pending_send_failures(purged);
            }
        }
    }

    fn detach_matching_outbound(&mut self, connection_id: &str) {
        if self.connection_id.as_deref() == Some(connection_id) {
            self.connection_id = None;
            if let Some(outbound) = self.outbound.take() {
                let purged = outbound.close_and_disconnect();
                self.record_pending_send_failures(purged);
            }
        } else {
            self.harvest_dead_outbound();
        }
    }

    fn detach_specific_outbound(&mut self, shared: &OutboundQueueShared) {
        if self
            .outbound
            .as_ref()
            .is_some_and(|current| current.ptr_eq(shared))
        {
            self.connection_id = None;
            self.outbound = None;
        }
        let purged = shared.close_and_disconnect();
        self.record_pending_send_failures(purged);
    }

    fn take_previous_outbound_for_replace(&mut self) {
        if let Some(previous) = self.outbound.take() {
            self.connection_id = None;
            let purged = previous.close_and_disconnect();
            self.record_pending_send_failures(purged);
        }
    }

    fn active_connection_id(&self) -> Option<&str> {
        let outbound = self.outbound.as_ref()?;
        if !outbound.is_live() {
            return None;
        }
        self.connection_id.as_deref()
    }

    fn try_send_request(&self, frame: WorkerServerFrame) -> GateSendOutcome {
        match &self.outbound {
            Some(outbound) => outbound.try_send_request(frame),
            None => GateSendOutcome::Closed,
        }
    }

    fn enqueue_cancel_or_disconnect(
        &mut self,
        frame: WorkerServerFrame,
        exclude_run_ids: &HashSet<&str>,
    ) {
        let Some(outbound) = self.outbound.as_ref() else {
            return;
        };
        if let Some(purged) = outbound.enqueue_cancel_or_purge_disconnect(frame) {
            self.connection_id = None;
            self.outbound = None;
            self.record_pending_send_failures(
                purged
                    .into_iter()
                    .filter(|rid| !exclude_run_ids.contains(rid.as_str())),
            );
        }
    }
}

/// Registry mapping `worker_id` -> `Arc<AsyncMutex<WorkerGateState>>`.
#[derive(Debug, Clone)]
pub struct WorkerGateRegistry {
    gates: Arc<StdMutex<HashMap<String, Arc<AsyncMutex<WorkerGateState>>>>>,
    retry_running: Arc<AtomicBool>,
    default_outbound_capacity: Arc<AtomicUsize>,
}

impl Default for WorkerGateRegistry {
    fn default() -> Self {
        Self {
            gates: Arc::new(StdMutex::new(HashMap::new())),
            retry_running: Arc::new(AtomicBool::new(false)),
            default_outbound_capacity: Arc::new(AtomicUsize::new(WORKER_OUTBOUND_QUEUE_CAPACITY)),
        }
    }
}

impl WorkerGateRegistry {
    fn gate_for(&self, worker_id: &str) -> Arc<AsyncMutex<WorkerGateState>> {
        let mut guard = self
            .gates
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(existing) = guard.get(worker_id) {
            return Arc::clone(existing);
        }
        let created = Arc::new(AsyncMutex::new(WorkerGateState::default()));
        guard.insert(worker_id.to_owned(), Arc::clone(&created));
        created
    }

    fn all_gates_sorted(&self) -> Vec<(String, Arc<AsyncMutex<WorkerGateState>>)> {
        let guard = self
            .gates
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut entries: Vec<_> = guard
            .iter()
            .map(|(wid, gate)| (wid.clone(), Arc::clone(gate)))
            .collect();
        entries.sort_by(|(a, _), (b, _)| a.cmp(b));
        entries
    }
}

/// Service owning `DispatchFence (RwLock)`, per-worker `WorkerOutboundGate`, and Admin
/// Kill Switch / Resume lifecycle (`ADR-006`, `REQ-009 R2`, `REQ-010 R1`, `TASK-007`).
#[derive(Clone)]
pub struct DispatchService {
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
    dispatch_fence: Arc<AsyncRwLock<()>>,
    gates: WorkerGateRegistry,
    fail_next_handoff_recheck: Arc<std::sync::atomic::AtomicBool>,
}

impl DispatchService {
    /// Creates a new `DispatchService`.
    #[must_use]
    pub fn new(
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
    ) -> Self {
        Self {
            store,
            clock,
            events,
            dispatch_fence: Arc::new(AsyncRwLock::new(())),
            gates: WorkerGateRegistry::default(),
            fail_next_handoff_recheck: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// Test hook: forces the next `enqueue_handoff_trigger_if_reserved` SQLite re-verification
    /// read to fail once with `ERR_INTERNAL` so rollback handling can be tested deterministically
    /// (`REQ-076 R2`).
    #[doc(hidden)]
    pub fn fail_next_handoff_recheck_for_test(&self) {
        self.fail_next_handoff_recheck
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Serializes a handoff state transition (e.g. `handle_failed` or unsent trigger rollback)
    /// inside the EXACT same `DispatchFence.read() -> WorkerOutboundGate(worker_id)` critical
    /// section used by `enqueue_handoff_trigger_if_reserved` (`REQ-076 R1`).
    pub async fn serialize_worker_handoff<T, F, Fut>(&self, worker_id: &str, f: F) -> T
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = T>,
    {
        let _fence_read = self.dispatch_fence.read().await;
        let gate_arc = self.gates.gate_for(worker_id);
        let _gate = gate_arc.lock().await;
        f().await
    }

    /// Returns a reference to the backing `HubStore`.
    #[must_use]
    pub fn store(&self) -> &Arc<HubStore> {
        &self.store
    }

    /// Configures the per-worker single-FIFO outbound queue capacity used by subsequent
    /// `register_and_attach_worker` attachments (clamped to `>= 1`).
    pub fn set_worker_outbound_queue_capacity(&self, capacity: usize) {
        self.gates
            .default_outbound_capacity
            .store(capacity.max(1), Ordering::SeqCst);
    }

    /// Returns the configured per-worker single-FIFO outbound queue capacity.
    #[must_use]
    pub fn worker_outbound_queue_capacity(&self) -> usize {
        self.gates
            .default_outbound_capacity
            .load(Ordering::SeqCst)
            .max(1)
    }

    /// Attaches a worker's live single-FIFO outbound channel (with default capacity
    /// [`WORKER_OUTBOUND_QUEUE_CAPACITY`]) and mandatory [`CancellationToken`] to its
    /// `WorkerOutboundGate`, returning the paired [`WorkerOutboundReceiver`] (`REQ-039 R1`,
    /// `REQ-041 R1`).
    ///
    /// Called by `WS /ws/worker` (`TASK-009`) or integration tests upon successful registration.
    pub async fn attach_worker_channel(
        &self,
        worker_id: &str,
        connection_id: &str,
        disconnect_token: CancellationToken,
    ) -> Result<WorkerOutboundReceiver, DomainError> {
        self.attach_worker_channel_with_capacity(
            worker_id,
            connection_id,
            WORKER_OUTBOUND_QUEUE_CAPACITY,
            disconnect_token,
        )
        .await
    }

    /// Attaches a worker's live single-FIFO outbound channel with an explicit request capacity
    /// (`>= 1`) and mandatory [`CancellationToken`] (`REQ-039 R1`, `REQ-040 R1`, `REQ-041 R1`).
    ///
    /// If a previous channel was attached to `worker_id` (or prior unsent-failure cleanups are
    /// pending), it is closed/detached and all unsent `DispatchRequest` runs are flushed to
    /// `failed (ERR_DISPATCH_SEND_FAILED)` in SQLite before installing the new channel. On DB
    /// failure, the unsent run IDs remain retained in `WorkerOutboundGate` for retry and `Err` is
    /// returned without attaching the replacement channel.
    pub async fn attach_worker_channel_with_capacity(
        &self,
        worker_id: &str,
        connection_id: &str,
        request_capacity: usize,
        disconnect_token: CancellationToken,
    ) -> Result<WorkerOutboundReceiver, DomainError> {
        let svc = self.clone();
        let worker_id = worker_id.to_owned();
        let connection_id = connection_id.to_owned();
        let shared = OutboundQueueShared::new(request_capacity, disconnect_token);

        let handle = tokio::spawn(async move {
            // Unidirectional lock order: DispatchFence.read() -> WorkerOutboundGate -> HubStore.
            let _fence_read = svc.dispatch_fence.read().await;
            let gate_arc = svc.gates.gate_for(&worker_id);
            let mut gate = gate_arc.lock().await;
            gate.take_previous_outbound_for_replace();
            flush_gate_pending_send_failures(&mut gate, &svc.store, &svc.clock, &svc.events)
                .await?;
            gate.connection_id = Some(connection_id);
            gate.outbound = Some(shared.clone());
            // Construct the receiver inside the owned task after flush succeeds so if the caller
            // aborts mid-await, dropping the JoinHandle drops the receiver and closes the new
            // channel cleanly. Capture the hub's Tokio handle so synchronous Drop works from any
            // thread (`REQ-042 R2`).
            Ok(WorkerOutboundReceiver {
                worker_id,
                shared,
                service: svc.clone(),
                runtime_handle: tokio::runtime::Handle::current(),
            })
        });

        handle.await.map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("attach_worker_channel critical task terminated unexpectedly: {err}"),
            )
        })?
    }

    /// Executes `register_fn` and attaches the worker's live single-FIFO outbound channel inside a
    /// single `DispatchFence.read()` -> `WorkerOutboundGate(worker_id)` -> `HubStore` critical
    /// section (`REQ-009 R2`, `REQ-010 R1`, `TASK-009`).
    ///
    /// Holding `DispatchFence.read()` + `WorkerOutboundGate(worker_id)` across registration commit
    /// and outbound attachment guarantees that no concurrent `trigger_kill_switch`
    /// (`DispatchFence.write()`) or `cancel_single_run` can interleave between `rebound_runs` /
    /// `kill_switch` snapshot commit and installing the worker's single-FIFO outbound channel.
    ///
    /// If the caller drops this future after registration commits but before receiving the result,
    /// `on_undelivered` is invoked immediately with the committed `connection_id` so the gate is
    /// detached and SQLite / in-memory session state converges cleanly to `offline`.
    pub async fn register_and_attach_worker<T, F, Fut, C, CFut>(
        &self,
        worker_id: &str,
        register_fn: F,
        on_undelivered: C,
    ) -> Result<(T, WorkerOutboundReceiver), DomainError>
    where
        T: Send + 'static,
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<(T, String, CancellationToken), DomainError>>
            + Send
            + 'static,
        C: FnOnce(String) -> CFut + Send + 'static,
        CFut: std::future::Future<Output = ()> + Send + 'static,
    {
        let svc = self.clone();
        let worker_id = worker_id.to_owned();
        let (deliver_tx, deliver_rx) =
            tokio::sync::oneshot::channel::<Result<(T, WorkerOutboundReceiver), DomainError>>();

        tokio::spawn(async move {
            let result: Result<(T, WorkerOutboundReceiver, String), DomainError> = async {
                // Unidirectional lock order: DispatchFence.read() -> WorkerOutboundGate -> HubStore.
                let _fence_read = svc.dispatch_fence.read().await;
                let gate_arc = svc.gates.gate_for(&worker_id);
                let mut gate = gate_arc.lock().await;
                gate.harvest_dead_outbound();
                flush_gate_pending_send_failures(&mut gate, &svc.store, &svc.clock, &svc.events)
                    .await?;

                let (outcome, connection_id, auth_revoke_token) = register_fn().await?;

                // Registration has committed; replace any superseded outbound channel and flush
                // its unsent requests (if a transient SQLite failure happens post-commit, retain
                // in the gate and schedule background reconciliation rather than failing a
                // committed registration).
                gate.take_previous_outbound_for_replace();
                if let Err(err) =
                    flush_gate_pending_send_failures(&mut gate, &svc.store, &svc.clock, &svc.events)
                        .await
                {
                    tracing::warn!(
                        worker_id = %worker_id,
                        error = %err,
                        "post-registration flush of superseded unsent dispatches failed; scheduled reconciliation"
                    );
                    svc.spawn_pending_send_failure_retry_on(&tokio::runtime::Handle::current());
                }

                // Derive a child token for outbound saturation/close so queue backpressure resets
                // ONLY disconnect this socket (`Close 4002`) without cancelling `auth_revoke_token`
                // (reserved for Admin kick, takeover, or credential rotation -> `Close 4001`,
                // `REQ-047 R3`).
                let outbound_disconnect_token = auth_revoke_token.child_token();
                let shared = OutboundQueueShared::new(
                    svc.worker_outbound_queue_capacity(),
                    outbound_disconnect_token,
                );
                gate.connection_id = Some(connection_id.clone());
                gate.outbound = Some(shared.clone());

                let receiver = WorkerOutboundReceiver {
                    worker_id: worker_id.clone(),
                    shared,
                    service: svc.clone(),
                    runtime_handle: tokio::runtime::Handle::current(),
                };
                Ok((outcome, receiver, connection_id))
            }
            .await;

            match result {
                Ok((outcome, receiver, connection_id)) => {
                    if deliver_tx.send(Ok((outcome, receiver))).is_err() {
                        // Caller dropped before taking ownership: detach gate and revert session.
                        let _ = svc.detach_worker_channel(&worker_id, &connection_id).await;
                        on_undelivered(connection_id).await;
                    }
                }
                Err(err) => {
                    let _ = deliver_tx.send(Err(err));
                }
            }
        });

        deliver_rx.await.map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "register_and_attach_worker critical task terminated unexpectedly.",
            )
        })?
    }

    /// Detaches a worker's outbound channel only if `connection_id` matches the currently attached
    /// connection, preventing a stale disconnect from clearing a newer session. Any unsent
    /// `DispatchRequest` runs still buffered in the detached FIFO (or retained from a prior failed
    /// cleanup) are transitioned to `failed (ERR_DISPATCH_SEND_FAILED)` inside the same critical
    /// section (`REQ-040 R1`, `REQ-041 R1`).
    pub async fn detach_worker_channel(
        &self,
        worker_id: &str,
        connection_id: &str,
    ) -> Result<(), DomainError> {
        let svc = self.clone();
        let worker_id = worker_id.to_owned();
        let connection_id = connection_id.to_owned();
        let handle = tokio::spawn(async move {
            let _fence_read = svc.dispatch_fence.read().await;
            let gate_arc = svc.gates.gate_for(&worker_id);
            let mut gate = gate_arc.lock().await;
            gate.detach_matching_outbound(&connection_id);
            flush_gate_pending_send_failures(&mut gate, &svc.store, &svc.clock, &svc.events)
                .await?;
            Ok(())
        });
        handle.await.map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("detach_worker_channel critical task terminated unexpectedly: {err}"),
            )
        })?
    }

    /// Finalizes a closed receiver's outbound channel under `DispatchFence.read()` ->
    /// `WorkerOutboundGate` -> `HubStore`, detaching the gate entry if it still points to `shared`
    /// and transitioning any unsent `DispatchRequest` runs to `failed (ERR_DISPATCH_SEND_FAILED)`
    /// (`REQ-040 R1`, `REQ-041 R1`). Runs in a cancellation-safe owned task.
    async fn finalize_closed_outbound(
        &self,
        worker_id: &str,
        shared: &OutboundQueueShared,
    ) -> Result<(), DomainError> {
        let svc = self.clone();
        let worker_id = worker_id.to_owned();
        let shared = shared.clone();
        let handle = tokio::spawn(async move {
            let _fence_read = svc.dispatch_fence.read().await;
            let gate_arc = svc.gates.gate_for(&worker_id);
            let mut gate = gate_arc.lock().await;
            gate.detach_specific_outbound(&shared);
            flush_gate_pending_send_failures(&mut gate, &svc.store, &svc.clock, &svc.events)
                .await?;
            Ok(())
        });
        handle.await.map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("finalize_closed_outbound critical task terminated unexpectedly: {err}"),
            )
        })?
    }

    /// Returns the number of unsent `DispatchRequest` run IDs currently retained in `worker_id`'s
    /// gate awaiting a committed `failed (ERR_DISPATCH_SEND_FAILED)` SQLite transition (`REQ-041 R1`).
    pub async fn pending_send_failure_count(&self, worker_id: &str) -> usize {
        let _fence_read = self.dispatch_fence.read().await;
        let gate_arc = self.gates.gate_for(worker_id);
        let mut gate = gate_arc.lock().await;
        gate.harvest_dead_outbound();
        gate.pending_send_fail_run_ids.len()
    }

    /// Reconciles all retained unsent `DispatchRequest` failure cleanups across every worker gate
    /// under `DispatchFence.read()` -> `WorkerOutboundGate` -> `HubStore` (`REQ-041 R1`).
    ///
    /// Returns the total number of run IDs committed to `failed (ERR_DISPATCH_SEND_FAILED)` (or
    /// already no longer `running`), or the first SQLite error encountered while retaining all
    /// uncommitted IDs for subsequent retry.
    pub async fn reconcile_pending_send_failures(&self) -> Result<usize, DomainError> {
        let svc = self.clone();
        let handle = tokio::spawn(async move {
            let all_gates = svc.gates.all_gates_sorted();
            let mut total_flushed = 0usize;
            let mut first_err: Option<DomainError> = None;
            for (_worker_id, gate_arc) in all_gates {
                let _fence_read = svc.dispatch_fence.read().await;
                let mut gate = gate_arc.lock().await;
                gate.harvest_dead_outbound();
                match flush_gate_pending_send_failures(
                    &mut gate,
                    &svc.store,
                    &svc.clock,
                    &svc.events,
                )
                .await
                {
                    Ok(flushed) => total_flushed += flushed,
                    Err(err) => {
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                }
            }
            if let Some(err) = first_err {
                Err(err)
            } else {
                Ok(total_flushed)
            }
        });
        handle.await.map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("reconcile_pending_send_failures task terminated unexpectedly: {err}"),
            )
        })?
    }

    async fn has_any_pending_send_failures(&self) -> bool {
        let all_gates = self.gates.all_gates_sorted();
        for (_worker_id, gate_arc) in all_gates {
            let _fence_read = self.dispatch_fence.read().await;
            let mut gate = gate_arc.lock().await;
            gate.harvest_dead_outbound();
            if !gate.pending_send_fail_run_ids.is_empty() {
                return true;
            }
        }
        false
    }

    /// Spawns at most one background reconciliation loop on `rt` when an already-committed path
    /// (such as synchronous receiver `Drop` or post-commit Kill Switch cleanup) encounters a
    /// transient SQLite failure (`REQ-041 R1`, `REQ-042 R1/R2`).
    fn spawn_pending_send_failure_retry_on(&self, rt: &tokio::runtime::Handle) {
        if self
            .gates
            .retry_running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }

        struct RetryGuard {
            flag: Arc<AtomicBool>,
            armed: bool,
        }
        impl Drop for RetryGuard {
            fn drop(&mut self) {
                if self.armed {
                    self.flag.store(false, Ordering::SeqCst);
                }
            }
        }

        let svc = self.clone();
        let flag = Arc::clone(&self.gates.retry_running);
        rt.spawn(async move {
            let mut guard = RetryGuard { flag, armed: true };
            let mut backoff_ms: u64 = 25;
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
                match svc.reconcile_pending_send_failures().await {
                    Ok(_) => {
                        if !svc.has_any_pending_send_failures().await {
                            svc.gates.retry_running.store(false, Ordering::SeqCst);
                            if svc.has_any_pending_send_failures().await
                                && svc
                                    .gates
                                    .retry_running
                                    .compare_exchange(
                                        false,
                                        true,
                                        Ordering::SeqCst,
                                        Ordering::SeqCst,
                                    )
                                    .is_ok()
                            {
                                backoff_ms = 25;
                                continue;
                            }
                            guard.armed = false;
                            return;
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            backoff_ms,
                            "retrying pending unsent dispatch failure SQLite reconciliation"
                        );
                    }
                }
                backoff_ms = (backoff_ms.saturating_mul(2)).min(500);
            }
        });
    }

    /// Returns whether `run_id` is currently recorded as cancelled in `worker_id`'s outbound gate.
    pub async fn is_run_cancelled_in_gate(&self, worker_id: &str, run_id: &str) -> bool {
        let gate_arc = self.gates.gate_for(worker_id);
        let gate = gate_arc.lock().await;
        gate.is_cancelled(run_id)
    }

    /// Queries the current global and room-level Kill Switch snapshot from SQLite.
    pub async fn kill_switch_state(&self) -> Result<KillSwitchStateDto, DomainError> {
        self.store.read(query_kill_switch_state).await
    }

    /// Executes the `dispatch_start` critical section under `DispatchFence.read()` ->
    /// `WorkerOutboundGate(worker_id)` -> `HubStore` (`REQ-009 R2`, `REQ-010 R1`, `ADR-006` §4):
    ///
    /// 1. Acquires `DispatchFence.read()` then `WorkerOutboundGate(worker_id)`.
    /// 2. Rejects immediately if `run_id` is already tombstoned in `cancelled_run_ids`.
    /// 3. Inside SQLite `BEGIN IMMEDIATE`, verifies `kill_switch == 0`, checks `status == 'queued'`,
    ///    and atomically CAS-transitions `queued -> running` (or marks `cancelled` if Kill Switch is
    ///    active, or `failed (ERR_DISPATCH_SEND_FAILED)` if no live channel is attached).
    /// 4. While STILL holding `DispatchFence.read()` + `WorkerOutboundGate`, pushes
    ///    `WorkerServerFrame::DispatchRequest` onto the worker's single FIFO outbound channel.
    /// 5. If pushing fails (channel closed/full), transitions `running -> failed
    ///    (ERR_DISPATCH_SEND_FAILED)` in SQLite while still holding the locks (no automatic retry).
    pub async fn dispatch_start(
        &self,
        worker_id: &str,
        run_id: &str,
        payload: DispatchRequestPayload,
    ) -> Result<DispatchStartOutcome, DomainError> {
        if payload.run_id != run_id {
            return Err(DomainError::validation(
                "DispatchRequestPayload.run_id must match dispatch_start run_id.",
            ));
        }

        // Execute the entire fence + gate + DB + FIFO enqueue (and send-failure DB rollup) in an
        // owned Tokio task so caller future cancellation/drop cannot split a committed DB state
        // transition from its outbound FIFO frame or premature lock release (`REQ-038 R1`).
        let svc = self.clone();
        let worker_id = worker_id.to_owned();
        let run_id = run_id.to_owned();
        let handle = tokio::spawn(async move {
            // Unidirectional lock order: DispatchFence.read() -> WorkerOutboundGate -> HubStore.
            let _fence_read = svc.dispatch_fence.read().await;
            let gate_arc = svc.gates.gate_for(&worker_id);
            let mut gate = gate_arc.lock().await;

            if gate.is_cancelled(&run_id) {
                return Ok(DispatchStartOutcome::SkippedCancelled);
            }

            // Harvest any dead attached outbound channel and flush all pending unsent-failure
            // cleanups (including retries from prior DB rollbacks) before new dispatch work
            // (`REQ-040 R1`, `REQ-041 R1`).
            gate.harvest_dead_outbound();
            flush_gate_pending_send_failures(&mut gate, &svc.store, &svc.clock, &svc.events)
                .await?;

            let attached_conn_id = gate.active_connection_id().map(str::to_owned);
            let worker_id_owned = worker_id.clone();
            let run_id_owned = run_id.clone();
            let clock_tx = Arc::clone(&svc.clock);
            let events_post = Arc::clone(&svc.events);

            enum CasStep {
                PromotedToRunning,
                AlreadyCancelled,
                KillSwitchCancelled,
                BlockedBudget,
                NotQueued,
                SendFailed,
            }

            let (step, _updated_run) = svc
                .store
                .write_with_post_commit(
                    move |tx| {
                        let now = clock_tx.now_utc();
                        let now_str = format_utc_ts(now);

                        let row: Option<(String, String, String)> = tx
                            .query_row(
                                "SELECT worker_id, room_id, status
                                 FROM worker_runs
                                 WHERE run_id = ?1",
                                params![run_id_owned],
                                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?;

                        let Some((db_worker_id, room_id, status)) = row else {
                            return Err(DomainError::not_found(format!(
                                "Worker run '{run_id_owned}' was not found."
                            )));
                        };
                        if db_worker_id != worker_id_owned {
                            return Err(DomainError::validation(format!(
                                "Worker run '{run_id_owned}' belongs to '@{db_worker_id}', not '@{worker_id_owned}'."
                            )));
                        }

                        match status.as_str() {
                            "cancelled" => return Ok((CasStep::AlreadyCancelled, None)),
                            "blocked_budget" => return Ok((CasStep::BlockedBudget, None)),
                            "queued" => {}
                            _ => return Ok((CasStep::NotQueued, None)),
                        }

                        let global_ks: bool = tx
                            .query_row(
                                "SELECT global_kill_switch FROM hub_state WHERE id = 1",
                                [],
                                |r| r.get::<_, i64>(0).map(|v| v != 0),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?
                            .unwrap_or(false);
                        let room_ks: bool = tx
                            .query_row(
                                "SELECT kill_switch FROM rooms WHERE room_id = ?1",
                                params![room_id],
                                |r| r.get::<_, i64>(0).map(|v| v != 0),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?
                            .unwrap_or(false);

                        if global_ks || room_ks {
                            tx.execute(
                                "UPDATE worker_runs
                                 SET status = 'cancelled',
                                     finished_at = ?1,
                                     error_message = 'kill_switch'
                                 WHERE run_id = ?2 AND status = 'queued'",
                                params![now_str, run_id_owned],
                            )
                            .map_err(map_sqlite_err)?;
                            let dto = query_worker_run_dto_in_tx(tx, &run_id_owned)?;
                            return Ok((CasStep::KillSwitchCancelled, dto));
                        }

                        // Verify the worker has a live attached channel matching its active DB connection.
                        let worker_db_conn: Option<(String, Option<String>)> = tx
                            .query_row(
                                "SELECT status, connection_id FROM workers WHERE worker_id = ?1",
                                params![worker_id_owned],
                                |r| Ok((r.get(0)?, r.get(1)?)),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?;

                        let live_conn_id = match (attached_conn_id, worker_db_conn) {
                            (Some(cid), Some((w_status, Some(db_cid))))
                                if w_status != "offline" && db_cid == cid =>
                            {
                                Some(cid)
                            }
                            _ => None,
                        };

                        let Some(conn_id) = live_conn_id else {
                            tx.execute(
                                "UPDATE worker_runs
                                 SET status = 'failed',
                                     finished_at = ?1,
                                     error_message = ?2
                                 WHERE run_id = ?3 AND status = 'queued'",
                                params![
                                    now_str,
                                    InternalReasonCode::ErrDispatchSendFailed.as_str(),
                                    run_id_owned
                                ],
                            )
                            .map_err(map_sqlite_err)?;
                            let dto = query_worker_run_dto_in_tx(tx, &run_id_owned)?;
                            return Ok((CasStep::SendFailed, dto));
                        };

                        let updated = tx
                            .execute(
                                "UPDATE worker_runs
                                 SET status = 'running',
                                     connection_id = ?1,
                                     started_at = ?2
                                 WHERE run_id = ?3 AND status = 'queued'",
                                params![conn_id, now_str, run_id_owned],
                            )
                            .map_err(map_sqlite_err)?;
                        if updated != 1 {
                            return Ok((CasStep::NotQueued, None));
                        }

                        let dto = query_worker_run_dto_in_tx(tx, &run_id_owned)?;
                        Ok((CasStep::PromotedToRunning, dto))
                    },
                    move |(_, maybe_dto)| {
                        if let Some(dto) = maybe_dto {
                            events_post.publish(DomainEvent::WorkerRunUpdated(dto.clone()));
                        }
                    },
                )
                .await?;

            match step {
                CasStep::AlreadyCancelled | CasStep::KillSwitchCancelled => {
                    gate.mark_cancelled(&run_id);
                    Ok(DispatchStartOutcome::SkippedCancelled)
                }
                CasStep::BlockedBudget => Ok(DispatchStartOutcome::SkippedBlockedBudget),
                CasStep::NotQueued => Ok(DispatchStartOutcome::SkippedNotQueued),
                CasStep::SendFailed => Ok(DispatchStartOutcome::SendFailed),
                CasStep::PromotedToRunning => {
                    // STILL holding `DispatchFence.read()` + `WorkerOutboundGate`: push
                    // `dispatch.request` onto the worker's single FIFO outbound channel.
                    if gate.is_cancelled(&run_id) {
                        return Ok(DispatchStartOutcome::SkippedCancelled);
                    }
                    match gate.try_send_request(WorkerServerFrame::DispatchRequest(payload)) {
                        GateSendOutcome::Sent => Ok(DispatchStartOutcome::Dispatched),
                        GateSendOutcome::Full | GateSendOutcome::Closed => {
                            gate.record_pending_send_failures(std::iter::once(run_id.clone()));
                            flush_gate_pending_send_failures(
                                &mut gate,
                                &svc.store,
                                &svc.clock,
                                &svc.events,
                            )
                            .await?;
                            Ok(DispatchStartOutcome::SendFailed)
                        }
                    }
                }
            }
        });

        handle.await.map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("dispatch_start critical task terminated unexpectedly: {err}"),
            )
        })?
    }

    /// Atomically inspects a single worker's live connection, Busy state (`running` count == 0),
    /// and oldest eligible `queued` run inside `DispatchFence.read()` ->
    /// `WorkerOutboundGate(worker_id)` -> `HubStore` (`REQ-047 R1`, `functional_spec.md` §FUNC-005).
    ///
    /// - If the worker is disconnected, returns [`DispatchNextOutcome::NotConnected`] WITHOUT
    ///   failing `queued` rows so they are collected upon reconnect.
    /// - If the worker already has any `running` execution, returns [`DispatchNextOutcome::Busy`]
    ///   so additional mentions stay queued in FIFO order (`created_at ASC, run_id ASC`).
    /// - Otherwise promotes at most ONE eligible `queued` run to `running`, transitions
    ///   `workers.status = 'busy'`, and pushes `dispatch.request` onto the single FIFO channel
    ///   while still holding `DispatchFence.read()` + `WorkerOutboundGate(worker_id)`.
    pub async fn dispatch_next_queued_for_worker<F>(
        &self,
        worker_id: &str,
        build_payload: F,
    ) -> Result<DispatchNextOutcome, DomainError>
    where
        F: FnOnce(&Transaction<'_>, &str) -> Result<DispatchRequestPayload, DomainError>
            + Send
            + 'static,
    {
        let svc = self.clone();
        let worker_id = worker_id.to_owned();
        let handle = tokio::spawn(async move {
            // Unidirectional lock order: DispatchFence.read() -> WorkerOutboundGate -> HubStore.
            let _fence_read = svc.dispatch_fence.read().await;
            let gate_arc = svc.gates.gate_for(&worker_id);
            let mut gate = gate_arc.lock().await;

            gate.harvest_dead_outbound();
            flush_gate_pending_send_failures(&mut gate, &svc.store, &svc.clock, &svc.events)
                .await?;

            let Some(attached_conn_id) = gate.active_connection_id().map(str::to_owned) else {
                return Ok(DispatchNextOutcome::NotConnected);
            };
            let gate_cancelled_snapshot = gate.cancelled_run_ids.set.clone();

            let worker_id_owned = worker_id.clone();
            let clock_tx = Arc::clone(&svc.clock);
            let events_post = Arc::clone(&svc.events);

            struct NextTxResult {
                outcome: NextStep,
                cancelled_ids: Vec<String>,
                run_updates: Vec<WorkerRunDto>,
                worker_summary: Option<WorkerSummary>,
            }
            enum NextStep {
                NotConnected,
                Busy,
                Empty,
                Promoted {
                    run_id: String,
                    payload: Box<DispatchRequestPayload>,
                },
            }

            let tx_res = svc
                .store
                .write_with_post_commit(
                    move |tx| -> Result<NextTxResult, DomainError> {
                        let now_str = format_utc_ts(clock_tx.now_utc());

                        // 1. Confirm worker is online on the exact attached `connection_id` and
                        //    fetch authoritative `active_generation` + `handoff_requested`.
                        let worker_db_conn: Option<(String, Option<String>, i64, i64)> = tx
                            .query_row(
                                "SELECT status, connection_id, active_generation, handoff_requested
                                 FROM workers
                                 WHERE worker_id = ?1",
                                params![worker_id_owned],
                                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?;

                        let (active_gen, handoff_requested) = match worker_db_conn {
                            Some((ref w_status, Some(ref db_cid), active_gen_i, handoff_req_i))
                                if w_status != "offline" && db_cid == &attached_conn_id =>
                            {
                                (
                                    u64::try_from(active_gen_i).unwrap_or(1).max(1),
                                    handoff_req_i != 0,
                                )
                            }
                            _ => {
                                return Ok(NextTxResult {
                                    outcome: NextStep::NotConnected,
                                    cancelled_ids: Vec::new(),
                                    run_updates: Vec::new(),
                                    worker_summary: None,
                                });
                            }
                        };

                        // 2. Busy / handoff guard: never start a second run concurrently or
                        //    preempt a scheduled/pending two-phase context handoff (`ADR-005`).
                        let has_pending_handoff: bool = tx
                            .query_row(
                                "SELECT EXISTS(
                                     SELECT 1 FROM handoffs
                                     WHERE worker_id = ?1 AND status = 'pending'
                                 )",
                                params![worker_id_owned],
                                |r| r.get::<_, i64>(0).map(|v| v != 0),
                            )
                            .map_err(map_sqlite_err)?;
                        let has_running: bool = tx
                            .query_row(
                                "SELECT EXISTS(
                                     SELECT 1 FROM worker_runs
                                     WHERE worker_id = ?1 AND status = 'running'
                                 )",
                                params![worker_id_owned],
                                |r| r.get::<_, i64>(0).map(|v| v != 0),
                            )
                            .map_err(map_sqlite_err)?;
                        if has_running || handoff_requested || has_pending_handoff {
                            return Ok(NextTxResult {
                                outcome: NextStep::Busy,
                                cancelled_ids: Vec::new(),
                                run_updates: Vec::new(),
                                worker_summary: None,
                            });
                        }

                        let global_ks: bool = tx
                            .query_row(
                                "SELECT global_kill_switch FROM hub_state WHERE id = 1",
                                [],
                                |r| r.get::<_, i64>(0).map(|v| v != 0),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?
                            .unwrap_or(false);

                        let queued_rows: Vec<(String, String)> = {
                            let mut stmt = tx
                                .prepare(
                                    "SELECT run_id, room_id
                                     FROM worker_runs
                                     WHERE worker_id = ?1 AND status = 'queued'
                                     ORDER BY created_at ASC, run_id ASC",
                                )
                                .map_err(map_sqlite_err)?;
                            let rows = stmt
                                .query_map(params![worker_id_owned], |r| {
                                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                                })
                                .map_err(map_sqlite_err)?;
                            let mut out = Vec::new();
                            for row in rows {
                                out.push(row.map_err(map_sqlite_err)?);
                            }
                            out
                        };

                        let mut cancelled_ids = Vec::new();
                        let mut run_updates = Vec::new();
                        let mut build_opt = Some(build_payload);

                        for (cand_run_id, cand_room_id) in queued_rows {
                            if gate_cancelled_snapshot.contains(&cand_run_id) {
                                tx.execute(
                                    "UPDATE worker_runs
                                     SET status = 'cancelled',
                                         finished_at = ?1,
                                         error_message = COALESCE(error_message, 'cancelled')
                                     WHERE run_id = ?2 AND status = 'queued'",
                                    params![now_str, cand_run_id],
                                )
                                .map_err(map_sqlite_err)?;
                                if let Some(dto) = query_worker_run_dto_in_tx(tx, &cand_run_id)? {
                                    run_updates.push(dto);
                                }
                                cancelled_ids.push(cand_run_id);
                                continue;
                            }

                            let room_ks: bool = tx
                                .query_row(
                                    "SELECT kill_switch FROM rooms WHERE room_id = ?1",
                                    params![cand_room_id],
                                    |r| r.get::<_, i64>(0).map(|v| v != 0),
                                )
                                .optional()
                                .map_err(map_sqlite_err)?
                                .unwrap_or(false);

                            if global_ks || room_ks {
                                tx.execute(
                                    "UPDATE worker_runs
                                     SET status = 'cancelled',
                                         finished_at = ?1,
                                         error_message = 'kill_switch'
                                     WHERE run_id = ?2 AND status = 'queued'",
                                    params![now_str, cand_run_id],
                                )
                                .map_err(map_sqlite_err)?;
                                if let Some(dto) = query_worker_run_dto_in_tx(tx, &cand_run_id)? {
                                    run_updates.push(dto);
                                }
                                cancelled_ids.push(cand_run_id);
                                continue;
                            }

                            let mut payload = if let Some(builder) = build_opt.take() {
                                builder(tx, &cand_run_id)?
                            } else {
                                unreachable!("builder consumed once upon first eligible run")
                            };
                            // Bind the queued run to the worker's authoritative `active_generation`
                            // at actual dispatch start so queued runs draining after a handoff
                            // belong to generation `#N+1` (`ADR-005`, `R4`).
                            payload.generation = active_gen;

                            let updated = tx
                                .execute(
                                    "UPDATE worker_runs
                                     SET status = 'running',
                                         connection_id = ?1,
                                         generation = ?2,
                                         started_at = ?3
                                     WHERE run_id = ?4 AND status = 'queued'",
                                    params![
                                        attached_conn_id,
                                        i64::try_from(active_gen).unwrap_or(1),
                                        now_str,
                                        cand_run_id
                                    ],
                                )
                                .map_err(map_sqlite_err)?;
                            if updated != 1 {
                                continue;
                            }

                            tx.execute(
                                "UPDATE workers
                                 SET status = 'busy',
                                     updated_at = ?1
                                 WHERE worker_id = ?2 AND status != 'offline'",
                                params![now_str, worker_id_owned],
                            )
                            .map_err(map_sqlite_err)?;

                            if let Some(dto) = query_worker_run_dto_in_tx(tx, &cand_run_id)? {
                                run_updates.push(dto);
                            }
                            let worker_summary = query_worker_by_id(tx, &worker_id_owned)?;

                            return Ok(NextTxResult {
                                outcome: NextStep::Promoted {
                                    run_id: cand_run_id,
                                    payload: Box::new(payload),
                                },
                                cancelled_ids,
                                run_updates,
                                worker_summary,
                            });
                        }

                        Ok(NextTxResult {
                            outcome: NextStep::Empty,
                            cancelled_ids,
                            run_updates,
                            worker_summary: None,
                        })
                    },
                    move |res| {
                        for dto in &res.run_updates {
                            events_post.publish(DomainEvent::WorkerRunUpdated(dto.clone()));
                        }
                        if let Some(worker) = &res.worker_summary {
                            events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                        }
                    },
                )
                .await?;

            for cid in &tx_res.cancelled_ids {
                gate.mark_cancelled(cid);
            }

            match tx_res.outcome {
                NextStep::NotConnected => Ok(DispatchNextOutcome::NotConnected),
                NextStep::Busy => Ok(DispatchNextOutcome::Busy),
                NextStep::Empty => Ok(DispatchNextOutcome::Empty),
                NextStep::Promoted { run_id, payload } => {
                    if gate.is_cancelled(&run_id) {
                        return Ok(DispatchNextOutcome::Empty);
                    }
                    match gate.try_send_request(WorkerServerFrame::DispatchRequest(*payload)) {
                        GateSendOutcome::Sent => Ok(DispatchNextOutcome::Dispatched),
                        GateSendOutcome::Full | GateSendOutcome::Closed => {
                            gate.record_pending_send_failures(std::iter::once(run_id));
                            flush_gate_pending_send_failures(
                                &mut gate,
                                &svc.store,
                                &svc.clock,
                                &svc.events,
                            )
                            .await?;
                            Ok(DispatchNextOutcome::SendFailed)
                        }
                    }
                }
            }
        });

        handle.await.map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!(
                    "dispatch_next_queued_for_worker critical task terminated unexpectedly: {err}"
                ),
            )
        })?
    }

    /// Enqueues a non-dispatch worker control frame (such as `handoff.trigger`) onto the worker's
    /// active single-FIFO `WorkerOutboundGate` when the attached `connection_id` matches
    /// `expected_connection_id` (`ADR-005`, `TASK-012`). Returns `Ok(true)` if enqueued, `Ok(false)`
    /// if the connection changed, closed, or saturated.
    pub async fn enqueue_worker_frame(
        &self,
        worker_id: &str,
        expected_connection_id: &str,
        frame: WorkerServerFrame,
    ) -> Result<bool, DomainError> {
        let _fence_read = self.dispatch_fence.read().await;
        let gate_arc = self.gates.gate_for(worker_id);
        let mut gate = gate_arc.lock().await;
        gate.harvest_dead_outbound();
        if gate.active_connection_id() != Some(expected_connection_id) {
            return Ok(false);
        }
        Ok(gate.try_send_request(frame) == GateSendOutcome::Sent)
    }

    /// Atomically verifies under `DispatchFence.read()` -> `WorkerOutboundGate(worker_id)` ->
    /// `HubStore` that `handoff_id` is STILL the active reservation for `(worker_id,
    /// expected_connection_id, expected_generation)` with zero `running` executions, zero
    /// `pending` handoffs, and no existing `handoffs` row for `handoff_id` (`REQ-075 R1`).
    ///
    /// Only after SQLite re-verification succeeds does this call invoke `try_claim` (for
    /// in-memory per-connection dispatch deduplication) and enqueue `frame` onto the worker's
    /// single-FIFO outbound gate; if enqueue fails, `rollback_claim` is invoked before releasing
    /// the gate lock.
    #[allow(clippy::too_many_arguments)]
    pub async fn enqueue_handoff_trigger_if_reserved<C, R>(
        &self,
        worker_id: &str,
        expected_connection_id: &str,
        handoff_id: &str,
        expected_generation: u64,
        frame: WorkerServerFrame,
        try_claim: C,
        rollback_claim: R,
    ) -> Result<bool, DomainError>
    where
        C: FnOnce() -> bool,
        R: FnOnce(),
    {
        let _fence_read = self.dispatch_fence.read().await;
        let gate_arc = self.gates.gate_for(worker_id);
        let mut gate = gate_arc.lock().await;
        gate.harvest_dead_outbound();
        if gate.active_connection_id() != Some(expected_connection_id) {
            return Ok(false);
        }

        if self
            .fail_next_handoff_recheck
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Simulated SQLite read failure during handoff trigger re-verification.",
            ));
        }

        let wid = worker_id.to_owned();
        let expected_cid = expected_connection_id.to_owned();
        let hid = handoff_id.to_owned();
        let still_valid: bool = self
            .store
            .read(move |conn| {
                struct WorkerReservationCheck {
                    status: String,
                    conn_id: Option<String>,
                    active_gen_i: i64,
                    handoff_req: i64,
                    req_id: Option<String>,
                }
                let row: Option<WorkerReservationCheck> = conn
                    .query_row(
                        "SELECT status, connection_id, active_generation,
                                handoff_requested, handoff_requested_id
                         FROM workers
                         WHERE worker_id = ?1",
                        params![wid],
                        |r| {
                            Ok(WorkerReservationCheck {
                                status: r.get(0)?,
                                conn_id: r.get(1)?,
                                active_gen_i: r.get(2)?,
                                handoff_req: r.get(3)?,
                                req_id: r.get(4)?,
                            })
                        },
                    )
                    .optional()
                    .map_err(map_sqlite_err)?;

                let Some(row) = row else {
                    return Ok(false);
                };
                if row.status == "offline"
                    || row.conn_id.as_deref() != Some(expected_cid.as_str())
                    || u64::try_from(row.active_gen_i).unwrap_or(1).max(1) != expected_generation
                    || row.handoff_req == 0
                    || row.req_id.as_deref() != Some(hid.as_str())
                {
                    return Ok(false);
                }

                let has_running: bool = conn
                    .query_row(
                        "SELECT EXISTS(
                             SELECT 1 FROM worker_runs
                             WHERE worker_id = ?1 AND status = 'running'
                         )",
                        params![wid],
                        |r| r.get::<_, i64>(0).map(|v| v != 0),
                    )
                    .map_err(map_sqlite_err)?;
                if has_running {
                    return Ok(false);
                }

                let has_pending: bool = conn
                    .query_row(
                        "SELECT EXISTS(
                             SELECT 1 FROM handoffs
                             WHERE worker_id = ?1 AND status = 'pending'
                         )",
                        params![wid],
                        |r| r.get::<_, i64>(0).map(|v| v != 0),
                    )
                    .map_err(map_sqlite_err)?;
                if has_pending {
                    return Ok(false);
                }

                let id_exists: bool = conn
                    .query_row(
                        "SELECT EXISTS(
                             SELECT 1 FROM handoffs
                             WHERE handoff_id = ?1
                         )",
                        params![hid],
                        |r| r.get::<_, i64>(0).map(|v| v != 0),
                    )
                    .map_err(map_sqlite_err)?;
                Ok(!id_exists)
            })
            .await?;

        if !still_valid {
            return Ok(false);
        }

        if !try_claim() {
            return Ok(false);
        }

        if gate.try_send_request(frame) != GateSendOutcome::Sent {
            rollback_claim();
            return Ok(false);
        }

        Ok(true)
    }

    /// Cancels a single queued or running worker execution (`timeout` or `thread_cancelled`)
    /// under `DispatchFence.read()` -> `WorkerOutboundGate(worker_id)` -> `HubStore`
    /// (`ADR-006` §4, `interface_contract.md` §3.2).
    pub async fn cancel_single_run(
        &self,
        worker_id: &str,
        run_id: &str,
        reason: CancelReason,
    ) -> Result<bool, DomainError> {
        let svc = self.clone();
        let worker_id = worker_id.to_owned();
        let run_id = run_id.to_owned();
        let handle = tokio::spawn(async move {
            let _fence_read = svc.dispatch_fence.read().await;
            let gate_arc = svc.gates.gate_for(&worker_id);
            let mut gate = gate_arc.lock().await;

            let worker_id_owned = worker_id.clone();
            let run_id_owned = run_id.clone();
            let reason_str = cancel_reason_str(reason);
            let clock_tx = Arc::clone(&svc.clock);
            let events_post = Arc::clone(&svc.events);

            let (cancelled, already_cancelled, was_running, _dto, _worker) = svc
                .store
                .write_with_post_commit(
                    move |tx| {
                        let now_str = format_utc_ts(clock_tx.now_utc());
                        let current_status: Option<String> = tx
                            .query_row(
                                "SELECT status FROM worker_runs WHERE run_id = ?1 AND worker_id = ?2",
                                params![run_id_owned, worker_id_owned],
                                |r| r.get(0),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?;

                        let Some(status) = current_status else {
                            return Ok((false, false, false, None, None));
                        };
                        if status == "cancelled" {
                            return Ok((false, true, false, None, None));
                        }
                        if status != "queued" && status != "running" {
                            return Ok((false, false, false, None, None));
                        }

                        let was_running = status == "running";
                        tx.execute(
                            "UPDATE worker_runs
                             SET status = 'cancelled',
                                 finished_at = ?1,
                                 error_message = ?2
                             WHERE run_id = ?3 AND status IN ('queued', 'running')",
                            params![now_str, reason_str, run_id_owned],
                        )
                        .map_err(map_sqlite_err)?;
                        let worker_summary = if was_running {
                            let remaining_running: i64 = tx
                                .query_row(
                                    "SELECT COUNT(*) FROM worker_runs
                                     WHERE worker_id = ?1 AND status = 'running'",
                                    params![worker_id_owned],
                                    |r| r.get(0),
                                )
                                .map_err(map_sqlite_err)?;
                            if remaining_running == 0 {
                                let changed = tx
                                    .execute(
                                        "UPDATE workers
                                         SET status = 'idle', updated_at = ?1
                                         WHERE worker_id = ?2 AND status = 'busy'",
                                        params![now_str, worker_id_owned],
                                    )
                                    .map_err(map_sqlite_err)?;
                                if changed > 0 {
                                    query_worker_by_id(tx, &worker_id_owned)?
                                } else {
                                    None
                                }
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        let dto = query_worker_run_dto_in_tx(tx, &run_id_owned)?;
                        Ok((true, false, was_running, dto, worker_summary))
                    },
                    move |(_, _, _, maybe_dto, maybe_worker)| {
                        if let Some(dto) = maybe_dto {
                            events_post.publish(DomainEvent::WorkerRunUpdated(dto.clone()));
                        }
                        if let Some(worker) = maybe_worker {
                            events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                        }
                    },
                )
                .await?;

            if cancelled || already_cancelled {
                gate.mark_cancelled(&run_id);
            }
            if was_running {
                let frame = WorkerServerFrame::DispatchCancel(DispatchCancelPayload {
                    run_id: run_id.clone(),
                    reason,
                });
                let exclude = HashSet::from([run_id.as_str()]);
                gate.enqueue_cancel_or_disconnect(frame, &exclude);
            } else {
                gate.harvest_dead_outbound();
            }
            flush_gate_pending_send_failures(&mut gate, &svc.store, &svc.clock, &svc.events)
                .await?;

            Ok(cancelled)
        });

        handle.await.map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("cancel_single_run critical task terminated unexpectedly: {err}"),
            )
        })?
    }

    /// Ends a Parallel Ask and atomically cancels its outstanding work before releasing the fence.
    pub async fn conclude_parallel_ask(
        &self,
        actor: &ActorContext,
        thread_id: &str,
    ) -> Result<ThreadSummary, DomainError> {
        actor.require_human()?;
        NexusDataDir::validate_single_segment(thread_id, "thread_id")?;
        let actor = actor.clone();
        let thread_id = thread_id.to_owned();
        let svc = self.clone();
        let task = tokio::spawn(async move {
            let _fence = svc.dispatch_fence.write().await;
            let clock = Arc::clone(&svc.clock);
            let events = Arc::clone(&svc.events);
            let reason = CancelReason::ThreadCancelled;
            let (summary, cancelled, _, _) = svc
                .store
                .write_with_post_commit(
                    move |tx| {
                        let summary = query_thread_summary(tx, &thread_id)?
                            .ok_or_else(|| DomainError::not_found("Thread was not found."))?;
                        actor.require_owner_or_admin(&summary.created_by)?;
                        if summary.kind != ThreadKind::ParallelAsk {
                            return Err(DomainError::feature_not_enabled(
                                "This thread kind is not available.",
                            ));
                        }
                        if summary.status != ThreadStatus::Open {
                            return Ok((summary, Vec::new(), Vec::new(), Vec::new()));
                        }
                        let now = format_utc_ts(clock.now_utc());
                        let mut stmt = tx
                            .prepare(
                                "SELECT worker_id, run_id, status = 'running'
                         FROM worker_runs WHERE thread_id = ?1 AND status IN ('queued', 'running')
                         ORDER BY worker_id, run_id",
                            )
                            .map_err(map_sqlite_err)?;
                        let cancelled = stmt
                            .query_map(params![thread_id], |r| {
                                Ok((
                                    r.get::<_, String>(0)?,
                                    r.get::<_, String>(1)?,
                                    r.get::<_, bool>(2)?,
                                ))
                            })
                            .map_err(map_sqlite_err)?
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(map_sqlite_err)?;
                        let (runs, workers) = record_cancelled_runs(tx, &cancelled, reason, &now)?;
                        tx.execute(
                            "UPDATE thread_participants SET response_status = 'cancelled'
                         WHERE thread_id = ?1 AND response_status = 'pending'",
                            params![thread_id],
                        )
                        .map_err(map_sqlite_err)?;
                        tx.execute(
                            "UPDATE threads SET status = 'completed', updated_at = ?2
                         WHERE thread_id = ?1",
                            params![thread_id, now],
                        )
                        .map_err(map_sqlite_err)?;
                        Ok((
                            ThreadSummary {
                                status: ThreadStatus::Completed,
                                ..summary
                            },
                            cancelled,
                            runs,
                            workers,
                        ))
                    },
                    move |(thread, _, runs, workers)| {
                        events.publish(DomainEvent::ThreadStateChanged(thread.clone()));
                        for run in runs {
                            events.publish(DomainEvent::WorkerRunUpdated(run.clone()));
                        }
                        for worker in workers {
                            events.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                        }
                    },
                )
                .await?;
            svc.send_committed_cancellations(&cancelled, reason).await;
            Ok(summary)
        });
        task.await.map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Thread conclusion task failed: {err}"),
            )
        })?
    }

    // Callers retain the write fence until committed cancellations are registered in each FIFO.
    async fn send_committed_cancellations(
        &self,
        cancelled: &[(String, String, bool)],
        reason: CancelReason,
    ) {
        let cancelled_run_set: HashSet<&str> =
            cancelled.iter().map(|(_, rid, _)| rid.as_str()).collect();
        let mut touched_workers = BTreeSet::new();
        for (worker_id, run_id, was_running) in cancelled {
            let gate_arc = self.gates.gate_for(worker_id);
            let mut gate = gate_arc.lock().await;
            gate.mark_cancelled(run_id);
            if *was_running {
                let frame = WorkerServerFrame::DispatchCancel(DispatchCancelPayload {
                    run_id: run_id.clone(),
                    reason,
                });
                gate.enqueue_cancel_or_disconnect(frame, &cancelled_run_set);
            }
            touched_workers.insert(worker_id);
        }
        let mut any_flush_failed = false;
        for worker_id in touched_workers {
            let gate_arc = self.gates.gate_for(worker_id);
            let mut gate = gate_arc.lock().await;
            if let Err(err) =
                flush_gate_pending_send_failures(&mut gate, &self.store, &self.clock, &self.events)
                    .await
            {
                tracing::warn!(
                    worker_id = %worker_id,
                    error = %err,
                    "purged unsent run cleanup failed after cancellation; retained for reconciliation"
                );
                any_flush_failed = true;
            }
        }
        if any_flush_failed {
            self.spawn_pending_send_failure_retry_on(&tokio::runtime::Handle::current());
        }
    }

    /// Activates room-scoped or global Kill Switch (`POST /api/v1/admin/kill-switch`, `Admin` ONLY,
    /// `BR-006`, `BR-007`, `REQ-009 R2`, `REQ-010 R1`).
    ///
    /// Holds `DispatchFence.write()` across BOTH the atomic SQLite cancel commit (runs + active
    /// threads including `Summarizing`) AND per-worker `WorkerOutboundGate` tombstone registration
    /// + `dispatch.cancel` FIFO enqueue inside an owned cancellation-safe task (`REQ-038 R1`).
    pub async fn trigger_kill_switch(
        &self,
        actor: &ActorContext,
        req: KillSwitchRequest,
    ) -> Result<KillSwitchResponse, DomainError> {
        actor.require_admin()?;
        let admin_id = match actor {
            ActorContext::Human { human_id, .. } => human_id.clone(),
            ActorContext::Worker { .. } => {
                return Err(DomainError::new(
                    ErrorCode::ErrHumanPrivilegeRequired,
                    "This endpoint requires Human Admin privileges.",
                ));
            }
        };

        let target_room = validate_kill_scope(req.scope, req.room_id)?;
        let reason_clean = req
            .reason
            .map(|r| r.trim().to_owned())
            .filter(|r| !r.is_empty());
        if let Some(r) = reason_clean.as_deref() {
            if r.len() > MAX_KILL_REASON_BYTES {
                return Err(DomainError::validation(format!(
                    "Kill Switch reason exceeds maximum length of {MAX_KILL_REASON_BYTES} bytes."
                )));
            }
        }

        let svc = self.clone();
        let scope = req.scope;
        let handle = tokio::spawn(async move {
            // Hold `DispatchFence.write()` across BOTH SQLite cancel commit AND gate registration +
            // `dispatch.cancel` FIFO enqueue (`REQ-010 R1`, `REQ-038 R1`).
            let _fence_write = svc.dispatch_fence.write().await;

            let clock_tx = Arc::clone(&svc.clock);
            let events_post = Arc::clone(&svc.events);

            struct KillCommitEnvelope {
                state: KillSwitchStateDto,
                changed_at: DateTime<Utc>,
                updated_room: Option<RoomSummary>,
                cancelled_runs: Vec<(String, String, bool)>,
                updated_run_dtos: Vec<WorkerRunDto>,
                updated_workers: Vec<WorkerSummary>,
                updated_thread_dtos: Vec<ThreadSummary>,
                system_message: Option<MessageDto>,
            }

            let commit = svc
                .store
                .write_with_post_commit(
                    move |tx| {
                        let now = clock_tx.now_utc();
                        let now_str = format_utc_ts(now);

                        match scope {
                            KillSwitchScope::Global => {
                                tx.execute(
                                    "UPDATE hub_state
                                     SET global_kill_switch = 1,
                                         kill_reason = ?1,
                                         kill_switch_revision = kill_switch_revision + 1,
                                         updated_at = ?2
                                     WHERE id = 1",
                                    params![reason_clean, now_str],
                                )
                                .map_err(map_sqlite_err)?;
                            }
                            KillSwitchScope::Room => {
                                let rid = target_room.as_deref().unwrap_or("");
                                let updated = tx
                                    .execute(
                                        "UPDATE rooms
                                         SET kill_switch = 1, updated_at = ?1
                                         WHERE room_id = ?2",
                                        params![now_str, rid],
                                    )
                                    .map_err(map_sqlite_err)?;
                                if updated == 0 {
                                    return Err(DomainError::not_found(format!(
                                        "Room '{rid}' was not found."
                                    )));
                                }
                                tx.execute(
                                    "UPDATE hub_state
                                     SET kill_switch_revision = kill_switch_revision + 1,
                                         updated_at = ?1
                                     WHERE id = 1",
                                    params![now_str],
                                )
                                .map_err(map_sqlite_err)?;
                            }
                        }

                        // 1. Collect and cancel all `queued` and `running` worker_runs in scope.
                        let cancelled_runs = collect_active_runs_in_tx(tx, target_room.as_deref())?;
                        let (updated_run_dtos, updated_workers) =
                            record_cancelled_runs(tx, &cancelled_runs, CancelReason::KillSwitch, &now_str)?;

                        // 2. Collect and cancel all non-terminal threads (including `summarizing`, `R7`).
                        let active_thread_ids =
                            collect_active_thread_ids_in_tx(tx, target_room.as_deref())?;
                        let mut updated_thread_dtos = Vec::with_capacity(active_thread_ids.len());
                        for tid in &active_thread_ids {
                            tx.execute(
                                "UPDATE threads
                                 SET status = 'cancelled',
                                     deadline_at = NULL,
                                     updated_at = ?1
                                 WHERE thread_id = ?2
                                   AND status NOT IN ('completed', 'budget_exhausted', 'timed_out', 'cancelled')",
                                params![now_str, tid],
                            )
                            .map_err(map_sqlite_err)?;
                            tx.execute(
                                "UPDATE thread_participants
                                 SET response_status = 'cancelled'
                                 WHERE thread_id = ?1 AND response_status = 'pending'",
                                params![tid],
                            )
                            .map_err(map_sqlite_err)?;
                            if let Some(dto) = query_thread_summary(tx, tid)? {
                                updated_thread_dtos.push(dto);
                            }
                        }

                        // 3. Emit a system event in the target room (or `#general` for global scope).
                        let sys_room = target_room.as_deref().unwrap_or(DEFAULT_ROOM_ID);
                        let scope_label = match scope {
                            KillSwitchScope::Global => "Global Kill Switch".to_owned(),
                            KillSwitchScope::Room => format!("Room Kill Switch ({sys_room})"),
                        };
                        let reason_suffix = reason_clean
                            .as_deref()
                            .map(|r| format!(" Reason: {r}"))
                            .unwrap_or_default();
                        let body = format!(
                            "{scope_label} activated by Admin ({admin_id}): cancelled {} run(s) and {} thread(s). Explicit Admin Resume required.{reason_suffix}",
                            cancelled_runs.len(),
                            active_thread_ids.len()
                        );
                        let system_message =
                            insert_system_event_in_tx(tx, sys_room, &body, now, &now_str)?;

                        let state = query_kill_switch_state(tx)?;
                        let updated_room = match target_room.as_deref() {
                            Some(rid) => query_room_summary_in_tx(tx, rid)?,
                            None => None,
                        };

                        Ok(KillCommitEnvelope {
                            state,
                            changed_at: now,
                            updated_room,
                            cancelled_runs,
                            updated_run_dtos,
                            updated_workers,
                            updated_thread_dtos,
                            system_message,
                        })
                    },
                    move |env| {
                        events_post.publish(DomainEvent::KillSwitchChanged {
                            state: env.state.clone(),
                            changed_at: env.changed_at,
                        });
                        if let Some(room) = &env.updated_room {
                            events_post.publish(DomainEvent::RoomUpdated(room.clone()));
                        }
                        for thread in &env.updated_thread_dtos {
                            events_post.publish(DomainEvent::ThreadStateChanged(thread.clone()));
                        }
                        for run in &env.updated_run_dtos {
                            events_post.publish(DomainEvent::WorkerRunUpdated(run.clone()));
                        }
                        for worker in &env.updated_workers {
                            events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                        }
                        if let Some(msg) = &env.system_message {
                            events_post.publish(DomainEvent::MessagePosted(msg.clone()));
                        }
                    },
                )
                .await?;

            // STILL holding `DispatchFence.write()`: register every cancelled run in its worker's
            // `WorkerOutboundGate`, enqueue `dispatch.cancel` onto the same single FIFO channel
            // for runs that were `running`, and flush purged unsent runs strictly per touched
            // worker gate (`REQ-009 R2`, `REQ-010 R1`, `REQ-038 R1`, `REQ-039 R1`, `REQ-041 R1`,
            // `REQ-042 R1`).
            //
            // Because the Kill Switch state, cancellations, and audit message have ALREADY
            // committed above, a post-commit failure while flushing a worker's purged sibling runs
            // MUST NOT turn this committed Kill Switch response into an API error (nor roll back
            // other workers' gates); affected run IDs stay retained in their worker gate and are
            // recovered by background/explicit reconciliation.
            svc.send_committed_cancellations(&commit.cancelled_runs, CancelReason::KillSwitch)
                .await;

            Ok(KillSwitchResponse {
                state: commit.state,
                cancelled_runs: commit.cancelled_runs.len(),
                cancelled_threads: commit.updated_thread_dtos.len(),
            })
        });

        handle.await.map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("trigger_kill_switch critical task terminated unexpectedly: {err}"),
            )
        })?
    }

    /// Explicitly clears room-scoped or global Kill Switch (`POST /api/v1/admin/resume`, `Admin`
    /// ONLY, `BR-006`, `BR-007`). Never auto-resumes previously cancelled runs or threads.
    pub async fn resume_kill_switch(
        &self,
        actor: &ActorContext,
        req: ResumeKillSwitchRequest,
    ) -> Result<KillSwitchStateDto, DomainError> {
        actor.require_admin()?;
        let admin_id = match actor {
            ActorContext::Human { human_id, .. } => human_id.clone(),
            ActorContext::Worker { .. } => {
                return Err(DomainError::new(
                    ErrorCode::ErrHumanPrivilegeRequired,
                    "This endpoint requires Human Admin privileges.",
                ));
            }
        };

        let target_room = validate_kill_scope(req.scope, req.room_id)?;
        let svc = self.clone();
        let scope = req.scope;
        let handle = tokio::spawn(async move {
            let _fence_write = svc.dispatch_fence.write().await;

            let clock_tx = Arc::clone(&svc.clock);
            let events_post = Arc::clone(&svc.events);

            let (state, _, _, _) = svc
                .store
                .write_with_post_commit(
                    move |tx| {
                        let now = clock_tx.now_utc();
                        let now_str = format_utc_ts(now);

                        match scope {
                            KillSwitchScope::Global => {
                                tx.execute(
                                    "UPDATE hub_state
                                     SET global_kill_switch = 0,
                                         kill_reason = NULL,
                                         kill_switch_revision = kill_switch_revision + 1,
                                         updated_at = ?1
                                     WHERE id = 1",
                                    params![now_str],
                                )
                                .map_err(map_sqlite_err)?;
                            }
                            KillSwitchScope::Room => {
                                let rid = target_room.as_deref().unwrap_or("");
                                let updated = tx
                                    .execute(
                                        "UPDATE rooms
                                         SET kill_switch = 0, updated_at = ?1
                                         WHERE room_id = ?2",
                                        params![now_str, rid],
                                    )
                                    .map_err(map_sqlite_err)?;
                                if updated == 0 {
                                    return Err(DomainError::not_found(format!(
                                        "Room '{rid}' was not found."
                                    )));
                                }
                                tx.execute(
                                    "UPDATE hub_state
                                     SET kill_switch_revision = kill_switch_revision + 1,
                                         updated_at = ?1
                                     WHERE id = 1",
                                    params![now_str],
                                )
                                .map_err(map_sqlite_err)?;
                            }
                        }

                        let sys_room = target_room.as_deref().unwrap_or(DEFAULT_ROOM_ID);
                        let scope_label = match scope {
                            KillSwitchScope::Global => "Global Kill Switch".to_owned(),
                            KillSwitchScope::Room => format!("Room Kill Switch ({sys_room})"),
                        };
                        let body = format!(
                            "{scope_label} resumed by Admin ({admin_id}). Autonomous dispatch re-enabled."
                        );
                        let system_message =
                            insert_system_event_in_tx(tx, sys_room, &body, now, &now_str)?;

                        let state = query_kill_switch_state(tx)?;
                        let updated_room = match target_room.as_deref() {
                            Some(rid) => query_room_summary_in_tx(tx, rid)?,
                            None => None,
                        };

                        Ok((state, now, updated_room, system_message))
                    },
                    move |(state, changed_at, updated_room, system_message)| {
                        events_post.publish(DomainEvent::KillSwitchChanged {
                            state: state.clone(),
                            changed_at: *changed_at,
                        });
                        if let Some(room) = updated_room {
                            events_post.publish(DomainEvent::RoomUpdated(room.clone()));
                        }
                        if let Some(msg) = system_message {
                            events_post.publish(DomainEvent::MessagePosted(msg.clone()));
                        }
                    },
                )
                .await?;

            Ok(state)
        });

        handle.await.map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("resume_kill_switch critical task terminated unexpectedly: {err}"),
            )
        })?
    }
}

/// Flushes a single worker gate's retained unsent `DispatchRequest` run IDs to SQLite
/// `failed (ERR_DISPATCH_SEND_FAILED)` and removes them from `gate.pending_send_fail_run_ids`
/// ONLY after SQLite `COMMIT` succeeds (`REQ-041 R1`).
async fn flush_gate_pending_send_failures(
    gate: &mut WorkerGateState,
    store: &Arc<HubStore>,
    clock: &Arc<dyn Clock>,
    events: &Arc<dyn EventPublisher>,
) -> Result<usize, DomainError> {
    if gate.pending_send_fail_run_ids.is_empty() {
        return Ok(0);
    }
    let snapshot = gate.pending_send_fail_run_ids.snapshot();
    let count = snapshot.len();
    mark_purged_runs_send_failed(store, clock, events, snapshot.clone()).await?;
    gate.pending_send_fail_run_ids.remove_all(&snapshot);
    Ok(count)
}

/// Marks any unsent `DispatchRequest` runs that were purged during channel termination or forced
/// saturation disconnect as `failed (ERR_DISPATCH_SEND_FAILED)` so they are never stranded in
/// `running` without a frame (`REQ-039 R1`, `REQ-040 R1`, `REQ-041 R1`).
async fn mark_purged_runs_send_failed(
    store: &Arc<HubStore>,
    clock: &Arc<dyn Clock>,
    events: &Arc<dyn EventPublisher>,
    purged_run_ids: Vec<String>,
) -> Result<(), DomainError> {
    if purged_run_ids.is_empty() {
        return Ok(());
    }
    let clock_tx = Arc::clone(clock);
    let events_post = Arc::clone(events);
    store
        .write_with_post_commit(
            move |tx| {
                let now_str = format_utc_ts(clock_tx.now_utc());
                let mut updated_dtos = Vec::with_capacity(purged_run_ids.len());
                let mut touched_workers = BTreeSet::new();
                for rid in purged_run_ids {
                    let updated = tx
                        .execute(
                            "UPDATE worker_runs
                             SET status = 'failed',
                                 finished_at = ?1,
                                 error_message = ?2
                             WHERE run_id = ?3 AND status = 'running'",
                            params![
                                now_str,
                                InternalReasonCode::ErrDispatchSendFailed.as_str(),
                                rid
                            ],
                        )
                        .map_err(map_sqlite_err)?;
                    if updated == 1 {
                        if let Some(dto) = query_worker_run_dto_in_tx(tx, &rid)? {
                            touched_workers.insert(dto.worker_id.clone());
                            updated_dtos.push(dto);
                        }
                    }
                }
                let mut updated_workers = Vec::new();
                for wid in touched_workers {
                    let remaining_running: i64 = tx
                        .query_row(
                            "SELECT COUNT(*) FROM worker_runs
                             WHERE worker_id = ?1 AND status = 'running'",
                            params![wid],
                            |r| r.get(0),
                        )
                        .map_err(map_sqlite_err)?;
                    if remaining_running == 0 {
                        let changed = tx
                            .execute(
                                "UPDATE workers
                                 SET status = 'idle', updated_at = ?1
                                 WHERE worker_id = ?2 AND status = 'busy'",
                                params![now_str, wid],
                            )
                            .map_err(map_sqlite_err)?;
                        if changed > 0 {
                            if let Some(summary) = query_worker_by_id(tx, &wid)? {
                                updated_workers.push(summary);
                            }
                        }
                    }
                }
                Ok((updated_dtos, updated_workers))
            },
            move |(dtos, workers)| {
                for dto in dtos {
                    events_post.publish(DomainEvent::WorkerRunUpdated(dto.clone()));
                }
                for worker in workers {
                    events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                }
            },
        )
        .await?;
    Ok(())
}

fn validate_kill_scope(
    scope: KillSwitchScope,
    room_id: Option<String>,
) -> Result<Option<String>, DomainError> {
    match scope {
        KillSwitchScope::Global => {
            if room_id.is_some() {
                return Err(DomainError::validation(
                    "room_id must not be provided when scope is 'global'.",
                ));
            }
            Ok(None)
        }
        KillSwitchScope::Room => {
            let Some(rid) = room_id else {
                return Err(DomainError::validation(
                    "room_id is required when scope is 'room'.",
                ));
            };
            NexusDataDir::validate_single_segment(&rid, "room_id")?;
            Ok(Some(rid))
        }
    }
}

const fn cancel_reason_str(reason: CancelReason) -> &'static str {
    match reason {
        CancelReason::KillSwitch => "kill_switch",
        CancelReason::Timeout => "timeout",
        CancelReason::ThreadCancelled => "thread_cancelled",
    }
}

pub(crate) fn query_kill_switch_state(
    conn: &rusqlite::Connection,
) -> Result<KillSwitchStateDto, DomainError> {
    let (global, revision): (bool, u64) = conn
        .query_row(
            "SELECT global_kill_switch, kill_switch_revision FROM hub_state WHERE id = 1",
            [],
            |r| {
                let g: i64 = r.get(0)?;
                let rev: i64 = r.get(1)?;
                Ok((g != 0, u64::try_from(rev).unwrap_or(0)))
            },
        )
        .optional()
        .map_err(map_sqlite_err)?
        .unwrap_or((false, 0));

    let mut stmt = conn
        .prepare("SELECT room_id FROM rooms WHERE kill_switch = 1 ORDER BY room_id ASC")
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(map_sqlite_err)?;
    let mut rooms = Vec::new();
    for row in rows {
        rooms.push(row.map_err(map_sqlite_err)?);
    }

    Ok(KillSwitchStateDto {
        global,
        rooms,
        revision,
    })
}

fn record_cancelled_runs(
    tx: &Transaction<'_>,
    cancelled: &[(String, String, bool)],
    reason: CancelReason,
    now: &str,
) -> Result<(Vec<WorkerRunDto>, Vec<WorkerSummary>), DomainError> {
    let mut updated_runs = Vec::with_capacity(cancelled.len());
    let mut affected_workers = BTreeSet::new();
    for (worker_id, run_id, was_running) in cancelled {
        tx.execute(
            "UPDATE worker_runs SET status = 'cancelled', finished_at = ?1, error_message = ?2
             WHERE run_id = ?3 AND status IN ('queued', 'running')",
            params![now, cancel_reason_str(reason), run_id],
        )
        .map_err(map_sqlite_err)?;
        if *was_running {
            affected_workers.insert(worker_id);
        }
        if let Some(run) = query_worker_run_dto_in_tx(tx, run_id)? {
            updated_runs.push(run);
        }
    }
    let mut updated_workers = Vec::new();
    for worker_id in affected_workers {
        let changed = tx
            .execute(
                "UPDATE workers SET status = 'idle', updated_at = ?1
             WHERE worker_id = ?2 AND status = 'busy' AND NOT EXISTS (
                 SELECT 1 FROM worker_runs WHERE worker_id = ?2 AND status = 'running'
             )",
                params![now, worker_id],
            )
            .map_err(map_sqlite_err)?;
        if changed > 0 {
            if let Some(worker) = query_worker_by_id(tx, worker_id)? {
                updated_workers.push(worker);
            }
        }
    }
    Ok((updated_runs, updated_workers))
}

fn collect_active_runs_in_tx(
    tx: &Transaction<'_>,
    room_id: Option<&str>,
) -> Result<Vec<(String, String, bool)>, DomainError> {
    let mut out = Vec::new();
    if let Some(rid) = room_id {
        let mut stmt = tx
            .prepare(
                "SELECT worker_id, run_id, status
                 FROM worker_runs
                 WHERE room_id = ?1 AND status IN ('queued', 'running')
                 ORDER BY worker_id ASC, run_id ASC",
            )
            .map_err(map_sqlite_err)?;
        let rows = stmt
            .query_map(params![rid], |r| {
                let status: String = r.get(2)?;
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    status == "running",
                ))
            })
            .map_err(map_sqlite_err)?;
        for row in rows {
            out.push(row.map_err(map_sqlite_err)?);
        }
    } else {
        let mut stmt = tx
            .prepare(
                "SELECT worker_id, run_id, status
                 FROM worker_runs
                 WHERE status IN ('queued', 'running')
                 ORDER BY worker_id ASC, run_id ASC",
            )
            .map_err(map_sqlite_err)?;
        let rows = stmt
            .query_map([], |r| {
                let status: String = r.get(2)?;
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    status == "running",
                ))
            })
            .map_err(map_sqlite_err)?;
        for row in rows {
            out.push(row.map_err(map_sqlite_err)?);
        }
    }
    Ok(out)
}

fn collect_active_thread_ids_in_tx(
    tx: &Transaction<'_>,
    room_id: Option<&str>,
) -> Result<Vec<String>, DomainError> {
    let mut out = Vec::new();
    if let Some(rid) = room_id {
        let mut stmt = tx
            .prepare(
                "SELECT thread_id
                 FROM threads
                 WHERE room_id = ?1
                   AND status NOT IN ('completed', 'budget_exhausted', 'timed_out', 'cancelled')
                 ORDER BY thread_id ASC",
            )
            .map_err(map_sqlite_err)?;
        let rows = stmt
            .query_map(params![rid], |r| r.get::<_, String>(0))
            .map_err(map_sqlite_err)?;
        for row in rows {
            out.push(row.map_err(map_sqlite_err)?);
        }
    } else {
        let mut stmt = tx
            .prepare(
                "SELECT thread_id
                 FROM threads
                 WHERE status NOT IN ('completed', 'budget_exhausted', 'timed_out', 'cancelled')
                 ORDER BY thread_id ASC",
            )
            .map_err(map_sqlite_err)?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(map_sqlite_err)?;
        for row in rows {
            out.push(row.map_err(map_sqlite_err)?);
        }
    }
    Ok(out)
}

pub(crate) fn query_worker_run_dto_in_tx(
    tx: &Transaction<'_>,
    run_id: &str,
) -> Result<Option<WorkerRunDto>, DomainError> {
    let row = tx
        .query_row(
            "SELECT run_id, worker_id, generation, room_id, thread_id, trigger_kind,
                    mission_phase, mission_task_id, mission_task_revision, mission_task_outcome,
                    suppressed_no_reply, status, adapter_kind, model_id
             FROM worker_runs
             WHERE run_id = ?1",
            params![run_id],
            |r| {
                let generation_i: i64 = r.get(2)?;
                let trigger_s: String = r.get(5)?;
                let phase_s: Option<String> = r.get(6)?;
                let rev_i: Option<i64> = r.get(8)?;
                let outcome_s: Option<String> = r.get(9)?;
                let suppressed_i: i64 = r.get(10)?;
                let status_s: String = r.get(11)?;
                let adapter_s: String = r.get(12)?;
                Ok(WorkerRunDto {
                    run_id: r.get(0)?,
                    worker_id: r.get(1)?,
                    generation: u64::try_from(generation_i).unwrap_or(1),
                    room_id: r.get(3)?,
                    thread_id: r.get(4)?,
                    trigger_kind: parse_trigger_kind(&trigger_s),
                    mission_phase: phase_s.as_deref().and_then(parse_mission_phase),
                    mission_task_id: r.get(7)?,
                    mission_task_revision: rev_i.and_then(|v| u32::try_from(v).ok()),
                    mission_task_outcome: outcome_s.as_deref().and_then(parse_mission_outcome),
                    suppressed_no_reply: suppressed_i != 0,
                    status: parse_run_status(&status_s),
                    adapter_kind: parse_adapter_kind(&adapter_s),
                    model_id: r.get(13)?,
                })
            },
        )
        .optional()
        .map_err(map_sqlite_err)?;
    Ok(row)
}

pub(super) fn query_thread_summary(
    tx: &rusqlite::Connection,
    thread_id: &str,
) -> Result<Option<ThreadSummary>, DomainError> {
    let row = tx
        .query_row(
            "SELECT t.thread_id, t.room_id, t.kind, t.status, t.created_by, t.moderator_id,
                    t.plan_version, t.approved_plan_version, t.approved_by_human_id,
                    h.display_name, t.approved_at, t.max_turns, t.used_turns
             FROM threads t
             LEFT JOIN humans h ON h.human_id = t.approved_by_human_id
             WHERE t.thread_id = ?1",
            params![thread_id],
            |r| {
                let kind_s: String = r.get(2)?;
                let status_s: String = r.get(3)?;
                let plan_ver: i64 = r.get(6)?;
                let app_ver: Option<i64> = r.get(7)?;
                let app_at: Option<String> = r.get(10)?;
                let max_turns: Option<i64> = r.get(11)?;
                let used_turns: i64 = r.get(12)?;
                Ok(ThreadSummary {
                    thread_id: r.get(0)?,
                    room_id: r.get(1)?,
                    kind: parse_thread_kind(&kind_s),
                    status: parse_thread_status(&status_s),
                    created_by: r.get(4)?,
                    moderator_id: r.get(5)?,
                    plan_version: u32::try_from(plan_ver).unwrap_or(0),
                    approved_plan_version: app_ver.and_then(|v| u32::try_from(v).ok()),
                    approved_by_human_id: r.get(8)?,
                    approved_by_display_name: r.get(9)?,
                    approved_at: app_at
                        .as_deref()
                        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                        .map(|dt| dt.with_timezone(&Utc)),
                    max_turns: max_turns.and_then(|v| u32::try_from(v).ok()).unwrap_or(0),
                    used_turns: u32::try_from(used_turns).unwrap_or(0),
                })
            },
        )
        .optional()
        .map_err(map_sqlite_err)?;
    Ok(row)
}

fn query_room_summary_in_tx(
    tx: &Transaction<'_>,
    room_id: &str,
) -> Result<Option<RoomSummary>, DomainError> {
    tx.query_row(
        "SELECT r.room_id, r.name, r.description, r.leader_type, r.leader_id,
                r.turn_budget, r.auto_turn_count, r.kill_switch,
                COALESCE(a.cnt, 0)
         FROM rooms r
         LEFT JOIN (
             SELECT room_id, COUNT(*) AS cnt
             FROM room_ambient_workers
             WHERE enabled = 1
             GROUP BY room_id
         ) a ON a.room_id = r.room_id
         WHERE r.room_id = ?1",
        params![room_id],
        |row| {
            let leader_s: String = row.get(3)?;
            let turn_budget: i64 = row.get(5)?;
            let auto_turn_count: i64 = row.get(6)?;
            let ks: i64 = row.get(7)?;
            let amb: i64 = row.get(8)?;
            Ok(RoomSummary {
                room_id: row.get(0)?,
                name: row.get(1)?,
                description: row.get(2)?,
                leader_type: parse_leader_type(&leader_s),
                leader_id: row.get(4)?,
                turn_budget: u32::try_from(turn_budget).unwrap_or(6),
                auto_turn_count: u32::try_from(auto_turn_count).unwrap_or(0),
                kill_switch: ks != 0,
                ambient_worker_count: u32::try_from(amb).unwrap_or(0),
            })
        },
    )
    .optional()
    .map_err(map_sqlite_err)
}

fn insert_system_event_in_tx(
    tx: &Transaction<'_>,
    room_id: &str,
    body_md: &str,
    now: DateTime<Utc>,
    now_str: &str,
) -> Result<Option<MessageDto>, DomainError> {
    let room_exists: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
            params![room_id],
            |r| r.get::<_, i64>(0).map(|v| v != 0),
        )
        .map_err(map_sqlite_err)?;
    if !room_exists {
        return Ok(None);
    }

    let message_id = new_uuid_v7();
    tx.execute(
        "INSERT INTO messages (
            message_id, room_id, thread_id, sender_type, sender_id,
            kind, body_md, mentions_json, auto_fanout_used, created_at
         ) VALUES (?1, ?2, NULL, 'system', 'system', 'system_event', ?3, '[]', 0, ?4)",
        params![message_id, room_id, body_md, now_str],
    )
    .map_err(map_sqlite_err)?;
    let seq_id = tx.last_insert_rowid();

    Ok(Some(MessageDto {
        message_id,
        room_id: room_id.to_owned(),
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

fn parse_leader_type(raw: &str) -> LeaderType {
    match raw {
        "human" => LeaderType::Human,
        "worker" => LeaderType::Worker,
        _ => LeaderType::None,
    }
}

fn parse_trigger_kind(raw: &str) -> RunTriggerKind {
    match raw {
        "parallel_ask" => RunTriggerKind::ParallelAsk,
        "debate" => RunTriggerKind::Debate,
        "mission" => RunTriggerKind::Mission,
        "handoff" => RunTriggerKind::Handoff,
        "ambient" => RunTriggerKind::Ambient,
        _ => RunTriggerKind::Mention,
    }
}

fn parse_mission_phase(raw: &str) -> Option<MissionPhase> {
    match raw {
        "planning" => Some(MissionPhase::Planning),
        "executing" => Some(MissionPhase::Executing),
        "summarizing" => Some(MissionPhase::Summarizing),
        _ => None,
    }
}

fn parse_mission_outcome(raw: &str) -> Option<MissionTaskOutcome> {
    match raw {
        "done" => Some(MissionTaskOutcome::Done),
        "in_progress" => Some(MissionTaskOutcome::InProgress),
        "blocked" => Some(MissionTaskOutcome::Blocked),
        "invalid" => Some(MissionTaskOutcome::Invalid),
        _ => None,
    }
}

fn parse_run_status(raw: &str) -> WorkerRunStatus {
    match raw {
        "queued" => WorkerRunStatus::Queued,
        "running" => WorkerRunStatus::Running,
        "succeeded" => WorkerRunStatus::Succeeded,
        "failed" => WorkerRunStatus::Failed,
        "blocked_budget" => WorkerRunStatus::BlockedBudget,
        _ => WorkerRunStatus::Cancelled,
    }
}

fn parse_adapter_kind(raw: &str) -> AdapterKind {
    match raw {
        "claude_code" => AdapterKind::ClaudeCode,
        "codex" => AdapterKind::Codex,
        "gemini" => AdapterKind::Gemini,
        "openai_compatible" => AdapterKind::OpenAiCompatible,
        _ => AdapterKind::GenericCommand,
    }
}

fn parse_thread_kind(raw: &str) -> ThreadKind {
    match raw {
        "parallel_ask" => ThreadKind::ParallelAsk,
        "debate" => ThreadKind::Debate,
        "mission" => ThreadKind::Mission,
        _ => ThreadKind::Chat,
    }
}

fn parse_thread_status(raw: &str) -> ThreadStatus {
    match raw {
        "open" => ThreadStatus::Open,
        "planning" => ThreadStatus::Planning,
        "awaiting_approval" => ThreadStatus::AwaitingApproval,
        "executing" => ThreadStatus::Executing,
        "paused" => ThreadStatus::Paused,
        "summarizing" => ThreadStatus::Summarizing,
        "completed" => ThreadStatus::Completed,
        "budget_exhausted" => ThreadStatus::BudgetExhausted,
        "timed_out" => ThreadStatus::TimedOut,
        _ => ThreadStatus::Cancelled,
    }
}

fn map_sqlite_err(err: rusqlite::Error) -> DomainError {
    DomainError::new(
        ErrorCode::ErrInternal,
        format!("Dispatch database operation failed: {err}"),
    )
}
