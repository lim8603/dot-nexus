//! Room, monotonic message timeline, streaming attachment persistence, and UI snapshot service
//! (`TASK-004`, `TASK-007`, `interface_contract.md` §2.2 & §3.1).

use std::collections::{HashMap, HashSet};
use std::io::ErrorKind;
use std::path::PathBuf;
#[cfg(test)]
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex as StdMutex};
use std::thread;
use std::time::Duration;

use cap_std::fs::Dir;
use chrono::{DateTime, Utc};
use nexus_protocol::ws::UiSnapshotInit;
use nexus_protocol::{
    ActorScope, AdapterKind, AttachmentDto, ContextMetricKind, CreateRoomRequest, DomainError,
    ErrorCode, HumanIdentity, HumanPresenceDto, KillSwitchStateDto, LeaderType, LockWaiterDto,
    MessageDto, MessageListResponse, PostMessageRequest, ResourceLockDto, RoomSummary, SenderType,
    SetRoomBudgetRequest, SetRoomLeaderRequest, ThreadKind, ThreadStatus, ThreadSummary,
    TransferLeaderRequest, WorkerMode, WorkerRunDto, WorkerStatus, WorkerSummary, new_uuid_v7,
};
use rusqlite::types::Value as SqlValue;
use rusqlite::{OptionalExtension, params, params_from_iter};

use crate::domain::blind_guard::{filter_blind_messages, is_blind_active};
use crate::domain::media::sanitize_original_filename;
use crate::domain::mention::{extract_dispatchable_mentions, validate_slug};
use crate::domain::model::{
    ActorContext, DEFAULT_ROOM_TURN_BUDGET, DomainEvent, MAX_AUTO_FANOUT, MAX_MESSAGE_BYTES,
    MAX_ROOM_TURN_BUDGET,
};
use crate::infra::fs::NexusDataDir;
use crate::infra::orchestration::query_worker_run_dto_in_tx;
use crate::infra::store::{HubStore, InFlightUploadGuard, format_utc_ts};
use crate::ports::{Clock, EventPublisher};

/// Maximum number of messages returned in a single `GET /api/v1/rooms/{room_id}/messages` query.
pub const MAX_MESSAGE_PAGE_LIMIT: usize = 200;

/// Default page size for `GET /api/v1/rooms/{room_id}/messages`.
pub const DEFAULT_MESSAGE_PAGE_LIMIT: usize = 50;

/// Maximum number of attachments linked to a single message.
pub const MAX_ATTACHMENTS_PER_MESSAGE: usize = 20;

/// Maximum length of a room description in UTF-8 bytes.
pub const MAX_ROOM_DESCRIPTION_BYTES: usize = 1024;

/// Query parameters for `GET /api/v1/rooms/{room_id}/messages`.
#[derive(Debug, Clone, Default)]
pub struct MessageListQuery {
    /// Return messages strictly after this `seq_id` (ascending).
    pub after_seq: Option<i64>,
    /// Return latest `limit` messages strictly before this `seq_id` (returned ascending).
    pub before_seq: Option<i64>,
    /// Optional thread filter (`None` returns main room timeline where `thread_id IS NULL`
    /// unless `include_threads` is `true`).
    pub thread_id: Option<String>,
    /// When `true` (mutually exclusive with `thread_id`), returns messages across both the main
    /// room timeline and all threads in the room ordered by monotonic `seq_id`, still enforcing
    /// per-thread `BlindGuard` before SQL `LIMIT` (`REQ-027 R2`).
    pub include_threads: bool,
    /// Page size (`1..=200`, default `50`).
    pub limit: Option<usize>,
}

/// Verified attachment metadata to commit after streaming upload finishes.
#[derive(Debug, Clone)]
pub struct UploadedAttachmentCommit {
    /// Generated attachment UUID v7.
    pub attachment_id: String,
    /// Owning room identifier.
    pub room_id: String,
    /// Sanitized original filename (display only; never used for disk paths).
    pub original_filename: String,
    /// Detected canonical MIME type.
    pub mime_type: String,
    /// Verified written byte length.
    pub byte_size: u64,
    /// Lowercase SHA-256 hex digest computed during streaming.
    pub sha256: String,
    /// Whether inline rendering is safe (`false` forces attachment + CSP sandbox).
    pub is_inline_safe: bool,
}

/// Persisted attachment record plus opened read-only capability file handle for streaming download.
pub struct OpenedAttachmentDownload {
    /// Attachment metadata DTO.
    pub metadata: AttachmentDto,
    /// Opened read-only, non-link regular file handle under `.nexus/files/<room_id>/<attachment_id>`.
    pub file: std::fs::File,
    /// Verified byte length of the opened file handle on disk.
    pub disk_byte_size: u64,
}

const DEFAULT_ORPHAN_RETRY_INITIAL_BACKOFF: Duration = Duration::from_millis(50);
const DEFAULT_ORPHAN_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(5);

struct OrphanCleanupEntry {
    room_dir: Arc<Dir>,
    filename: String,
    context: &'static str,
    attempts: u32,
}

struct OrphanQueueState {
    pending: Vec<OrphanCleanupEntry>,
    worker_running: bool,
    shutdown: bool,
    initial_backoff: Duration,
    max_backoff: Duration,
}

impl Default for OrphanQueueState {
    fn default() -> Self {
        Self {
            pending: Vec::new(),
            worker_running: false,
            shutdown: false,
            initial_backoff: DEFAULT_ORPHAN_RETRY_INITIAL_BACKOFF,
            max_backoff: DEFAULT_ORPHAN_RETRY_MAX_BACKOFF,
        }
    }
}

/// Shared synchronization state for the runtime-independent OS-thread orphan cleanup retry worker
/// (`REQ-026 R1`, `REQ-026 R2`, `REQ-027 R1`).
struct OrphanCleanupInner {
    state: StdMutex<OrphanQueueState>,
    condvar: Condvar,
    #[cfg(test)]
    fail_remaining_removes: AtomicU32,
    #[cfg(test)]
    after_batch_hook: StdMutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Default for OrphanCleanupInner {
    fn default() -> Self {
        Self {
            state: StdMutex::new(OrphanQueueState::default()),
            condvar: Condvar::new(),
            #[cfg(test)]
            fail_remaining_removes: AtomicU32::new(0),
            #[cfg(test)]
            after_batch_hook: StdMutex::new(None),
        }
    }
}

impl OrphanCleanupInner {
    fn try_remove_file(&self, room_dir: &Dir, filename: &str) -> std::io::Result<()> {
        #[cfg(test)]
        {
            let mut cur = self.fail_remaining_removes.load(Ordering::Acquire);
            while cur > 0 {
                match self.fail_remaining_removes.compare_exchange_weak(
                    cur,
                    cur - 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        return Err(std::io::Error::other(
                            "injected transient orphan file removal failure",
                        ));
                    }
                    Err(actual) => cur = actual,
                }
            }
        }
        room_dir.remove_file(filename)
    }

    fn process_batch(&self, batch: Vec<OrphanCleanupEntry>) -> Vec<OrphanCleanupEntry> {
        let mut remaining = Vec::new();
        for mut entry in batch {
            match self.try_remove_file(&entry.room_dir, &entry.filename) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => {
                    entry.attempts = entry.attempts.saturating_add(1);
                    tracing::error!(
                        filename = %entry.filename,
                        context = entry.context,
                        attempts = entry.attempts,
                        error = %err,
                        "orphan attachment file removal retry failed"
                    );
                    remaining.push(entry);
                }
            }
        }
        remaining
    }
}

/// Owned handle to the runtime-independent OS-thread orphan cleanup worker (`REQ-027 R1`).
///
/// Works identically regardless of caller thread (SQLite OS writer thread, `spawn_blocking`,
/// Tokio worker, or synchronous `Drop`), synchronizes worker exit atomically with queue
/// emptiness under a single mutex, retries indefinitely with capped exponential backoff while
/// the hub is alive, and cleanly joins its OS thread on `Drop`. Any files left over a hard crash
/// are additionally swept on next boot by `HubStore::recover_on_boot`.
struct OrphanCleanupQueue {
    inner: Arc<OrphanCleanupInner>,
    worker_thread: StdMutex<Option<thread::JoinHandle<()>>>,
}

impl Default for OrphanCleanupQueue {
    fn default() -> Self {
        Self {
            inner: Arc::new(OrphanCleanupInner::default()),
            worker_thread: StdMutex::new(None),
        }
    }
}

impl Drop for OrphanCleanupQueue {
    fn drop(&mut self) {
        {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            st.shutdown = true;
            self.inner.condvar.notify_all();
        }
        if let Ok(mut guard) = self.worker_thread.lock() {
            if let Some(handle) = guard.take() {
                if handle.thread().id() != thread::current().id() {
                    let _ = handle.join();
                }
            }
        }
    }
}

impl OrphanCleanupQueue {
    fn remove_or_enqueue(&self, room_dir: &Arc<Dir>, filename: &str, context: &'static str) {
        match self.inner.try_remove_file(room_dir, filename) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => {
                tracing::error!(
                    filename,
                    context,
                    error = %err,
                    "failed to remove orphan attachment file; retaining in OS-thread retry queue"
                );
                let should_spawn = {
                    let mut st = self
                        .inner
                        .state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    st.pending.push(OrphanCleanupEntry {
                        room_dir: Arc::clone(room_dir),
                        filename: filename.to_owned(),
                        context,
                        attempts: 1,
                    });
                    if !st.worker_running && !st.shutdown {
                        st.worker_running = true;
                        true
                    } else {
                        // Wake an already-running worker immediately when new work arrives.
                        self.inner.condvar.notify_one();
                        false
                    }
                };

                if should_spawn {
                    self.spawn_retry_thread();
                }
            }
        }
    }

    fn spawn_retry_thread(&self) {
        let mut thread_slot = self
            .worker_thread
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(prev) = thread_slot.take() {
            if prev.thread().id() != thread::current().id() {
                let _ = prev.join();
            }
        }
        let inner = Arc::clone(&self.inner);
        match thread::Builder::new()
            .name("nexus-orphan-cleanup".to_owned())
            .spawn(move || run_orphan_retry_loop(inner))
        {
            Ok(handle) => {
                *thread_slot = Some(handle);
            }
            Err(err) => {
                tracing::error!(
                    error = %err,
                    "failed to spawn OS orphan cleanup retry thread"
                );
                let mut st = self
                    .inner
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                st.worker_running = false;
            }
        }
    }

    fn reconcile_once(&self) -> usize {
        let batch = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            std::mem::take(&mut st.pending)
        };
        if batch.is_empty() {
            return 0;
        }

        let remaining = self.inner.process_batch(batch);
        let mut st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        st.pending.extend(remaining);
        st.pending.len()
    }

    fn pending_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .pending
            .len()
    }
}

fn run_orphan_retry_loop(inner: Arc<OrphanCleanupInner>) {
    let mut delay = {
        let st = inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        st.initial_backoff
    };

    loop {
        let batch = {
            let mut st = inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if st.shutdown || st.pending.is_empty() {
                st.worker_running = false;
                return;
            }
            let (mut waited_st, _) = inner
                .condvar
                .wait_timeout(st, delay)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if waited_st.shutdown {
                waited_st.worker_running = false;
                return;
            }
            if waited_st.pending.is_empty() {
                waited_st.worker_running = false;
                return;
            }
            std::mem::take(&mut waited_st.pending)
        };

        let remaining = inner.process_batch(batch);
        let had_failures = !remaining.is_empty();

        #[cfg(test)]
        if let Some(hook) = inner
            .after_batch_hook
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            hook();
        }

        // Re-check queue emptiness and update `worker_running` atomically under the same mutex so
        // concurrent enqueues can NEVER be stranded during worker exit (`REQ-027 R1`).
        let mut st = inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        st.pending.extend(remaining);
        if st.shutdown || st.pending.is_empty() {
            st.worker_running = false;
            return;
        }
        if had_failures {
            delay = delay.saturating_mul(2).min(st.max_backoff);
        } else {
            delay = st.initial_backoff;
        }
    }
}

/// Armed ownership handle for a published attachment file (`<room_dir>/<attachment_id>`) awaiting
/// durable SQLite metadata commit (`REQ-026 R1`, `REQ-026 R2`, `REQ-027 R1`).
///
/// Dropping this handle while still armed deletes `<attachment_id>` via the verified capability
/// `room_dir` handle (logging and enqueueing OS-thread retry on transient OS errors). Only
/// `RoomService::commit_uploaded_attachment` disarms it synchronously inside `post_commit`.
pub struct PublishedAttachmentCleanup {
    room_dir: Arc<Dir>,
    attachment_id: String,
    cleaner: Arc<OrphanCleanupQueue>,
    _in_flight: Option<InFlightUploadGuard>,
    armed: bool,
}

impl PublishedAttachmentCleanup {
    fn new(
        room_dir: Arc<Dir>,
        attachment_id: String,
        cleaner: Arc<OrphanCleanupQueue>,
        in_flight: Option<InFlightUploadGuard>,
    ) -> Self {
        Self {
            room_dir,
            attachment_id,
            cleaner,
            _in_flight: in_flight,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    fn cleanup_now(&mut self, context: &'static str) {
        if self.armed {
            self.armed = false;
            self.cleaner
                .remove_or_enqueue(&self.room_dir, &self.attachment_id, context);
        }
    }
}

impl Drop for PublishedAttachmentCleanup {
    fn drop(&mut self) {
        if self.armed {
            self.armed = false;
            self.cleaner.remove_or_enqueue(
                &self.room_dir,
                &self.attachment_id,
                "published_attachment_commit_aborted",
            );
        }
    }
}

/// Service coordinating rooms, monotonic message timelines, attachments, and UI snapshots.
#[derive(Clone)]
pub struct RoomService {
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
    data_dir: NexusDataDir,
    orphan_cleanups: Arc<OrphanCleanupQueue>,
}

impl RoomService {
    /// Creates a new `RoomService` using the default `.nexus` data directory path.
    #[must_use]
    pub fn new(
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
    ) -> Self {
        Self::with_data_dir(store, clock, events, PathBuf::from(".nexus"))
    }

    /// Creates a new `RoomService` bound to a specific hub data directory (`AppState`).
    #[must_use]
    pub fn with_data_dir(
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
        data_dir: impl Into<PathBuf>,
    ) -> Self {
        Self {
            store,
            clock,
            events,
            data_dir: NexusDataDir::new(data_dir),
            orphan_cleanups: Arc::new(OrphanCleanupQueue::default()),
        }
    }

    /// Removes an orphaned staged or published upload file via the verified `room_dir` capability
    /// handle, logging and retaining it in the OS-thread retry queue if removal fails with a
    /// non-`NotFound` OS error (`REQ-026 R1`, `REQ-026 R2`, `REQ-027 R1`).
    pub fn remove_orphan_upload_file(
        &self,
        room_dir: &Arc<Dir>,
        filename: &str,
        context: &'static str,
    ) {
        self.orphan_cleanups
            .remove_or_enqueue(room_dir, filename, context);
    }

    /// Constructs an armed `PublishedAttachmentCleanup` ownership handle bound to this service's
    /// orphan retry queue for handoff into `commit_uploaded_attachment` (`REQ-026 R1`, `R2`,
    /// `REQ-028 R1`).
    #[must_use]
    pub fn new_published_attachment_cleanup(
        &self,
        room_dir: Arc<Dir>,
        attachment_id: String,
        in_flight: Option<InFlightUploadGuard>,
    ) -> PublishedAttachmentCleanup {
        PublishedAttachmentCleanup::new(
            room_dir,
            attachment_id,
            Arc::clone(&self.orphan_cleanups),
            in_flight,
        )
    }

    /// Returns the number of failed orphan-file removals currently retained for retry.
    #[must_use]
    pub fn pending_orphan_file_cleanup_count(&self) -> usize {
        self.orphan_cleanups.pending_count()
    }

    /// Synchronously runs one retry pass over any retained failed orphan-file removals and returns
    /// the remaining count (`REQ-026 R2`).
    pub fn reconcile_pending_orphan_files(&self) -> usize {
        self.orphan_cleanups.reconcile_once()
    }

    #[cfg(test)]
    pub(crate) fn inject_orphan_remove_failures(&self, count: u32) {
        self.orphan_cleanups
            .inner
            .fail_remaining_removes
            .store(count, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn set_orphan_retry_backoff_for_test(&self, initial: Duration, max: Duration) {
        let mut st = self
            .orphan_cleanups
            .inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        st.initial_backoff = initial;
        st.max_backoff = max;
    }

    #[cfg(test)]
    pub(crate) fn set_orphan_after_batch_hook_for_test(
        &self,
        hook: impl FnOnce() + Send + 'static,
    ) {
        let mut slot = self
            .orphan_cleanups
            .inner
            .after_batch_hook
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *slot = Some(Box::new(hook));
    }

    /// Lists all rooms along with their enabled ambient listener worker counts (`GET /api/v1/rooms`).
    pub async fn list_rooms(&self, _actor: &ActorContext) -> Result<Vec<RoomSummary>, DomainError> {
        self.store.read(query_all_rooms).await
    }

    /// Fetches a single room summary by `room_id`, returning `404 ERR_NOT_FOUND` if missing.
    pub async fn get_room(
        &self,
        _actor: &ActorContext,
        room_id: &str,
    ) -> Result<RoomSummary, DomainError> {
        NexusDataDir::validate_single_segment(room_id, "room_id")?;
        let target = room_id.to_owned();
        self.store
            .read(move |conn| query_room_by_id(conn, &target))
            .await?
            .ok_or_else(|| DomainError::not_found(format!("Room '{room_id}' was not found.")))
    }

    /// Creates a new collaboration room (`POST /api/v1/rooms`, Human `Admin` | `Member` only).
    pub async fn create_room(
        &self,
        actor: &ActorContext,
        req: CreateRoomRequest,
    ) -> Result<RoomSummary, DomainError> {
        actor.require_human()?;
        validate_slug(&req.name, "room_name")?;

        let description = req.description.unwrap_or_default().trim().to_owned();
        if description.len() > MAX_ROOM_DESCRIPTION_BYTES {
            return Err(DomainError::validation(format!(
                "Room description exceeds maximum length of {MAX_ROOM_DESCRIPTION_BYTES} bytes."
            )));
        }

        let turn_budget = req.turn_budget.unwrap_or(DEFAULT_ROOM_TURN_BUDGET);
        if turn_budget > MAX_ROOM_TURN_BUDGET {
            return Err(DomainError::validation(format!(
                "turn_budget must be between 0 and {MAX_ROOM_TURN_BUDGET}."
            )));
        }

        let room_id = new_uuid_v7();
        let name = req.name;
        let now_str = format_utc_ts(self.clock.now_utc());
        let events = Arc::clone(&self.events);

        self.store
            .write_with_post_commit(
                move |tx| {
                    let exists: bool = tx
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM rooms WHERE name = ?1)",
                            params![name],
                            |row| row.get::<_, i64>(0).map(|v| v != 0),
                        )
                        .map_err(map_sqlite_err)?;
                    if exists {
                        return Err(DomainError::validation(format!(
                            "Room name '{name}' already exists."
                        )));
                    }

                    tx.execute(
                        "INSERT INTO rooms (
                            room_id, name, description, leader_type, leader_id,
                            turn_budget, auto_turn_count, kill_switch, created_at, updated_at
                         ) VALUES (?1, ?2, ?3, 'none', NULL, ?4, 0, 0, ?5, ?5)",
                        params![room_id, name, description, i64::from(turn_budget), now_str],
                    )
                    .map_err(map_sqlite_err)?;

                    Ok(RoomSummary {
                        room_id,
                        name,
                        description,
                        leader_type: LeaderType::None,
                        leader_id: None,
                        turn_budget,
                        auto_turn_count: 0,
                        kill_switch: false,
                        ambient_worker_count: 0,
                        ambient_worker_ids: Vec::new(),
                    })
                },
                move |room| {
                    events.publish(DomainEvent::RoomUpdated(room.clone()));
                },
            )
            .await
    }

    /// Forces or clears the dynamic leader of a room (`PUT /api/v1/admin/rooms/{room_id}/leader`,
    /// `Admin` ONLY, `BR-003`, `BR-007`, `US-004 AC-1`).
    pub async fn set_room_leader(
        &self,
        actor: &ActorContext,
        room_id: &str,
        req: SetRoomLeaderRequest,
    ) -> Result<RoomSummary, DomainError> {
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
        NexusDataDir::validate_single_segment(room_id, "room_id")?;

        let leader_id_clean = req
            .leader_id
            .map(|id| id.trim().to_owned())
            .filter(|id| !id.is_empty());
        match req.leader_type {
            LeaderType::None => {
                if leader_id_clean.is_some() {
                    return Err(DomainError::validation(
                        "leader_id must be omitted or null when leader_type is 'none'.",
                    ));
                }
            }
            LeaderType::Human => {
                let Some(id) = leader_id_clean.as_deref() else {
                    return Err(DomainError::validation(
                        "leader_id is required when leader_type is 'human'.",
                    ));
                };
                validate_slug(id, "leader_id")?;
            }
            LeaderType::Worker => {
                let Some(id) = leader_id_clean.as_deref() else {
                    return Err(DomainError::validation(
                        "leader_id is required when leader_type is 'worker'.",
                    ));
                };
                validate_slug(id, "leader_id")?;
            }
        }

        let reason_clean = req
            .reason
            .map(|r| r.trim().to_owned())
            .filter(|r| !r.is_empty());
        if let Some(r) = reason_clean.as_deref() {
            if r.len() > 512 {
                return Err(DomainError::validation(
                    "Leader change reason exceeds maximum length of 512 bytes.",
                ));
            }
        }

        let target_room = room_id.to_owned();
        let leader_type = req.leader_type;
        let clock_tx = Arc::clone(&self.clock);
        let events = Arc::clone(&self.events);

        let (room_summary, _) = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);

                    let exists: bool = tx
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
                            params![target_room],
                            |r| r.get::<_, i64>(0).map(|v| v != 0),
                        )
                        .map_err(map_sqlite_err)?;
                    if !exists {
                        return Err(DomainError::not_found(format!(
                            "Room '{target_room}' was not found."
                        )));
                    }

                    verify_leader_target_in_tx(tx, leader_type, leader_id_clean.as_deref())?;

                    let leader_type_sql = leader_type_to_sql(leader_type);
                    tx.execute(
                        "UPDATE rooms
                         SET leader_type = ?1, leader_id = ?2, updated_at = ?3
                         WHERE room_id = ?4",
                        params![leader_type_sql, leader_id_clean, now_str, target_room],
                    )
                    .map_err(map_sqlite_err)?;

                    let reason_suffix = reason_clean
                        .as_deref()
                        .map(|r| format!(" ({r})"))
                        .unwrap_or_default();
                    let sys_body = match (leader_type, leader_id_clean.as_deref()) {
                        (LeaderType::None, _) => {
                            format!("Room leader cleared by Admin ({admin_id}).{reason_suffix}")
                        }
                        (LeaderType::Human, Some(id)) => format!(
                            "Room leader set to Human '{id}' by Admin ({admin_id}).{reason_suffix}"
                        ),
                        (LeaderType::Worker, Some(id)) => format!(
                            "Room leader set to @{id} by Admin ({admin_id}).{reason_suffix}"
                        ),
                        _ => format!("Room leader updated by Admin ({admin_id}).{reason_suffix}"),
                    };
                    let sys_msg =
                        insert_room_system_event_in_tx(tx, &target_room, &sys_body, now, &now_str)?;

                    let room = query_room_by_id(tx, &target_room)?.ok_or_else(|| {
                        DomainError::not_found(format!("Room '{target_room}' was not found."))
                    })?;
                    Ok((room, sys_msg))
                },
                move |(room, sys_msg)| {
                    events.publish(DomainEvent::RoomUpdated(room.clone()));
                    events.publish(DomainEvent::MessagePosted(sys_msg.clone()));
                },
            )
            .await?;

        Ok(room_summary)
    }

    /// Transfers dynamic room leadership from the authenticated **current leader** (Human or
    /// connected Worker) to another Human or Worker (`POST /api/v1/rooms/{room_id}/leader/transfer`,
    /// `BR-003`, `US-004 AC-1`, `R2`). Non-leaders are rejected with `403 ERR_NOT_LEADER`.
    pub async fn transfer_room_leader(
        &self,
        actor: &ActorContext,
        room_id: &str,
        req: TransferLeaderRequest,
    ) -> Result<RoomSummary, DomainError> {
        NexusDataDir::validate_single_segment(room_id, "room_id")?;
        if req.target_type == LeaderType::None {
            return Err(DomainError::validation(
                "target_type must be 'human' or 'worker' for leader transfer.",
            ));
        }
        let target_id = req.target_id.trim().to_owned();
        validate_slug(&target_id, "target_id")?;

        let reason_clean = req
            .reason
            .map(|r| r.trim().to_owned())
            .filter(|r| !r.is_empty());
        if let Some(r) = reason_clean.as_deref() {
            if r.len() > 512 {
                return Err(DomainError::validation(
                    "Leader transfer reason exceeds maximum length of 512 bytes.",
                ));
            }
        }

        let target_room = room_id.to_owned();
        let target_type = req.target_type;
        let actor_owned = actor.clone();
        let clock_tx = Arc::clone(&self.clock);
        let events = Arc::clone(&self.events);

        let (room_summary, _) = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);

                    if let ActorContext::Worker {
                        worker_id,
                        connection_id,
                        conn_epoch,
                    } = &actor_owned
                    {
                        verify_active_worker_connection_in_tx(
                            tx,
                            worker_id,
                            connection_id,
                            *conn_epoch,
                        )?;
                    }

                    let current_leader: Option<(String, Option<String>)> = tx
                        .query_row(
                            "SELECT leader_type, leader_id FROM rooms WHERE room_id = ?1",
                            params![target_room],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;
                    let Some((cur_type, cur_id)) = current_leader else {
                        return Err(DomainError::not_found(format!(
                            "Room '{target_room}' was not found."
                        )));
                    };

                    let (is_current_leader, actor_label) = match &actor_owned {
                        ActorContext::Human { human_id, .. } => (
                            cur_type == "human" && cur_id.as_deref() == Some(human_id.as_str()),
                            format!("Human '{human_id}'"),
                        ),
                        ActorContext::Worker { worker_id, .. } => (
                            cur_type == "worker" && cur_id.as_deref() == Some(worker_id.as_str()),
                            format!("@{worker_id}"),
                        ),
                    };

                    if !is_current_leader {
                        return Err(DomainError::new(
                            ErrorCode::ErrNotLeader,
                            format!(
                                "{actor_label} is not the current dynamic leader of room '{target_room}'."
                            ),
                        ));
                    }

                    verify_leader_target_in_tx(tx, target_type, Some(&target_id))?;

                    let target_type_sql = leader_type_to_sql(target_type);
                    tx.execute(
                        "UPDATE rooms
                         SET leader_type = ?1, leader_id = ?2, updated_at = ?3
                         WHERE room_id = ?4",
                        params![target_type_sql, target_id, now_str, target_room],
                    )
                    .map_err(map_sqlite_err)?;

                    let target_label = match target_type {
                        LeaderType::Human => format!("Human '{target_id}'"),
                        LeaderType::Worker => format!("@{target_id}"),
                        LeaderType::None => "none".to_owned(),
                    };
                    let reason_suffix = reason_clean
                        .as_deref()
                        .map(|r| format!(" ({r})"))
                        .unwrap_or_default();
                    let sys_body = format!(
                        "Room leader transferred from {actor_label} to {target_label}.{reason_suffix}"
                    );
                    let sys_msg =
                        insert_room_system_event_in_tx(tx, &target_room, &sys_body, now, &now_str)?;

                    let room = query_room_by_id(tx, &target_room)?.ok_or_else(|| {
                        DomainError::not_found(format!("Room '{target_room}' was not found."))
                    })?;
                    Ok((room, sys_msg))
                },
                move |(room, sys_msg)| {
                    events.publish(DomainEvent::RoomUpdated(room.clone()));
                    events.publish(DomainEvent::MessagePosted(sys_msg.clone()));
                },
            )
            .await?;

        Ok(room_summary)
    }

    /// Updates a room's autonomous turn budget ceiling (`PUT /api/v1/admin/rooms/{room_id}/budget`,
    /// `Admin` ONLY, `0..=50`, `ADR-006`, `BR-006`).
    ///
    /// If the updated `turn_budget` is now at or below `auto_turn_count`, any queued unstarted
    /// worker-originated runs in this room are transitioned to `blocked_budget` while running
    /// turns are allowed to finish and other rooms remain unaffected (`US-004 AC-2`).
    pub async fn set_room_budget(
        &self,
        actor: &ActorContext,
        room_id: &str,
        req: SetRoomBudgetRequest,
    ) -> Result<RoomSummary, DomainError> {
        actor.require_admin()?;
        NexusDataDir::validate_single_segment(room_id, "room_id")?;
        if req.turn_budget > MAX_ROOM_TURN_BUDGET {
            return Err(DomainError::validation(format!(
                "turn_budget must be between 0 and {MAX_ROOM_TURN_BUDGET}."
            )));
        }

        let target_room = room_id.to_owned();
        let new_budget = req.turn_budget;
        let clock_tx = Arc::clone(&self.clock);
        let events = Arc::clone(&self.events);

        let (room_summary, _) = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);

                    let current_auto: Option<i64> = tx
                        .query_row(
                            "SELECT auto_turn_count FROM rooms WHERE room_id = ?1",
                            params![target_room],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;
                    let Some(auto_count_i) = current_auto else {
                        return Err(DomainError::not_found(format!(
                            "Room '{target_room}' was not found."
                        )));
                    };

                    tx.execute(
                        "UPDATE rooms
                         SET turn_budget = ?1, updated_at = ?2
                         WHERE room_id = ?3",
                        params![i64::from(new_budget), now_str, target_room],
                    )
                    .map_err(map_sqlite_err)?;

                    let mut blocked_runs = Vec::new();
                    if u32::try_from(auto_count_i).unwrap_or(0) >= new_budget {
                        blocked_runs = block_queued_autonomous_runs_in_room_tx(
                            tx,
                            &target_room,
                            &[],
                            &now_str,
                        )?;
                    }

                    let room = query_room_by_id(tx, &target_room)?.ok_or_else(|| {
                        DomainError::not_found(format!("Room '{target_room}' was not found."))
                    })?;
                    Ok((room, blocked_runs))
                },
                move |(room, blocked_runs)| {
                    events.publish(DomainEvent::RoomUpdated(room.clone()));
                    for run in blocked_runs {
                        events.publish(DomainEvent::WorkerRunUpdated(Box::new(run.clone())));
                    }
                },
            )
            .await?;

        Ok(room_summary)
    }

    /// Queries ordered messages for a room or thread (`GET /api/v1/rooms/{room_id}/messages`),
    /// enforcing same-room thread ownership (`R9`) and `BlindGuard` (`R8`).
    pub async fn list_messages(
        &self,
        actor: &ActorContext,
        room_id: &str,
        query: MessageListQuery,
    ) -> Result<MessageListResponse, DomainError> {
        NexusDataDir::validate_single_segment(room_id, "room_id")?;
        if let Some(tid) = query.thread_id.as_deref() {
            NexusDataDir::validate_single_segment(tid, "thread_id")?;
            if query.include_threads {
                return Err(DomainError::validation(
                    "thread_id and include_threads=true cannot be specified simultaneously.",
                ));
            }
        }
        if query.after_seq.is_some() && query.before_seq.is_some() {
            return Err(DomainError::validation(
                "after_seq and before_seq cannot be specified simultaneously.",
            ));
        }
        let limit = query.limit.unwrap_or(DEFAULT_MESSAGE_PAGE_LIMIT);
        if limit == 0 || limit > MAX_MESSAGE_PAGE_LIMIT {
            return Err(DomainError::validation(format!(
                "limit must be between 1 and {MAX_MESSAGE_PAGE_LIMIT}."
            )));
        }

        let target_room = room_id.to_owned();
        let target_thread = query.thread_id.clone();
        let include_threads = query.include_threads;
        let after_seq = query.after_seq;
        let before_seq = query.before_seq;
        let actor_scope = actor.scope();
        let viewer_worker_id = match actor {
            ActorContext::Worker { worker_id, .. } => Some(worker_id.clone()),
            ActorContext::Human { .. } => None,
        };

        self.store
            .read(move |conn| {
                let room_exists: bool = conn
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
                        params![target_room],
                        |row| row.get::<_, i64>(0).map(|v| v != 0),
                    )
                    .map_err(map_sqlite_err)?;
                if !room_exists {
                    return Err(DomainError::not_found(format!(
                        "Room '{target_room}' was not found."
                    )));
                }

                let thread_meta: Option<(ThreadKind, ThreadStatus, bool)> =
                    if let Some(tid) = target_thread.as_deref() {
                        let row: Option<(String, String, String, i64)> = conn
                            .query_row(
                                "SELECT room_id, kind, status, blind_mode
                                 FROM threads
                                 WHERE thread_id = ?1",
                                params![tid],
                                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?;
                        let Some((t_room, kind_s, status_s, blind_i)) = row else {
                            return Err(DomainError::not_found(format!(
                                "Thread '{tid}' was not found."
                            )));
                        };
                        if t_room != target_room {
                            return Err(DomainError::new(
                                ErrorCode::ErrCrossRoomReference,
                                format!("Thread '{tid}' does not belong to room '{target_room}'."),
                            ));
                        }
                        Some((
                            parse_thread_kind(&kind_s)?,
                            parse_thread_status(&status_s)?,
                            blind_i != 0,
                        ))
                    } else {
                        None
                    };

                let blind_active = thread_meta.is_some_and(|(kind, status, blind_mode)| {
                    is_blind_active(actor_scope, kind, status, blind_mode)
                });
                let worker_scope_blind =
                    include_threads && matches!(actor_scope, ActorScope::Worker);
                let limit_i64 = i64::try_from(limit).unwrap_or(50);
                let (mut messages, has_more) = query_messages_page(
                    conn,
                    &target_room,
                    target_thread.as_deref(),
                    include_threads,
                    after_seq,
                    before_seq,
                    limit_i64,
                    blind_active || worker_scope_blind,
                    viewer_worker_id.as_deref(),
                )?;

                // Defense-in-depth domain filter (SQL already applied BlindGuard before LIMIT).
                if let Some((kind, status, blind_mode)) = thread_meta {
                    messages = filter_blind_messages(
                        actor_scope,
                        viewer_worker_id.as_deref(),
                        kind,
                        status,
                        blind_mode,
                        messages,
                    );
                }

                // Directional cursor semantics (`REQ-026 R3`):
                // - Forward (`after_seq` present): `next_seq` is the newest `seq_id` on the page.
                // - Backward / initial (`after_seq` absent): `next_seq` is the oldest `seq_id` on
                //   the page when older rows remain (`has_more`), else `None`.
                let next_seq = if after_seq.is_some() {
                    messages.last().map(|m| m.seq_id)
                } else if has_more {
                    messages.first().map(|m| m.seq_id)
                } else {
                    None
                };

                Ok(MessageListResponse {
                    messages,
                    next_seq,
                    has_more,
                })
            })
            .await
    }

    /// Persists a new room or thread message (`POST /api/v1/rooms/{room_id}/messages`),
    /// deriving `sender_type`/`sender_id` strictly from `ActorContext` (`BR-007`), validating
    /// same-room thread & attachment references (`R9`), linking attachments atomically, and
    /// broadcasting `DomainEvent::MessagePosted` after SQLite commit.
    pub async fn post_message(
        &self,
        actor: &ActorContext,
        room_id: &str,
        req: PostMessageRequest,
    ) -> Result<MessageDto, DomainError> {
        NexusDataDir::validate_single_segment(room_id, "room_id")?;
        if let Some(tid) = req.thread_id.as_deref() {
            NexusDataDir::validate_single_segment(tid, "thread_id")?;
        }
        if req.body_md.len() > MAX_MESSAGE_BYTES {
            return Err(DomainError::validation(format!(
                "Message body exceeds maximum size of {MAX_MESSAGE_BYTES} bytes."
            )));
        }
        if req.body_md.trim().is_empty() && req.attachment_ids.is_empty() {
            return Err(DomainError::validation(
                "Message body_md must not be empty when no attachments are provided.",
            ));
        }
        if req.attachment_ids.len() > MAX_ATTACHMENTS_PER_MESSAGE {
            return Err(DomainError::validation(format!(
                "A message may reference at most {MAX_ATTACHMENTS_PER_MESSAGE} attachments."
            )));
        }

        let mut seen_attachments = HashSet::with_capacity(req.attachment_ids.len());
        let mut attachment_ids = Vec::with_capacity(req.attachment_ids.len());
        for att_id in req.attachment_ids {
            NexusDataDir::validate_single_segment(&att_id, "attachment_id")?;
            if seen_attachments.insert(att_id.clone()) {
                attachment_ids.push(att_id);
            }
        }

        let target_room = room_id.to_owned();
        let thread_id = req.thread_id;
        let body_md = req.body_md;
        let message_id = new_uuid_v7();
        let actor_owned = actor.clone();
        let clock_tx = Arc::clone(&self.clock);
        let events = Arc::clone(&self.events);

        struct PostMessageCommit {
            message: MessageDto,
            system_message: Option<MessageDto>,
            updated_room: Option<RoomSummary>,
            concluded_thread: Option<ThreadSummary>,
            run_updates: Vec<WorkerRunDto>,
        }

        let commit = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let created_at = clock_tx.now_utc();
                    let created_at_str = format_utc_ts(created_at);

                    let room_row: Option<(i64, i64, i64)> = tx
                        .query_row(
                            "SELECT turn_budget, auto_turn_count, kill_switch
                             FROM rooms
                             WHERE room_id = ?1",
                            params![target_room],
                            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;
                    let Some((room_budget_i, room_auto_count_i, room_ks_i)) = room_row else {
                        return Err(DomainError::not_found(format!(
                            "Room '{target_room}' was not found."
                        )));
                    };
                    let room_budget = u32::try_from(room_budget_i).unwrap_or(DEFAULT_ROOM_TURN_BUDGET);
                    let room_auto_count = u32::try_from(room_auto_count_i).unwrap_or(0);
                    let room_kill_switch = room_ks_i != 0;

                    if let Some(tid) = thread_id.as_deref() {
                        let t_room: Option<String> = tx
                            .query_row(
                                "SELECT room_id FROM threads WHERE thread_id = ?1",
                                params![tid],
                                |row| row.get(0),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?;
                        let Some(t_room) = t_room else {
                            return Err(DomainError::not_found(format!(
                                "Thread '{tid}' was not found."
                            )));
                        };
                        if t_room != target_room {
                            return Err(DomainError::new(
                                ErrorCode::ErrCrossRoomReference,
                                format!(
                                    "Thread '{tid}' does not belong to room '{target_room}'."
                                ),
                            ));
                        }
                    }

                    let (sender_type, sender_type_sql, sender_id, sender_display_name) =
                        match &actor_owned {
                            ActorContext::Human {
                                human_id,
                                display_name,
                                ..
                            } => (
                                SenderType::Human,
                                "human",
                                human_id.clone(),
                                display_name.clone(),
                            ),
                            ActorContext::Worker {
                                worker_id,
                                connection_id,
                                conn_epoch,
                            } => {
                                verify_active_worker_connection_in_tx(
                                    tx,
                                    worker_id,
                                    connection_id,
                                    *conn_epoch,
                                )?;
                                let display: Option<String> = tx
                                    .query_row(
                                        "SELECT display_name FROM workers WHERE worker_id = ?1",
                                        params![worker_id],
                                        |row| row.get(0),
                                    )
                                    .optional()
                                    .map_err(map_sqlite_err)?;
                                (
                                    SenderType::Worker,
                                    "worker",
                                    worker_id.clone(),
                                    display.unwrap_or_else(|| worker_id.clone()),
                                )
                            }
                        };

                    let mcp_answer_run: Option<String> = if let (Some(tid), SenderType::Worker) =
                        (thread_id.as_deref(), sender_type)
                    {
                        let managed_thread: bool = tx.query_row(
                            "SELECT kind IN ('parallel_ask','debate') AND root_message_id IS NOT NULL
                             FROM threads WHERE thread_id = ?1",
                            params![tid],
                            |row| row.get(0),
                        ).map_err(map_sqlite_err)?;
                        if managed_thread {
                            let run_id = tx.query_row(
                                "SELECT r.run_id FROM worker_runs r
                                 JOIN workers w ON w.worker_id = r.worker_id
                                 JOIN threads t ON t.thread_id = r.thread_id
                                 WHERE r.thread_id = ?1 AND r.worker_id = ?2
                                   AND r.trigger_kind = t.kind AND r.status = 'queued'
                                   AND t.status IN ('open','executing','summarizing') AND w.mode = 'mcp_only'",
                                params![tid, sender_id],
                                |row| row.get(0),
                            ).optional().map_err(map_sqlite_err)?;
                            Some(run_id.ok_or_else(|| DomainError::validation(
                                "This worker has no pending MCP answer for the thread.",
                            ))?)
                        } else {
                            None
                        }
                    } else {
                        None
                    };

                    let report = if let Some(run_id) = &mcp_answer_run {
                        if super::dispatch::debate::expired(tx, run_id, &created_at_str)? {
                            return Err(DomainError::new(ErrorCode::ErrRunCancelled,"Debate deadline reached."));
                        }
                        super::dispatch::debate::moderator_report(tx, run_id, &body_md)?
                    } else {
                        None
                    };
                    let (body_md, kind) = report.as_ref().map_or((body_md.as_str(), "text"), |(body, _)| (body.as_str(), "conclusion"));

                    struct AttachmentLinkRow {
                        room_id: String,
                        existing_msg_id: Option<String>,
                        filename: String,
                        mime_type: String,
                        byte_size: i64,
                        sha256: String,
                        inline_safe: i64,
                    }
                    let mut linked_attachments = Vec::with_capacity(attachment_ids.len());
                    for att_id in &attachment_ids {
                        let row: Option<AttachmentLinkRow> = tx
                            .query_row(
                                "SELECT room_id, message_id, original_filename, mime_type,
                                        byte_size, sha256, is_inline_safe
                                 FROM attachments
                                 WHERE attachment_id = ?1",
                                params![att_id],
                                |r| {
                                    Ok(AttachmentLinkRow {
                                        room_id: r.get(0)?,
                                        existing_msg_id: r.get(1)?,
                                        filename: r.get(2)?,
                                        mime_type: r.get(3)?,
                                        byte_size: r.get(4)?,
                                        sha256: r.get(5)?,
                                        inline_safe: r.get(6)?,
                                    })
                                },
                            )
                            .optional()
                            .map_err(map_sqlite_err)?;

                        let Some(att_row) = row else {
                            return Err(DomainError::not_found(format!(
                                "Attachment '{att_id}' was not found."
                            )));
                        };

                        if att_row.room_id != target_room {
                            return Err(DomainError::new(
                                ErrorCode::ErrCrossRoomReference,
                                format!(
                                    "Attachment '{att_id}' belongs to a different room than '{target_room}'."
                                ),
                            ));
                        }
                        if att_row.existing_msg_id.is_some() {
                            return Err(DomainError::validation(format!(
                                "Attachment '{att_id}' is already linked to another message."
                            )));
                        }

                        linked_attachments.push(AttachmentDto {
                            attachment_id: att_id.clone(),
                            room_id: att_row.room_id,
                            filename: att_row.filename,
                            mime_type: att_row.mime_type,
                            byte_size: u64::try_from(att_row.byte_size).unwrap_or(0),
                            sha256: att_row.sha256,
                            is_inline_safe: att_row.inline_safe != 0,
                        });
                    }

                    // Parse valid Markdown `@worker-id` mentions excluding codeblocks, inline code,
                    // blockquotes, self-mentions, and unregistered workers (`BR-006`, `TASK-007`).
                    struct RegisteredWorkerMeta {
                        mode: String,
                        adapter_kind: String,
                        model_id: String,
                        active_generation: i64,
                        connection_id: Option<String>,
                    }
                    let registered_map: HashMap<String, RegisteredWorkerMeta> = {
                        let mut stmt = tx
                            .prepare(
                                "SELECT worker_id, mode, adapter_kind, model_id,
                                        active_generation, connection_id
                                 FROM workers",
                            )
                            .map_err(map_sqlite_err)?;
                        let rows = stmt
                            .query_map([], |r| {
                                Ok((
                                    r.get::<_, String>(0)?,
                                    RegisteredWorkerMeta {
                                        mode: r.get(1)?,
                                        adapter_kind: r.get(2)?,
                                        model_id: r.get(3)?,
                                        active_generation: r.get(4)?,
                                        connection_id: r.get(5)?,
                                    },
                                ))
                            })
                            .map_err(map_sqlite_err)?;
                        let mut map = HashMap::new();
                        for row in rows {
                            let (wid, meta) = row.map_err(map_sqlite_err)?;
                            map.insert(wid, meta);
                        }
                        map
                    };
                    let registered_ids: HashSet<String> = registered_map.keys().cloned().collect();
                    let self_worker_id = match sender_type {
                        SenderType::Worker => Some(sender_id.as_str()),
                        SenderType::Human | SenderType::System => None,
                    };
                    let valid_mentions = if report.is_some() { Vec::new() } else {
                        extract_dispatchable_mentions(body_md, self_worker_id, &registered_ids)
                    };
                    let mentions_json =
                        serde_json::to_string(&valid_mentions).unwrap_or_else(|_| "[]".to_owned());

                    tx.execute(
                        "INSERT INTO messages (
                            message_id, room_id, thread_id, sender_type, sender_id,
                            kind, body_md, mentions_json, auto_fanout_used, created_at
                         ) VALUES (?1, ?2, ?3, ?4, ?5, ?9, ?6, ?7, 0, ?8)",
                        params![
                            message_id,
                            target_room,
                            thread_id,
                            sender_type_sql,
                            sender_id,
                            body_md,
                            mentions_json,
                            created_at_str,
                            kind,
                        ],
                    )
                    .map_err(map_sqlite_err)?;
                    let seq_id = tx.last_insert_rowid();

                    for att in &linked_attachments {
                        let updated = tx
                            .execute(
                                "UPDATE attachments
                                 SET message_id = ?1
                                 WHERE attachment_id = ?2 AND room_id = ?3 AND message_id IS NULL",
                                params![message_id, att.attachment_id, target_room],
                            )
                            .map_err(map_sqlite_err)?;
                        if updated != 1 {
                            return Err(DomainError::validation(format!(
                                "Attachment '{}' could not be linked to message.",
                                att.attachment_id
                            )));
                        }
                    }

                    let mut run_updates = Vec::new();
                    let mut system_message = None;
                    let mut room_changed = false;
                    let mut concluded_thread = None;

                    if let Some(run_id) = mcp_answer_run {
                        tx.execute(
                            "UPDATE worker_runs SET status = 'succeeded', result_message_id = ?1,
                                 connection_id = (SELECT connection_id FROM workers WHERE worker_id = ?2),
                                 finished_at = ?3
                             WHERE run_id = ?4",
                            params![message_id, sender_id, created_at_str, run_id],
                        ).map_err(map_sqlite_err)?;
                        if let Some(run) = query_worker_run_dto_in_tx(tx, &run_id)? {
                            run_updates.push(run);
                        }
                        if let (Some(thread_id), Some((_, fallback))) = (&thread_id, &report) {
                            concluded_thread = Some(super::dispatch::debate::pin_conclusion(
                                tx, thread_id, &message_id, *fallback, &created_at_str,
                            )?);
                        }
                    }

                    // Main-timeline turn budget and mention dispatch reservation (`BR-006`, `ADR-006`).
                    if thread_id.is_none() {
                        let global_kill_switch: bool = tx
                            .query_row(
                                "SELECT global_kill_switch FROM hub_state WHERE id = 1",
                                [],
                                |r| r.get::<_, i64>(0).map(|v| v != 0),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?
                            .unwrap_or(false);
                        let kill_switch_active = global_kill_switch || room_kill_switch;
                        let prompt_preview: String = body_md.chars().take(240).collect();

                        // Dispatch targets are registered `daemon` workers; `mcp_only` workers pull
                        // mentions via `read_inbox` and are not auto-dispatched by the hub.
                        let daemon_mentions: Vec<&String> = valid_mentions
                            .iter()
                            .filter(|wid| {
                                registered_map
                                    .get(wid.as_str())
                                    .is_some_and(|meta| meta.mode == "daemon")
                            })
                            .collect();

                        if sender_type == SenderType::Human {
                            // Human intervention resets `auto_turn_count = 0` without resuming
                            // previously blocked work or clearing Kill Switch (`BR-006`, `US-004`).
                            tx.execute(
                                "UPDATE rooms
                                 SET auto_turn_count = 0, updated_at = ?1
                                 WHERE room_id = ?2",
                                params![created_at_str, target_room],
                            )
                            .map_err(map_sqlite_err)?;
                            if room_auto_count > 0 {
                                room_changed = true;
                            }

                            if !kill_switch_active {
                                for wid in daemon_mentions {
                                    if let Some(meta) = registered_map.get(wid.as_str()) {
                                        let run_id = new_uuid_v7();
                                        tx.execute(
                                            "INSERT INTO worker_runs (
                                                run_id, worker_id, generation, connection_id,
                                                adapter_kind, model_id, room_id, thread_id,
                                                trigger_message_id, result_message_id, trigger_kind,
                                                mission_phase, mission_task_id, mission_task_revision,
                                                mission_task_outcome, origin_actor_type, status,
                                                suppressed_no_reply, prompt_preview, started_at,
                                                finished_at, error_message, created_at
                                             ) VALUES (
                                                ?1, ?2, ?3, ?4,
                                                ?5, ?6, ?7, NULL,
                                                ?8, NULL, 'mention',
                                                NULL, NULL, NULL,
                                                NULL, 'human', 'queued',
                                                0, ?9, NULL,
                                                NULL, NULL, ?10
                                             )",
                                            params![
                                                run_id,
                                                wid,
                                                meta.active_generation.max(1),
                                                meta.connection_id,
                                                meta.adapter_kind,
                                                meta.model_id,
                                                target_room,
                                                message_id,
                                                prompt_preview,
                                                created_at_str
                                            ],
                                        )
                                        .map_err(map_sqlite_err)?;
                                        if let Some(dto) = query_worker_run_dto_in_tx(tx, &run_id)? {
                                            run_updates.push(dto);
                                        }
                                    }
                                }
                            }
                        } else if sender_type == SenderType::Worker
                            && !kill_switch_active
                            && !daemon_mentions.is_empty()
                        {
                            // Worker-authored message: apply Fan-out cap (4) AND room turn budget
                            // Per-Dispatch 1:1 deduction (`ADR-006` §1 & §4, `REQ-006 R4`, `REQ-007 R5`).
                            let remaining_budget = room_budget.saturating_sub(room_auto_count);
                            let fanout_cap = MAX_AUTO_FANOUT as usize;
                            let admitted_count = daemon_mentions
                                .len()
                                .min(fanout_cap)
                                .min(remaining_budget as usize);

                            let mut admitted_run_ids = Vec::with_capacity(admitted_count);
                            for wid in &daemon_mentions[..admitted_count] {
                                if let Some(meta) = registered_map.get(wid.as_str()) {
                                    let run_id = new_uuid_v7();
                                    tx.execute(
                                        "INSERT INTO worker_runs (
                                            run_id, worker_id, generation, connection_id,
                                            adapter_kind, model_id, room_id, thread_id,
                                            trigger_message_id, result_message_id, trigger_kind,
                                            mission_phase, mission_task_id, mission_task_revision,
                                            mission_task_outcome, origin_actor_type, status,
                                            suppressed_no_reply, prompt_preview, started_at,
                                            finished_at, error_message, created_at
                                         ) VALUES (
                                            ?1, ?2, ?3, ?4,
                                            ?5, ?6, ?7, NULL,
                                            ?8, NULL, 'mention',
                                            NULL, NULL, NULL,
                                            NULL, 'worker', 'queued',
                                            0, ?9, NULL,
                                            NULL, NULL, ?10
                                         )",
                                        params![
                                            run_id,
                                            *wid,
                                            meta.active_generation.max(1),
                                            meta.connection_id,
                                            meta.adapter_kind,
                                            meta.model_id,
                                            target_room,
                                            message_id,
                                            prompt_preview,
                                            created_at_str
                                        ],
                                    )
                                    .map_err(map_sqlite_err)?;
                                    if let Some(dto) = query_worker_run_dto_in_tx(tx, &run_id)? {
                                        run_updates.push(dto);
                                    }
                                    admitted_run_ids.push(run_id);
                                }
                            }

                            let new_auto_count = room_auto_count
                                .saturating_add(u32::try_from(admitted_count).unwrap_or(0));
                            if admitted_count > 0 {
                                tx.execute(
                                    "UPDATE messages
                                     SET auto_fanout_used = ?1
                                     WHERE message_id = ?2",
                                    params![
                                        i64::try_from(admitted_count).unwrap_or(0),
                                        message_id
                                    ],
                                )
                                .map_err(map_sqlite_err)?;
                                tx.execute(
                                    "UPDATE rooms
                                     SET auto_turn_count = ?1, updated_at = ?2
                                     WHERE room_id = ?3",
                                    params![i64::from(new_auto_count), created_at_str, target_room],
                                )
                                .map_err(map_sqlite_err)?;
                                room_changed = true;
                            }

                            let blocked_targets = &daemon_mentions[admitted_count..];
                            let reached_budget_limit = new_auto_count >= room_budget;
                            if !blocked_targets.is_empty() {
                                let err_msg = if reached_budget_limit {
                                    "ERR_TURN_BUDGET_EXHAUSTED: room autonomous turn budget reached."
                                } else {
                                    "ERR_TURN_BUDGET_EXHAUSTED: autonomous fan-out limit (4) exceeded."
                                };
                                for wid in blocked_targets {
                                    if let Some(meta) = registered_map.get(wid.as_str()) {
                                        let run_id = new_uuid_v7();
                                        tx.execute(
                                            "INSERT INTO worker_runs (
                                                run_id, worker_id, generation, connection_id,
                                                adapter_kind, model_id, room_id, thread_id,
                                                trigger_message_id, result_message_id, trigger_kind,
                                                mission_phase, mission_task_id, mission_task_revision,
                                                mission_task_outcome, origin_actor_type, status,
                                                suppressed_no_reply, prompt_preview, started_at,
                                                finished_at, error_message, created_at
                                             ) VALUES (
                                                ?1, ?2, ?3, ?4,
                                                ?5, ?6, ?7, NULL,
                                                ?8, NULL, 'mention',
                                                NULL, NULL, NULL,
                                                NULL, 'worker', 'blocked_budget',
                                                0, ?9, NULL,
                                                ?10, ?11, ?10
                                             )",
                                            params![
                                                run_id,
                                                *wid,
                                                meta.active_generation.max(1),
                                                meta.connection_id,
                                                meta.adapter_kind,
                                                meta.model_id,
                                                target_room,
                                                message_id,
                                                prompt_preview,
                                                created_at_str,
                                                err_msg
                                            ],
                                        )
                                        .map_err(map_sqlite_err)?;
                                        if let Some(dto) = query_worker_run_dto_in_tx(tx, &run_id)? {
                                            run_updates.push(dto);
                                        }
                                    }
                                }
                            }

                            // When room budget is reached (including an exact hit with zero overflow
                            // targets on the current message, `REQ-038 R2`), block any pre-existing
                            // queued autonomous work in this room while preserving running turns,
                            // Human-triggered runs, other rooms, and this message's admitted runs
                            // (`FR-010`, `US-004 AC-2`).
                            let mut extra_blocked_count = 0usize;
                            if reached_budget_limit {
                                let extra_blocked = block_queued_autonomous_runs_in_room_tx(
                                    tx,
                                    &target_room,
                                    &admitted_run_ids,
                                    &created_at_str,
                                )?;
                                extra_blocked_count = extra_blocked.len();
                                run_updates.extend(extra_blocked);
                            }

                            if reached_budget_limit || !blocked_targets.is_empty() {
                                let sys_body = if reached_budget_limit {
                                    if !blocked_targets.is_empty() {
                                        let blocked_list: Vec<String> = blocked_targets
                                            .iter()
                                            .map(|w| format!("@{w}"))
                                            .collect();
                                        format!(
                                            "Turn budget reached ({new_auto_count}/{room_budget}) — Human confirmation required. Blocked: {}.",
                                            blocked_list.join(", ")
                                        )
                                    } else if extra_blocked_count > 0 {
                                        format!(
                                            "Turn budget reached ({new_auto_count}/{room_budget}) — Human confirmation required. Blocked {extra_blocked_count} queued autonomous run(s)."
                                        )
                                    } else {
                                        format!(
                                            "Turn budget reached ({new_auto_count}/{room_budget}) — Human confirmation required."
                                        )
                                    }
                                } else {
                                    let blocked_list: Vec<String> =
                                        blocked_targets.iter().map(|w| format!("@{w}")).collect();
                                    format!(
                                        "Autonomous fan-out limit ({MAX_AUTO_FANOUT}) reached for message; skipped: {}.",
                                        blocked_list.join(", ")
                                    )
                                };
                                system_message = Some(insert_room_system_event_in_tx(
                                    tx,
                                    &target_room,
                                    &sys_body,
                                    created_at,
                                    &created_at_str,
                                )?);
                            }
                        }
                    }

                    let updated_room = if room_changed {
                        query_room_by_id(tx, &target_room)?
                    } else {
                        None
                    };

                    Ok(PostMessageCommit {
                        message: MessageDto {
is_interjection: false,
                            message_id,
                            room_id: target_room,
                            thread_id,
                            seq_id,
                            sender_type,
                            sender_id,
                            sender_display_name,
                            body_md: body_md.to_owned(),
                            attachments: linked_attachments,
                            created_at,
                        },
                        system_message,
                        updated_room,
                        concluded_thread,
                        run_updates,
                    })
                },
                move |commit| {
                    events.publish(DomainEvent::MessagePosted(commit.message.clone()));
                    if let Some(sys_msg) = &commit.system_message {
                        events.publish(DomainEvent::MessagePosted(sys_msg.clone()));
                    }
                    if let Some(room) = &commit.updated_room {
                        events.publish(DomainEvent::RoomUpdated(room.clone()));
                    }
                    for run in &commit.run_updates {
                        events.publish(DomainEvent::WorkerRunUpdated(Box::new(run.clone())));
                    }
                    if let Some(thread) = &commit.concluded_thread {
                        events.publish(DomainEvent::ThreadStateChanged(thread.clone()));
                    }
                },
            )
            .await?;

        Ok(commit.message)
    }

    /// Validates that `room_id` exists and prepares its capability-verified attachment storage
    /// directory (`<data_dir>/files/<room_id>`) before streaming upload bytes to disk (`FR-003`).
    pub async fn prepare_room_attachment_upload(
        &self,
        _actor: &ActorContext,
        room_id: &str,
    ) -> Result<Dir, DomainError> {
        NexusDataDir::validate_single_segment(room_id, "room_id")?;
        let target_room = room_id.to_owned();
        let exists: bool = self
            .store
            .read(move |conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
                    params![target_room],
                    |row| row.get::<_, i64>(0).map(|v| v != 0),
                )
                .map_err(map_sqlite_err)
            })
            .await?;
        if !exists {
            return Err(DomainError::not_found(format!(
                "Room '{room_id}' was not found."
            )));
        }

        let data_dir = self.data_dir.clone();
        let room_owned = room_id.to_owned();
        tokio::task::spawn_blocking(move || data_dir.open_or_create_room_files_dir(&room_owned))
            .await
            .map_err(|_| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    "Attachment directory preparation task failed unexpectedly.",
                )
            })?
    }

    /// Commits metadata for an already-staged and atomically published attachment into SQLite
    /// (`attachments` table) using `HubStore::write_with_hooks` (`FR-003`, `REQ-026 R2`).
    ///
    /// Takes ownership of the armed `PublishedAttachmentCleanup` handle:
    /// - Only a successful SQLite `COMMIT` disarms cleanup (synchronously in `post_commit`).
    /// - Validation failure, unpolled cancellation, writer channel enqueue failure, `BEGIN IMMEDIATE`
    ///   failure, SQL error, `COMMIT` failure, or writer thread termination all delete the published
    ///   file via the verified `room_dir` handle (with structured error logging and retry queue on
    ///   transient OS failures), even if the HTTP caller cancelled mid-commit.
    pub async fn commit_uploaded_attachment(
        &self,
        _actor: &ActorContext,
        cleanup: PublishedAttachmentCleanup,
        record: UploadedAttachmentCommit,
    ) -> Result<AttachmentDto, DomainError> {
        NexusDataDir::validate_single_segment(&record.room_id, "room_id")?;
        NexusDataDir::validate_single_segment(&record.attachment_id, "attachment_id")?;
        if cleanup.attachment_id != record.attachment_id {
            return Err(DomainError::validation(
                "Published attachment cleanup handle does not match attachment_id.",
            ));
        }

        let sanitized_filename = sanitize_original_filename(&record.original_filename);
        let stored_rel_path = format!("files/{}/{}", record.room_id, record.attachment_id);
        let now_str = format_utc_ts(self.clock.now_utc());
        let byte_size_i64 = i64::try_from(record.byte_size).map_err(|_| {
            DomainError::validation("Attachment byte size exceeds supported 64-bit signed range.")
        })?;

        let cleanup_slot = Arc::new(StdMutex::new(Some(cleanup)));
        let cleanup_post_commit = Arc::clone(&cleanup_slot);
        let cleanup_on_error = Arc::clone(&cleanup_slot);

        self.store
            .write_with_hooks(
                move |tx| {
                    let room_exists: bool = tx
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
                            params![record.room_id],
                            |row| row.get::<_, i64>(0).map(|v| v != 0),
                        )
                        .map_err(map_sqlite_err)?;
                    if !room_exists {
                        return Err(DomainError::not_found(format!(
                            "Room '{}' was not found.",
                            record.room_id
                        )));
                    }

                    tx.execute(
                        "INSERT INTO attachments (
                            attachment_id, message_id, room_id, original_filename,
                            stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at
                         ) VALUES (?1, NULL, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                        params![
                            record.attachment_id,
                            record.room_id,
                            sanitized_filename,
                            stored_rel_path,
                            record.mime_type,
                            byte_size_i64,
                            record.sha256,
                            if record.is_inline_safe { 1_i64 } else { 0_i64 },
                            now_str,
                        ],
                    )
                    .map_err(map_sqlite_err)?;

                    Ok(AttachmentDto {
                        attachment_id: record.attachment_id,
                        room_id: record.room_id,
                        filename: sanitized_filename,
                        mime_type: record.mime_type,
                        byte_size: record.byte_size,
                        sha256: record.sha256,
                        is_inline_safe: record.is_inline_safe,
                    })
                },
                move |_| {
                    if let Some(mut guard) = cleanup_post_commit
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .take()
                    {
                        guard.disarm();
                    }
                },
                move |_| {
                    if let Some(mut guard) = cleanup_on_error
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .take()
                    {
                        guard.cleanup_now("attachment_commit_failed");
                    }
                },
            )
            .await
    }

    /// Loads attachment metadata and opens its backing file handle strictly through capability
    /// handles (`open_dir_nofollow` + `FollowSymlinks::No` + single-link check) for streaming
    /// HTTP `Range` downloads (`GET /api/v1/files/{attachment_id}`, `NFR-005`).
    pub async fn open_attachment_for_download(
        &self,
        actor: &ActorContext,
        attachment_id: &str,
    ) -> Result<OpenedAttachmentDownload, DomainError> {
        NexusDataDir::validate_single_segment(attachment_id, "attachment_id")?;
        let target_id = attachment_id.to_owned();
        let actor = actor.clone();

        struct AttachmentDownloadRow {
            att_id: String,
            room_id: String,
            filename: String,
            rel_path: String,
            mime_type: String,
            byte_size: i64,
            sha256: String,
            inline_safe: i64,
        }

        let (metadata, stored_rel_path) = self
            .store
            .read(move |conn| {
                let viewer = if let ActorContext::Worker {
                    worker_id,
                    connection_id,
                    conn_epoch,
                } = &actor {
                    verify_active_worker_connection_in_tx(conn, worker_id, connection_id, *conn_epoch)?;
                    Some(worker_id.as_str())
                } else {
                    None
                };
                let row: Option<AttachmentDownloadRow> = conn
                    .query_row(
                        "SELECT a.attachment_id, a.room_id, a.original_filename, a.stored_rel_path,
                                a.mime_type, a.byte_size, a.sha256, a.is_inline_safe
                         FROM attachments a
                         WHERE a.attachment_id = ?1 AND (?2 IS NULL OR NOT EXISTS (
                             SELECT 1 FROM messages m JOIN threads t ON t.thread_id = m.thread_id
                             WHERE m.message_id = a.message_id AND m.room_id = a.room_id
                               AND m.sender_type = 'worker' AND m.sender_id != ?2
                               AND t.kind = 'parallel_ask' AND t.status = 'open' AND t.blind_mode = 1
                         ))",
                        params![target_id, viewer],
                        |r| {
                            Ok(AttachmentDownloadRow {
                                att_id: r.get(0)?,
                                room_id: r.get(1)?,
                                filename: r.get(2)?,
                                rel_path: r.get(3)?,
                                mime_type: r.get(4)?,
                                byte_size: r.get(5)?,
                                sha256: r.get(6)?,
                                inline_safe: r.get(7)?,
                            })
                        },
                    )
                    .optional()
                    .map_err(map_sqlite_err)?;

                let Some(dl) = row else {
                    return Err(DomainError::not_found(format!(
                        "Attachment '{target_id}' was not found."
                    )));
                };

                Ok((
                    AttachmentDto {
                        attachment_id: dl.att_id,
                        room_id: dl.room_id,
                        filename: dl.filename,
                        mime_type: dl.mime_type,
                        byte_size: u64::try_from(dl.byte_size).unwrap_or(0),
                        sha256: dl.sha256,
                        is_inline_safe: dl.inline_safe != 0,
                    },
                    dl.rel_path,
                ))
            })
            .await?;

        let expected_rel = format!("files/{}/{}", metadata.room_id, metadata.attachment_id);
        if stored_rel_path != expected_rel {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Attachment stored_rel_path does not match canonical room/attachment identity.",
            ));
        }

        let data_dir = self.data_dir.clone();
        let room_id = metadata.room_id.clone();
        let att_id = metadata.attachment_id.clone();
        let opened = tokio::task::spawn_blocking(move || {
            data_dir.open_attachment_file_no_link(&room_id, &att_id)
        })
        .await
        .map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Attachment file open task failed unexpectedly.",
            )
        })??;

        let Some(file) = opened else {
            return Err(DomainError::not_found(format!(
                "Attachment file '{}' is missing from local storage.",
                metadata.attachment_id
            )));
        };

        let disk_byte_size = file
            .metadata()
            .map_err(|_| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    "Failed to inspect attachment file metadata.",
                )
            })?
            .len();

        if disk_byte_size != metadata.byte_size {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Attachment file size on disk does not match committed metadata.",
            ));
        }

        Ok(OpenedAttachmentDownload {
            metadata,
            file,
            disk_byte_size,
        })
    }

    /// Builds the initial `snapshot.init` payload for a newly authenticated `WS /ws/ui` client
    /// inside a single SQLite `BEGIN DEFERRED` read transaction (`interface_contract.md` §3.1,
    /// `REQ-045 R1/R2`).
    pub async fn build_ui_snapshot(
        &self,
        actor: &ActorContext,
        me: HumanIdentity,
        humans_online: Vec<HumanPresenceDto>,
    ) -> Result<UiSnapshotInit, DomainError> {
        self.build_ui_snapshot_inner(actor, me, humans_online, None)
            .await
    }

    /// Test helper allowing integration tests to pause deterministically between querying `rooms`
    /// and querying `hub_state` inside `build_ui_snapshot` to verify single-transaction WAL
    /// snapshot isolation on file-backed stores (`REQ-045 R1`).
    #[doc(hidden)]
    pub async fn build_ui_snapshot_with_hook_for_test<F>(
        &self,
        actor: &ActorContext,
        me: HumanIdentity,
        humans_online: Vec<HumanPresenceDto>,
        after_rooms_hook: F,
    ) -> Result<UiSnapshotInit, DomainError>
    where
        F: FnOnce() + Send + 'static,
    {
        self.build_ui_snapshot_inner(actor, me, humans_online, Some(Box::new(after_rooms_hook)))
            .await
    }

    async fn build_ui_snapshot_inner(
        &self,
        actor: &ActorContext,
        me: HumanIdentity,
        humans_online: Vec<HumanPresenceDto>,
        after_rooms_hook: Option<Box<dyn FnOnce() + Send>>,
    ) -> Result<UiSnapshotInit, DomainError> {
        actor.require_human()?;
        self.store
            .read(move |conn| {
                let rooms = query_all_rooms(conn)?;
                if let Some(hook) = after_rooms_hook {
                    hook();
                }
                let workers = query_all_workers(conn)?;
                let locks = query_all_locks(conn)?;
                let waiters = query_all_lock_waiters(conn)?;
                let (global_ks, ks_revision, lock_revision): (bool, u64, u64) = conn
                    .query_row(
                        "SELECT global_kill_switch, kill_switch_revision, lock_revision
                         FROM hub_state WHERE id = 1",
                        [],
                        |row| {
                            let g: i64 = row.get(0)?;
                            let ks_rev: i64 = row.get(1)?;
                            let lock_rev: i64 = row.get(2)?;
                            Ok((
                                g != 0,
                                u64::try_from(ks_rev).unwrap_or(0),
                                u64::try_from(lock_rev).unwrap_or(0),
                            ))
                        },
                    )
                    .optional()
                    .map_err(map_sqlite_err)?
                    .unwrap_or((false, 0, 0));
                let killed_rooms: Vec<String> = rooms
                    .iter()
                    .filter(|r| r.kill_switch)
                    .map(|r| r.room_id.clone())
                    .collect();

                Ok(UiSnapshotInit {
                    me,
                    humans_online,
                    rooms,
                    workers,
                    locks,
                    waiters,
                    lock_revision,
                    kill_switch: KillSwitchStateDto {
                        global: global_ks,
                        rooms: killed_rooms,
                        revision: ks_revision,
                    },
                })
            })
            .await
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

    /// Returns the hub data directory layout helper.
    #[must_use]
    pub fn data_dir(&self) -> &NexusDataDir {
        &self.data_dir
    }
}

fn query_all_rooms(conn: &rusqlite::Connection) -> Result<Vec<RoomSummary>, DomainError> {
    let mut stmt = conn
        .prepare(
            "SELECT r.room_id, r.name, r.description, r.leader_type, r.leader_id,
                    r.turn_budget, r.auto_turn_count, r.kill_switch,
                    (SELECT json_group_array(aw.worker_id)
                     FROM room_ambient_workers aw
                     WHERE aw.room_id = r.room_id AND aw.enabled = 1)
             FROM rooms r
             ORDER BY CASE WHEN r.room_id = 'general' THEN 0 ELSE 1 END, r.created_at ASC, r.room_id ASC",
        )
        .map_err(map_sqlite_err)?;

    let rows = stmt.query_map([], map_room_row).map_err(map_sqlite_err)?;
    let mut rooms = Vec::new();
    for row in rows {
        rooms.push(row.map_err(map_sqlite_err)?);
    }
    Ok(rooms)
}

pub(crate) fn query_room_by_id(
    conn: &rusqlite::Connection,
    room_id: &str,
) -> Result<Option<RoomSummary>, DomainError> {
    conn.query_row(
        "SELECT r.room_id, r.name, r.description, r.leader_type, r.leader_id,
                r.turn_budget, r.auto_turn_count, r.kill_switch,
                (SELECT json_group_array(aw.worker_id)
                 FROM room_ambient_workers aw
                 WHERE aw.room_id = r.room_id AND aw.enabled = 1)
         FROM rooms r
         WHERE r.room_id = ?1",
        params![room_id],
        map_room_row,
    )
    .optional()
    .map_err(map_sqlite_err)
}

fn map_room_row(row: &rusqlite::Row<'_>) -> Result<RoomSummary, rusqlite::Error> {
    let leader_type_str: String = row.get(3)?;
    let leader_type = match leader_type_str.as_str() {
        "none" => LeaderType::None,
        "human" => LeaderType::Human,
        "worker" => LeaderType::Worker,
        _ => {
            return Err(rusqlite::Error::FromSqlConversionFailure(
                3,
                rusqlite::types::Type::Text,
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "invalid leader_type",
                )),
            ));
        }
    };
    let ambient_json: String = row.get(8)?;
    let mut ambient_worker_ids: Vec<String> =
        serde_json::from_str(&ambient_json).map_err(|err| {
            rusqlite::Error::FromSqlConversionFailure(8, rusqlite::types::Type::Text, Box::new(err))
        })?;
    ambient_worker_ids.sort_unstable();
    Ok(RoomSummary {
        room_id: row.get(0)?,
        name: row.get(1)?,
        description: row.get(2)?,
        leader_type,
        leader_id: row.get(4)?,
        turn_budget: u32::try_from(row.get::<_, i64>(5)?).unwrap_or(0),
        auto_turn_count: u32::try_from(row.get::<_, i64>(6)?).unwrap_or(0),
        kill_switch: row.get::<_, i64>(7)? != 0,
        ambient_worker_count: u32::try_from(ambient_worker_ids.len()).unwrap_or(u32::MAX),
        ambient_worker_ids,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn query_messages_page(
    conn: &rusqlite::Connection,
    room_id: &str,
    thread_id: Option<&str>,
    include_threads: bool,
    after_seq: Option<i64>,
    before_seq: Option<i64>,
    limit: i64,
    blind_active: bool,
    viewer_worker_id: Option<&str>,
) -> Result<(Vec<MessageDto>, bool), DomainError> {
    let mut raw_messages = Vec::new();
    let reverse_after = after_seq.is_none();

    let mut sql = String::from(
        "SELECT m.message_id, m.room_id, m.thread_id, m.seq_id, m.sender_type, m.sender_id,
                COALESCE(
                    CASE m.sender_type
                        WHEN 'human' THEN h.display_name
                        WHEN 'worker' THEN w.display_name
                        ELSE 'System'
                    END,
                    m.sender_id
                ) AS sender_display_name,
                m.body_md, m.created_at
         FROM messages m
         LEFT JOIN humans h ON m.sender_type = 'human' AND h.human_id = m.sender_id
         LEFT JOIN workers w ON m.sender_type = 'worker' AND w.worker_id = m.sender_id",
    );
    if include_threads && blind_active {
        sql.push_str(" LEFT JOIN threads t ON t.thread_id = m.thread_id");
    }
    sql.push_str(" WHERE m.room_id = ?1");

    let mut values: Vec<SqlValue> = vec![SqlValue::Text(room_id.to_owned())];
    let mut next_idx = 2_usize;

    if let Some(tid) = thread_id {
        sql.push_str(&format!(" AND m.thread_id = ?{next_idx}"));
        values.push(SqlValue::Text(tid.to_owned()));
        next_idx += 1;
    } else if !include_threads {
        sql.push_str(" AND m.thread_id IS NULL");
    }

    // Apply `BlindGuard` BEFORE `LIMIT` so hidden peer-worker messages never starve pagination
    // (`REQ-026 R3`, `REQ-027 R2`, `FR-014`).
    if blind_active {
        if include_threads {
            sql.push_str(
                " AND (m.thread_id IS NULL OR t.kind != 'parallel_ask' OR t.status != 'open'
                       OR t.blind_mode = 0 OR (",
            );
        } else {
            sql.push_str(" AND (");
        }
        sql.push_str("(m.sender_type != 'worker'");
        if let Some(viewer_id) = viewer_worker_id {
            sql.push_str(&format!(" OR m.sender_id = ?{next_idx}"));
            values.push(SqlValue::Text(viewer_id.to_owned()));
            next_idx += 1;
        }
        // Releases before REQ-082 wrote these legacy failure notices as system messages.
        sql.push_str(
            ") AND NOT (m.sender_type = 'system' AND m.kind = 'system_event'
                        AND m.body_md GLOB 'Worker @* failed to answer.'))",
        );
        if include_threads {
            sql.push(')');
        }
    }

    if let Some(after) = after_seq {
        sql.push_str(&format!(
            " AND m.seq_id > ?{next_idx} ORDER BY m.seq_id ASC"
        ));
        values.push(SqlValue::Integer(after));
        next_idx += 1;
    } else if let Some(before) = before_seq {
        sql.push_str(&format!(
            " AND m.seq_id < ?{next_idx} ORDER BY m.seq_id DESC"
        ));
        values.push(SqlValue::Integer(before));
        next_idx += 1;
    } else {
        sql.push_str(" ORDER BY m.seq_id DESC");
    }

    // Fetch `limit + 1` rows to determine exact `has_more` without an extra COUNT query.
    let fetch_limit = limit.saturating_add(1);
    sql.push_str(&format!(" LIMIT ?{next_idx}"));
    values.push(SqlValue::Integer(fetch_limit));

    let mut stmt = conn.prepare(&sql).map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map(params_from_iter(values.iter()), map_message_row)
        .map_err(map_sqlite_err)?;

    for row in rows {
        raw_messages.push(row.map_err(map_sqlite_err)?);
    }

    let limit_usize = usize::try_from(limit).unwrap_or(DEFAULT_MESSAGE_PAGE_LIMIT);
    let has_more = raw_messages.len() > limit_usize;
    if has_more {
        raw_messages.truncate(limit_usize);
    }

    if reverse_after {
        raw_messages.reverse();
    }

    if !raw_messages.is_empty() {
        let mut att_by_msg: HashMap<String, Vec<AttachmentDto>> = HashMap::new();
        let mut att_stmt = conn
            .prepare(
                "SELECT attachment_id, message_id, room_id, original_filename,
                        mime_type, byte_size, sha256, is_inline_safe
                 FROM attachments
                 WHERE room_id = ?1 AND message_id IS NOT NULL
                 ORDER BY created_at ASC, attachment_id ASC",
            )
            .map_err(map_sqlite_err)?;
        let att_rows = att_stmt
            .query_map(params![room_id], |r| {
                let msg_id: String = r.get(1)?;
                let dto = AttachmentDto {
                    attachment_id: r.get(0)?,
                    room_id: r.get(2)?,
                    filename: r.get(3)?,
                    mime_type: r.get(4)?,
                    byte_size: u64::try_from(r.get::<_, i64>(5)?).unwrap_or(0),
                    sha256: r.get(6)?,
                    is_inline_safe: r.get::<_, i64>(7)? != 0,
                };
                Ok((msg_id, dto))
            })
            .map_err(map_sqlite_err)?;
        for att_res in att_rows {
            let (msg_id, dto) = att_res.map_err(map_sqlite_err)?;
            att_by_msg.entry(msg_id).or_default().push(dto);
        }

        // Ambient listeners only post to the main timeline.
        if thread_id.is_none() {
            mark_interjections(conn, room_id, &mut raw_messages)?;
        }
        for msg in &mut raw_messages {
            if let Some(atts) = att_by_msg.remove(&msg.message_id) {
                msg.attachments = atts;
            }
        }
    }

    Ok((raw_messages, has_more))
}

fn mark_interjections(
    conn: &rusqlite::Connection,
    room_id: &str,
    messages: &mut [MessageDto],
) -> Result<(), DomainError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT result_message_id FROM worker_runs
             WHERE room_id = ?1 AND trigger_kind = 'ambient' AND result_message_id IS NOT NULL",
        )
        .map_err(map_sqlite_err)?;
    let ids: HashSet<String> = stmt
        .query_map(params![room_id], |r| r.get(0))
        .map_err(map_sqlite_err)?
        .collect::<Result<_, _>>()
        .map_err(map_sqlite_err)?;
    for message in messages {
        message.is_interjection = ids.contains(&message.message_id);
    }
    Ok(())
}

pub(super) fn map_message_row(row: &rusqlite::Row<'_>) -> Result<MessageDto, rusqlite::Error> {
    let sender_type_str: String = row.get(4)?;
    let sender_type = match sender_type_str.as_str() {
        "human" => SenderType::Human,
        "worker" => SenderType::Worker,
        "system" => SenderType::System,
        _ => {
            return Err(rusqlite::Error::FromSqlConversionFailure(
                4,
                rusqlite::types::Type::Text,
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "invalid sender_type",
                )),
            ));
        }
    };
    let created_str: String = row.get(8)?;
    let created_at = parse_utc_ts_sql(&created_str, 8)?;

    Ok(MessageDto {
        is_interjection: false,
        message_id: row.get(0)?,
        room_id: row.get(1)?,
        thread_id: row.get(2)?,
        seq_id: row.get(3)?,
        sender_type,
        sender_id: row.get(5)?,
        sender_display_name: row.get(6)?,
        body_md: row.get(7)?,
        attachments: Vec::new(),
        created_at,
    })
}

pub(crate) fn query_all_workers(
    conn: &rusqlite::Connection,
) -> Result<Vec<WorkerSummary>, DomainError> {
    let mut skills_map: HashMap<String, Vec<String>> = HashMap::new();
    let mut sk_stmt = conn
        .prepare(
            "SELECT worker_id, skill_slug FROM worker_skills ORDER BY priority ASC, skill_slug ASC",
        )
        .map_err(map_sqlite_err)?;
    let sk_rows = sk_stmt
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .map_err(map_sqlite_err)?;
    for row in sk_rows {
        let (wid, slug) = row.map_err(map_sqlite_err)?;
        skills_map.entry(wid).or_default().push(slug);
    }

    let mut stmt = conn
        .prepare(
            "SELECT w.worker_id, w.display_name, w.mode, w.adapter_kind, w.model_id,
                    w.supports_readonly_plan, w.status, w.active_generation,
                    w.context_pct, w.context_metric_kind, w.host_name, w.handoff_requested,
                    CASE WHEN w.handoff_requested != 0 THEN
                        COALESCE(
                            w.handoff_requested_id,
                            (SELECT h.handoff_id FROM handoffs h
                             WHERE h.worker_id = w.worker_id AND h.status = 'pending'
                             LIMIT 1)
                        )
                    ELSE NULL END
             FROM workers w
             ORDER BY w.worker_id ASC",
        )
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map([], |r| {
            let worker_id: String = r.get(0)?;
            let mode = match r.get::<_, String>(2)?.as_str() {
                "daemon" => WorkerMode::Daemon,
                "mcp_only" => WorkerMode::McpOnly,
                _ => WorkerMode::Daemon,
            };
            let adapter_kind = match r.get::<_, String>(3)?.as_str() {
                "claude_code" => AdapterKind::ClaudeCode,
                "codex" => AdapterKind::Codex,
                "gemini" => AdapterKind::Gemini,
                "openai_compatible" => AdapterKind::OpenAiCompatible,
                _ => AdapterKind::GenericCommand,
            };
            let status = match r.get::<_, String>(6)?.as_str() {
                "idle" => WorkerStatus::Idle,
                "busy" => WorkerStatus::Busy,
                _ => WorkerStatus::Offline,
            };
            let ctx_pct: Option<f64> = r.get(8)?;
            let ctx_kind = r
                .get::<_, Option<String>>(9)?
                .and_then(|s| match s.as_str() {
                    "exact" => Some(ContextMetricKind::Exact),
                    "estimated" => Some(ContextMetricKind::Estimated),
                    _ => None,
                });
            Ok(WorkerSummary {
                worker_id,
                display_name: r.get(1)?,
                mode,
                adapter_kind,
                model_id: r.get(4)?,
                supports_readonly_plan: r.get::<_, i64>(5)? != 0,
                status,
                active_generation: u64::try_from(r.get::<_, i64>(7)?).unwrap_or(1),
                context_pct: ctx_pct.map(|v| v as f32),
                context_metric_kind: ctx_kind,
                host_name: r.get(10)?,
                skills: Vec::new(),
                handoff_requested: r.get::<_, i64>(11)? != 0,
                handoff_requested_id: r.get::<_, Option<String>>(12)?,
            })
        })
        .map_err(map_sqlite_err)?;

    let mut out = Vec::new();
    for row in rows {
        let mut w = row.map_err(map_sqlite_err)?;
        if let Some(sk) = skills_map.remove(&w.worker_id) {
            w.skills = sk;
        }
        out.push(w);
    }
    Ok(out)
}

pub(crate) fn query_worker_by_id(
    conn: &rusqlite::Connection,
    worker_id: &str,
) -> Result<Option<WorkerSummary>, DomainError> {
    let mut skills = Vec::new();
    {
        let mut sk_stmt = conn
            .prepare(
                "SELECT skill_slug FROM worker_skills WHERE worker_id = ?1 ORDER BY priority ASC, skill_slug ASC",
            )
            .map_err(map_sqlite_err)?;
        let sk_rows = sk_stmt
            .query_map(params![worker_id], |r| r.get::<_, String>(0))
            .map_err(map_sqlite_err)?;
        for row in sk_rows {
            skills.push(row.map_err(map_sqlite_err)?);
        }
    }

    let worker = conn
        .query_row(
            "SELECT w.worker_id, w.display_name, w.mode, w.adapter_kind, w.model_id,
                    w.supports_readonly_plan, w.status, w.active_generation,
                    w.context_pct, w.context_metric_kind, w.host_name, w.handoff_requested,
                    CASE WHEN w.handoff_requested != 0 THEN
                        COALESCE(
                            w.handoff_requested_id,
                            (SELECT h.handoff_id FROM handoffs h
                             WHERE h.worker_id = w.worker_id AND h.status = 'pending'
                             LIMIT 1)
                        )
                    ELSE NULL END
             FROM workers w
             WHERE w.worker_id = ?1",
            params![worker_id],
            |r| {
                let mode = match r.get::<_, String>(2)?.as_str() {
                    "daemon" => WorkerMode::Daemon,
                    "mcp_only" => WorkerMode::McpOnly,
                    _ => WorkerMode::Daemon,
                };
                let adapter_kind = match r.get::<_, String>(3)?.as_str() {
                    "claude_code" => AdapterKind::ClaudeCode,
                    "codex" => AdapterKind::Codex,
                    "gemini" => AdapterKind::Gemini,
                    "openai_compatible" => AdapterKind::OpenAiCompatible,
                    _ => AdapterKind::GenericCommand,
                };
                let status = match r.get::<_, String>(6)?.as_str() {
                    "idle" => WorkerStatus::Idle,
                    "busy" => WorkerStatus::Busy,
                    _ => WorkerStatus::Offline,
                };
                let ctx_pct: Option<f64> = r.get(8)?;
                let ctx_kind = r
                    .get::<_, Option<String>>(9)?
                    .and_then(|s| match s.as_str() {
                        "exact" => Some(ContextMetricKind::Exact),
                        "estimated" => Some(ContextMetricKind::Estimated),
                        _ => None,
                    });
                Ok(WorkerSummary {
                    worker_id: r.get(0)?,
                    display_name: r.get(1)?,
                    mode,
                    adapter_kind,
                    model_id: r.get(4)?,
                    supports_readonly_plan: r.get::<_, i64>(5)? != 0,
                    status,
                    active_generation: u64::try_from(r.get::<_, i64>(7)?).unwrap_or(1),
                    context_pct: ctx_pct.map(|v| v as f32),
                    context_metric_kind: ctx_kind,
                    host_name: r.get(10)?,
                    skills: Vec::new(),
                    handoff_requested: r.get::<_, i64>(11)? != 0,
                    handoff_requested_id: r.get::<_, Option<String>>(12)?,
                })
            },
        )
        .optional()
        .map_err(map_sqlite_err)?;

    Ok(worker.map(|mut w| {
        w.skills = skills;
        w
    }))
}

fn query_all_locks(conn: &rusqlite::Connection) -> Result<Vec<ResourceLockDto>, DomainError> {
    let mut stmt = conn
        .prepare(
            "SELECT resource_name, owner_worker_id, lease_id, reason, acquired_at, expires_at
             FROM locks
             ORDER BY resource_name ASC",
        )
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map([], |r| {
            let acq_s: String = r.get(4)?;
            let exp_s: String = r.get(5)?;
            Ok(ResourceLockDto {
                resource_name: r.get(0)?,
                owner_worker_id: r.get(1)?,
                lease_id: u64::try_from(r.get::<_, i64>(2)?).unwrap_or(1),
                reason: r.get(3)?,
                acquired_at: parse_utc_ts_sql(&acq_s, 4)?,
                expires_at: parse_utc_ts_sql(&exp_s, 5)?,
            })
        })
        .map_err(map_sqlite_err)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row.map_err(map_sqlite_err)?);
    }
    Ok(out)
}

fn query_all_lock_waiters(conn: &rusqlite::Connection) -> Result<Vec<LockWaiterDto>, DomainError> {
    let mut stmt = conn
        .prepare(
            "SELECT resource_name, seq, worker_id, expires_at
             FROM lock_waiters
             ORDER BY resource_name ASC, seq ASC",
        )
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map([], |r| {
            let exp_s: String = r.get(3)?;
            Ok(LockWaiterDto {
                resource_name: r.get(0)?,
                seq: r.get(1)?,
                worker_id: r.get(2)?,
                expires_at: parse_utc_ts_sql(&exp_s, 3)?,
            })
        })
        .map_err(map_sqlite_err)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row.map_err(map_sqlite_err)?);
    }
    Ok(out)
}

fn parse_thread_kind(raw: &str) -> Result<ThreadKind, DomainError> {
    match raw {
        "chat" => Ok(ThreadKind::Chat),
        "parallel_ask" => Ok(ThreadKind::ParallelAsk),
        "debate" => Ok(ThreadKind::Debate),
        "mission" => Ok(ThreadKind::Mission),
        _ => Err(DomainError::new(
            ErrorCode::ErrInternal,
            format!("Unexpected thread kind '{raw}' in SQLite."),
        )),
    }
}

fn parse_thread_status(raw: &str) -> Result<ThreadStatus, DomainError> {
    match raw {
        "open" => Ok(ThreadStatus::Open),
        "planning" => Ok(ThreadStatus::Planning),
        "awaiting_approval" => Ok(ThreadStatus::AwaitingApproval),
        "executing" => Ok(ThreadStatus::Executing),
        "paused" => Ok(ThreadStatus::Paused),
        "summarizing" => Ok(ThreadStatus::Summarizing),
        "completed" => Ok(ThreadStatus::Completed),
        "budget_exhausted" => Ok(ThreadStatus::BudgetExhausted),
        "timed_out" => Ok(ThreadStatus::TimedOut),
        "cancelled" => Ok(ThreadStatus::Cancelled),
        _ => Err(DomainError::new(
            ErrorCode::ErrInternal,
            format!("Unexpected thread status '{raw}' in SQLite."),
        )),
    }
}

pub(super) fn parse_utc_ts_sql(
    raw: &str,
    col_idx: usize,
) -> Result<DateTime<Utc>, rusqlite::Error> {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|err| {
            rusqlite::Error::FromSqlConversionFailure(
                col_idx,
                rusqlite::types::Type::Text,
                Box::new(err),
            )
        })
}

const fn leader_type_to_sql(leader_type: LeaderType) -> &'static str {
    match leader_type {
        LeaderType::None => "none",
        LeaderType::Human => "human",
        LeaderType::Worker => "worker",
    }
}

fn verify_leader_target_in_tx(
    tx: &rusqlite::Transaction<'_>,
    leader_type: LeaderType,
    leader_id: Option<&str>,
) -> Result<(), DomainError> {
    match (leader_type, leader_id) {
        (LeaderType::None, _) => Ok(()),
        (LeaderType::Human, Some(human_id)) => {
            let active: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM humans WHERE human_id = ?1 AND is_active = 1)",
                    params![human_id],
                    |r| r.get::<_, i64>(0).map(|v| v != 0),
                )
                .map_err(map_sqlite_err)?;
            if !active {
                return Err(DomainError::not_found(format!(
                    "Active Human account '{human_id}' was not found."
                )));
            }
            Ok(())
        }
        (LeaderType::Worker, Some(worker_id)) => {
            let exists: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM workers WHERE worker_id = ?1)",
                    params![worker_id],
                    |r| r.get::<_, i64>(0).map(|v| v != 0),
                )
                .map_err(map_sqlite_err)?;
            if !exists {
                return Err(DomainError::not_found(format!(
                    "Registered worker '@{worker_id}' was not found."
                )));
            }
            Ok(())
        }
        _ => Err(DomainError::validation(
            "leader_id is required when leader_type is 'human' or 'worker'.",
        )),
    }
}

pub(crate) fn verify_active_worker_connection_in_tx(
    tx: &rusqlite::Connection,
    worker_id: &str,
    connection_id: &str,
    conn_epoch: u64,
) -> Result<(), DomainError> {
    let row: Option<(String, Option<String>, i64)> = tx
        .query_row(
            "SELECT status, connection_id, conn_epoch FROM workers WHERE worker_id = ?1",
            params![worker_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(map_sqlite_err)?;

    let active = matches!(
        row,
        Some((status, Some(db_cid), db_epoch))
            if status != "offline"
                && db_cid == connection_id
                && u64::try_from(db_epoch).ok() == Some(conn_epoch)
    );
    if !active {
        return Err(DomainError::new(
            ErrorCode::ErrStaleConnection,
            "Worker connection has been superseded, kicked, or disconnected.",
        ));
    }
    Ok(())
}

pub(crate) fn insert_room_system_event_in_tx(
    tx: &rusqlite::Transaction<'_>,
    room_id: &str,
    body_md: &str,
    now: DateTime<Utc>,
    now_str: &str,
) -> Result<MessageDto, DomainError> {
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

    Ok(MessageDto {
        is_interjection: false,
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
    })
}

/// Transitions any remaining queued worker-originated autonomous runs in `room_id` (excluding
/// `exclude_run_ids`) to `blocked_budget`, leaving `running` runs and other rooms untouched
/// (`US-004 AC-2`, `BR-006`).
pub(crate) fn block_queued_autonomous_runs_in_room_tx(
    tx: &rusqlite::Transaction<'_>,
    room_id: &str,
    exclude_run_ids: &[String],
    now_str: &str,
) -> Result<Vec<WorkerRunDto>, DomainError> {
    let queued_ids: Vec<String> = {
        let mut stmt = tx
            .prepare(
                "SELECT run_id
                 FROM worker_runs
                 WHERE room_id = ?1
                   AND status = 'queued'
                   AND origin_actor_type = 'worker'
                 ORDER BY created_at ASC, run_id ASC",
            )
            .map_err(map_sqlite_err)?;
        let rows = stmt
            .query_map(params![room_id], |r| r.get::<_, String>(0))
            .map_err(map_sqlite_err)?;
        let mut out = Vec::new();
        for row in rows {
            let rid = row.map_err(map_sqlite_err)?;
            if !exclude_run_ids.contains(&rid) {
                out.push(rid);
            }
        }
        out
    };

    let mut updated_dtos = Vec::with_capacity(queued_ids.len());
    for rid in queued_ids {
        tx.execute(
            "UPDATE worker_runs
             SET status = 'blocked_budget',
                 finished_at = ?1,
                 error_message = 'ERR_TURN_BUDGET_EXHAUSTED: room autonomous turn budget reached.'
             WHERE run_id = ?2 AND status = 'queued'",
            params![now_str, rid],
        )
        .map_err(map_sqlite_err)?;
        if let Some(dto) = query_worker_run_dto_in_tx(tx, &rid)? {
            updated_dtos.push(dto);
        }
    }
    Ok(updated_dtos)
}

fn map_sqlite_err(err: rusqlite::Error) -> DomainError {
    if let rusqlite::Error::SqliteFailure(_, Some(msg)) = &err {
        if msg.contains("ERR_CROSS_ROOM_REFERENCE") {
            return DomainError::new(
                ErrorCode::ErrCrossRoomReference,
                "Cross-room reference rejected by database integrity trigger.",
            );
        }
        if msg.contains("ERR_ROOM_DELETION_PENDING") {
            return DomainError::validation(
                "Target room or attachment path has a pending deletion outbox job.",
            );
        }
    }
    DomainError::new(
        ErrorCode::ErrInternal,
        format!("SQLite room operation failed: {err}"),
    )
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::Arc;

    use nexus_protocol::{HumanRole, new_uuid_v7};

    use super::{RoomService, UploadedAttachmentCommit};
    use crate::domain::model::ActorContext;
    use crate::infra::fs::NexusDataDir;
    use crate::infra::store::{HubStore, WriteFaultKind};
    use crate::ports::{BroadcastEventPublisher, SystemClock};

    fn admin_actor() -> ActorContext {
        ActorContext::Human {
            human_id: "admin".to_owned(),
            display_name: "Admin".to_owned(),
            role: HumanRole::Admin,
        }
    }

    fn stage_and_publish_file(room_dir: &Arc<cap_std::fs::Dir>, attachment_id: &str, bytes: &[u8]) {
        let tmp_name = format!(".upload.{attachment_id}.tmp");
        let mut f = NexusDataDir::create_attachment_temp_file(room_dir, &tmp_name)
            .expect("create temp file");
        f.write_all(bytes).expect("write temp file");
        f.sync_all().expect("sync temp file");
        drop(f);
        NexusDataDir::publish_attachment_temp_file(room_dir, &tmp_name, attachment_id)
            .expect("publish temp file");
    }

    fn sample_commit(attachment_id: String) -> UploadedAttachmentCommit {
        UploadedAttachmentCommit {
            attachment_id,
            room_id: "general".to_owned(),
            original_filename: "report.txt".to_owned(),
            mime_type: "text/plain".to_owned(),
            byte_size: 16,
            sha256: "a".repeat(64),
            is_inline_safe: true,
        }
    }

    #[tokio::test]
    async fn commit_uploaded_attachment_cleans_up_on_enqueue_begin_commit_faults_and_retries() {
        let base_tmp =
            std::env::temp_dir().join(format!("nexus-r2-commit-faults-{}", new_uuid_v7()));
        let data_dir = base_tmp.join(".nexus");
        let layout = NexusDataDir::new(&data_dir);
        let store = Arc::new(HubStore::open_file(layout.db_path()).expect("open db"));
        let clock = Arc::new(SystemClock);
        let events = Arc::new(BroadcastEventPublisher::new(64));
        let room = RoomService::with_data_dir(Arc::clone(&store), clock, events, &data_dir);

        let actor = admin_actor();
        let room_dir = Arc::new(
            room.prepare_room_attachment_upload(&actor, "general")
                .await
                .expect("prepare room dir"),
        );
        let room_files_path = data_dir.join("files").join("general");

        // 1. Writer channel Enqueue failure -> published file must be deleted & zero DB rows.
        {
            let att_id = new_uuid_v7();
            stage_and_publish_file(&room_dir, &att_id, b"enqueue-fault-16");
            assert!(room_files_path.join(&att_id).exists());

            store.set_next_write_fault(WriteFaultKind::Enqueue);
            let cleanup =
                room.new_published_attachment_cleanup(Arc::clone(&room_dir), att_id.clone(), None);
            let err = room
                .commit_uploaded_attachment(&actor, cleanup, sample_commit(att_id.clone()))
                .await
                .expect_err("enqueue fault must fail commit");
            assert_eq!(err.code, nexus_protocol::ErrorCode::ErrInternal);
            assert!(
                !room_files_path.join(&att_id).exists(),
                "published file must be removed on Enqueue failure"
            );
        }

        // 2. BEGIN IMMEDIATE failure WITH caller future cancelled mid-flight -> writer thread
        //    must STILL clean up the published file and leave zero DB rows.
        {
            let att_id = new_uuid_v7();
            stage_and_publish_file(&room_dir, &att_id, b"begin-fault-0016");
            assert!(room_files_path.join(&att_id).exists());

            let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            store.set_before_write_run_hook(move || {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
            });
            store.set_next_write_fault(WriteFaultKind::Begin);

            let room_clone = room.clone();
            let actor_clone = actor.clone();
            let cleanup =
                room.new_published_attachment_cleanup(Arc::clone(&room_dir), att_id.clone(), None);
            let commit_rec = sample_commit(att_id.clone());
            let task = tokio::spawn(async move {
                let _ = room_clone
                    .commit_uploaded_attachment(&actor_clone, cleanup, commit_rec)
                    .await;
            });

            tokio::task::spawn_blocking(move || entered_rx.recv())
                .await
                .expect("join")
                .expect("writer reached pause before BEGIN");

            // Cancel HTTP caller while writer is paused, then release writer thread.
            task.abort();
            let _ = task.await;
            let _ = release_tx.send(());

            // Drain writer FIFO via a follow-up no-op write so we deterministically wait until
            // the previous job's `on_error` cleanup completed on the writer thread.
            store.write(|_tx| Ok(())).await.expect("barrier write");
            assert!(
                !room_files_path.join(&att_id).exists(),
                "published file must be removed on BEGIN failure even after caller cancellation"
            );
        }

        // 3. COMMIT failure WITH caller future cancelled mid-flight -> DB rolls back, writer thread
        //    cleans up the published file, zero DB rows remain.
        {
            let att_id = new_uuid_v7();
            stage_and_publish_file(&room_dir, &att_id, b"commit-fault-016");
            assert!(room_files_path.join(&att_id).exists());

            let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            store.set_before_write_run_hook(move || {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
            });
            store.set_next_write_fault(WriteFaultKind::Commit);

            let room_clone = room.clone();
            let actor_clone = actor.clone();
            let cleanup =
                room.new_published_attachment_cleanup(Arc::clone(&room_dir), att_id.clone(), None);
            let commit_rec = sample_commit(att_id.clone());
            let task = tokio::spawn(async move {
                let _ = room_clone
                    .commit_uploaded_attachment(&actor_clone, cleanup, commit_rec)
                    .await;
            });

            tokio::task::spawn_blocking(move || entered_rx.recv())
                .await
                .expect("join")
                .expect("writer reached pause before COMMIT");

            task.abort();
            let _ = task.await;
            let _ = release_tx.send(());

            store.write(|_tx| Ok(())).await.expect("barrier write");
            assert!(
                !room_files_path.join(&att_id).exists(),
                "published file must be removed on COMMIT failure even after caller cancellation"
            );
        }

        // 4. Transient `remove_file` failure on the SQLite OS writer thread (which has NO Tokio
        //    runtime context) MUST automatically start the OS-thread retry worker AND recover
        //    past >8 consecutive failures WITHOUT any manual `reconcile_pending_orphan_files()`
        //    call (`REQ-027 R1`).
        {
            room.set_orphan_retry_backoff_for_test(
                std::time::Duration::from_millis(5),
                std::time::Duration::from_millis(10),
            );
            let att_id = new_uuid_v7();
            stage_and_publish_file(&room_dir, &att_id, b"retry-remove-016");
            assert!(room_files_path.join(&att_id).exists());

            // 12 consecutive failures: 1 initial failure on SQLite writer thread + 11 retry
            // failures (exceeding any fixed 8-attempt cap), then 13th attempt succeeds!
            room.inject_orphan_remove_failures(12);
            store.set_next_write_fault(WriteFaultKind::Commit);

            let cleanup =
                room.new_published_attachment_cleanup(Arc::clone(&room_dir), att_id.clone(), None);
            let err = room
                .commit_uploaded_attachment(&actor, cleanup, sample_commit(att_id.clone()))
                .await
                .expect_err("injected commit fault must fail");
            assert_eq!(err.code, nexus_protocol::ErrorCode::ErrInsufficientStorage);

            // Wait for automatic OS-thread retry worker to remove file & empty queue (NO manual reconcile).
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while room_files_path.join(&att_id).exists()
                || room.pending_orphan_file_cleanup_count() > 0
            {
                assert!(
                    std::time::Instant::now() < deadline,
                    "OS-thread auto-retry failed to clean up orphan file after 12 transient errors (pending={})",
                    room.pending_orphan_file_cleanup_count()
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }

        // 5. Worker-exit vs concurrent-enqueue race (`REQ-027 R1`): enqueueing a second orphan
        //    file right after the retry worker drains the first batch (before it checks empty &
        //    clears `worker_running`) must NOT strand the second item.
        {
            let att_a = new_uuid_v7();
            let att_b = new_uuid_v7();
            stage_and_publish_file(&room_dir, &att_a, b"race-orphan-aaaa");
            stage_and_publish_file(&room_dir, &att_b, b"race-orphan-bbbb");

            let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            room.set_orphan_after_batch_hook_for_test(move || {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
            });

            // Trigger 1 initial failure on `att_a` so worker thread processes `att_a` and hits hook.
            room.inject_orphan_remove_failures(1);
            room.remove_orphan_upload_file(&room_dir, &att_a, "test_race_a");

            tokio::task::spawn_blocking(move || entered_rx.recv())
                .await
                .expect("join")
                .expect("worker reached after_batch_hook");

            // While worker is paused right before exit check, enqueue `att_b` with 1 transient failure.
            room.inject_orphan_remove_failures(1);
            room.remove_orphan_upload_file(&room_dir, &att_b, "test_race_b");

            // Release worker: it must observe `att_b` atomically under mutex and clean it up too.
            let _ = release_tx.send(());

            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while room_files_path.join(&att_a).exists()
                || room_files_path.join(&att_b).exists()
                || room.pending_orphan_file_cleanup_count() > 0
            {
                assert!(
                    std::time::Instant::now() < deadline,
                    "concurrently enqueued orphan file was stranded during worker exit"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }

        // Confirm zero DB attachment rows and zero files on disk.
        let att_count: i64 = store
            .read(|conn| {
                conn.query_row("SELECT COUNT(*) FROM attachments", [], |r| r.get(0))
                    .map_err(super::map_sqlite_err)
            })
            .await
            .expect("count attachments");
        assert_eq!(att_count, 0, "zero attachments should exist in SQLite");

        let entries: Vec<_> = std::fs::read_dir(&room_files_path)
            .expect("read room files dir")
            .collect();
        assert!(
            entries.is_empty(),
            "zero orphan files should remain on disk, found {}",
            entries.len()
        );

        // 6. Restart durability (`REQ-027 R1`): orphaned `.upload.*.tmp` and unreferenced published
        //    files left across a hard crash are swept by `HubStore::recover_on_boot` while live
        //    DB-backed attachments are preserved intact.
        let live_id = new_uuid_v7();
        stage_and_publish_file(&room_dir, &live_id, b"live-attachment!");
        let live_cleanup =
            room.new_published_attachment_cleanup(Arc::clone(&room_dir), live_id.clone(), None);
        room.commit_uploaded_attachment(&actor, live_cleanup, sample_commit(live_id.clone()))
            .await
            .expect("commit live attachment");

        let crash_tmp = format!(".upload.{}.tmp", new_uuid_v7());
        let crash_orphan_id = new_uuid_v7();
        std::fs::write(room_files_path.join(&crash_tmp), b"partial-tmp").expect("write tmp");
        std::fs::write(room_files_path.join(&crash_orphan_id), b"orphan-pub").expect("write pub");

        drop(room_dir);
        drop(room);
        drop(store);

        let reopened = HubStore::open_file(layout.db_path()).expect("reopen db after restart");
        let boot_report = reopened
            .recover_on_boot(chrono::Utc::now())
            .await
            .expect("recover_on_boot");
        assert_eq!(
            boot_report.orphaned_upload_files_removed, 2,
            "boot recovery must sweep both .upload.*.tmp and unreferenced published upload files"
        );
        assert!(!room_files_path.join(&crash_tmp).exists());
        assert!(!room_files_path.join(&crash_orphan_id).exists());
        assert!(
            room_files_path.join(&live_id).exists(),
            "boot recovery must never remove live DB-backed attachment files"
        );
        assert_eq!(boot_report.orphaned_upload_files_pending, 0);

        drop(reopened);
        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[tokio::test]
    async fn boot_orphan_sweep_retains_and_auto_retries_scan_and_remove_failures_safely() {
        let base_tmp =
            std::env::temp_dir().join(format!("nexus-req028-boot-orphan-retry-{}", new_uuid_v7()));
        let data_dir = base_tmp.join(".nexus");
        let layout = NexusDataDir::new(&data_dir);
        let room_files_path = data_dir.join("files").join("general");
        let live_id = new_uuid_v7();

        // Seed a live committed attachment in `general` and close the store to simulate restart.
        {
            let store = Arc::new(HubStore::open_file(layout.db_path()).expect("open db"));
            let clock = Arc::new(SystemClock);
            let events = Arc::new(BroadcastEventPublisher::new(16));
            let room = RoomService::with_data_dir(Arc::clone(&store), clock, events, &data_dir);
            let actor = admin_actor();
            let room_dir = Arc::new(
                room.prepare_room_attachment_upload(&actor, "general")
                    .await
                    .expect("prepare room dir"),
            );
            stage_and_publish_file(&room_dir, &live_id, b"live-attachment!");
            let cleanup =
                room.new_published_attachment_cleanup(Arc::clone(&room_dir), live_id.clone(), None);
            room.commit_uploaded_attachment(&actor, cleanup, sample_commit(live_id.clone()))
                .await
                .expect("commit live attachment");
        }

        // Case 1: Transient `remove_file` failures on boot (3 consecutive failures) -> retained in
        // `HubStore`'s OS-thread retry queue and automatically deleted WITHOUT manual sweep/restart.
        {
            let orphan_pub = new_uuid_v7();
            std::fs::write(room_files_path.join(&orphan_pub), b"orphan-remove-fail")
                .expect("write orphan");

            let store = HubStore::open_file(layout.db_path()).expect("reopen 1");
            store.set_boot_orphan_retry_backoff_for_test(
                std::time::Duration::from_millis(5),
                std::time::Duration::from_millis(10),
            );
            store.inject_boot_orphan_remove_failures(3);

            let boot = store
                .recover_on_boot(chrono::Utc::now())
                .await
                .expect("boot 1");
            assert_eq!(boot.orphaned_upload_files_removed, 0);
            assert!(
                boot.orphaned_upload_files_pending >= 1,
                "failed boot remove_file must be preserved in pending retry state"
            );

            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while room_files_path.join(&orphan_pub).exists()
                || store.pending_boot_orphan_retry_count() > 0
            {
                assert!(
                    std::time::Instant::now() < deadline,
                    "boot orphan retry worker did not clear failed remove_file automatically"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            assert!(room_files_path.join(&live_id).exists());
        }

        // Case 2: Transient `files/` directory scan failure on boot + concurrent live in-flight
        // upload registered right after boot -> background full rescan removes crashed orphan
        // automatically while NEVER deleting the active live in-flight upload temp file!
        {
            let orphan_tmp = format!(".upload.{}.tmp", new_uuid_v7());
            let live_inflight_id = new_uuid_v7();
            let live_inflight_tmp = format!(".upload.{live_inflight_id}.tmp");
            std::fs::write(room_files_path.join(&orphan_tmp), b"crashed-tmp")
                .expect("write crashed tmp");

            let store = HubStore::open_file(layout.db_path()).expect("reopen 2");
            store.set_boot_orphan_retry_backoff_for_test(
                std::time::Duration::from_millis(10),
                std::time::Duration::from_millis(20),
            );
            // Register an active in-flight upload before boot rescan succeeds.
            let _inflight_guard =
                store.register_in_flight_upload("general", &live_inflight_tmp, &live_inflight_id);
            std::fs::write(room_files_path.join(&live_inflight_tmp), b"live-streaming")
                .expect("write live inflight tmp");

            store.inject_boot_orphan_files_scan_failures(2);
            let boot = store
                .recover_on_boot(chrono::Utc::now())
                .await
                .expect("boot 2");
            assert_eq!(boot.orphaned_upload_files_removed, 0);
            assert!(
                boot.orphaned_upload_files_pending >= 1,
                "failed files/ scan must be preserved for full rescan retry"
            );

            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while room_files_path.join(&orphan_tmp).exists()
                || store.pending_boot_orphan_retry_count() > 0
            {
                assert!(
                    std::time::Instant::now() < deadline,
                    "boot orphan retry worker did not complete files/ rescan automatically"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            assert!(
                room_files_path.join(&live_inflight_tmp).exists(),
                "post-boot rescan must NEVER delete an active in-flight HTTP upload"
            );
            assert!(room_files_path.join(&live_id).exists());
            let _ = std::fs::remove_file(room_files_path.join(&live_inflight_tmp));
        }

        // Case 3: Transient room directory scan failure (`general`) on boot -> retained for
        // targeted room rescan and automatically clears orphan once directory becomes readable.
        {
            let orphan_room_scan = new_uuid_v7();
            std::fs::write(room_files_path.join(&orphan_room_scan), b"room-scan-orphan")
                .expect("write room scan orphan");

            let store = HubStore::open_file(layout.db_path()).expect("reopen 3");
            store.set_boot_orphan_retry_backoff_for_test(
                std::time::Duration::from_millis(5),
                std::time::Duration::from_millis(10),
            );
            store.inject_boot_orphan_room_scan_failures("general", 2);

            let boot = store
                .recover_on_boot(chrono::Utc::now())
                .await
                .expect("boot 3");
            assert_eq!(boot.orphaned_upload_files_removed, 0);
            assert!(
                boot.orphaned_upload_files_pending >= 1,
                "failed room dir scan must be preserved for targeted room rescan retry"
            );

            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while room_files_path.join(&orphan_room_scan).exists()
                || store.pending_boot_orphan_retry_count() > 0
            {
                assert!(
                    std::time::Instant::now() < deadline,
                    "boot orphan retry worker did not complete room dir rescan automatically"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            assert!(room_files_path.join(&live_id).exists());
        }

        let _ = std::fs::remove_dir_all(&base_tmp);
    }
}
