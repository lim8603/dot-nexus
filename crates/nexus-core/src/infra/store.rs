//! Concrete SQLite WAL Unit-of-Work store (`HubStore`) with single-writer `BEGIN IMMEDIATE`
//! serialization, embedded migrations, boot recovery, and composite-FK safe deletion transactions
//! (`ADR-001`, `data_model.md` §0–§4, `TASK-002`).

use std::collections::{HashMap, HashSet};
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex as StdMutex, OnceLock, Weak, mpsc};
use std::thread;

use cap_std::fs::Dir;
use chrono::{DateTime, Duration, SecondsFormat, Utc};
use nexus_protocol::{DomainError, ErrorCode, InternalReasonCode, new_uuid_v7};
use rusqlite::types::ValueRef;
use rusqlite::{
    Connection, ErrorCode as SqliteErrorCode, OpenFlags, Row, Transaction, TransactionBehavior,
    params,
};
use tokio::sync::oneshot;

use crate::domain::model::DomainEvent;
use crate::infra::fs::{
    NexusDataDir, collect_boot_orphan_candidates_from_root, delete_attachment_file_from_root,
    delete_room_dir_from_root, ensure_owner_only_dir, open_owner_lock_file_no_link,
    open_root_dir_handle, remove_boot_orphan_files_from_root, restrict_owner_only_file,
};
use crate::infra::orchestration::{take_parallel_ask_changes, track_parallel_ask_changes};
use crate::ports::EventPublisher;

/// Embedded forward-only SQL schema baseline migration v1 (`data_model.md` §4).
const MIGRATION_V1_SQL: &str = include_str!("migrations/0001_initial_schema.sql");

/// Default exclusive lease duration (seconds) held by a single outbox sweep worker (`REQ-015 R3`).
const SWEEP_LEASE_SEC: i64 = 60;

/// Reverse update integrity triggers installed by both v1 (fresh) and v2 (legacy upgrade) (`REQ-014 R3`).
const MESSAGE_INTEGRITY_TRIGGERS_SQL: &str = "
CREATE TRIGGER IF NOT EXISTS trg_messages_root_integrity_update
BEFORE UPDATE OF message_id, room_id, thread_id ON messages
WHEN EXISTS (SELECT 1 FROM threads WHERE root_message_id = OLD.message_id)
BEGIN
    SELECT CASE
        WHEN NEW.message_id != OLD.message_id
          OR NEW.thread_id IS NOT NULL
          OR EXISTS (
              SELECT 1 FROM threads
              WHERE root_message_id = OLD.message_id
                AND room_id != NEW.room_id
          )
        THEN RAISE(ABORT, 'ERR_CROSS_ROOM_REFERENCE')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_messages_conclusion_integrity_update
BEFORE UPDATE OF message_id, room_id, thread_id, kind ON messages
WHEN EXISTS (SELECT 1 FROM threads WHERE conclusion_message_id = OLD.message_id)
BEGIN
    SELECT CASE
        WHEN NEW.message_id != OLD.message_id
          OR NEW.kind != 'conclusion'
          OR NEW.thread_id IS NULL
          OR EXISTS (
              SELECT 1 FROM threads
              WHERE conclusion_message_id = OLD.message_id
                AND (room_id != NEW.room_id OR thread_id != NEW.thread_id)
          )
        THEN RAISE(ABORT, 'ERR_CROSS_ROOM_REFERENCE')
    END;
END;
";

/// Reuse-blocking triggers preventing room/attachment creation on a storage path with an
/// uncompleted non-quarantined outbox deletion job (`REQ-016 R2`).
const OUTBOX_REUSE_GUARD_TRIGGERS_SQL: &str = "
CREATE TRIGGER IF NOT EXISTS trg_rooms_block_pending_deletion_reuse
BEFORE INSERT ON rooms
WHEN EXISTS (
    SELECT 1 FROM pending_file_deletions
    WHERE target_kind != 'quarantined'
      AND room_id = NEW.room_id
)
BEGIN
    SELECT RAISE(ABORT, 'ERR_ROOM_DELETION_PENDING');
END;

CREATE TRIGGER IF NOT EXISTS trg_attachments_block_pending_deletion_reuse
BEFORE INSERT ON attachments
WHEN EXISTS (
    SELECT 1 FROM pending_file_deletions
    WHERE target_kind != 'quarantined'
      AND (
          (target_kind = 'room_dir' AND room_id = NEW.room_id)
          OR path_rel = NEW.stored_rel_path
      )
)
BEGIN
    SELECT RAISE(ABORT, 'ERR_ROOM_DELETION_PENDING');
END;
";

/// Reuse-blocking `BEFORE UPDATE` triggers preventing live rooms/attachments from renaming or
/// moving their storage identifier/path onto an uncompleted non-quarantined outbox entry
/// (`REQ-017 R2`, migration `v4`).
const OUTBOX_UPDATE_REUSE_GUARD_TRIGGERS_SQL: &str = "
CREATE TRIGGER IF NOT EXISTS trg_rooms_block_pending_deletion_reuse_update
BEFORE UPDATE OF room_id ON rooms
WHEN NEW.room_id != OLD.room_id
  AND EXISTS (
      SELECT 1 FROM pending_file_deletions
      WHERE target_kind != 'quarantined'
        AND room_id = NEW.room_id
  )
BEGIN
    SELECT RAISE(ABORT, 'ERR_ROOM_DELETION_PENDING');
END;

CREATE TRIGGER IF NOT EXISTS trg_attachments_block_pending_deletion_reuse_update
BEFORE UPDATE OF attachment_id, room_id, stored_rel_path ON attachments
WHEN (
    NEW.attachment_id != OLD.attachment_id
    OR NEW.room_id != OLD.room_id
    OR NEW.stored_rel_path != OLD.stored_rel_path
)
  AND EXISTS (
      SELECT 1 FROM pending_file_deletions
      WHERE target_kind != 'quarantined'
        AND (
            (target_kind = 'room_dir' AND room_id = NEW.room_id)
            OR path_rel = NEW.stored_rel_path
        )
  )
BEGIN
    SELECT RAISE(ABORT, 'ERR_ROOM_DELETION_PENDING');
END;
";

/// Canonical v3 `pending_file_deletions` table DDL.
const PENDING_FILE_DELETIONS_V3_DDL: &str = "
CREATE TABLE pending_file_deletions (
    path_rel TEXT PRIMARY KEY NOT NULL,
    job_id TEXT NOT NULL UNIQUE,
    target_kind TEXT NOT NULL CHECK (target_kind IN ('attachment_file', 'room_dir', 'quarantined')),
    room_id TEXT NOT NULL,
    attachment_id TEXT NULL,
    created_at TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    claim_token TEXT NULL,
    lease_expires_at TEXT NULL,
    last_error TEXT NULL,
    CHECK (
        typeof(path_rel) = 'text'
        AND typeof(job_id) = 'text'
        AND typeof(target_kind) = 'text'
        AND typeof(room_id) = 'text'
        AND (attachment_id IS NULL OR typeof(attachment_id) = 'text')
        AND typeof(created_at) = 'text'
        AND typeof(attempts) = 'integer'
        AND (claim_token IS NULL OR typeof(claim_token) = 'text')
        AND (lease_expires_at IS NULL OR typeof(lease_expires_at) = 'text')
        AND (last_error IS NULL OR typeof(last_error) = 'text')
    ),
    CHECK (
        (claim_token IS NULL AND lease_expires_at IS NULL)
        OR (claim_token IS NOT NULL AND lease_expires_at IS NOT NULL)
    ),
    CHECK (
        (
            target_kind = 'attachment_file'
            AND attachment_id IS NOT NULL
            AND path_rel = 'files/' || room_id || '/' || attachment_id
        )
        OR (
            target_kind = 'room_dir'
            AND attachment_id IS NULL
            AND path_rel = 'files/' || room_id
        )
        OR (
            target_kind = 'quarantined'
            AND last_error IS NOT NULL
        )
    )
);
";

/// Canonical v5 `lock_leases` persistent Fencing Token history DDL (`REQ-034 R2`, `ADR-004`).
const LOCK_LEASES_V5_DDL: &str = "
CREATE TABLE IF NOT EXISTS lock_leases (
    lease_id INTEGER PRIMARY KEY NOT NULL CHECK (lease_id >= 1),
    resource_name TEXT NOT NULL,
    owner_worker_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'released', 'expired', 'force_released')),
    acquired_at TEXT NOT NULL,
    ended_at TEXT NULL
);

CREATE INDEX IF NOT EXISTS idx_lock_leases_res_owner_lease
    ON lock_leases(resource_name, owner_worker_id, lease_id);

INSERT OR IGNORE INTO lock_leases (
    lease_id, resource_name, owner_worker_id, status, acquired_at, ended_at
)
SELECT lease_id, resource_name, owner_worker_id, 'active', acquired_at, NULL
FROM locks;
";

/// All 13 tables whose primary key is a single `TEXT` column requiring explicit `NOT NULL` (`REQ-014 R2`).
const TEXT_PK_TABLES: &[(&str, &str)] = &[
    ("humans", "human_id"),
    ("human_sessions", "session_id"),
    ("rooms", "room_id"),
    ("workers", "worker_id"),
    ("threads", "thread_id"),
    ("attachments", "attachment_id"),
    ("worker_runs", "run_id"),
    ("mission_tasks", "task_id"),
    ("handoffs", "handoff_id"),
    ("locks", "resource_name"),
    ("skills", "slug"),
    ("worker_evaluations", "eval_id"),
    ("pending_file_deletions", "path_rel"),
];

/// Panic-free SQLite cell representation decoded directly from `ValueRef` bytes (`REQ-016 R4`).
///
/// Unlike `rusqlite::types::Value`, this NEVER calls `from_utf8(...).expect(...)` on SQLite `TEXT`
/// cells containing invalid UTF-8 byte sequences (e.g., `CAST(X'FFFE' AS TEXT)`).
#[derive(Debug, Clone)]
enum RawSqlCell {
    Null,
    Integer(i64),
    Real,
    Text(String),
    InvalidUtf8Text,
    Blob,
}

fn read_raw_cell(row: &Row<'_>, idx: usize) -> Result<RawSqlCell, rusqlite::Error> {
    match row.get_ref(idx)? {
        ValueRef::Null => Ok(RawSqlCell::Null),
        ValueRef::Integer(n) => Ok(RawSqlCell::Integer(n)),
        ValueRef::Real(_) => Ok(RawSqlCell::Real),
        ValueRef::Text(bytes) => match std::str::from_utf8(bytes) {
            Ok(s) => Ok(RawSqlCell::Text(s.to_owned())),
            Err(_) => Ok(RawSqlCell::InvalidUtf8Text),
        },
        ValueRef::Blob(_) => Ok(RawSqlCell::Blob),
    }
}

/// Normalized RFC-3339 UTC timestamp string (`YYYY-MM-DDTHH:MM:SS.sssZ`) ensuring exact
/// lexicographical ordering in SQLite `TEXT` columns.
#[must_use]
pub fn format_utc_ts(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// Backing storage descriptor for `HubStore`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreBackend {
    /// Ephemeral in-memory SQLite (`:memory:`) used for deterministic integration tests.
    InMemory,
    /// Persistent on-disk SQLite WAL database under `.nexus/nexus.db`.
    File(PathBuf),
}

/// Summary of crash/restart cleanup performed by [`HubStore::recover_on_boot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BootRecoveryReport {
    /// Non-terminal `queued`/`running` runs marked `cancelled` with `ERR_HUB_RESTARTED`.
    pub cancelled_runs: usize,
    /// Workers reset from `idle`/`busy` to `offline` with `connection_id = NULL`.
    pub offlined_workers: usize,
    /// Orphaned `lock_waiters` removed after restart (`NFR-006`).
    pub cleared_waiters: usize,
    /// Expired `locks` swept on boot (`NFR-006`).
    pub expired_locks: usize,
    /// Pending actionable `pending_file_deletions` outbox rows awaiting post-boot file sweep.
    pub pending_file_deletions: usize,
    /// Quarantined corrupt outbox rows preserved for operator inspection (`REQ-014 R2`).
    pub quarantined_file_deletions: usize,
    /// Orphaned `.upload.*.tmp` or unreferenced published upload files swept on boot (`REQ-027 R1`).
    pub orphaned_upload_files_removed: usize,
    /// Boot orphan sweep items (failed file unlinks or failed directory scans) retained in
    /// `HubStore`'s OS-thread background retry queue (`REQ-028 R1`).
    pub orphaned_upload_files_pending: usize,
    /// Completed handoffs with `announced_at IS NULL` whose room completion announcement was
    /// idempotently reconciled on boot (`ADR-005` Phase 3).
    pub announced_handoffs: usize,
}

/// Outcome of an idempotent outbox file deletion sweep (`data_model.md` §1.18–§1.19).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FileSweepReport {
    /// Outbox rows whose filesystem targets were removed (or already absent) and cleared from DB.
    pub removed: usize,
    /// Outbox rows whose deletion was refused or failed transiently (attempts incremented for retry).
    pub failed: usize,
    /// Quarantined rows verified as persisted in DB without blocking valid rows.
    pub quarantined: usize,
}

struct RawPendingRow {
    rowid: i64,
    path_rel: RawSqlCell,
    job_id: RawSqlCell,
    target_kind: RawSqlCell,
    room_id: RawSqlCell,
    attachment_id: RawSqlCell,
    created_at: RawSqlCell,
    claim_token: RawSqlCell,
    lease_expires_at: RawSqlCell,
    last_error: RawSqlCell,
}

struct DecodedPendingRow {
    path_rel: String,
    job_id: String,
    target_kind: String,
    room_id: String,
    attachment_id: Option<String>,
    existing_claim: Option<String>,
    existing_lease: Option<String>,
}

impl RawPendingRow {
    fn decode(&self) -> Option<DecodedPendingRow> {
        // Also validate created_at and last_error encoding so corrupted UTF-8 in any column is caught.
        let _created = cell_text_required(&self.created_at)?;
        let _last_err = cell_text_optional(&self.last_error)?;
        Some(DecodedPendingRow {
            path_rel: cell_text_required(&self.path_rel)?,
            job_id: cell_text_required(&self.job_id)?,
            target_kind: cell_text_required(&self.target_kind)?,
            room_id: cell_text_required(&self.room_id)?,
            attachment_id: cell_text_optional(&self.attachment_id)?,
            existing_claim: cell_text_optional(&self.claim_token)?,
            existing_lease: cell_text_optional(&self.lease_expires_at)?,
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ClaimedDeletionJob {
    pub(crate) job_id: String,
    pub(crate) path_rel: String,
    pub(crate) target_kind: String,
    pub(crate) room_id: String,
    pub(crate) attachment_id: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct ClaimedSweepBatch {
    pub(crate) claim_token: String,
    pub(crate) jobs: Vec<ClaimedDeletionJob>,
    pub(crate) quarantined: usize,
}

/// Process-wide per-canonical-data-directory blocking serialization locks held directly on the
/// dedicated OS sweep thread (NEVER on a cancellable Tokio async task) so caller cancellation,
/// Tokio runtime shutdown, and aliased symlink/`..` paths all serialize strictly until disk I/O
/// and DB commit finish (`REQ-016 R2`, `REQ-017 R1`, `REQ-018 R1/R2`).
static DATA_DIR_SWEEP_LOCKS: OnceLock<StdMutex<HashMap<PathBuf, Weak<StdMutex<()>>>>> =
    OnceLock::new();

/// Process-wide set of currently owned canonical data directory keys so in-process duplicate opens
/// are deterministically rejected on every OS/filesystem, complementing the OS-level
/// `fs4::FileExt::try_lock` cross-process exclusive lock on `<canonical_root>/.nexus.lock`
/// (`REQ-018 R2`).
static ACTIVE_OWNER_LOCKS: OnceLock<StdMutex<HashSet<PathBuf>>> = OnceLock::new();

/// RAII handle owning both an OS-level exclusive lock (`<canonical_root>/.nexus.lock`) and the
/// in-process owner registry entry for a single canonical data directory root (`REQ-018 R2`).
struct DataDirOwnerLock {
    root_key: PathBuf,
    file: std::fs::File,
}

impl DataDirOwnerLock {
    fn try_acquire(canonical_root: &Path) -> Result<Self, DomainError> {
        let root_key = platform_lock_key(canonical_root);
        let registry = ACTIVE_OWNER_LOCKS.get_or_init(|| StdMutex::new(HashSet::new()));

        {
            let mut active = registry
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if active.contains(&root_key) {
                return Err(DomainError::new(
                    ErrorCode::ErrInternal,
                    "Data directory is already exclusively owned by an active hub store or in-flight sweep.",
                ));
            }
            active.insert(root_key.clone());
        }

        let open_and_lock = (|| -> Result<std::fs::File, DomainError> {
            // Open `<canonical_root>/.nexus.lock` via a pinned no-follow directory handle
            // (`O_NOFOLLOW` / `FollowSymlinks::No`), verify regular single-link metadata on the
            // opened handle, and acquire the OS exclusive lock on that exact handle (`REQ-086 R6`).
            let file = open_owner_lock_file_no_link(canonical_root)?;
            match fs4::FileExt::try_lock(&file) {
                Ok(()) => Ok(file),
                Err(fs4::TryLockError::WouldBlock) => Err(DomainError::new(
                    ErrorCode::ErrInternal,
                    "Data directory is already exclusively owned by another hub process.",
                )),
                Err(fs4::TryLockError::Error(io_err)) => Err(map_io_error(io_err)),
            }
        })();

        match open_and_lock {
            Ok(file) => Ok(Self { root_key, file }),
            Err(err) => {
                let mut active = registry
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                active.remove(&root_key);
                Err(err)
            }
        }
    }
}

impl Drop for DataDirOwnerLock {
    fn drop(&mut self) {
        let _ = fs4::FileExt::unlock(&self.file);
        if let Some(registry) = ACTIVE_OWNER_LOCKS.get() {
            let mut active = registry
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            active.remove(&self.root_key);
        }
    }
}

fn platform_lock_key(canonical: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        PathBuf::from(canonical.to_string_lossy().to_lowercase())
    }
    #[cfg(not(windows))]
    {
        canonical.to_path_buf()
    }
}

/// Resolves `root` using OS kernel path resolution (`std::fs::canonicalize`) without EVER
/// lexically folding `..` across unresolved components (`REQ-018 R1`).
///
/// - When `root` exists on disk, returns `(platform_lock_key(canon), Some(canon))` so both the
///   serialization lock key and the opened filesystem root handle refer to the exact same object.
/// - When `root` does not exist (`NotFound`), walks backward stripping only trailing
///   `Component::Normal` segments (never collapsing `..`) to canonicalize the nearest existing
///   ancestor and returns `(key, None)`.
fn resolve_data_dir_for_sweep(root: &Path) -> Result<(PathBuf, Option<PathBuf>), DomainError> {
    match std::fs::canonicalize(root) {
        Ok(canon) => Ok((platform_lock_key(&canon), Some(canon))),
        Err(err) if err.kind() == ErrorKind::NotFound => {
            let abs = if root.is_absolute() {
                root.to_path_buf()
            } else if let Ok(cwd) = std::env::current_dir() {
                cwd.join(root)
            } else {
                root.to_path_buf()
            };

            let mut trailing_normals: Vec<std::ffi::OsString> = Vec::new();
            let mut probe = abs.as_path();
            let key_path = loop {
                match std::fs::canonicalize(probe) {
                    Ok(mut canon) => {
                        for seg in trailing_normals.iter().rev() {
                            canon.push(seg);
                        }
                        break canon;
                    }
                    Err(e) if e.kind() == ErrorKind::NotFound => {
                        let last_comp = probe.components().next_back();
                        match (last_comp, probe.parent()) {
                            (Some(Component::Normal(seg)), Some(parent)) => {
                                trailing_normals.push(seg.to_os_string());
                                probe = parent;
                            }
                            _ => break abs,
                        }
                    }
                    Err(e) => return Err(map_io_error(e)),
                }
            };

            Ok((platform_lock_key(&key_path), None))
        }
        Err(err) => Err(map_io_error(err)),
    }
}

fn sweep_lock_for_key(key: &Path) -> Arc<StdMutex<()>> {
    let registry = DATA_DIR_SWEEP_LOCKS.get_or_init(|| StdMutex::new(HashMap::new()));
    let mut map = registry
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    map.retain(|_, weak| weak.strong_count() > 0);
    if let Some(existing) = map.get(key).and_then(Weak::upgrade) {
        return existing;
    }
    let lock = Arc::new(StdMutex::new(()));
    map.insert(key.to_path_buf(), Arc::downgrade(&lock));
    lock
}

/// Rejects symlinks, Windows reparse points, non-regular entries (e.g. directories/junctions),
/// and multi-hard-link aliases (`nlink > 1` on POSIX AND `cap_fs_ext::MetadataExt::nlink > 1`
/// on Windows NTFS via `GetFileInformationByHandle`) for SQLite DB files, WAL sidecars, and
/// `.nexus.lock` (`REQ-019 R2`, `REQ-020 R1`).
/// Missing (`NotFound`) paths are permitted for fresh creation.
fn ensure_regular_non_link_file(path: &Path) -> Result<(), DomainError> {
    #[cfg(windows)]
    {
        use cap_fs_ext::MetadataExt as CapExtMetadataExt;
        use cap_std::fs::MetadataExt as CapMetadataExt;
        use std::os::windows::fs::OpenOptionsExt;

        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;

        // Open the entry itself with metadata-only access (access_mode = 0) and without following
        // symlinks or reparse points (`FILE_FLAG_OPEN_REPARSE_POINT`). `FILE_FLAG_BACKUP_SEMANTICS`
        // lets directories/junctions open cleanly so we can inspect & reject them atomically.
        let file = match std::fs::OpenOptions::new()
            .access_mode(0)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)
        {
            Ok(file) => file,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(map_io_error(err)),
        };

        let cap_meta = cap_std::fs::File::from_std(file)
            .metadata()
            .map_err(map_io_error)?;
        if cap_meta.file_type().is_symlink()
            || (cap_meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0
            || !cap_meta.file_type().is_file()
        {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Database or lock file path must be a regular non-link file.",
            ));
        }

        if cap_meta.nlink() != 1 {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Database or lock file must not have multiple NTFS hard links.",
            ));
        }

        Ok(())
    }

    #[cfg(not(windows))]
    {
        let meta = match std::fs::symlink_metadata(path) {
            Ok(meta) => meta,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(map_io_error(err)),
        };

        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Database or lock file path must be a regular non-link file.",
            ));
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if meta.nlink() > 1 {
                return Err(DomainError::new(
                    ErrorCode::ErrPathTraversal,
                    "Database or lock file must not have multiple hard links.",
                ));
            }
        }

        Ok(())
    }
}

fn db_sidecar_path(db_path: &Path, suffix: &str) -> PathBuf {
    let mut os = db_path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn ensure_db_and_sidecars_non_link(db_path: &Path) -> Result<(), DomainError> {
    ensure_regular_non_link_file(db_path)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        ensure_regular_non_link_file(&db_sidecar_path(db_path, suffix))?;
    }
    Ok(())
}

type WriterJob = Box<dyn FnOnce(&mut Connection) + Send + 'static>;

/// Deterministic test-only fault injection points for `HubStore::write_with_hooks` (`REQ-026 R2`).
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteFaultKind {
    /// Fail while enqueueing the job onto the SQLite writer channel.
    Enqueue,
    /// Fail during `BEGIN IMMEDIATE` before the user transaction closure runs.
    Begin,
    /// Fail during `COMMIT` after the user transaction closure returns `Ok(...)` (rolling back DB).
    Commit,
}

const DEFAULT_BOOT_ORPHAN_RETRY_INITIAL_BACKOFF: std::time::Duration =
    std::time::Duration::from_millis(50);
const DEFAULT_BOOT_ORPHAN_RETRY_MAX_BACKOFF: std::time::Duration =
    std::time::Duration::from_secs(5);

struct BootOrphanRetryState {
    rescan_all_rooms: bool,
    failed_room_scans: HashSet<String>,
    failed_files: HashSet<(String, String)>,
    worker_running: bool,
    shutdown: bool,
    initial_backoff: std::time::Duration,
    max_backoff: std::time::Duration,
}

impl Default for BootOrphanRetryState {
    fn default() -> Self {
        Self {
            rescan_all_rooms: false,
            failed_room_scans: HashSet::new(),
            failed_files: HashSet::new(),
            worker_running: false,
            shutdown: false,
            initial_backoff: DEFAULT_BOOT_ORPHAN_RETRY_INITIAL_BACKOFF,
            max_backoff: DEFAULT_BOOT_ORPHAN_RETRY_MAX_BACKOFF,
        }
    }
}

impl BootOrphanRetryState {
    fn pending_units(&self) -> usize {
        usize::from(self.rescan_all_rooms) + self.failed_room_scans.len() + self.failed_files.len()
    }
}

struct BootOrphanRetryInner {
    state: StdMutex<BootOrphanRetryState>,
    condvar: Condvar,
    #[cfg(test)]
    fail_files_scan_remaining: AtomicU32,
    #[cfg(test)]
    fail_room_scan_remaining: StdMutex<Option<(String, u32)>>,
    #[cfg(test)]
    fail_remove_remaining: AtomicU32,
}

impl Default for BootOrphanRetryInner {
    fn default() -> Self {
        Self {
            state: StdMutex::new(BootOrphanRetryState::default()),
            condvar: Condvar::new(),
            #[cfg(test)]
            fail_files_scan_remaining: AtomicU32::new(0),
            #[cfg(test)]
            fail_room_scan_remaining: StdMutex::new(None),
            #[cfg(test)]
            fail_remove_remaining: AtomicU32::new(0),
        }
    }
}

struct LiveAttachmentSnapshot {
    live_rooms: HashSet<String>,
    live_attachments_by_room: HashMap<String, HashSet<String>>,
    pending_paths: HashSet<String>,
}

#[derive(Default)]
struct BootOrphanPassResult {
    removed: usize,
    rescan_all_rooms: bool,
    failed_room_scans: HashSet<String>,
    failed_files: HashSet<(String, String)>,
}

fn run_boot_orphan_retry_loop(
    weak_inner: Weak<StoreInner>,
    retry_inner: Arc<BootOrphanRetryInner>,
) {
    let mut delay = {
        let st = retry_inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        st.initial_backoff
    };

    loop {
        let (rescan_all, room_scans, failed_files) = {
            let st = retry_inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if st.shutdown || st.pending_units() == 0 {
                let mut st = st;
                st.worker_running = false;
                return;
            }
            let (mut waited, _) = retry_inner
                .condvar
                .wait_timeout(st, delay)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if waited.shutdown || waited.pending_units() == 0 {
                waited.worker_running = false;
                return;
            }
            let all = waited.rescan_all_rooms;
            waited.rescan_all_rooms = false;
            let rooms = std::mem::take(&mut waited.failed_room_scans);
            let files = std::mem::take(&mut waited.failed_files);
            (all, rooms, files)
        };

        let Some(store_inner) = weak_inner.upgrade() else {
            let mut st = retry_inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            st.worker_running = false;
            return;
        };

        let store = HubStore { inner: store_inner };
        let owner_key = store
            .inner
            .owner_root
            .as_ref()
            .map(|(root_key, _)| root_key.clone());
        let sweep_lock = owner_key.as_deref().map(sweep_lock_for_key);
        let _locked = sweep_lock
            .as_ref()
            .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
        let pass = store.run_boot_orphan_sweep_pass(rescan_all, room_scans, failed_files);
        drop(_locked);
        drop(store);

        let had_failures = pass.rescan_all_rooms
            || !pass.failed_room_scans.is_empty()
            || !pass.failed_files.is_empty();

        // Atomically merge remaining failures and decide exit under the same mutex so concurrent
        // enqueues can never be stranded (`REQ-028 R1`).
        let mut st = retry_inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        st.rescan_all_rooms |= pass.rescan_all_rooms;
        st.failed_room_scans.extend(pass.failed_room_scans);
        st.failed_files.extend(pass.failed_files);
        if st.shutdown || st.pending_units() == 0 {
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

/// RAII registration keeping `(room_id, tmp_name)` and `(room_id, attachment_id)` protected from
/// post-boot background orphan rescans while an HTTP upload is actively streaming, publishing, or
/// committing (`REQ-028 R1`).
pub struct InFlightUploadGuard {
    inner: Arc<StoreInner>,
    room_id: String,
    tmp_name: String,
    attachment_id: String,
}

impl Drop for InFlightUploadGuard {
    fn drop(&mut self) {
        let mut active = self
            .inner
            .in_flight_uploads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for key in [
            (self.room_id.clone(), self.tmp_name.clone()),
            (self.room_id.clone(), self.attachment_id.clone()),
        ] {
            if let Some(count) = active.get_mut(&key) {
                if *count <= 1 {
                    active.remove(&key);
                } else {
                    *count -= 1;
                }
            }
        }
    }
}

struct DebateRecovery {
    until: Option<DateTime<Utc>>,
    threads: HashSet<String>,
}

struct StoreInner {
    backend: StoreBackend,
    readonly_db_path: Option<PathBuf>,
    /// Immutable `(lock_key, canonical_root)` for file-backed stores (`None` for `InMemory`),
    /// binding sweeps and boot recovery strictly to this store's owned data root (`REQ-019 R1`).
    owner_root: Option<(PathBuf, PathBuf)>,
    writer_tx: StdMutex<Option<mpsc::Sender<WriterJob>>>,
    writer_thread: StdMutex<Option<thread::JoinHandle<()>>>,
    parallel_ask_events: StdMutex<Option<Arc<dyn EventPublisher>>>,
    recovering_debates: StdMutex<Option<DebateRecovery>>,
    /// Active in-flight HTTP uploads `(room_id, filename) -> refcount` excluded from post-boot
    /// background orphan rescans (`REQ-028 R1`).
    in_flight_uploads: StdMutex<HashMap<(String, String), usize>>,
    /// Runtime-independent OS-thread retry state for failed boot orphan scans/removals (`REQ-028 R1`).
    boot_orphan_retry: Arc<BootOrphanRetryInner>,
    boot_orphan_thread: StdMutex<Option<thread::JoinHandle<()>>>,
    #[cfg(test)]
    before_cancellable_send_hook: StdMutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    before_write_run_hook: StdMutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    next_write_fault: StdMutex<Option<WriteFaultKind>>,
}

impl Drop for StoreInner {
    fn drop(&mut self) {
        // 1. Signal and join the boot-orphan retry thread FIRST while SQLite writer is still alive.
        {
            let mut st = self
                .boot_orphan_retry
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            st.shutdown = true;
            self.boot_orphan_retry.condvar.notify_all();
        }
        if let Ok(mut retry_th) = self.boot_orphan_thread.lock() {
            if let Some(handle) = retry_th.take() {
                if handle.thread().id() != thread::current().id() {
                    let _ = handle.join();
                }
            }
        }
        // 2. Close writer channel so the SQLite writer thread drains its current job and exits.
        if let Ok(mut tx_guard) = self.writer_tx.lock() {
            tx_guard.take();
        }
        // 3. Join the writer thread only when dropping outside the writer thread itself so a
        //    `write` callback capturing the last `HubStore` clone never self-joins (`REQ-019 R3`).
        //    Because `DataDirOwnerLock` lives on the writer thread stack and drops strictly AFTER
        //    `Connection`, SQLite is always closed before OS ownership is released either way.
        if let Ok(mut th_guard) = self.writer_thread.lock() {
            if let Some(handle) = th_guard.take() {
                if handle.thread().id() != thread::current().id() {
                    let _ = handle.join();
                }
            }
        }
    }
}

/// RAII guard enforcing `PRAGMA query_only = ON` on the shared in-memory connection during `read`,
/// guaranteeing restoration to `query_only = OFF` on success, error, or unwind (`REQ-014 R4`).
struct QueryOnlyGuard<'a>(&'a Connection);

impl<'a> QueryOnlyGuard<'a> {
    fn enter(conn: &'a Connection) -> Result<Self, DomainError> {
        conn.execute_batch("PRAGMA query_only = ON;")
            .map_err(map_sqlite_error)?;
        Ok(Self(conn))
    }
}

impl Drop for QueryOnlyGuard<'_> {
    fn drop(&mut self) {
        let _ = self.0.execute_batch("PRAGMA query_only = OFF;");
    }
}

/// RAII guard pinning a single SQLite `BEGIN DEFERRED` read transaction for the full duration of
/// `HubStore::read`, ensuring multi-query snapshots on file-backed WAL databases never observe
/// torn states across concurrent writes (`REQ-045 R1`).
struct ReadTxGuard<'a>(&'a Connection);

impl<'a> ReadTxGuard<'a> {
    fn enter(conn: &'a Connection) -> Result<Self, DomainError> {
        conn.execute_batch("BEGIN DEFERRED;")
            .map_err(map_sqlite_error)?;
        Ok(Self(conn))
    }
}

impl Drop for ReadTxGuard<'_> {
    fn drop(&mut self) {
        let _ = self.0.execute_batch("ROLLBACK;");
    }
}

/// Concrete Unit-of-Work SQLite persistence boundary directly injected into `service` modules
/// (`ADR-001`, `REQ-006 R5`).
#[derive(Clone)]
pub struct HubStore {
    inner: Arc<StoreInner>,
}

impl std::fmt::Debug for HubStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HubStore")
            .field("backend", &self.inner.backend)
            .finish()
    }
}

impl HubStore {
    pub(crate) fn debate_is_recovering(&self, thread_id: &str, now: DateTime<Utc>) -> bool {
        let mut recovering = self
            .inner
            .recovering_debates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(grace) = recovering.as_mut() else {
            return false;
        };
        if !grace.threads.contains(thread_id) {
            return false;
        }
        // Start once timers can run, after boot maintenance has finished.
        let until = grace
            .until
            .get_or_insert_with(|| now + chrono::Duration::seconds(30));
        if now >= *until {
            *recovering = None;
            return false;
        }
        true
    }

    pub(crate) fn finish_debate_recovery(&self, thread_id: &str) {
        let mut recovering = self
            .inner
            .recovering_debates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(grace) = recovering.as_mut() {
            grace.threads.remove(thread_id);
        }
    }

    /// Opens an ephemeral in-memory SQLite store and applies all embedded migrations.
    pub fn in_memory() -> Result<Self, DomainError> {
        let mut conn = Connection::open_in_memory().map_err(map_sqlite_error)?;
        configure_connection(&conn, false)?;
        apply_migrations(&mut conn)?;
        Self::spawn_writer(StoreBackend::InMemory, None, None, conn, None)
    }

    /// Opens or creates a persistent file-backed SQLite WAL store under OS-level exclusive
    /// data-directory ownership (`<canonical_root>/.nexus.lock`), rejecting symlink/reparse/hardlink
    /// database aliases (`SQLITE_OPEN_NOFOLLOW`), and applies all embedded migrations
    /// (`REQ-018 R2`, `REQ-019 R2`).
    pub fn open_file(db_path: impl Into<PathBuf>) -> Result<Self, DomainError> {
        let path = db_path.into();
        let parent_dir = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        if !parent_dir.exists() {
            ensure_owner_only_dir(parent_dir)?;
        }
        let canonical_parent = std::fs::canonicalize(parent_dir).map_err(map_io_error)?;

        let canonical_db_path = match path.file_name() {
            Some(name) => canonical_parent.join(name),
            None => {
                return Err(DomainError::new(
                    ErrorCode::ErrValidation,
                    "SQLite database path must include a file name.",
                ));
            }
        };

        // Acquire OS-level + in-process exclusive ownership BEFORE mutating directory ACLs,
        // opening SQLite, or running migrations/boot recovery so a rejected contender cannot
        // disturb an active store or an in-flight OS sweep thread (`REQ-018 R2`, `NFR-005`).
        let owner_lock = DataDirOwnerLock::try_acquire(&canonical_parent)?;
        ensure_owner_only_dir(&canonical_parent)?;
        restrict_owner_only_file(&canonical_parent.join(".nexus.lock"))?;

        // Reject symlink, Windows reparse point, directory/junction, or POSIX hard-link aliases on
        // the DB file and WAL sidecars before opening SQLite (`REQ-019 R2`).
        ensure_db_and_sidecars_non_link(&canonical_db_path)?;
        restrict_owner_only_file(&canonical_db_path)?;
        restrict_owner_only_file(&db_sidecar_path(&canonical_db_path, "-wal"))?;
        restrict_owner_only_file(&db_sidecar_path(&canonical_db_path, "-shm"))?;
        // A first boot creates the database owner-only so SQLite's sidecars inherit `0600`.
        #[cfg(unix)]
        crate::infra::fs::create_owner_only_file_if_missing(&canonical_db_path)?;

        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let mut conn =
            Connection::open_with_flags(&canonical_db_path, flags).map_err(map_sqlite_error)?;
        ensure_db_and_sidecars_non_link(&canonical_db_path)?;
        configure_connection(&conn, true)?;
        apply_migrations(&mut conn)?;
        // Enforce owner-only OS permissions on newly created DB and WAL/SHM sidecar files (`NFR-005`).
        // POSIX record locks belong to the process, so opening and closing another descriptor on a
        // file SQLite holds would release SQLite's locks and let another process reset the shared
        // memory index under this connection (SIGBUS). Unix hardens the files before SQLite opens
        // them and only verifies them by path here.
        #[cfg(unix)]
        for file in [
            canonical_db_path.clone(),
            db_sidecar_path(&canonical_db_path, "-wal"),
            db_sidecar_path(&canonical_db_path, "-shm"),
        ] {
            if file.exists() {
                crate::infra::fs::verify_owner_only_path(&file)?;
            }
        }
        #[cfg(not(unix))]
        {
            restrict_owner_only_file(&canonical_db_path)?;
            restrict_owner_only_file(&db_sidecar_path(&canonical_db_path, "-wal"))?;
            restrict_owner_only_file(&db_sidecar_path(&canonical_db_path, "-shm"))?;
        }

        let owner_root = Some((owner_lock.root_key.clone(), canonical_parent));
        Self::spawn_writer(
            StoreBackend::File(path),
            Some(canonical_db_path),
            owner_root,
            conn,
            Some(owner_lock),
        )
    }

    fn spawn_writer(
        backend: StoreBackend,
        readonly_db_path: Option<PathBuf>,
        owner_root: Option<(PathBuf, PathBuf)>,
        conn: Connection,
        owner_lock: Option<DataDirOwnerLock>,
    ) -> Result<Self, DomainError> {
        track_parallel_ask_changes(&conn)?;
        let (writer_tx, writer_rx) = mpsc::channel::<WriterJob>();
        let writer_handle = thread::Builder::new()
            .name("nexus-sqlite-writer".to_owned())
            .spawn(move || {
                // Keep `owner_lock` alive on the writer thread stack and explicitly drop `conn`
                // BEFORE dropping `_owner_lock` so SQLite is closed before OS ownership transfers,
                // even when the last `HubStore` clone is dropped inside a `write` callback (`REQ-019 R3`).
                let _owner_lock = owner_lock;
                let mut conn = conn;
                while let Ok(job) = writer_rx.recv() {
                    job(&mut conn);
                }
                drop(conn);
                drop(_owner_lock);
            })
            .map_err(|_| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    "Failed to spawn dedicated SQLite writer thread.",
                )
            })?;

        Ok(Self {
            inner: Arc::new(StoreInner {
                backend,
                readonly_db_path,
                owner_root,
                writer_tx: StdMutex::new(Some(writer_tx)),
                writer_thread: StdMutex::new(Some(writer_handle)),
                parallel_ask_events: StdMutex::new(None),
                recovering_debates: StdMutex::new(None),
                in_flight_uploads: StdMutex::new(HashMap::new()),
                boot_orphan_retry: Arc::new(BootOrphanRetryInner::default()),
                boot_orphan_thread: StdMutex::new(None),
                #[cfg(test)]
                before_cancellable_send_hook: StdMutex::new(None),
                #[cfg(test)]
                before_write_run_hook: StdMutex::new(None),
                #[cfg(test)]
                next_write_fault: StdMutex::new(None),
            }),
        })
    }

    /// Returns the configured storage backend descriptor.
    #[must_use]
    pub fn backend(&self) -> &StoreBackend {
        &self.inner.backend
    }

    pub(crate) fn publish_parallel_ask_changes_to(&self, publisher: Arc<dyn EventPublisher>) {
        *self
            .inner
            .parallel_ask_events
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = Some(publisher);
    }

    fn parallel_ask_publisher(&self) -> Option<Arc<dyn EventPublisher>> {
        self.inner
            .parallel_ask_events
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }

    /// Applies a compensation on the writer connection already owned by a delivery callback.
    pub(crate) fn compensate_write(
        &self,
        conn: &mut Connection,
        op: impl FnOnce(&Transaction<'_>) -> Result<(), DomainError>,
    ) -> Result<(), DomainError> {
        let publisher = self.parallel_ask_publisher();
        let ((), changes) =
            run_immediate_tx(conn, |tx| write_and_collect(tx, op, publisher.is_some()))?;
        publish_parallel_ask_changes(publisher.as_deref(), changes);
        Ok(())
    }

    /// Registers an active in-flight upload (`tmp_name` and `attachment_id`) under `room_id` so
    /// post-boot background orphan rescans can never touch files belonging to concurrent live HTTP
    /// uploads (`REQ-028 R1`).
    #[must_use]
    pub fn register_in_flight_upload(
        &self,
        room_id: impl Into<String>,
        tmp_name: impl Into<String>,
        attachment_id: impl Into<String>,
    ) -> InFlightUploadGuard {
        let room_id = room_id.into();
        let tmp_name = tmp_name.into();
        let attachment_id = attachment_id.into();
        {
            let mut active = self
                .inner
                .in_flight_uploads
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *active
                .entry((room_id.clone(), tmp_name.clone()))
                .or_insert(0) += 1;
            *active
                .entry((room_id.clone(), attachment_id.clone()))
                .or_insert(0) += 1;
        }
        InFlightUploadGuard {
            inner: Arc::clone(&self.inner),
            room_id,
            tmp_name,
            attachment_id,
        }
    }

    fn snapshot_in_flight_uploads(&self) -> HashSet<(String, String)> {
        self.inner
            .in_flight_uploads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .keys()
            .cloned()
            .collect()
    }

    /// Returns the number of boot-time orphan upload cleanup work units (failed file removals plus
    /// failed directory scans) currently retained for background retry (`REQ-028 R1`).
    #[must_use]
    pub fn pending_boot_orphan_retry_count(&self) -> usize {
        self.inner
            .boot_orphan_retry
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .pending_units()
    }

    #[cfg(test)]
    pub(crate) fn set_boot_orphan_retry_backoff_for_test(
        &self,
        initial: std::time::Duration,
        max: std::time::Duration,
    ) {
        let mut st = self
            .inner
            .boot_orphan_retry
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        st.initial_backoff = initial;
        st.max_backoff = max;
    }

    #[cfg(test)]
    pub(crate) fn inject_boot_orphan_files_scan_failures(&self, count: u32) {
        self.inner
            .boot_orphan_retry
            .fail_files_scan_remaining
            .store(count, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn inject_boot_orphan_room_scan_failures(&self, room_id: &str, count: u32) {
        let mut slot = self
            .inner
            .boot_orphan_retry
            .fail_room_scan_remaining
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *slot = Some((room_id.to_owned(), count));
    }

    #[cfg(test)]
    pub(crate) fn inject_boot_orphan_remove_failures(&self, count: u32) {
        self.inner
            .boot_orphan_retry
            .fail_remove_remaining
            .store(count, Ordering::Release);
    }

    /// Test-only deterministic single-shot fault injection for `write_with_hooks` (`REQ-026 R2`).
    #[cfg(test)]
    pub(crate) fn set_next_write_fault(&self, fault: WriteFaultKind) {
        let mut guard = self
            .inner
            .next_write_fault
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(fault);
    }

    /// Test-only deterministic pause hook invoked on the SQLite writer thread right before
    /// `write_with_hooks` starts `BEGIN IMMEDIATE`, allowing caller cancellation tests (`REQ-026 R2`).
    #[cfg(test)]
    pub(crate) fn set_before_write_run_hook(&self, hook: impl FnOnce() + Send + 'static) {
        let mut guard = self
            .inner
            .before_write_run_hook
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(Box::new(hook));
    }

    fn send_writer_job(&self, job: WriterJob) -> Result<(), DomainError> {
        let tx_guard = self
            .inner
            .writer_tx
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(tx) = tx_guard.as_ref() else {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "SQLite writer channel closed.",
            ));
        };
        tx.send(job)
            .map_err(|_| DomainError::new(ErrorCode::ErrInternal, "SQLite writer channel closed."))
    }

    /// Synchronously executes an atomic `BEGIN IMMEDIATE` write transaction on the dedicated
    /// SQLite writer thread without requiring an active Tokio runtime (`REQ-018 R2`).
    fn write_blocking<T, F>(&self, op: F) -> Result<T, DomainError>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T, DomainError> + Send + 'static,
    {
        let (reply_tx, reply_rx) = mpsc::channel();
        let publisher = self.parallel_ask_publisher();
        let job: WriterJob = Box::new(move |conn: &mut Connection| {
            let outcome =
                run_immediate_tx(conn, |tx| write_and_collect(tx, op, publisher.is_some())).map(
                    |(value, changes)| {
                        publish_parallel_ask_changes(publisher.as_deref(), changes);
                        value
                    },
                );
            let _ = reply_tx.send(outcome);
        });

        self.send_writer_job(job)?;

        reply_rx.recv().map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "SQLite writer thread terminated before replying.",
            )
        })?
    }

    /// Executes an atomic `BEGIN IMMEDIATE` write transaction on the dedicated writer thread.
    pub async fn write<T, F>(&self, op: F) -> Result<T, DomainError>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T, DomainError> + Send + 'static,
    {
        self.write_with_post_commit(op, |_| {}).await
    }

    /// Executes an atomic `BEGIN IMMEDIATE` write transaction on the dedicated writer thread and,
    /// ONLY if `COMMIT` succeeds, immediately executes `post_commit(&value)` synchronously on the
    /// same writer thread before the next write job can begin.
    ///
    /// Guarantees strict total ordering between SQLite commits and in-memory state transitions
    /// (such as connection token / WebSocket revocation) even under concurrent requests or caller
    /// async cancellation (`REQ-022 R1`, `REQ-022 R2`).
    pub async fn write_with_post_commit<T, F, P>(
        &self,
        op: F,
        post_commit: P,
    ) -> Result<T, DomainError>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T, DomainError> + Send + 'static,
        P: FnOnce(&T) + Send + 'static,
    {
        self.write_with_hooks(op, post_commit, |_| {}).await
    }

    /// Executes an atomic `BEGIN IMMEDIATE` write transaction on the dedicated writer thread with
    /// mutually exclusive commit/failure hooks (`REQ-026 R2`):
    /// - If `BEGIN IMMEDIATE`, `op`, and `COMMIT` all succeed, runs `post_commit(&value)`
    ///   synchronously on the writer thread before the next write job can begin.
    /// - If enqueueing onto the writer channel fails, `BEGIN IMMEDIATE` fails, `op` returns `Err`,
    ///   `COMMIT` fails, or the writer thread terminates before completing the job, runs
    ///   `on_error(&err)` **exactly once** (independent of whether the caller future was cancelled).
    pub async fn write_with_hooks<T, F, P, E>(
        &self,
        op: F,
        post_commit: P,
        on_error: E,
    ) -> Result<T, DomainError>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T, DomainError> + Send + 'static,
        P: FnOnce(&T) + Send + 'static,
        E: FnOnce(&DomainError) + Send + 'static,
    {
        struct OnErrorGuard<E: FnOnce(&DomainError)> {
            on_error: Option<E>,
        }

        impl<E: FnOnce(&DomainError)> OnErrorGuard<E> {
            fn new(on_error: E) -> Self {
                Self {
                    on_error: Some(on_error),
                }
            }

            fn disarm(&mut self) {
                self.on_error = None;
            }

            fn fire(&mut self, err: &DomainError) {
                if let Some(cb) = self.on_error.take() {
                    cb(err);
                }
            }
        }

        impl<E: FnOnce(&DomainError)> Drop for OnErrorGuard<E> {
            fn drop(&mut self) {
                if let Some(cb) = self.on_error.take() {
                    let err = DomainError::new(
                        ErrorCode::ErrInternal,
                        "SQLite write transaction aborted before completion.",
                    );
                    cb(&err);
                }
            }
        }

        let error_guard = Arc::new(StdMutex::new(OnErrorGuard::new(on_error)));

        #[cfg(test)]
        {
            let mut fault_slot = self
                .inner
                .next_write_fault
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if matches!(*fault_slot, Some(WriteFaultKind::Enqueue)) {
                fault_slot.take();
                drop(fault_slot);
                let err = DomainError::new(
                    ErrorCode::ErrInternal,
                    "Injected SQLite writer enqueue failure.",
                );
                error_guard
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .fire(&err);
                return Err(err);
            }
        }

        let (reply_tx, reply_rx) = oneshot::channel();
        let error_guard_writer = Arc::clone(&error_guard);
        let publisher = self.parallel_ask_publisher();
        #[cfg(test)]
        let hook_inner = Arc::downgrade(&self.inner);

        let job: WriterJob = Box::new(move |conn: &mut Connection| {
            #[cfg(test)]
            let (before_hook, injected_fault) = if let Some(inner) = hook_inner.upgrade() {
                let hook = inner
                    .before_write_run_hook
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .take();
                let fault = inner
                    .next_write_fault
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .take();
                (hook, fault)
            } else {
                (None, None)
            };

            #[cfg(test)]
            if let Some(hook) = before_hook {
                hook();
            }

            let tracked_op = |tx: &Transaction<'_>| write_and_collect(tx, op, publisher.is_some());
            #[cfg(test)]
            let outcome = run_immediate_tx_with_fault(conn, tracked_op, injected_fault);
            #[cfg(not(test))]
            let outcome = run_immediate_tx(conn, tracked_op);

            let outcome = match outcome {
                Ok((value, changes)) => {
                    error_guard_writer
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .disarm();
                    post_commit(&value);
                    publish_parallel_ask_changes(publisher.as_deref(), changes);
                    Ok(value)
                }
                Err(err) => {
                    error_guard_writer
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .fire(&err);
                    Err(err)
                }
            };
            let _ = reply_tx.send(outcome);
        });

        if let Err(err) = self.send_writer_job(job) {
            error_guard
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .fire(&err);
            return Err(err);
        }

        match reply_rx.await {
            Ok(outcome) => outcome,
            Err(_) => {
                let err = DomainError::new(
                    ErrorCode::ErrInternal,
                    "SQLite writer thread terminated before replying.",
                );
                error_guard
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .fire(&err);
                Err(err)
            }
        }
    }

    /// Test-only deterministic synchronization hook invoked on the SQLite writer thread right
    /// after `post_commit` and right before `reply_tx.send` inside `write_cancellable_delivery`,
    /// enabling non-flaky cancellation race tests (`REQ-023 R1`).
    #[cfg(test)]
    pub(crate) fn set_before_cancellable_send_hook(&self, hook: impl FnOnce() + Send + 'static) {
        let mut guard = self
            .inner
            .before_cancellable_send_hook
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(Box::new(hook));
    }

    /// Executes an atomic `BEGIN IMMEDIATE` registration write transaction whose ownership MUST be
    /// delivered to a live caller (`REQ-023 R1`):
    /// - If the caller already dropped `reply_rx` before the writer starts the job, skips execution
    ///   completely (zero DB mutation, zero side effects).
    /// - If the caller drops `reply_rx` right while SQLite is committing, runs `on_undelivered`
    ///   synchronously on the writer thread before the next write job can begin so the undelivered
    ///   connection/registration is immediately cleaned up without affecting other connections.
    /// - If the caller future is cancelled after `reply_tx.send(Ok(..))` succeeded but before
    ///   `reply_rx.await` resumed, `DeliveryGuard::drop` closes/drains `reply_rx` and immediately
    ///   enqueues `on_undelivered` onto the writer FIFO channel so cleanup STILL runs exactly once.
    pub async fn write_cancellable_delivery<T, F, P, C>(
        &self,
        op: F,
        post_commit: P,
        on_undelivered: C,
    ) -> Result<T, DomainError>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T, DomainError> + Send + 'static,
        P: FnOnce(&T) + Send + 'static,
        C: FnOnce(&mut Connection, T) + Send + 'static,
    {
        struct DeliveryGuard<T, C>
        where
            T: Send + 'static,
            C: FnOnce(&mut Connection, T) + Send + 'static,
        {
            store: HubStore,
            reply_rx: Option<oneshot::Receiver<Result<T, DomainError>>>,
            on_undelivered: Arc<StdMutex<Option<C>>>,
        }

        impl<T, C> Drop for DeliveryGuard<T, C>
        where
            T: Send + 'static,
            C: FnOnce(&mut Connection, T) + Send + 'static,
        {
            fn drop(&mut self) {
                if let Some(mut rx) = self.reply_rx.take() {
                    rx.close();
                    if let Ok(Ok(undelivered)) = rx.try_recv() {
                        let cleanup = self
                            .on_undelivered
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .take();
                        if let Some(cleanup) = cleanup {
                            if let Err(err) = self.store.send_writer_job(Box::new(move |conn| {
                                cleanup(conn, undelivered);
                            })) {
                                tracing::error!(
                                    error = %err,
                                    "failed to enqueue undelivered registration cleanup onto SQLite writer"
                                );
                            }
                        }
                    }
                }
            }
        }

        let (reply_tx, reply_rx) = oneshot::channel();
        let cleanup_slot: Arc<StdMutex<Option<C>>> = Arc::new(StdMutex::new(Some(on_undelivered)));
        let cleanup_writer = Arc::clone(&cleanup_slot);
        let publisher = self.parallel_ask_publisher();
        #[cfg(test)]
        let hook_inner = Arc::downgrade(&self.inner);

        let job: WriterJob = Box::new(move |conn: &mut Connection| {
            if reply_tx.is_closed() {
                return;
            }
            let outcome =
                run_immediate_tx(conn, |tx| write_and_collect(tx, op, publisher.is_some())).map(
                    |(value, changes)| {
                        post_commit(&value);
                        publish_parallel_ask_changes(publisher.as_deref(), changes);
                        value
                    },
                );
            #[cfg(test)]
            {
                let before_send = hook_inner.upgrade().and_then(|inner| {
                    inner
                        .before_cancellable_send_hook
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .take()
                });
                if let Some(hook) = before_send {
                    hook();
                }
            }
            if let Err(Ok(undelivered)) = reply_tx.send(outcome) {
                let cleanup = cleanup_writer
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .take();
                if let Some(cleanup) = cleanup {
                    cleanup(conn, undelivered);
                }
            }
        });

        self.send_writer_job(job)?;

        let mut guard = DeliveryGuard {
            store: self.clone(),
            reply_rx: Some(reply_rx),
            on_undelivered: cleanup_slot,
        };

        let received = match guard.reply_rx.as_mut() {
            Some(rx) => rx.await,
            None => {
                return Err(DomainError::new(
                    ErrorCode::ErrInternal,
                    "SQLite writer delivery guard missing receiver.",
                ));
            }
        };
        // Caller received delivery; disarm the drop guard immediately before returning.
        guard.reply_rx = None;

        received.map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "SQLite writer thread terminated before replying.",
            )
        })?
    }

    /// Executes a strictly read-only query inside a single SQLite `BEGIN DEFERRED` snapshot
    /// transaction without blocking Tokio async worker threads (`REQ-045 R1`).
    pub async fn read<T, F>(&self, op: F) -> Result<T, DomainError>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T, DomainError> + Send + 'static,
    {
        match (&self.inner.backend, &self.inner.readonly_db_path) {
            (StoreBackend::File(_), Some(canonical_path)) => {
                let db_path = canonical_path.clone();
                tokio::task::spawn_blocking(move || {
                    let conn = open_readonly_connection(&db_path)?;
                    let _tx_guard = ReadTxGuard::enter(&conn)?;
                    op(&conn)
                })
                .await
                .map_err(|_| {
                    DomainError::new(
                        ErrorCode::ErrInternal,
                        "SQLite read task failed unexpectedly.",
                    )
                })?
            }
            (StoreBackend::File(path), None) => {
                let db_path = path.clone();
                tokio::task::spawn_blocking(move || {
                    let conn = open_readonly_connection(&db_path)?;
                    let _tx_guard = ReadTxGuard::enter(&conn)?;
                    op(&conn)
                })
                .await
                .map_err(|_| {
                    DomainError::new(
                        ErrorCode::ErrInternal,
                        "SQLite read task failed unexpectedly.",
                    )
                })?
            }
            (StoreBackend::InMemory, _) => {
                let (reply_tx, reply_rx) = oneshot::channel();
                let job: WriterJob = Box::new(move |conn: &mut Connection| {
                    let outcome = match QueryOnlyGuard::enter(conn) {
                        Ok(_guard) => match ReadTxGuard::enter(conn) {
                            Ok(_tx_guard) => op(conn),
                            Err(err) => Err(err),
                        },
                        Err(err) => Err(err),
                    };
                    let _ = reply_tx.send(outcome);
                });
                self.send_writer_job(job)?;
                reply_rx.await.map_err(|_| {
                    DomainError::new(
                        ErrorCode::ErrInternal,
                        "SQLite writer thread terminated before replying.",
                    )
                })?
            }
        }
    }

    /// Runs idempotent hub boot recovery in a single `BEGIN IMMEDIATE` transaction.
    ///
    /// For file-backed stores, serializes against the canonical data-directory sweep lock so
    /// `claim_token` leases are never cleared while an in-flight sweep thread on this store is
    /// performing disk I/O (cross-process/second-store callers are excluded at `open_file` by
    /// `.nexus.lock`, `data_model.md` §1.10, §1.12, §1.18, `REQ-018 R2`, `NFR-006`).
    pub async fn recover_on_boot(
        &self,
        now: DateTime<Utc>,
    ) -> Result<BootRecoveryReport, DomainError> {
        let store = self.clone();
        let owner_key = self
            .inner
            .owner_root
            .as_ref()
            .map(|(root_key, _)| root_key.clone());

        tokio::task::spawn_blocking(move || {
            let sweep_lock = owner_key.as_deref().map(sweep_lock_for_key);
            let _locked = sweep_lock
                .as_ref()
                .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
            store.recover_on_boot_blocking(now)
        })
        .await
        .map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Boot recovery task failed unexpectedly.",
            )
        })?
    }

    fn recover_on_boot_blocking(
        &self,
        now: DateTime<Utc>,
    ) -> Result<BootRecoveryReport, DomainError> {
        let now_str = format_utc_ts(now);
        let restart_reason = InternalReasonCode::ErrHubRestarted.as_str();

        let (mut report, debates) = self.write_blocking(move |tx| {
            let cancelled_runs = tx
                .execute(
                    "UPDATE worker_runs
                     SET status = 'cancelled',
                         finished_at = ?1,
                         error_message = CASE
                             WHEN error_message IS NULL OR TRIM(error_message) = '' THEN ?2
                             WHEN error_message = ?2
                                  OR substr(error_message, 1, length(?2) + 1) = (?2 || ':')
                                  THEN error_message
                             ELSE ?2 || ': ' || error_message
                         END
                     WHERE status IN ('queued', 'running')",
                    params![now_str, restart_reason],
                )
                .map_err(map_sqlite_error)?;

            let offlined_workers = tx
                .execute(
                    "UPDATE workers
                     SET status = 'offline',
                         connection_id = NULL,
                         updated_at = ?1
                     WHERE status != 'offline' OR connection_id IS NOT NULL",
                    params![now_str],
                )
                .map_err(map_sqlite_error)?;

            // Local daemon credentials are valid only for the process that issued them. A
            // non-null replacement also prevents fallback to the cluster registration token.
            tx.execute(
                "UPDATE workers SET worker_token_hash = lower(hex(randomblob(32)))
                 WHERE worker_id IN (SELECT worker_id FROM llm_profiles)",
                [],
            )
            .map_err(map_sqlite_error)?;

            let cleared_waiters = tx
                .execute("DELETE FROM lock_waiters", [])
                .map_err(map_sqlite_error)?;

            // Mark expiring locks as `expired` in persistent `lock_leases` history before deleting
            // so delayed post-restart `renew`/`release` calls deterministically classify as
            // `409 ERR_STALE_LEASE` (`REQ-034 R2`).
            tx.execute(
                "UPDATE lock_leases
                 SET status = 'expired',
                     ended_at = ?1
                 WHERE status = 'active'
                   AND lease_id IN (SELECT lease_id FROM locks WHERE expires_at <= ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;

            let expired_locks = tx
                .execute("DELETE FROM locks WHERE expires_at <= ?1", params![now_str])
                .map_err(map_sqlite_error)?;

            // Release any pre-restart locks that were never confirmed published to their caller
            // (`delivery_state = 0` Pending, or `delivery_state = 1` Publishing past its grace
            // deadline, `REQ-058 R3`, `REQ-061 R2`, `REQ-062 R1`), and start the bounded grace
            // countdown for any `Publishing` lock that was still live when the hub crashed.
            // `Published` (`delivery_state = 2`) unexpired locks are preserved across restarts (`ADR-004`).
            let boot_grace_until_str = format_utc_ts(
                now + chrono::Duration::seconds(
                    i64::try_from(crate::domain::model::DEFAULT_LOCK_PUBLISHING_GRACE_SEC)
                        .unwrap_or(5),
                ),
            );
            tx.execute(
                "UPDATE locks
                 SET publish_grace_until = ?1,
                     updated_at = ?2
                 WHERE delivery_state = 1
                   AND publish_grace_until IS NULL",
                params![boot_grace_until_str, now_str],
            )
            .map_err(map_sqlite_error)?;
            tx.execute(
                "UPDATE lock_leases
                 SET status = 'released',
                     ended_at = ?1
                 WHERE status = 'active'
                   AND lease_id IN (
                       SELECT lease_id
                       FROM locks
                       WHERE delivery_state = 0
                          OR (
                              delivery_state = 1
                              AND publish_grace_until IS NOT NULL
                              AND publish_grace_until <= ?1
                          )
                   )",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
            let released_unconfirmed_locks = tx
                .execute(
                    "DELETE FROM locks
                     WHERE delivery_state = 0
                        OR (
                            delivery_state = 1
                            AND publish_grace_until IS NOT NULL
                            AND publish_grace_until <= ?1
                        )",
                    params![now_str],
                )
                .map_err(map_sqlite_error)?;
            tx.execute(
                "DELETE FROM lock_request_refs
                 WHERE resource_name NOT IN (SELECT resource_name FROM locks)",
                [],
            )
            .map_err(map_sqlite_error)?;

            // Surviving unexpired locks keep ownership until TTL expiry or explicit release,
            // but their pre-restart socket `owner_connection_id` is no longer live (`ADR-004`).
            tx.execute(
                "UPDATE locks
                 SET owner_connection_id = NULL,
                     updated_at = ?1
                 WHERE owner_connection_id IS NOT NULL",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;

            if cleared_waiters > 0 || expired_locks > 0 || released_unconfirmed_locks > 0 {
                tx.execute(
                    "UPDATE hub_state
                     SET lock_revision = lock_revision + 1,
                         updated_at = ?1
                     WHERE id = 1",
                    params![now_str],
                )
                .map_err(map_sqlite_error)?;
            }

            tx.execute(
                "UPDATE pending_file_deletions
                 SET claim_token = NULL, lease_expires_at = NULL
                 WHERE claim_token IS NOT NULL",
                [],
            )
            .map_err(map_sqlite_error)?;

            // Reconcile orphaned `handoff_requested = 1` flags for workers without a durable
            // Phase 1 `pending` handoff (in-progress `pending` rows stay preserved for reconnect
            // recovery via `worker.registered.pending_handoff`, `ADR-005` Phase 3).
            tx.execute(
                "UPDATE workers
                 SET handoff_requested = 0,
                     handoff_requested_id = NULL,
                     handoff_requested_kind = NULL,
                     handoff_requested_room_id = NULL,
                     handoff_requested_note = NULL,
                     updated_at = ?1
                 WHERE handoff_requested != 0
                   AND worker_id NOT IN (SELECT worker_id FROM handoffs WHERE status = 'pending')",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;

            // Idempotently announce any `completed` handoff whose `announced_at` was left NULL
            // prior to a crash (`ADR-005` Phase 3, `REQ-073 R7` preserves originating `room_id`).
            let unannounced_handoffs: Vec<(String, String, i64, i64, String)> = {
                let mut stmt = tx
                    .prepare(
                        "SELECT handoff_id, worker_id, from_generation, to_generation, room_id
                         FROM handoffs
                         WHERE status = 'completed' AND announced_at IS NULL
                         ORDER BY created_at ASC, handoff_id ASC",
                    )
                    .map_err(map_sqlite_error)?;
                let rows = stmt
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, i64>(2)?,
                            r.get::<_, i64>(3)?,
                            r.get::<_, String>(4)?,
                        ))
                    })
                    .map_err(map_sqlite_error)?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(row.map_err(map_sqlite_error)?);
                }
                out
            };

            let mut announced_handoffs = 0usize;
            if !unannounced_handoffs.is_empty() {
                let general_exists: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
                        params![crate::domain::model::DEFAULT_ROOM_ID],
                        |r| r.get::<_, i64>(0).map(|v| v != 0),
                    )
                    .map_err(map_sqlite_error)?;
                for (handoff_id, worker_id, from_gen, to_gen, room_id) in unannounced_handoffs {
                    let target_room = if !room_id.trim().is_empty() {
                        let room_exists: bool = tx
                            .query_row(
                                "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
                                params![room_id],
                                |r| r.get::<_, i64>(0).map(|v| v != 0),
                            )
                            .map_err(map_sqlite_error)?;
                        if room_exists {
                            Some(room_id)
                        } else if general_exists {
                            Some(crate::domain::model::DEFAULT_ROOM_ID.to_owned())
                        } else {
                            None
                        }
                    } else if general_exists {
                        Some(crate::domain::model::DEFAULT_ROOM_ID.to_owned())
                    } else {
                        None
                    };
                    if let Some(announce_room) = target_room {
                        let sys_msg_id = nexus_protocol::new_uuid_v7();
                        let sys_body = format!(
                            "@{worker_id} 핸드오프 완료 (세대 #{from_gen} → #{to_gen})"
                        );
                        tx.execute(
                            "INSERT INTO messages (
                                message_id, room_id, thread_id, sender_type, sender_id,
                                kind, body_md, mentions_json, auto_fanout_used, created_at
                             ) VALUES (?1, ?2, NULL, 'system', 'system', 'system_event', ?3, '[]', 0, ?4)",
                            params![sys_msg_id, announce_room, sys_body, now_str],
                        )
                        .map_err(map_sqlite_error)?;
                    }
                    let updated = tx
                        .execute(
                            "UPDATE handoffs
                             SET announced_at = ?1,
                                 updated_at = ?1
                             WHERE handoff_id = ?2 AND announced_at IS NULL",
                            params![now_str, handoff_id],
                        )
                        .map_err(map_sqlite_error)?;
                    if updated == 1 {
                        announced_handoffs = announced_handoffs.saturating_add(1);
                    }
                }
            }

            let pending_file_deletions: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM pending_file_deletions WHERE target_kind != 'quarantined'",
                    [],
                    |row| row.get(0),
                )
                .map_err(map_sqlite_error)?;

            let quarantined_file_deletions: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM pending_file_deletions WHERE target_kind = 'quarantined'",
                    [],
                    |row| row.get(0),
                )
                .map_err(map_sqlite_error)?;

            let debates = tx.prepare("SELECT thread_id FROM threads WHERE kind='debate' AND status='executing' AND deadline_at>?1")
                .map_err(map_sqlite_error)?
                .query_map([&now_str], |r| r.get::<_,String>(0)).map_err(map_sqlite_error)?
                .collect::<Result<HashSet<_>,_>>().map_err(map_sqlite_error)?;
            Ok((BootRecoveryReport {
                cancelled_runs,
                offlined_workers,
                cleared_waiters,
                expired_locks,
                pending_file_deletions: usize::try_from(pending_file_deletions).unwrap_or(0),
                quarantined_file_deletions: usize::try_from(quarantined_file_deletions)
                    .unwrap_or(0),
                orphaned_upload_files_removed: 0,
                orphaned_upload_files_pending: 0,
                announced_handoffs,
            }, debates))
        })?;
        // Keep the original debate deadline. Only automatic advancement gets a bounded
        // opportunity for workers to reconnect after their boot-time disconnect.
        *self
            .inner
            .recovering_debates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(DebateRecovery {
            until: None,
            threads: debates,
        });

        if self.inner.owner_root.is_some() {
            let pass = self.run_boot_orphan_sweep_pass(true, HashSet::new(), HashSet::new());
            report.orphaned_upload_files_removed = pass.removed;
            if pass.rescan_all_rooms
                || !pass.failed_room_scans.is_empty()
                || !pass.failed_files.is_empty()
            {
                report.orphaned_upload_files_pending = self.enqueue_boot_orphan_retry(
                    pass.rescan_all_rooms,
                    pass.failed_room_scans,
                    pass.failed_files,
                );
            }
        }

        Ok(report)
    }

    fn query_live_attachment_snapshot_blocking(
        &self,
    ) -> Result<LiveAttachmentSnapshot, DomainError> {
        self.write_blocking(|tx| {
            let mut live_rooms: HashSet<String> = HashSet::new();
            let mut live_attachments_by_room: HashMap<String, HashSet<String>> = HashMap::new();
            let mut pending_paths: HashSet<String> = HashSet::new();

            {
                let mut stmt = tx
                    .prepare("SELECT room_id FROM rooms")
                    .map_err(map_sqlite_error)?;
                let rows = stmt
                    .query_map([], |row| row.get::<_, String>(0))
                    .map_err(map_sqlite_error)?;
                for row in rows {
                    live_rooms.insert(row.map_err(map_sqlite_error)?);
                }
            }
            {
                let mut stmt = tx
                    .prepare("SELECT room_id, attachment_id FROM attachments")
                    .map_err(map_sqlite_error)?;
                let rows = stmt
                    .query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })
                    .map_err(map_sqlite_error)?;
                for row in rows {
                    let (room_id, att_id) = row.map_err(map_sqlite_error)?;
                    live_attachments_by_room
                        .entry(room_id)
                        .or_default()
                        .insert(att_id);
                }
            }
            {
                let mut stmt = tx
                    .prepare("SELECT path_rel FROM pending_file_deletions")
                    .map_err(map_sqlite_error)?;
                let rows = stmt
                    .query_map([], |row| row.get::<_, String>(0))
                    .map_err(map_sqlite_error)?;
                for path_rel in rows.flatten() {
                    pending_paths.insert(path_rel);
                }
            }

            Ok(LiveAttachmentSnapshot {
                live_rooms,
                live_attachments_by_room,
                pending_paths,
            })
        })
    }

    /// Executes one safe boot/post-boot orphan upload sweep pass under the store's owned root
    /// handle (`REQ-028 R1`):
    /// - Captures `pre_in_flight` BEFORE disk scan and `post_in_flight` + fresh SQLite snapshot
    ///   AFTER disk scan so concurrent live HTTP uploads can NEVER be mistaken for crashed orphans.
    /// - Preserves every non-`NotFound` root/files/room scan error and every non-`NotFound`
    ///   `remove_file` failure for background retry.
    fn run_boot_orphan_sweep_pass(
        &self,
        rescan_all_rooms: bool,
        room_scans: HashSet<String>,
        prior_failed_files: HashSet<(String, String)>,
    ) -> BootOrphanPassResult {
        let Some((_, canonical_root)) = &self.inner.owner_root else {
            return BootOrphanPassResult::default();
        };

        let mut next_rescan_all = false;
        let mut next_failed_rooms: HashSet<String> = HashSet::new();
        let mut next_failed_files: HashSet<(String, String)> = HashSet::new();

        let root_handle = match open_root_dir_handle(canonical_root) {
            Ok(Some(dir)) => dir,
            Ok(None) => return BootOrphanPassResult::default(),
            Err(err) => {
                tracing::error!(
                    error = %err,
                    "boot orphan sweep failed to open owned root directory; retaining work for retry"
                );
                return BootOrphanPassResult {
                    removed: 0,
                    rescan_all_rooms: rescan_all_rooms || !room_scans.is_empty(),
                    failed_room_scans: room_scans,
                    failed_files: prior_failed_files,
                };
            }
        };

        // 1. Snapshot active in-flight uploads BEFORE scanning disk.
        let pre_in_flight = self.snapshot_in_flight_uploads();

        // 2. Scan disk for candidate files when full or targeted room scan is requested.
        let mut candidate_set: HashSet<(String, String)> = prior_failed_files;
        if rescan_all_rooms || !room_scans.is_empty() {
            #[cfg(test)]
            let injected_files_fail = {
                let counter = &self.inner.boot_orphan_retry.fail_files_scan_remaining;
                let mut cur = counter.load(Ordering::Acquire);
                let mut hit = false;
                while cur > 0 {
                    match counter.compare_exchange_weak(
                        cur,
                        cur - 1,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            hit = true;
                            break;
                        }
                        Err(actual) => cur = actual,
                    }
                }
                hit
            };
            #[cfg(not(test))]
            let injected_files_fail = false;

            if injected_files_fail {
                tracing::error!(
                    "injected boot orphan files/ scan failure; retaining full rescan for retry"
                );
                next_rescan_all = true;
            } else {
                let target_rooms_opt = if rescan_all_rooms {
                    None
                } else {
                    Some(&room_scans)
                };
                let scan = collect_boot_orphan_candidates_from_root(&root_handle, target_rooms_opt);
                if scan.rescan_all_rooms {
                    next_rescan_all = true;
                }
                for rid in scan.failed_room_scans {
                    next_failed_rooms.insert(rid);
                }

                #[cfg(test)]
                let injected_failed_room: Option<String> = {
                    let mut slot = self
                        .inner
                        .boot_orphan_retry
                        .fail_room_scan_remaining
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    match slot.as_mut() {
                        Some((rid, rem)) if *rem > 0 => {
                            *rem -= 1;
                            Some(rid.clone())
                        }
                        _ => None,
                    }
                };
                #[cfg(not(test))]
                let injected_failed_room: Option<String> = None;

                if let Some(ref bad_room) = injected_failed_room {
                    tracing::error!(
                        room_id = %bad_room,
                        "injected boot orphan room dir scan failure; retaining room rescan for retry"
                    );
                    next_failed_rooms.insert(bad_room.clone());
                }

                for (room_id, name) in scan.files {
                    if injected_failed_room.as_deref() == Some(room_id.as_str()) {
                        continue;
                    }
                    candidate_set.insert((room_id, name));
                }
            }
        }

        // 3. Snapshot post-scan in-flight uploads AND fresh SQLite state AFTER scanning disk.
        let post_in_flight = self.snapshot_in_flight_uploads();
        let db_snap = match self.query_live_attachment_snapshot_blocking() {
            Ok(snap) => snap,
            Err(err) => {
                tracing::error!(
                    error = %err,
                    "boot orphan sweep failed to read live SQLite attachments; retaining work for retry"
                );
                return BootOrphanPassResult {
                    removed: 0,
                    rescan_all_rooms: rescan_all_rooms || next_rescan_all,
                    failed_room_scans: room_scans.union(&next_failed_rooms).cloned().collect(),
                    failed_files: candidate_set,
                };
            }
        };

        // 4. Filter to strictly verified orphaned upload files (excluding live DB attachments,
        //    pending_file_deletions outbox entries, and any concurrent live HTTP uploads).
        let mut verified_targets: Vec<(String, String)> = Vec::new();
        for (room_id, name) in candidate_set {
            if !db_snap.live_rooms.contains(&room_id) {
                continue;
            }
            if db_snap.pending_paths.contains(&format!("files/{room_id}"))
                || db_snap
                    .pending_paths
                    .contains(&format!("files/{room_id}/{name}"))
            {
                continue;
            }
            let key = (room_id.clone(), name.clone());
            if pre_in_flight.contains(&key) || post_in_flight.contains(&key) {
                continue;
            }
            let is_tmp = name.starts_with(".upload.") && name.ends_with(".tmp");
            let is_live = db_snap
                .live_attachments_by_room
                .get(&room_id)
                .is_some_and(|set| set.contains(&name));
            if is_tmp || !is_live {
                verified_targets.push(key);
            }
        }

        // 5. Delete verified targets relative to `root_handle` and preserve any non-NotFound errors.
        #[cfg(test)]
        let removal = remove_boot_orphan_files_from_root(
            &root_handle,
            &verified_targets,
            &self.inner.boot_orphan_retry.fail_remove_remaining,
        );
        #[cfg(not(test))]
        let removal = remove_boot_orphan_files_from_root(&root_handle, &verified_targets);

        for item in removal.failed_files {
            next_failed_files.insert(item);
        }

        BootOrphanPassResult {
            removed: removal.removed,
            rescan_all_rooms: next_rescan_all,
            failed_room_scans: next_failed_rooms,
            failed_files: next_failed_files,
        }
    }

    fn enqueue_boot_orphan_retry(
        &self,
        rescan_all_rooms: bool,
        failed_room_scans: HashSet<String>,
        failed_files: HashSet<(String, String)>,
    ) -> usize {
        let retry_inner = Arc::clone(&self.inner.boot_orphan_retry);
        let (pending_units, should_spawn) = {
            let mut st = retry_inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            st.rescan_all_rooms |= rescan_all_rooms;
            st.failed_room_scans.extend(failed_room_scans);
            st.failed_files.extend(failed_files);
            let units = st.pending_units();
            if units > 0 && !st.worker_running && !st.shutdown {
                st.worker_running = true;
                (units, true)
            } else {
                if units > 0 {
                    retry_inner.condvar.notify_one();
                }
                (units, false)
            }
        };

        if should_spawn {
            let mut th_slot = self
                .inner
                .boot_orphan_thread
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(prev) = th_slot.take() {
                if prev.thread().id() != thread::current().id() {
                    let _ = prev.join();
                }
            }
            let weak_store = Arc::downgrade(&self.inner);
            let retry_for_thread = Arc::clone(&retry_inner);
            match thread::Builder::new()
                .name("nexus-boot-orphan-retry".to_owned())
                .spawn(move || run_boot_orphan_retry_loop(weak_store, retry_for_thread))
            {
                Ok(handle) => {
                    *th_slot = Some(handle);
                }
                Err(err) => {
                    tracing::error!(
                        error = %err,
                        "failed to spawn OS boot-orphan retry thread"
                    );
                    let mut st = retry_inner
                        .state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    st.worker_running = false;
                }
            }
        }

        pending_units
    }

    /// Deletes a single message while safely detaching composite-FK `attachments` and thread
    /// root/conclusion pointers in a single `BEGIN IMMEDIATE` transaction (`data_model.md` §1.19).
    pub async fn delete_message(&self, message_id: impl Into<String>) -> Result<bool, DomainError> {
        let message_id = message_id.into();
        self.write(move |tx| {
            tx.execute(
                "UPDATE attachments SET message_id = NULL WHERE message_id = ?1",
                params![message_id],
            )
            .map_err(map_sqlite_error)?;

            tx.execute(
                "UPDATE threads SET root_message_id = NULL WHERE root_message_id = ?1",
                params![message_id],
            )
            .map_err(map_sqlite_error)?;

            tx.execute(
                "UPDATE threads SET conclusion_message_id = NULL WHERE conclusion_message_id = ?1",
                params![message_id],
            )
            .map_err(map_sqlite_error)?;

            let deleted = tx
                .execute(
                    "DELETE FROM messages WHERE message_id = ?1",
                    params![message_id],
                )
                .map_err(map_sqlite_error)?;
            Ok(deleted > 0)
        })
        .await
    }

    /// Deletes a single thread while preserving attachments (with `room_id` intact) and
    /// `worker_runs` / run evaluations without violating composite `ON DELETE RESTRICT`
    /// (`data_model.md` §1.19, `REQ-004 R1`).
    pub async fn delete_thread(&self, thread_id: impl Into<String>) -> Result<bool, DomainError> {
        let thread_id = thread_id.into();
        self.write(move |tx| {
            tx.execute(
                "UPDATE attachments
                 SET message_id = NULL
                 WHERE message_id IN (
                     SELECT message_id FROM messages WHERE thread_id = ?1
                 )",
                params![thread_id],
            )
            .map_err(map_sqlite_error)?;

            tx.execute(
                "UPDATE worker_runs SET thread_id = NULL WHERE thread_id = ?1",
                params![thread_id],
            )
            .map_err(map_sqlite_error)?;

            tx.execute(
                "DELETE FROM worker_evaluations
                 WHERE target_kind = 'thread' AND thread_id = ?1",
                params![thread_id],
            )
            .map_err(map_sqlite_error)?;

            tx.execute(
                "UPDATE threads
                 SET root_message_id = NULL, conclusion_message_id = NULL
                 WHERE thread_id = ?1",
                params![thread_id],
            )
            .map_err(map_sqlite_error)?;

            let deleted = tx
                .execute(
                    "DELETE FROM threads WHERE thread_id = ?1",
                    params![thread_id],
                )
                .map_err(map_sqlite_error)?;
            Ok(deleted > 0)
        })
        .await
    }

    /// Deletes an entire room in the canonical 9-step `BEGIN IMMEDIATE` transaction and enqueues
    /// strictly scoped (`job_id`, `target_kind`, `room_id`, `attachment_id`) outbox records into
    /// `pending_file_deletions` before commit (`data_model.md` §1.19, `REQ-004 R6`, `REQ-014 R1`, `REQ-015 R3`).
    pub async fn delete_room(
        &self,
        room_id: impl Into<String>,
        now: DateTime<Utc>,
    ) -> Result<bool, DomainError> {
        let room_id = room_id.into();
        NexusDataDir::validate_single_segment(&room_id, "room_id")?;

        let now_str = format_utc_ts(now);
        let room_files_dir_rel = format!("files/{room_id}");

        self.write(move |tx| {
            let exists: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
                    params![room_id],
                    |row| row.get(0),
                )
                .map_err(map_sqlite_error)?;

            if !exists {
                return Ok(false);
            }

            let attachments: Vec<(String, String)> = {
                let mut stmt = tx
                    .prepare(
                        "SELECT attachment_id, stored_rel_path FROM attachments WHERE room_id = ?1",
                    )
                    .map_err(map_sqlite_error)?;
                let rows = stmt
                    .query_map(params![room_id], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })
                    .map_err(map_sqlite_error)?;
                let mut items = Vec::new();
                for row in rows {
                    items.push(row.map_err(map_sqlite_error)?);
                }
                items
            };

            for (attachment_id, stored_rel_path) in attachments {
                let expected_rel = format!("files/{room_id}/{attachment_id}");
                let job_id = new_uuid_v7();
                let segment_ok =
                    NexusDataDir::validate_single_segment(&attachment_id, "attachment_id").is_ok();
                if segment_ok && stored_rel_path == expected_rel {
                    tx.execute(
                        "INSERT INTO pending_file_deletions
                            (path_rel, job_id, target_kind, room_id, attachment_id, created_at, attempts, claim_token, lease_expires_at, last_error)
                         VALUES (?1, ?2, 'attachment_file', ?3, ?4, ?5, 0, NULL, NULL, NULL)
                         ON CONFLICT(path_rel) DO UPDATE SET
                            job_id = excluded.job_id,
                            target_kind = excluded.target_kind,
                            room_id = excluded.room_id,
                            attachment_id = excluded.attachment_id,
                            created_at = excluded.created_at,
                            attempts = 0,
                            claim_token = NULL,
                            lease_expires_at = NULL,
                            last_error = NULL",
                        params![expected_rel, job_id, room_id, attachment_id, now_str],
                    )
                    .map_err(map_sqlite_error)?;
                } else {
                    let quarantine_key = format!("quarantined:room_{room_id}_att_{attachment_id}");
                    tx.execute(
                        "INSERT OR IGNORE INTO pending_file_deletions
                            (path_rel, job_id, target_kind, room_id, attachment_id, created_at, last_error)
                         VALUES (?1, ?2, 'quarantined', ?3, ?4, ?5, 'mismatched_attachment_stored_rel_path')",
                        params![quarantine_key, job_id, room_id, attachment_id, now_str],
                    )
                    .map_err(map_sqlite_error)?;
                }
            }

            let room_job_id = new_uuid_v7();
            tx.execute(
                "INSERT INTO pending_file_deletions
                    (path_rel, job_id, target_kind, room_id, attachment_id, created_at, attempts, claim_token, lease_expires_at, last_error)
                 VALUES (?1, ?2, 'room_dir', ?3, NULL, ?4, 0, NULL, NULL, NULL)
                 ON CONFLICT(path_rel) DO UPDATE SET
                    job_id = excluded.job_id,
                    target_kind = excluded.target_kind,
                    room_id = excluded.room_id,
                    attachment_id = NULL,
                    created_at = excluded.created_at,
                    attempts = 0,
                    claim_token = NULL,
                    lease_expires_at = NULL,
                    last_error = NULL",
                params![room_files_dir_rel, room_job_id, room_id, now_str],
            )
            .map_err(map_sqlite_error)?;

            tx.execute(
                "DELETE FROM worker_evaluations WHERE room_id = ?1",
                params![room_id],
            )
            .map_err(map_sqlite_error)?;

            tx.execute(
                "DELETE FROM attachments WHERE room_id = ?1",
                params![room_id],
            )
            .map_err(map_sqlite_error)?;

            tx.execute(
                "UPDATE threads
                 SET root_message_id = NULL, conclusion_message_id = NULL
                 WHERE room_id = ?1",
                params![room_id],
            )
            .map_err(map_sqlite_error)?;

            tx.execute("DELETE FROM messages WHERE room_id = ?1", params![room_id])
                .map_err(map_sqlite_error)?;

            tx.execute(
                "DELETE FROM mission_tasks
                 WHERE thread_id IN (SELECT thread_id FROM threads WHERE room_id = ?1)",
                params![room_id],
            )
            .map_err(map_sqlite_error)?;

            tx.execute(
                "DELETE FROM worker_runs WHERE room_id = ?1",
                params![room_id],
            )
            .map_err(map_sqlite_error)?;

            tx.execute("DELETE FROM threads WHERE room_id = ?1", params![room_id])
                .map_err(map_sqlite_error)?;

            let deleted = tx
                .execute("DELETE FROM rooms WHERE room_id = ?1", params![room_id])
                .map_err(map_sqlite_error)?;
            Ok(deleted > 0)
        })
        .await
    }

    /// Deletes a worker while preserving immutable mission task completion snapshots
    /// (`completed_by_worker_id`/`completed_adapter_kind`/`completed_model_id`/`completed_at`)
    /// by detaching only `completed_run_id = NULL` (`data_model.md` §1.19).
    pub async fn delete_worker(&self, worker_id: impl Into<String>) -> Result<bool, DomainError> {
        let worker_id = worker_id.into();
        self.write(move |tx| {
            tx.execute(
                "UPDATE mission_tasks
                 SET completed_run_id = NULL
                 WHERE completed_run_id IN (
                     SELECT run_id FROM worker_runs WHERE worker_id = ?1
                 )",
                params![worker_id],
            )
            .map_err(map_sqlite_error)?;

            tx.execute(
                "DELETE FROM worker_evaluations WHERE worker_id = ?1",
                params![worker_id],
            )
            .map_err(map_sqlite_error)?;

            tx.execute(
                "DELETE FROM worker_runs WHERE worker_id = ?1",
                params![worker_id],
            )
            .map_err(map_sqlite_error)?;

            let deleted = tx
                .execute(
                    "DELETE FROM workers WHERE worker_id = ?1",
                    params![worker_id],
                )
                .map_err(map_sqlite_error)?;
            Ok(deleted > 0)
        })
        .await
    }

    /// Atomically claims unclaimed (or lease-expired) actionable `pending_file_deletions` rows
    /// for a single sweep execution, decoding every cell via panic-free `ValueRef` (`REQ-016 R4`)
    /// and quarantining any row that references a live room/attachment or has corrupt encoding.
    #[cfg(test)]
    pub(crate) async fn claim_pending_file_deletions(
        &self,
        now: DateTime<Utc>,
    ) -> Result<ClaimedSweepBatch, DomainError> {
        self.write(move |tx| claim_pending_file_deletions_tx(tx, now))
            .await
    }

    fn claim_pending_file_deletions_blocking(
        &self,
        now: DateTime<Utc>,
    ) -> Result<ClaimedSweepBatch, DomainError> {
        self.write_blocking(move |tx| claim_pending_file_deletions_tx(tx, now))
    }

    /// Conditionally commits sweep outcomes bound strictly by `(job_id, claim_token)` so a delayed
    /// or overlapping sweep can never delete or modify a newly inserted job (`REQ-015 R3`).
    #[cfg(test)]
    pub(crate) async fn finish_claimed_deletions(
        &self,
        claim_token: String,
        succeeded_job_ids: Vec<String>,
        failed_jobs: Vec<(String, String)>,
    ) -> Result<(usize, usize), DomainError> {
        self.write(move |tx| {
            finish_claimed_deletions_tx(tx, &claim_token, &succeeded_job_ids, &failed_jobs)
        })
        .await
    }

    fn finish_claimed_deletions_blocking(
        &self,
        claim_token: String,
        succeeded_job_ids: Vec<String>,
        failed_jobs: Vec<(String, String)>,
    ) -> Result<(usize, usize), DomainError> {
        self.write_blocking(move |tx| {
            finish_claimed_deletions_tx(tx, &claim_token, &succeeded_job_ids, &failed_jobs)
        })
    }

    /// Idempotently sweeps committed `pending_file_deletions` entries from disk at `now`.
    ///
    /// Runs on a dedicated OS thread (`std::thread`) independent of the Tokio runtime, holding
    /// the canonical data-directory serialization lock, OS-level `.nexus.lock` ownership (via
    /// `Arc<StoreInner>` or a transient `DataDirOwnerLock`), and the opened root `Dir` handle
    /// across `claim -> disk I/O -> finish_claimed_deletions`. Neither caller Future cancellation
    /// nor Tokio runtime shutdown can drop those guards before disk I/O and DB commit finish
    /// (`NFR-006`, `REQ-015`~`REQ-018`).
    pub async fn sweep_pending_file_deletions_at(
        &self,
        data_dir: &NexusDataDir,
        now: DateTime<Utc>,
    ) -> Result<FileSweepReport, DomainError> {
        self.sweep_pending_file_deletions_owned(data_dir, now, None)
            .await
    }

    async fn sweep_pending_file_deletions_owned(
        &self,
        data_dir: &NexusDataDir,
        now: DateTime<Utc>,
        before_disk_io_hook: Option<Box<dyn FnOnce() + Send + 'static>>,
    ) -> Result<FileSweepReport, DomainError> {
        let store = self.clone();
        let dir_clone = data_dir.clone();
        let (result_tx, result_rx) = oneshot::channel();

        thread::Builder::new()
            .name("nexus-file-sweep".to_owned())
            .spawn(move || {
                let outcome = store.run_sweep_blocking(&dir_clone, now, before_disk_io_hook);
                let _ = result_tx.send(outcome);
            })
            .map_err(|_| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    "Failed to spawn dedicated file deletion sweep thread.",
                )
            })?;

        result_rx.await.map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Pending file deletion sweep thread terminated unexpectedly.",
            )
        })?
    }

    fn run_sweep_blocking(
        &self,
        data_dir: &NexusDataDir,
        now: DateTime<Utc>,
        before_disk_io_hook: Option<Box<dyn FnOnce() + Send + 'static>>,
    ) -> Result<FileSweepReport, DomainError> {
        // Bind file-backed sweeps strictly to the store's owned canonical data root BEFORE
        // claiming any outbox row or touching disk (`REQ-019 R1`). InMemory stores retain
        // explicit caller-provided temp roots under a transient OS owner lock.
        match &self.inner.owner_root {
            Some((owner_key, owner_canon)) => {
                let (passed_key, passed_canon) = resolve_data_dir_for_sweep(data_dir.root())?;
                if passed_canon.is_none() || passed_key != *owner_key {
                    return Err(DomainError::new(
                        ErrorCode::ErrValidation,
                        "Sweep data directory does not match the file-backed store's owned data root.",
                    ));
                }
                let sweep_lock = sweep_lock_for_key(owner_key);
                let _sweep_guard = sweep_lock
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                // Ownership of `owner_canon/.nexus.lock` is already guaranteed by the writer
                // thread's `DataDirOwnerLock` kept alive by `Arc<StoreInner>`.
                self.execute_sweep_under_locks(
                    Some(owner_canon.as_path()),
                    now,
                    before_disk_io_hook,
                )
            }
            None => {
                let (lock_key, mut maybe_canon) = resolve_data_dir_for_sweep(data_dir.root())?;
                let mut sweep_lock = sweep_lock_for_key(&lock_key);
                let mut _sweep_guard = sweep_lock
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());

                if maybe_canon.is_none() {
                    let (rechecked_key, rechecked_canon) =
                        resolve_data_dir_for_sweep(data_dir.root())?;
                    if rechecked_key != lock_key {
                        drop(_sweep_guard);
                        sweep_lock = sweep_lock_for_key(&rechecked_key);
                        _sweep_guard = sweep_lock
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                    }
                    maybe_canon = rechecked_canon;
                }

                let _transient_os_lock = match maybe_canon.as_deref() {
                    Some(canon) => Some(DataDirOwnerLock::try_acquire(canon)?),
                    None => None,
                };
                self.execute_sweep_under_locks(maybe_canon.as_deref(), now, before_disk_io_hook)
            }
        }
    }

    fn execute_sweep_under_locks(
        &self,
        maybe_canon: Option<&Path>,
        now: DateTime<Utc>,
        before_disk_io_hook: Option<Box<dyn FnOnce() + Send + 'static>>,
    ) -> Result<FileSweepReport, DomainError> {
        // Open the verified root handle from the exact OS-resolved canonical root bound to the
        // lock key so lock identity and disk I/O target can never diverge (`REQ-018 R1`).
        let root_handle = match maybe_canon {
            Some(canon) => open_root_dir_handle(canon)?,
            None => None,
        };

        let batch = self.claim_pending_file_deletions_blocking(now)?;
        if batch.jobs.is_empty() {
            return Ok(FileSweepReport {
                removed: 0,
                failed: 0,
                quarantined: batch.quarantined,
            });
        }

        if let Some(hook) = before_disk_io_hook {
            hook();
        }

        let mut succeeded_job_ids = Vec::new();
        let mut failed_jobs: Vec<(String, String)> = Vec::new();
        for job in &batch.jobs {
            match execute_scoped_deletion_with_root(root_handle.as_ref(), job) {
                Ok(()) => succeeded_job_ids.push(job.job_id.clone()),
                Err(reason) => failed_jobs.push((job.job_id.clone(), reason)),
            }
        }

        let (removed, failed) = self.finish_claimed_deletions_blocking(
            batch.claim_token,
            succeeded_job_ids,
            failed_jobs,
        )?;

        Ok(FileSweepReport {
            removed,
            failed,
            quarantined: batch.quarantined,
        })
    }

    /// Idempotently sweeps committed `pending_file_deletions` entries using current UTC time.
    pub async fn sweep_pending_file_deletions(
        &self,
        data_dir: &NexusDataDir,
    ) -> Result<FileSweepReport, DomainError> {
        self.sweep_pending_file_deletions_at(data_dir, Utc::now())
            .await
    }
}

fn claim_pending_file_deletions_tx(
    tx: &Transaction<'_>,
    now: DateTime<Utc>,
) -> Result<ClaimedSweepBatch, DomainError> {
    let now_str = format_utc_ts(now);
    let lease_expires_str = format_utc_ts(now + Duration::seconds(SWEEP_LEASE_SEC));
    let claim_token = new_uuid_v7();

    let raw_rows: Vec<RawPendingRow> = {
        let mut stmt = tx
            .prepare(
                "SELECT rowid, path_rel, job_id, target_kind, room_id, attachment_id, created_at, claim_token, lease_expires_at, last_error
                 FROM pending_file_deletions
                 ORDER BY rowid ASC",
            )
            .map_err(map_sqlite_error)?;
        let rows = stmt
            .query_map([], |row| {
                Ok(RawPendingRow {
                    rowid: row.get::<_, i64>(0)?,
                    path_rel: read_raw_cell(row, 1)?,
                    job_id: read_raw_cell(row, 2)?,
                    target_kind: read_raw_cell(row, 3)?,
                    room_id: read_raw_cell(row, 4)?,
                    attachment_id: read_raw_cell(row, 5)?,
                    created_at: read_raw_cell(row, 6)?,
                    claim_token: read_raw_cell(row, 7)?,
                    lease_expires_at: read_raw_cell(row, 8)?,
                    last_error: read_raw_cell(row, 9)?,
                })
            })
            .map_err(map_sqlite_error)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sqlite_error)?);
        }
        out
    };

    let mut jobs = Vec::new();
    let mut quarantined = 0usize;

    for raw in raw_rows {
        if matches!(&raw.target_kind, RawSqlCell::Text(k) if k == "quarantined")
            && raw.decode().is_some()
        {
            quarantined += 1;
            continue;
        }

        let Some(decoded) = raw.decode() else {
            let fresh_job_id = new_uuid_v7();
            let quarantine_path =
                format!("quarantined:corrupt_rowid_{}_{}", raw.rowid, fresh_job_id);
            let updated = tx
                .execute(
                    "UPDATE pending_file_deletions
                     SET path_rel = ?2,
                         job_id = ?3,
                         target_kind = 'quarantined',
                         room_id = '',
                         attachment_id = NULL,
                         created_at = ?4,
                         attempts = CASE WHEN typeof(attempts) = 'integer' THEN attempts + 1 ELSE 1 END,
                         claim_token = NULL,
                         lease_expires_at = NULL,
                         last_error = 'corrupt_storage_type_or_encoding'
                     WHERE rowid = ?1",
                    params![raw.rowid, quarantine_path, fresh_job_id, now_str],
                )
                .map_err(map_sqlite_error)?;
            if updated == 1 {
                quarantined += 1;
            }
            continue;
        };

        if decoded.existing_claim.is_some()
            && decoded
                .existing_lease
                .as_deref()
                .is_some_and(|exp| exp > now_str.as_str())
        {
            continue;
        }

        if target_exists_in_live_db(
            tx,
            &decoded.room_id,
            decoded.attachment_id.as_deref(),
            &decoded.path_rel,
        )? {
            let updated = tx
                .execute(
                    "UPDATE pending_file_deletions
                     SET target_kind = 'quarantined',
                         claim_token = NULL,
                         lease_expires_at = NULL,
                         last_error = 'target_exists_in_live_db'
                     WHERE job_id = ?1",
                    params![decoded.job_id],
                )
                .map_err(map_sqlite_error)?;
            if updated == 1 {
                quarantined += 1;
            }
            continue;
        }

        let updated = tx
            .execute(
                "UPDATE pending_file_deletions
                 SET claim_token = ?2,
                     lease_expires_at = ?3
                 WHERE job_id = ?1
                   AND target_kind != 'quarantined'
                   AND (claim_token IS NULL OR lease_expires_at <= ?4)",
                params![decoded.job_id, claim_token, lease_expires_str, now_str],
            )
            .map_err(map_sqlite_error)?;

        if updated == 1 {
            jobs.push(ClaimedDeletionJob {
                job_id: decoded.job_id,
                path_rel: decoded.path_rel,
                target_kind: decoded.target_kind,
                room_id: decoded.room_id,
                attachment_id: decoded.attachment_id,
            });
        }
    }

    jobs.sort_by_key(|job| match job.target_kind.as_str() {
        "attachment_file" => 0u8,
        "room_dir" => 1u8,
        _ => 2u8,
    });

    Ok(ClaimedSweepBatch {
        claim_token,
        jobs,
        quarantined,
    })
}

fn finish_claimed_deletions_tx(
    tx: &Transaction<'_>,
    claim_token: &str,
    succeeded_job_ids: &[String],
    failed_jobs: &[(String, String)],
) -> Result<(usize, usize), DomainError> {
    let mut removed = 0usize;
    for job_id in succeeded_job_ids {
        removed += tx
            .execute(
                "DELETE FROM pending_file_deletions
                 WHERE job_id = ?1 AND claim_token = ?2",
                params![job_id, claim_token],
            )
            .map_err(map_sqlite_error)?;
    }

    let mut failed = 0usize;
    for (job_id, reason) in failed_jobs {
        failed += tx
            .execute(
                "UPDATE pending_file_deletions
                 SET attempts = attempts + 1,
                     last_error = ?3,
                     claim_token = NULL,
                     lease_expires_at = NULL
                 WHERE job_id = ?1 AND claim_token = ?2",
                params![job_id, claim_token, reason],
            )
            .map_err(map_sqlite_error)?;
    }

    Ok((removed, failed))
}

fn execute_scoped_deletion_with_root(
    root_handle: Option<&Dir>,
    job: &ClaimedDeletionJob,
) -> Result<(), String> {
    match job.target_kind.as_str() {
        "attachment_file" => {
            let attachment_id = job
                .attachment_id
                .as_deref()
                .ok_or_else(|| "missing_attachment_id".to_owned())?;
            let expected = format!("files/{}/{attachment_id}", job.room_id);
            if job.path_rel != expected {
                return Err("outbox_path_room_attachment_mismatch".to_owned());
            }
            let Some(root) = root_handle else {
                return Ok(());
            };
            delete_attachment_file_from_root(root, &job.room_id, attachment_id)
                .map_err(|err| err.code.as_str().to_owned())
        }
        "room_dir" => {
            if job.attachment_id.is_some() {
                return Err("room_dir_must_not_specify_attachment_id".to_owned());
            }
            let expected = format!("files/{}", job.room_id);
            if job.path_rel != expected {
                return Err("outbox_path_room_dir_mismatch".to_owned());
            }
            let Some(root) = root_handle else {
                return Ok(());
            };
            delete_room_dir_from_root(root, &job.room_id)
                .map_err(|err| err.code.as_str().to_owned())
        }
        _ => Err("unsupported_target_kind".to_owned()),
    }
}

fn target_exists_in_live_db(
    tx: &Transaction<'_>,
    room_id: &str,
    attachment_id: Option<&str>,
    path_rel: &str,
) -> Result<bool, DomainError> {
    if let Some(att_id) = attachment_id {
        // An individual attachment deletion is valid while its parent room remains alive;
        // only block if that exact attachment_id or stored_rel_path is still live in DB.
        let att_alive: bool = tx
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM attachments
                     WHERE attachment_id = ?1 OR stored_rel_path = ?2
                 )",
                params![att_id, path_rel],
                |row| row.get(0),
            )
            .map_err(map_sqlite_error)?;
        return Ok(att_alive);
    }

    // Room directory deletion must never touch a room_id that is still alive or still has live attachments.
    let room_alive: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
            params![room_id],
            |row| row.get(0),
        )
        .map_err(map_sqlite_error)?;
    if room_alive {
        return Ok(true);
    }

    let attachment_under_room_alive: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM attachments WHERE room_id = ?1 OR stored_rel_path = ?2)",
            params![room_id, path_rel],
            |row| row.get(0),
        )
        .map_err(map_sqlite_error)?;
    Ok(attachment_under_room_alive)
}

fn cell_text_required(val: &RawSqlCell) -> Option<String> {
    match val {
        RawSqlCell::Text(s) => Some(s.clone()),
        _ => None,
    }
}

fn cell_text_optional(val: &RawSqlCell) -> Option<Option<String>> {
    match val {
        RawSqlCell::Null => Some(None),
        RawSqlCell::Text(s) => Some(Some(s.clone())),
        _ => None,
    }
}

fn configure_connection(conn: &Connection, file_backed: bool) -> Result<(), DomainError> {
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;
         PRAGMA synchronous = FULL;",
    )
    .map_err(map_sqlite_error)?;

    if file_backed {
        let mode: String = conn
            .query_row("PRAGMA journal_mode = WAL;", [], |row| row.get(0))
            .map_err(map_sqlite_error)?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                format!("Expected SQLite WAL journal_mode, got '{mode}'."),
            ));
        }
    }

    Ok(())
}

fn open_readonly_connection(path: &Path) -> Result<Connection, DomainError> {
    ensure_db_and_sidecars_non_link(path)?;
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
        | OpenFlags::SQLITE_OPEN_NO_MUTEX
        | OpenFlags::SQLITE_OPEN_NOFOLLOW;
    let conn = Connection::open_with_flags(path, flags).map_err(map_sqlite_error)?;
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;
         PRAGMA query_only = ON;",
    )
    .map_err(map_sqlite_error)?;
    Ok(conn)
}

fn apply_migrations(conn: &mut Connection) -> Result<(), DomainError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
             version INTEGER PRIMARY KEY NOT NULL,
             name TEXT NOT NULL,
             applied_at TEXT NOT NULL
         );",
    )
    .map_err(map_sqlite_error)?;

    run_immediate_tx(conn, |tx| {
        let mut applied = HashSet::new();
        {
            let mut stmt = tx
                .prepare("SELECT version FROM schema_migrations")
                .map_err(map_sqlite_error)?;
            let rows = stmt
                .query_map([], |row| row.get::<_, i64>(0))
                .map_err(map_sqlite_error)?;
            for row in rows {
                applied.insert(row.map_err(map_sqlite_error)?);
            }
        }

        let now_str = format_utc_ts(Utc::now());

        // v1: initial 20-table schema
        if !applied.contains(&1) {
            tx.execute_batch(MIGRATION_V1_SQL)
                .map_err(map_sqlite_error)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at) VALUES (1, '0001_initial_schema', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        // v2: NOT NULL TEXT PK guards & reverse message integrity triggers for legacy v1 DBs.
        if !applied.contains(&2) {
            apply_v2_pk_and_message_hardening(tx)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (2, '0002_pk_outbox_and_message_hardening', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        // v3: upgrade ANY legacy v1 OR previous v2 pending_file_deletions table to the strict v3
        // schema (job_id + claim_token + lease_expires_at + typeof CHECK) via panic-free ValueRef,
        // preserving existing quarantined rows and installing reuse-blocking triggers (REQ-016 R2/R3/R4).
        if !applied.contains(&3) {
            apply_v3_outbox_and_reuse_hardening(tx, &now_str)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (3, '0003_outbox_job_id_lease_and_reuse_guards', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        // v4: install BEFORE UPDATE reuse-blocking triggers on rooms(room_id) and
        // attachments(attachment_id, room_id, stored_rel_path) for all existing v3 DBs (REQ-017 R2).
        if !applied.contains(&4) {
            tx.execute_batch(OUTBOX_UPDATE_REUSE_GUARD_TRIGGERS_SQL)
                .map_err(map_sqlite_error)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (4, '0004_outbox_update_reuse_guards', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        // v5: persistent `lock_leases` Fencing Token history for deterministic `409 ERR_STALE_LEASE`
        // across hub restarts and unbounded lease counts (`REQ-034 R2`, `ADR-004`).
        if !applied.contains(&5) {
            tx.execute_batch(LOCK_LEASES_V5_DDL)
                .map_err(map_sqlite_error)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (5, '0005_lock_leases_history', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        // v6: monotonic `hub_state.kill_switch_revision` so REST and WS Kill Switch snapshots share
        // a strict total commit order across clients and restarts (`REQ-044 R2`).
        if !applied.contains(&6) {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS hub_state (
                     id INTEGER PRIMARY KEY NOT NULL CHECK (id = 1),
                     global_kill_switch INTEGER NOT NULL DEFAULT 0 CHECK (global_kill_switch IN (0, 1)),
                     kill_reason TEXT NULL,
                     next_lease_id INTEGER NOT NULL DEFAULT 1 CHECK (next_lease_id >= 1),
                     kill_switch_revision INTEGER NOT NULL DEFAULT 0 CHECK (kill_switch_revision >= 0),
                     updated_at TEXT NOT NULL
                 );",
            )
            .map_err(map_sqlite_error)?;
            if !table_has_column(tx, "hub_state", "kill_switch_revision")? {
                tx.execute(
                    "ALTER TABLE hub_state
                     ADD COLUMN kill_switch_revision INTEGER NOT NULL DEFAULT 0
                     CHECK (kill_switch_revision >= 0)",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            tx.execute(
                "INSERT OR IGNORE INTO hub_state
                    (id, global_kill_switch, kill_reason, next_lease_id, kill_switch_revision, updated_at)
                 VALUES (1, 0, NULL, 1, 0, '1970-01-01T00:00:00Z')",
                [],
            )
            .map_err(map_sqlite_error)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (6, '0006_kill_switch_revision', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        // v7: monotonic `hub_state.lock_revision` so REST `GET /locks`, WS `lock.updated`, and
        // `snapshot.init` share a strict total commit order across clients and restarts (`REQ-045 R2`).
        if !applied.contains(&7) {
            if !table_has_column(tx, "hub_state", "lock_revision")? {
                tx.execute(
                    "ALTER TABLE hub_state
                     ADD COLUMN lock_revision INTEGER NOT NULL DEFAULT 0
                     CHECK (lock_revision >= 0)",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (7, '0007_lock_revision', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        // v8: per-request lock acquisition/wait attribution and atomic cancellation tombstones
        // (`REQ-057 R1`) so cancelling one call only rolls back state created by that request ID.
        if !applied.contains(&8) {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS lock_waiters (
                     seq INTEGER PRIMARY KEY AUTOINCREMENT,
                     resource_name TEXT NOT NULL,
                     worker_id TEXT NOT NULL,
                     connection_id TEXT NOT NULL,
                     reason TEXT NOT NULL DEFAULT '',
                     requested_ttl_sec INTEGER NOT NULL CHECK (requested_ttl_sec BETWEEN 10 AND 3600),
                     enqueued_at TEXT NOT NULL,
                     expires_at TEXT NOT NULL
                 );
                 CREATE UNIQUE INDEX IF NOT EXISTS uq_lock_waiters_resource_worker
                     ON lock_waiters(resource_name, worker_id);
                 CREATE INDEX IF NOT EXISTS idx_lock_waiters_fifo
                     ON lock_waiters(resource_name, seq ASC);
                 CREATE INDEX IF NOT EXISTS idx_lock_waiters_conn
                     ON lock_waiters(connection_id);",
            )
            .map_err(map_sqlite_error)?;
            if !table_has_column(tx, "locks", "acquired_request_id")? {
                tx.execute(
                    "ALTER TABLE locks ADD COLUMN acquired_request_id TEXT NULL",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            if !table_has_column(tx, "lock_waiters", "origin_request_id")? {
                tx.execute(
                    "ALTER TABLE lock_waiters ADD COLUMN origin_request_id TEXT NULL",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS lock_cancelled_requests (
                     worker_id TEXT NOT NULL,
                     resource_name TEXT NOT NULL,
                     request_id TEXT NOT NULL,
                     cancelled_at TEXT NOT NULL,
                     expires_at TEXT NOT NULL,
                     PRIMARY KEY (worker_id, resource_name, request_id)
                 );
                 CREATE INDEX IF NOT EXISTS idx_lock_cancelled_requests_expires
                     ON lock_cancelled_requests(expires_at);",
            )
            .map_err(map_sqlite_error)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (8, '0008_lock_request_attribution', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        // v9: two-phase lock delivery confirmation (`locks.delivery_confirmed`,
        // `lock_waiters.require_delivery_ack`) so already-delivered leases are protected from late
        // origin cancellation and undelivered leases are deterministically released on WS disconnect
        // (`REQ-058 R1/R3`).
        if !applied.contains(&9) {
            if !table_has_column(tx, "locks", "delivery_confirmed")? {
                tx.execute(
                    "ALTER TABLE locks
                     ADD COLUMN delivery_confirmed INTEGER NOT NULL DEFAULT 1
                     CHECK (delivery_confirmed IN (0, 1))",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            if !table_has_column(tx, "lock_waiters", "require_delivery_ack")? {
                tx.execute(
                    "ALTER TABLE lock_waiters
                     ADD COLUMN require_delivery_ack INTEGER NOT NULL DEFAULT 0
                     CHECK (require_delivery_ack IN (0, 1))",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (9, '0009_lock_delivery_confirmation', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        // v10: multi-request attribution reference table (`lock_request_refs`) so concurrent
        // same-worker re-acquisitions register their own `request_id` on an unconfirmed lease and
        // rollback of a response-lost origin request cannot release a lease still held by another
        // overlapping request (`REQ-059 R1`).
        if !applied.contains(&10) {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS lock_request_refs (
                     resource_name TEXT NOT NULL,
                     lease_id INTEGER NOT NULL,
                     request_id TEXT NOT NULL,
                     PRIMARY KEY (resource_name, lease_id, request_id)
                 );
                 INSERT OR IGNORE INTO lock_request_refs (resource_name, lease_id, request_id)
                 SELECT resource_name, lease_id, acquired_request_id
                 FROM locks
                 WHERE delivery_confirmed = 0
                   AND acquired_request_id IS NOT NULL;",
            )
            .map_err(map_sqlite_error)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (10, '0010_lock_request_refs', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        // v11: attribute the request ID that first transitioned `delivery_confirmed` from `0 -> 1`
        // (`locks.confirmed_by_request_id`) so pre-publish confirmation response loss or partial
        // batch/stdout failures can roll back ONLY newly confirmed invisible leases while NEVER
        // releasing pre-existing confirmed locks from prior sessions or REST (`REQ-060 R1/R2`).
        if !applied.contains(&11) {
            if !table_has_column(tx, "locks", "confirmed_by_request_id")? {
                tx.execute(
                    "ALTER TABLE locks ADD COLUMN confirmed_by_request_id TEXT NULL",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (11, '0011_lock_confirm_attribution', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        // v12: three-state lock delivery lifecycle (`0 = Pending`, `1 = Publishing` bounded by
        // `publish_grace_until`, `2 = Published`) with `lock_request_refs` retained while
        // `delivery_state < 2` (`REQ-061 R1/R2`).
        if !applied.contains(&12) {
            if !table_has_column(tx, "locks", "delivery_state")? {
                tx.execute(
                    "ALTER TABLE locks ADD COLUMN delivery_state INTEGER NOT NULL DEFAULT 2",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            if !table_has_column(tx, "locks", "publish_grace_until")? {
                tx.execute(
                    "ALTER TABLE locks ADD COLUMN publish_grace_until TEXT NULL",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            tx.execute(
                "UPDATE locks
                 SET delivery_state = CASE WHEN delivery_confirmed = 1 THEN 2 ELSE 0 END,
                     publish_grace_until = NULL",
                [],
            )
            .map_err(map_sqlite_error)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (12, '0012_lock_delivery_states', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        // v13: persist originating `room_id` on `handoffs` so completion announcements land in the
        // requesting room even across hub restarts and boot recovery (`REQ-073 R7`).
        if !applied.contains(&13) {
            if !table_has_column(tx, "handoffs", "room_id")? {
                tx.execute(
                    "ALTER TABLE handoffs ADD COLUMN room_id TEXT NOT NULL DEFAULT 'general'",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (13, '0013_handoff_room_id', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        // v14: persist scheduled handoff reservation metadata (`handoff_requested_id`,
        // `handoff_requested_kind`, `handoff_requested_room_id`, `handoff_requested_note`) on
        // `workers` atomically alongside `handoff_requested = 1` so concurrent drain/dispatch
        // workers always read the exact originating room and trigger kind (`REQ-074 R4/R6`).
        if !applied.contains(&14) {
            if !table_has_column(tx, "workers", "handoff_requested_id")? {
                tx.execute(
                    "ALTER TABLE workers ADD COLUMN handoff_requested_id TEXT NULL",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            if !table_has_column(tx, "workers", "handoff_requested_kind")? {
                tx.execute(
                    "ALTER TABLE workers ADD COLUMN handoff_requested_kind TEXT NULL",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            if !table_has_column(tx, "workers", "handoff_requested_room_id")? {
                tx.execute(
                    "ALTER TABLE workers ADD COLUMN handoff_requested_room_id TEXT NULL",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            if !table_has_column(tx, "workers", "handoff_requested_note")? {
                tx.execute(
                    "ALTER TABLE workers ADD COLUMN handoff_requested_note TEXT NULL",
                    [],
                )
                .map_err(map_sqlite_error)?;
            }
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (14, '0014_worker_handoff_reservation_meta', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        if !applied.contains(&15) {
            tx.execute_batch(include_str!("migrations/0015_parallel_ask_progress.sql"))
                .map_err(map_sqlite_error)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (15, '0015_parallel_ask_progress', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        if !applied.contains(&16) {
            tx.execute_batch(include_str!("migrations/0016_local_llm_profiles.sql"))
                .map_err(map_sqlite_error)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (16, '0016_local_llm_profiles', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        if !applied.contains(&17) {
            tx.execute_batch(include_str!("migrations/0017_ambient_result_index.sql"))
                .map_err(map_sqlite_error)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (17, '0017_ambient_result_index', ?1)",
                params![now_str],
            )
            .map_err(map_sqlite_error)?;
        }

        let fk_violations: usize = tx
            .prepare("PRAGMA foreign_key_check")
            .map_err(map_sqlite_error)?
            .query_map([], |_row| Ok(()))
            .map_err(map_sqlite_error)?
            .count();
        if fk_violations > 0 {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "SQLite foreign_key_check detected schema violations after migration.",
            ));
        }

        Ok(())
    })
}

fn apply_v2_pk_and_message_hardening(tx: &Transaction<'_>) -> Result<(), DomainError> {
    for &(table, pk_col) in TEXT_PK_TABLES {
        if !column_is_not_null(tx, table, pk_col)? {
            let sql = format!(
                "CREATE TRIGGER IF NOT EXISTS trg_{table}_pk_not_null_insert
                 BEFORE INSERT ON {table}
                 WHEN NEW.{pk_col} IS NULL
                 BEGIN
                     SELECT RAISE(ABORT, 'NOT NULL constraint failed: {table}.{pk_col}');
                 END;
                 CREATE TRIGGER IF NOT EXISTS trg_{table}_pk_not_null_update
                 BEFORE UPDATE OF {pk_col} ON {table}
                 WHEN NEW.{pk_col} IS NULL
                 BEGIN
                     SELECT RAISE(ABORT, 'NOT NULL constraint failed: {table}.{pk_col}');
                 END;"
            );
            tx.execute_batch(&sql).map_err(map_sqlite_error)?;
        }
    }

    tx.execute_batch(MESSAGE_INTEGRITY_TRIGGERS_SQL)
        .map_err(map_sqlite_error)?;

    Ok(())
}

struct LegacyOutboxRow {
    rowid: i64,
    path_rel: RawSqlCell,
    target_kind: Option<RawSqlCell>,
    room_id: Option<RawSqlCell>,
    attachment_id: Option<RawSqlCell>,
    created_at: RawSqlCell,
    attempts: RawSqlCell,
    last_error: Option<RawSqlCell>,
}

fn apply_v3_outbox_and_reuse_hardening(
    tx: &Transaction<'_>,
    now_str: &str,
) -> Result<(), DomainError> {
    let has_job_id = table_has_column(tx, "pending_file_deletions", "job_id")?;
    let has_claim_token = table_has_column(tx, "pending_file_deletions", "claim_token")?;
    let has_lease_expires = table_has_column(tx, "pending_file_deletions", "lease_expires_at")?;

    if !has_job_id || !has_claim_token || !has_lease_expires {
        let has_target_kind = table_has_column(tx, "pending_file_deletions", "target_kind")?;
        let has_room_id = table_has_column(tx, "pending_file_deletions", "room_id")?;
        let has_attachment_id = table_has_column(tx, "pending_file_deletions", "attachment_id")?;
        let has_last_error = table_has_column(tx, "pending_file_deletions", "last_error")?;

        let legacy_rows: Vec<LegacyOutboxRow> = if has_target_kind
            && has_room_id
            && has_attachment_id
            && has_last_error
        {
            // Previous v2 schema (REQ-015): read all structured columns via panic-free ValueRef.
            let mut stmt = tx
                .prepare(
                    "SELECT rowid, path_rel, target_kind, room_id, attachment_id, created_at, attempts, last_error
                     FROM pending_file_deletions
                     ORDER BY rowid ASC",
                )
                .map_err(map_sqlite_error)?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(LegacyOutboxRow {
                        rowid: row.get::<_, i64>(0)?,
                        path_rel: read_raw_cell(row, 1)?,
                        target_kind: Some(read_raw_cell(row, 2)?),
                        room_id: Some(read_raw_cell(row, 3)?),
                        attachment_id: Some(read_raw_cell(row, 4)?),
                        created_at: read_raw_cell(row, 5)?,
                        attempts: read_raw_cell(row, 6)?,
                        last_error: Some(read_raw_cell(row, 7)?),
                    })
                })
                .map_err(map_sqlite_error)?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r.map_err(map_sqlite_error)?);
            }
            out
        } else {
            // Legacy v1 schema: only (path_rel, created_at, attempts).
            let mut stmt = tx
                .prepare(
                    "SELECT rowid, path_rel, created_at, attempts
                     FROM pending_file_deletions
                     ORDER BY rowid ASC",
                )
                .map_err(map_sqlite_error)?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(LegacyOutboxRow {
                        rowid: row.get::<_, i64>(0)?,
                        path_rel: read_raw_cell(row, 1)?,
                        target_kind: None,
                        room_id: None,
                        attachment_id: None,
                        created_at: read_raw_cell(row, 2)?,
                        attempts: read_raw_cell(row, 3)?,
                        last_error: None,
                    })
                })
                .map_err(map_sqlite_error)?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r.map_err(map_sqlite_error)?);
            }
            out
        };

        tx.execute_batch(&format!(
            "DROP TABLE pending_file_deletions; {PENDING_FILE_DELETIONS_V3_DDL}"
        ))
        .map_err(map_sqlite_error)?;

        for legacy in legacy_rows {
            let created_at = match legacy.created_at {
                RawSqlCell::Text(s) if !s.trim().is_empty() => s,
                _ => now_str.to_owned(),
            };
            let attempts = match legacy.attempts {
                RawSqlCell::Integer(n) if n >= 0 => n,
                _ => 0,
            };
            let job_id = new_uuid_v7();

            // Preserve already-quarantined rows from previous v2 schema verbatim (REQ-016 R3).
            if let Some(RawSqlCell::Text(ref kind)) = legacy.target_kind {
                if kind == "quarantined" {
                    let q_path = match &legacy.path_rel {
                        RawSqlCell::Text(s) if !s.is_empty() => s.clone(),
                        _ => format!("quarantined:v2_rowid_{}", legacy.rowid),
                    };
                    let q_room = legacy
                        .room_id
                        .as_ref()
                        .and_then(cell_text_required)
                        .unwrap_or_default();
                    let q_att = legacy
                        .attachment_id
                        .as_ref()
                        .and_then(cell_text_optional)
                        .flatten();
                    let q_err = legacy
                        .last_error
                        .as_ref()
                        .and_then(cell_text_required)
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| "migrated_quarantined_row".to_owned());

                    tx.execute(
                        "INSERT OR IGNORE INTO pending_file_deletions
                            (path_rel, job_id, target_kind, room_id, attachment_id, created_at, attempts, last_error)
                         VALUES (?1, ?2, 'quarantined', ?3, ?4, ?5, ?6, ?7)",
                        params![q_path, job_id, q_room, q_att, created_at, attempts, q_err],
                    )
                    .map_err(map_sqlite_error)?;
                    continue;
                }
            }

            match classify_legacy_outbox_cell(&legacy.path_rel) {
                LegacyOutboxClassification::AttachmentFile {
                    path_rel,
                    room_id,
                    attachment_id,
                } => {
                    if target_exists_in_live_db(tx, &room_id, Some(&attachment_id), &path_rel)? {
                        let quarantine_key =
                            format!("quarantined:legacy_live_rowid_{}", legacy.rowid);
                        tx.execute(
                            "INSERT OR IGNORE INTO pending_file_deletions
                                (path_rel, job_id, target_kind, room_id, attachment_id, created_at, attempts, last_error)
                             VALUES (?1, ?2, 'quarantined', ?3, ?4, ?5, ?6, 'legacy_path_references_live_room_or_attachment')",
                            params![quarantine_key, job_id, room_id, attachment_id, created_at, attempts],
                        )
                        .map_err(map_sqlite_error)?;
                    } else {
                        let existing_err = legacy
                            .last_error
                            .as_ref()
                            .and_then(cell_text_optional)
                            .flatten();
                        tx.execute(
                            "INSERT OR IGNORE INTO pending_file_deletions
                                (path_rel, job_id, target_kind, room_id, attachment_id, created_at, attempts, last_error)
                             VALUES (?1, ?2, 'attachment_file', ?3, ?4, ?5, ?6, ?7)",
                            params![
                                path_rel,
                                job_id,
                                room_id,
                                attachment_id,
                                created_at,
                                attempts,
                                existing_err
                            ],
                        )
                        .map_err(map_sqlite_error)?;
                    }
                }
                LegacyOutboxClassification::RoomDir { path_rel, room_id } => {
                    if target_exists_in_live_db(tx, &room_id, None, &path_rel)? {
                        let quarantine_key =
                            format!("quarantined:legacy_live_rowid_{}", legacy.rowid);
                        tx.execute(
                            "INSERT OR IGNORE INTO pending_file_deletions
                                (path_rel, job_id, target_kind, room_id, attachment_id, created_at, attempts, last_error)
                             VALUES (?1, ?2, 'quarantined', ?3, NULL, ?4, ?5, 'legacy_path_references_live_room_or_attachment')",
                            params![quarantine_key, job_id, room_id, created_at, attempts],
                        )
                        .map_err(map_sqlite_error)?;
                    } else {
                        let existing_err = legacy
                            .last_error
                            .as_ref()
                            .and_then(cell_text_optional)
                            .flatten();
                        tx.execute(
                            "INSERT OR IGNORE INTO pending_file_deletions
                                (path_rel, job_id, target_kind, room_id, attachment_id, created_at, attempts, last_error)
                             VALUES (?1, ?2, 'room_dir', ?3, NULL, ?4, ?5, ?6)",
                            params![path_rel, job_id, room_id, created_at, attempts, existing_err],
                        )
                        .map_err(map_sqlite_error)?;
                    }
                }
                LegacyOutboxClassification::Quarantine(reason) => {
                    let quarantine_key = format!("quarantined:legacy_rowid_{}", legacy.rowid);
                    tx.execute(
                        "INSERT OR IGNORE INTO pending_file_deletions
                            (path_rel, job_id, target_kind, room_id, attachment_id, created_at, attempts, last_error)
                         VALUES (?1, ?2, 'quarantined', '', NULL, ?3, ?4, ?5)",
                        params![quarantine_key, job_id, created_at, attempts, reason],
                    )
                    .map_err(map_sqlite_error)?;
                }
            }
        }
    }

    // Install reuse-blocking triggers on all upgraded DBs (REQ-016 R2).
    tx.execute_batch(OUTBOX_REUSE_GUARD_TRIGGERS_SQL)
        .map_err(map_sqlite_error)?;

    Ok(())
}

enum LegacyOutboxClassification {
    AttachmentFile {
        path_rel: String,
        room_id: String,
        attachment_id: String,
    },
    RoomDir {
        path_rel: String,
        room_id: String,
    },
    Quarantine(String),
}

fn classify_legacy_outbox_cell(val: &RawSqlCell) -> LegacyOutboxClassification {
    let path = match val {
        RawSqlCell::Null => {
            return LegacyOutboxClassification::Quarantine("legacy_null_path_rel".to_owned());
        }
        RawSqlCell::Blob => {
            return LegacyOutboxClassification::Quarantine("legacy_blob_path_rel".to_owned());
        }
        RawSqlCell::InvalidUtf8Text => {
            return LegacyOutboxClassification::Quarantine(
                "legacy_invalid_utf8_text_path_rel".to_owned(),
            );
        }
        RawSqlCell::Integer(_) | RawSqlCell::Real => {
            return LegacyOutboxClassification::Quarantine("legacy_numeric_path_rel".to_owned());
        }
        RawSqlCell::Text(s) => s.as_str(),
    };

    if path.is_empty() || path.contains('\\') || path.contains(':') || path.contains('\0') {
        return LegacyOutboxClassification::Quarantine("legacy_invalid_path_rel".to_owned());
    }
    let parts: Vec<&str> = path.split('/').collect();
    if parts.len() == 2
        && parts[0] == "files"
        && NexusDataDir::validate_single_segment(parts[1], "room_id").is_ok()
    {
        return LegacyOutboxClassification::RoomDir {
            path_rel: path.to_owned(),
            room_id: parts[1].to_owned(),
        };
    }
    if parts.len() == 3
        && parts[0] == "files"
        && NexusDataDir::validate_single_segment(parts[1], "room_id").is_ok()
        && NexusDataDir::validate_single_segment(parts[2], "attachment_id").is_ok()
    {
        return LegacyOutboxClassification::AttachmentFile {
            path_rel: path.to_owned(),
            room_id: parts[1].to_owned(),
            attachment_id: parts[2].to_owned(),
        };
    }
    LegacyOutboxClassification::Quarantine(format!("legacy_unrecognized_path_rel:{path}"))
}

fn table_has_column(
    tx: &Transaction<'_>,
    table: &str,
    col_name: &str,
) -> Result<bool, DomainError> {
    let pragma = format!("PRAGMA table_info({table})");
    let mut stmt = tx.prepare(&pragma).map_err(map_sqlite_error)?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(map_sqlite_error)?;
    for row in rows {
        if row.map_err(map_sqlite_error)? == col_name {
            return Ok(true);
        }
    }
    Ok(false)
}

fn column_is_not_null(
    tx: &Transaction<'_>,
    table: &str,
    col_name: &str,
) -> Result<bool, DomainError> {
    let pragma = format!("PRAGMA table_info({table})");
    let mut stmt = tx.prepare(&pragma).map_err(map_sqlite_error)?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(1)?, row.get::<_, i64>(3)?))
        })
        .map_err(map_sqlite_error)?;
    for row in rows {
        let (name, notnull) = row.map_err(map_sqlite_error)?;
        if name == col_name {
            return Ok(notnull != 0);
        }
    }
    Ok(false)
}

fn write_and_collect<T>(
    tx: &Transaction<'_>,
    op: impl FnOnce(&Transaction<'_>) -> Result<T, DomainError>,
    subscribed: bool,
) -> Result<(T, Vec<DomainEvent>), DomainError> {
    let value = op(tx)?;
    let changes = take_parallel_ask_changes(tx, subscribed)?;
    Ok((value, changes))
}

fn publish_parallel_ask_changes(publisher: Option<&dyn EventPublisher>, changes: Vec<DomainEvent>) {
    if let Some(publisher) = publisher {
        for event in changes {
            publisher.publish(event);
        }
    }
}

fn run_immediate_tx<T, F>(conn: &mut Connection, op: F) -> Result<T, DomainError>
where
    F: FnOnce(&Transaction<'_>) -> Result<T, DomainError>,
{
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(map_sqlite_error)?;
    let value = op(&tx)?;
    tx.commit().map_err(map_sqlite_error)?;
    Ok(value)
}

#[cfg(test)]
fn run_immediate_tx_with_fault<T, F>(
    conn: &mut Connection,
    op: F,
    fault: Option<WriteFaultKind>,
) -> Result<T, DomainError>
where
    F: FnOnce(&Transaction<'_>) -> Result<T, DomainError>,
{
    if matches!(fault, Some(WriteFaultKind::Begin)) {
        return Err(DomainError::new(
            ErrorCode::ErrInternal,
            "Injected SQLite BEGIN IMMEDIATE failure.",
        ));
    }
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(map_sqlite_error)?;
    let value = op(&tx)?;
    if matches!(fault, Some(WriteFaultKind::Commit)) {
        // Explicit rollback simulates a failed COMMIT without leaving any committed DB rows.
        let _ = tx.rollback();
        return Err(DomainError::new(
            ErrorCode::ErrInsufficientStorage,
            "Injected SQLite COMMIT failure.",
        ));
    }
    tx.commit().map_err(map_sqlite_error)?;
    Ok(value)
}

/// Maps `rusqlite::Error` to structured public `DomainError` codes without leaking raw internals.
pub fn map_sqlite_error(err: rusqlite::Error) -> DomainError {
    if let rusqlite::Error::SqliteFailure(ffi_err, ref msg) = err {
        if let Some(text) = msg {
            if text.contains("ERR_CROSS_ROOM_REFERENCE") {
                return DomainError::new(
                    ErrorCode::ErrCrossRoomReference,
                    "Cross-room or cross-thread reference rejected by database integrity guard.",
                );
            }
            if text.contains("ERR_ROOM_DELETION_PENDING") {
                return DomainError::validation(
                    "Room or attachment storage path is still pending file deletion cleanup.",
                );
            }
        }
        if ffi_err.code == SqliteErrorCode::DiskFull {
            return DomainError::new(
                ErrorCode::ErrInsufficientStorage,
                "Insufficient local disk storage for SQLite write.",
            );
        }
    }

    DomainError::new(ErrorCode::ErrInternal, "SQLite storage operation failed.")
}

fn map_io_error(err: std::io::Error) -> DomainError {
    if err.kind() == ErrorKind::StorageFull {
        return DomainError::new(
            ErrorCode::ErrInsufficientStorage,
            "Insufficient local disk storage.",
        );
    }
    DomainError::new(ErrorCode::ErrInternal, "Local filesystem operation failed.")
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, TimeZone, Utc};
    use nexus_protocol::{ErrorCode, new_uuid_v7};
    use rusqlite::{Connection, params};

    use crate::infra::fs::NexusDataDir;

    use super::{HubStore, StoreBackend, format_utc_ts};

    const TS: &str = "2026-11-27T10:00:00.000Z";

    async fn seed_base_fixtures(store: &HubStore) {
        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO humans (human_id, display_name, role, token_hash, is_active, created_at, updated_at)
                     VALUES ('admin', 'Admin', 'admin', 'hash_admin', 1, ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO rooms (room_id, name, description, created_at, updated_at)
                     VALUES ('room-b', 'room-b', 'Second room', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO workers (worker_id, display_name, mode, adapter_kind, model_id, supports_readonly_plan, host_name, os_arch, status, last_heartbeat_at, updated_at)
                     VALUES ('w1', 'Worker 1', 'daemon', 'claude_code', 'claude-sonnet-4-6', 1, 'host-1', 'windows/x86_64', 'idle', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("seed base fixtures");
    }

    #[tokio::test]
    async fn migration_creates_all_20_tables_and_seeds_defaults() {
        let store = HubStore::in_memory().expect("open in-memory store");

        let tables: Vec<String> = store
            .read(|conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT name FROM sqlite_master
                         WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
                         ORDER BY name ASC",
                    )
                    .expect("prepare table list");
                let names = stmt
                    .query_map([], |row| row.get::<_, String>(0))
                    .expect("query tables")
                    .map(|r| r.expect("table name"))
                    .collect();
                Ok(names)
            })
            .await
            .expect("read tables");

        let expected_tables = vec![
            "attachments",
            "handoffs",
            "hub_state",
            "human_sessions",
            "humans",
            "llm_profiles",
            "lock_cancelled_requests",
            "lock_leases",
            "lock_request_refs",
            "lock_waiters",
            "locks",
            "messages",
            "mission_tasks",
            "pending_file_deletions",
            "room_ambient_workers",
            "rooms",
            "schema_migrations",
            "skills",
            "thread_participants",
            "threads",
            "worker_evaluations",
            "worker_runs",
            "worker_skills",
            "workers",
        ];
        assert_eq!(tables.len(), 24);
        assert_eq!(tables, expected_tables);

        let (has_general, next_lease_id, human_count): (bool, i64, i64) = store
            .read(|conn| {
                let has_general: bool = conn
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = 'general' AND name = 'general')",
                        [],
                        |r| r.get(0),
                    )
                    .expect("query general");
                let next_lease_id: i64 = conn
                    .query_row("SELECT next_lease_id FROM hub_state WHERE id = 1", [], |r| {
                        r.get(0)
                    })
                    .expect("query hub_state");
                let human_count: i64 = conn
                    .query_row("SELECT COUNT(*) FROM humans", [], |r| r.get(0))
                    .expect("query humans count");
                Ok((has_general, next_lease_id, human_count))
            })
            .await
            .expect("read seeds");

        assert!(has_general);
        assert_eq!(next_lease_id, 1);
        assert_eq!(human_count, 0);
    }

    fn reopen_file_store_after_drop(db_path: &std::path::Path) -> HubStore {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            match HubStore::open_file(db_path) {
                Ok(store) => return store,
                Err(err)
                    if err.code == ErrorCode::ErrInternal
                        && err.message.contains("exclusively owned")
                        && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                Err(err) => panic!("reopen file store failed: {err:?}"),
            }
        }
    }

    /// Child-process half of the lock test: opens and closes an ordinary SQLite connection. If
    /// the hub process had lost its POSIX locks, this connection would believe it is the last one
    /// and remove the WAL and shared-memory sidecars on close.
    #[cfg(unix)]
    fn open_and_close_from_another_process(db: &str) -> ! {
        let conn = Connection::open(db).expect("open from the child process");
        conn.query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| {
            r.get::<_, i64>(0)
        })
        .expect("read from the child process");
        drop(conn);
        std::process::exit(42);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn opening_the_file_store_keeps_sqlite_locks_visible_to_other_processes() {
        const CHILD: &str = "NEXUS_TEST_FOREIGN_SQLITE_CONNECTION";
        if let Ok(db) = std::env::var(CHILD) {
            open_and_close_from_another_process(&db);
        }
        let tmp_dir = std::env::temp_dir().join(format!("dot-nexus-sqlite-lock-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&tmp_dir);
        let db = data_dir.db_path();
        let store = HubStore::open_file(&db).expect("open file store");
        let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "infra::store::tests::opening_the_file_store_keeps_sqlite_locks_visible_to_other_processes",
                "--test-threads=1",
            ])
            .env(CHILD, &db)
            .status()
            .expect("run the child connection");
        assert_eq!(status.code(), Some(42), "the child connection did not run");
        // With the hub's database-file lock intact the child cannot take the exclusive close path,
        // so the sidecars stay in place. This covers the descriptor that used to be reopened on
        // the database; the shared-memory lock itself is exercised end to end by the CLI restart
        // test (`nfr006`), where its loss let another process reset -shm under the hub (SIGBUS).
        for suffix in ["", "-wal", "-shm"] {
            let file = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            assert!(
                file.exists(),
                "{} was removed by another process",
                file.display()
            );
            crate::infra::fs::verify_owner_only_path(&file)
                .expect("database files stay owner-only");
        }
        drop(store);
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reopening_hardens_loose_database_file_modes_before_sqlite_opens_them() {
        use std::os::unix::fs::PermissionsExt;
        let tmp_dir = std::env::temp_dir().join(format!("dot-nexus-loose-mode-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&tmp_dir);
        let db = data_dir.db_path();
        let files: Vec<std::path::PathBuf> = ["", "-wal", "-shm"]
            .iter()
            .map(|suffix| std::path::PathBuf::from(format!("{}{suffix}", db.display())))
            .collect();
        // Keep a connection open so the sidecars exist while the modes are loosened.
        let first = HubStore::open_file(&db).expect("first open");
        for file in &files {
            std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o644))
                .expect("loosen mode");
        }
        drop(first);
        for file in &files {
            if !file.exists() {
                std::fs::write(file, b"").expect("recreate an empty sidecar");
                std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o644))
                    .expect("loosen mode");
            }
        }
        let store = HubStore::open_file(&db).expect("reopen with loose modes");
        for file in &files {
            if file.exists() {
                crate::infra::fs::verify_owner_only_path(file).expect("owner-only after reopen");
            }
        }
        drop(store);
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn file_backed_store_enables_wal_full_sync_and_idempotent_reopen() {
        let tmp_dir = std::env::temp_dir().join(format!("dot-nexus-store-test-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&tmp_dir);
        let db_path = data_dir.db_path();

        {
            let store = HubStore::open_file(&db_path).expect("open file store");
            assert_eq!(store.backend(), &StoreBackend::File(db_path.clone()));

            let (journal_mode, foreign_keys, mig_count): (String, i64, i64) = store
                .read(|conn| {
                    let jm: String = conn
                        .query_row("PRAGMA journal_mode;", [], |r| r.get(0))
                        .expect("journal_mode");
                    let fk: i64 = conn
                        .query_row("PRAGMA foreign_keys;", [], |r| r.get(0))
                        .expect("foreign_keys");
                    let mc: i64 = conn
                        .query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| r.get(0))
                        .expect("migrations");
                    Ok((jm, fk, mc))
                })
                .await
                .expect("read pragmas");

            assert!(journal_mode.eq_ignore_ascii_case("wal"));
            assert_eq!(foreign_keys, 1);
            assert_eq!(mig_count, 17);

            let writer_sync: i64 = store
                .write(|tx| {
                    tx.query_row("PRAGMA synchronous;", [], |r| r.get(0))
                        .map_err(super::map_sqlite_error)
                })
                .await
                .expect("writer synchronous");
            assert_eq!(writer_sync, 2);
        }

        {
            let reopened = reopen_file_store_after_drop(&db_path);
            let mig_count: i64 = reopened
                .read(|conn| {
                    conn.query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| r.get(0))
                        .map_err(super::map_sqlite_error)
                })
                .await
                .expect("read migration count after reopen");
            assert_eq!(mig_count, 17);
        }

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn enforces_not_null_on_all_13_text_primary_keys_and_strict_outbox_types() {
        let store = HubStore::in_memory().expect("open store");
        seed_base_fixtures(&store).await;

        for &(table, pk_col) in super::TEXT_PK_TABLES {
            let notnull: i64 = store
                .read(move |conn| {
                    let pragma = format!("PRAGMA table_info({table})");
                    let mut stmt = conn.prepare(&pragma).expect("table_info");
                    let mut rows = stmt.query([]).expect("query table_info");
                    while let Some(row) = rows.next().expect("next row") {
                        let name: String = row.get(1).expect("col name");
                        if name == pk_col {
                            return Ok(row.get::<_, i64>(3).expect("notnull"));
                        }
                    }
                    panic!("missing column {table}.{pk_col}");
                })
                .await
                .expect("check table_info");
            assert_eq!(notnull, 1, "{table}.{pk_col} must be NOT NULL");
        }

        let null_room = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO rooms (room_id, name, created_at, updated_at)
                     VALUES (NULL, 'null-room', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(null_room.is_err());

        let omitted_room = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO rooms (name, created_at, updated_at)
                     VALUES ('omitted-room', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(omitted_room.is_err());

        let null_outbox = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO pending_file_deletions (path_rel, job_id, target_kind, room_id, attachment_id, created_at)
                     VALUES (NULL, 'job-null', 'room_dir', 'room-b', NULL, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(null_outbox.is_err());

        let blob_outbox = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO pending_file_deletions (path_rel, job_id, target_kind, room_id, attachment_id, created_at)
                     VALUES (X'FFFE', 'job-blob', 'room_dir', 'room-b', NULL, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(blob_outbox.is_err());
    }

    #[tokio::test]
    async fn legacy_v1_upgrade_isolates_null_blob_invalid_utf8_text_and_live_owned_rows() {
        let tmp_dir =
            std::env::temp_dir().join(format!("dot-nexus-legacy-v1-test-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&tmp_dir);
        let db_path = data_dir.db_path();
        std::fs::create_dir_all(&tmp_dir).expect("create temp dir");

        // Authentic legacy v1 fixture containing:
        //  1) NULL path_rel
        //  2) BLOB path_rel & BLOB created_at
        //  3) SQLite TEXT storage class with INVALID UTF-8 bytes via CAST(X'FFFE' AS TEXT) (REQ-016 R4!)
        //  4) path pointing to LIVE room + LIVE attachment (REQ-015 R2)
        //  5) valid path pointing to already-DELETED room
        {
            let conn = Connection::open(&db_path).expect("open legacy sqlite");
            conn.execute_batch(
                "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at TEXT NOT NULL);
                 INSERT INTO schema_migrations VALUES (1, '0001_initial_schema', '2026-11-27T00:00:00Z');
                 CREATE TABLE humans (human_id TEXT PRIMARY KEY, display_name TEXT NOT NULL, role TEXT NOT NULL, token_hash TEXT, is_active INTEGER NOT NULL, created_by_human_id TEXT, created_at TEXT NOT NULL, revoked_at TEXT, updated_at TEXT NOT NULL);
                 CREATE TABLE human_sessions (session_id TEXT PRIMARY KEY, human_id TEXT NOT NULL, display_name_override TEXT, is_no_auth INTEGER NOT NULL, created_at TEXT NOT NULL, expires_at TEXT NOT NULL, last_seen_at TEXT NOT NULL);
                 CREATE TABLE rooms (room_id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, description TEXT NOT NULL DEFAULT '', leader_type TEXT NOT NULL DEFAULT 'none', leader_id TEXT, turn_budget INTEGER NOT NULL DEFAULT 6, auto_turn_count INTEGER NOT NULL DEFAULT 0, kill_switch INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
                 CREATE TABLE workers (worker_id TEXT PRIMARY KEY, display_name TEXT NOT NULL, mode TEXT NOT NULL, adapter_kind TEXT NOT NULL, model_id TEXT NOT NULL, supports_readonly_plan INTEGER NOT NULL, host_name TEXT NOT NULL, os_arch TEXT NOT NULL, worktree_path TEXT NOT NULL, status TEXT NOT NULL, instance_id TEXT, connection_id TEXT, conn_epoch INTEGER NOT NULL, worker_token_hash TEXT, active_generation INTEGER NOT NULL, active_session_handle TEXT, context_pct INTEGER NOT NULL, context_metric_kind TEXT NOT NULL, turn_count_in_gen INTEGER NOT NULL, handoff_requested INTEGER NOT NULL, last_heartbeat_at TEXT NOT NULL, updated_at TEXT NOT NULL);
                 CREATE TABLE threads (thread_id TEXT PRIMARY KEY, room_id TEXT NOT NULL, root_message_id TEXT, kind TEXT NOT NULL, title TEXT NOT NULL, status TEXT NOT NULL, paused_from_status TEXT, pause_reason TEXT, moderator_type TEXT NOT NULL, moderator_id TEXT, blind_mode INTEGER NOT NULL, max_rounds INTEGER, current_round INTEGER NOT NULL, max_turns INTEGER, used_turns INTEGER NOT NULL, time_limit_sec INTEGER, remaining_time_sec INTEGER, deadline_at TEXT, completion_criteria TEXT, require_plan_approval INTEGER NOT NULL, plan_version INTEGER NOT NULL, approved_plan_version INTEGER, approved_by_human_id TEXT, approved_at TEXT, conclusion_message_id TEXT, conclusion_fallback INTEGER NOT NULL, created_by TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
                 CREATE TABLE messages (seq_id INTEGER PRIMARY KEY AUTOINCREMENT, message_id TEXT NOT NULL UNIQUE, room_id TEXT NOT NULL, thread_id TEXT, sender_type TEXT NOT NULL, sender_id TEXT NOT NULL, kind TEXT NOT NULL, body_md TEXT NOT NULL, mentions_json TEXT NOT NULL, auto_fanout_used INTEGER NOT NULL, created_at TEXT NOT NULL);
                 CREATE TABLE attachments (attachment_id TEXT PRIMARY KEY, message_id TEXT, room_id TEXT NOT NULL, original_filename TEXT NOT NULL, stored_rel_path TEXT NOT NULL, mime_type TEXT NOT NULL, byte_size INTEGER NOT NULL, sha256 TEXT NOT NULL, is_inline_safe INTEGER NOT NULL, created_at TEXT NOT NULL);
                 CREATE TABLE worker_runs (run_id TEXT PRIMARY KEY, worker_id TEXT NOT NULL, generation INTEGER NOT NULL, connection_id TEXT, adapter_kind TEXT NOT NULL, model_id TEXT NOT NULL, room_id TEXT NOT NULL, thread_id TEXT, trigger_message_id TEXT, result_message_id TEXT, trigger_kind TEXT NOT NULL, mission_phase TEXT, mission_task_id TEXT, mission_task_revision INTEGER, mission_task_outcome TEXT, origin_actor_type TEXT NOT NULL, status TEXT NOT NULL, suppressed_no_reply INTEGER NOT NULL, prompt_preview TEXT NOT NULL, started_at TEXT, finished_at TEXT, duration_ms INTEGER, input_tokens INTEGER, output_tokens INTEGER, error_message TEXT, created_at TEXT NOT NULL);
                 CREATE TABLE mission_tasks (task_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, seq INTEGER NOT NULL, task_revision INTEGER NOT NULL, title TEXT NOT NULL, description TEXT NOT NULL, assignee_worker_id TEXT, status TEXT NOT NULL, result_message_id TEXT, completed_run_id TEXT, completed_by_worker_id TEXT, completed_adapter_kind TEXT, completed_model_id TEXT, completed_at TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
                 CREATE TABLE handoffs (handoff_id TEXT PRIMARY KEY, worker_id TEXT NOT NULL, from_generation INTEGER NOT NULL, to_generation INTEGER NOT NULL, trigger_kind TEXT NOT NULL, status TEXT NOT NULL, summary_rel_path TEXT NOT NULL, cowork_linked INTEGER NOT NULL, announced_at TEXT, error_message TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
                 CREATE TABLE locks (resource_name TEXT PRIMARY KEY, lease_id INTEGER NOT NULL, owner_worker_id TEXT NOT NULL, owner_connection_id TEXT, reason TEXT NOT NULL, ttl_sec INTEGER NOT NULL, acquired_at TEXT NOT NULL, expires_at TEXT NOT NULL, updated_at TEXT NOT NULL);
                 CREATE TABLE skills (slug TEXT PRIMARY KEY, name TEXT NOT NULL, description TEXT NOT NULL, file_rel_path TEXT NOT NULL, byte_size INTEGER NOT NULL, sha256 TEXT NOT NULL, updated_at TEXT NOT NULL);
                 CREATE TABLE worker_evaluations (eval_id TEXT PRIMARY KEY, target_kind TEXT NOT NULL, worker_id TEXT NOT NULL, room_id TEXT NOT NULL, thread_id TEXT, run_id TEXT, adapter_kind TEXT NOT NULL, model_id TEXT NOT NULL, score INTEGER NOT NULL, dimensions_json TEXT, comment TEXT NOT NULL, evaluator_human_id TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
                 CREATE TABLE pending_file_deletions (path_rel TEXT PRIMARY KEY, created_at TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0);
                 INSERT INTO rooms (room_id, name, created_at, updated_at) VALUES ('live-room', 'live-room', '2026-11-27T00:00:00Z', '2026-11-27T00:00:00Z');
                 INSERT INTO attachments (attachment_id, message_id, room_id, original_filename, stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at)
                     VALUES ('att-live', NULL, 'live-room', 'keep.txt', 'files/live-room/att-live', 'text/plain', 4, 'aa', 1, '2026-11-27T00:00:00Z');
                 INSERT INTO pending_file_deletions (path_rel, created_at, attempts) VALUES (NULL, '2026-11-27T00:00:00Z', 0);
                 INSERT INTO pending_file_deletions (path_rel, created_at, attempts) VALUES (X'FFFE', X'DEAD', 0);
                 INSERT INTO pending_file_deletions (path_rel, created_at, attempts) VALUES (CAST(X'FFFE' AS TEXT), CAST(X'C0AF' AS TEXT), 0);
                 INSERT INTO pending_file_deletions (path_rel, created_at, attempts) VALUES ('files/live-room/att-live', '2026-11-27T00:00:00Z', 0);
                 INSERT INTO pending_file_deletions (path_rel, created_at, attempts) VALUES ('files/live-room', '2026-11-27T00:00:00Z', 0);
                 INSERT INTO pending_file_deletions (path_rel, created_at, attempts) VALUES ('files/deleted-room/att-valid', '2026-11-27T00:00:00Z', 0);
                 INSERT INTO pending_file_deletions (path_rel, created_at, attempts) VALUES ('files/deleted-room', '2026-11-27T00:00:00Z', 0);",
            )
            .expect("create legacy v1 fixture");
        }

        let live_file = data_dir.files_dir().join("live-room").join("att-live");
        let deleted_file = data_dir.files_dir().join("deleted-room").join("att-valid");
        std::fs::create_dir_all(live_file.parent().expect("parent")).expect("mkdir live");
        std::fs::create_dir_all(deleted_file.parent().expect("parent")).expect("mkdir deleted");
        std::fs::write(&live_file, b"must-survive").expect("write live file");
        std::fs::write(&deleted_file, b"can-delete").expect("write deleted file");

        // Must open and upgrade cleanly with ZERO panic on CAST(X'FFFE' AS TEXT).
        let store = HubStore::open_file(&db_path).expect("upgrade legacy v1 store");

        let sweep = store
            .sweep_pending_file_deletions(&data_dir)
            .await
            .expect("sweep upgraded outbox");
        assert_eq!(sweep.removed, 2, "deleted-room file + dir swept");
        assert_eq!(sweep.failed, 0);
        assert_eq!(
            sweep.quarantined, 5,
            "NULL + BLOB + invalid-UTF8 TEXT + live-room file + live-room dir all quarantined"
        );
        assert!(
            live_file.exists(),
            "live room attachment MUST NOT be deleted"
        );
        assert!(!deleted_file.exists());
        assert!(!data_dir.files_dir().join("deleted-room").exists());

        // Also inject an invalid-UTF8 TEXT cell directly into live v3 pending_file_deletions and prove
        // sweep quarantines it without panicking and keeps the writer thread healthy (REQ-016 R4).
        let valid_file_2 = data_dir.files_dir().join("deleted-room-2").join("att-2");
        std::fs::create_dir_all(valid_file_2.parent().expect("parent")).expect("mkdir deleted 2");
        std::fs::write(&valid_file_2, b"clean-me").expect("write deleted 2");

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO pending_file_deletions (path_rel, job_id, target_kind, room_id, attachment_id, created_at)
                     VALUES ('files/bad-utf8-room', 'job-bad-utf8', 'room_dir', 'bad-utf8-room', NULL, CAST(X'FFFE' AS TEXT)),
                            ('files/deleted-room-2/att-2', 'job-good-2f', 'attachment_file', 'deleted-room-2', 'att-2', ?1),
                            ('files/deleted-room-2', 'job-good-2d', 'room_dir', 'deleted-room-2', NULL, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("insert invalid-utf8 created_at row");

        let sweep2 = store
            .sweep_pending_file_deletions(&data_dir)
            .await
            .expect("sweep with invalid-utf8 TEXT row must not panic");
        assert_eq!(sweep2.removed, 2);
        assert_eq!(sweep2.failed, 0);
        assert_eq!(sweep2.quarantined, 6);
        assert!(!valid_file_2.exists());

        // Verify persisted quarantined count in DB matches report exactly, and follow-up writes succeed.
        let db_quarantined: i64 = store
            .read(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM pending_file_deletions WHERE target_kind = 'quarantined'",
                    [],
                    |r| r.get(0),
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect("count quarantined");
        assert_eq!(db_quarantined, 6);

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO rooms (room_id, name, created_at, updated_at)
                     VALUES ('post-sweep-room', 'post-sweep-room', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("writer thread remains healthy after invalid-utf8 quarantine");

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn previous_v2_fixture_upgrades_via_v3_preserving_quarantined_rows_and_sweeping_valid_jobs()
     {
        let tmp_dir =
            std::env::temp_dir().join(format!("dot-nexus-prev-v2-test-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&tmp_dir);
        let db_path = data_dir.db_path();
        std::fs::create_dir_all(&tmp_dir).expect("create temp dir");

        // Build an authentic REQ-015 v2 DB: schema_migrations has (1, 2), and pending_file_deletions
        // has (path_rel, target_kind, room_id, attachment_id, created_at, attempts, last_error)
        // WITHOUT job_id / claim_token / lease_expires_at (REQ-016 R3).
        {
            let conn = Connection::open(&db_path).expect("open prev v2 db");
            conn.execute_batch(super::MIGRATION_V1_SQL)
                .expect("create base tables");
            conn.execute_batch(
                "DROP TRIGGER IF EXISTS trg_rooms_block_pending_deletion_reuse;
                 DROP TRIGGER IF EXISTS trg_attachments_block_pending_deletion_reuse;
                 DROP TABLE pending_file_deletions;
                 CREATE TABLE pending_file_deletions (
                     path_rel TEXT PRIMARY KEY NOT NULL,
                     target_kind TEXT NOT NULL CHECK (target_kind IN ('attachment_file', 'room_dir', 'quarantined')),
                     room_id TEXT NOT NULL,
                     attachment_id TEXT NULL,
                     created_at TEXT NOT NULL,
                     attempts INTEGER NOT NULL DEFAULT 0,
                     last_error TEXT NULL
                 );
                 INSERT INTO schema_migrations VALUES (1, '0001_initial_schema', '2026-11-27T00:00:00Z');
                 INSERT INTO schema_migrations VALUES (2, '0002_pk_outbox_and_message_hardening', '2026-11-27T00:00:01Z');
                 INSERT INTO pending_file_deletions VALUES
                     ('quarantined:legacy_rowid_1', 'quarantined', '', NULL, '2026-11-27T00:00:00Z', 3, 'legacy_null_path_rel'),
                     ('files/v2-deleted-room/att-9', 'attachment_file', 'v2-deleted-room', 'att-9', '2026-11-27T00:00:00Z', 1, NULL),
                     ('files/v2-deleted-room', 'room_dir', 'v2-deleted-room', NULL, '2026-11-27T00:00:00Z', 0, NULL);
                 INSERT INTO rooms (room_id, name, created_at, updated_at)
                     VALUES ('v2-room-to-delete', 'v2-room-to-delete', '2026-11-27T00:00:00Z', '2026-11-27T00:00:00Z');",
            )
            .expect("configure previous v2 schema");
        }

        let v2_file = data_dir.files_dir().join("v2-deleted-room").join("att-9");
        std::fs::create_dir_all(v2_file.parent().expect("parent")).expect("mkdir v2 room");
        std::fs::write(&v2_file, b"v2-payload").expect("write v2 file");

        // Reopen upgrades via v3 migration.
        {
            let store = HubStore::open_file(&db_path).expect("upgrade previous v2 DB via v3");

            let mig_count: i64 = store
                .read(|conn| {
                    conn.query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| r.get(0))
                        .map_err(super::map_sqlite_error)
                })
                .await
                .expect("migration count");
            assert_eq!(mig_count, 17);

            // Existing quarantined row metadata (attempts=3, last_error) must be preserved.
            let (q_attempts, q_err): (i64, String) = store
                .read(|conn| {
                    conn.query_row(
                        "SELECT attempts, last_error FROM pending_file_deletions
                         WHERE path_rel = 'quarantined:legacy_rowid_1'",
                        [],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .map_err(super::map_sqlite_error)
                })
                .await
                .expect("read preserved quarantined row");
            assert_eq!(q_attempts, 3);
            assert_eq!(q_err, "legacy_null_path_rel");

            // Sweep removes the valid v2 jobs while preserving the quarantined row.
            let report = store
                .sweep_pending_file_deletions(&data_dir)
                .await
                .expect("sweep upgraded v2 outbox");
            assert_eq!(report.removed, 2);
            assert_eq!(report.failed, 0);
            assert_eq!(report.quarantined, 1);
            assert!(!v2_file.exists());
            assert!(!data_dir.files_dir().join("v2-deleted-room").exists());

            // Room deletion works cleanly against the upgraded v3 outbox columns.
            let now = Utc.with_ymd_and_hms(2026, 11, 27, 13, 0, 0).unwrap();
            assert!(
                store
                    .delete_room("v2-room-to-delete", now)
                    .await
                    .expect("delete_room on upgraded v2 DB")
            );
            let report2 = store
                .sweep_pending_file_deletions(&data_dir)
                .await
                .expect("sweep deleted room");
            assert_eq!(report2.removed, 1);
            assert_eq!(report2.quarantined, 1);
        }

        // Re-opening again must be idempotent (still 4 migrations, no duplicate outbox rows).
        {
            let reopened = reopen_file_store_after_drop(&db_path);
            let (mig_count, row_count): (i64, i64) = reopened
                .read(|conn| {
                    let mc: i64 = conn
                        .query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| r.get(0))
                        .expect("mc");
                    let rc: i64 = conn
                        .query_row("SELECT COUNT(*) FROM pending_file_deletions", [], |r| {
                            r.get(0)
                        })
                        .expect("rc");
                    Ok((mc, rc))
                })
                .await
                .expect("verify idempotent reopen");
            assert_eq!(mig_count, 17);
            assert_eq!(row_count, 1, "only preserved quarantined row remains");
        }

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn pending_deletion_triggers_block_room_and_attachment_reuse_until_sweep_completes() {
        let tmp_dir =
            std::env::temp_dir().join(format!("dot-nexus-reuse-guard-test-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&tmp_dir);
        let store = HubStore::in_memory().expect("open store");
        seed_base_fixtures(&store).await;

        let t0 = Utc.with_ymd_and_hms(2026, 11, 27, 11, 0, 0).unwrap();
        let file_path = data_dir.files_dir().join("room-b").join("att-r2");
        std::fs::create_dir_all(file_path.parent().expect("parent")).expect("mkdir");
        std::fs::write(&file_path, b"old-room-b-data").expect("write old file");

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO attachments (attachment_id, message_id, room_id, original_filename, stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at)
                     VALUES ('att-r2', NULL, 'room-b', 'old.txt', 'files/room-b/att-r2', 'text/plain', 15, 'aa', 1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("seed attachment");

        // Delete room-b (enqueues actionable pending_file_deletions) and claim it (simulating paused I/O).
        assert!(
            store
                .delete_room("room-b", t0)
                .await
                .expect("delete room-b")
        );
        let claimed = store
            .claim_pending_file_deletions(t0)
            .await
            .expect("claim deletion");
        assert_eq!(claimed.jobs.len(), 2);

        // While deletion is pending/in-flight (even if lease later expires!), re-creating room-b is BLOCKED (REQ-016 R2).
        let recreate_err = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO rooms (room_id, name, created_at, updated_at)
                     VALUES ('room-b', 'room-b', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect_err("re-creating room-b while deletion outbox is active must fail");
        assert_eq!(recreate_err.code, ErrorCode::ErrValidation);

        // Once the sweep finishes (after lease expiry or normal completion) and removes the outbox rows...
        let sweep = store
            .sweep_pending_file_deletions_at(&data_dir, t0 + Duration::seconds(120))
            .await
            .expect("sweep after lease expiry");
        assert_eq!(sweep.removed, 2);
        assert!(!file_path.exists());

        // ...re-creating room-b and uploading a new attachment succeeds cleanly without any race!
        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO rooms (room_id, name, created_at, updated_at)
                     VALUES ('room-b', 'room-b', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO attachments (attachment_id, message_id, room_id, original_filename, stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at)
                     VALUES ('att-new', NULL, 'room-b', 'new.txt', 'files/room-b/att-new', 'text/plain', 5, 'bb', 1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("re-creating room-b after sweep completes must succeed");

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn concurrent_sweeps_respect_leases_and_job_id_prevents_rowid_reuse_clobbering() {
        let store = HubStore::in_memory().expect("open store");
        let t0 = Utc.with_ymd_and_hms(2026, 11, 27, 11, 0, 0).unwrap();

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO pending_file_deletions (path_rel, job_id, target_kind, room_id, attachment_id, created_at)
                     VALUES ('files/old-room', 'job-1', 'room_dir', 'old-room', NULL, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("insert job 1");

        let batch_a = store
            .claim_pending_file_deletions(t0)
            .await
            .expect("claim A");
        assert_eq!(batch_a.jobs.len(), 1);
        assert_eq!(batch_a.jobs[0].job_id, "job-1");

        let batch_b = store
            .claim_pending_file_deletions(t0 + Duration::seconds(10))
            .await
            .expect("claim B");
        assert_eq!(batch_b.jobs.len(), 0);

        let (removed, failed) = store
            .finish_claimed_deletions(
                batch_a.claim_token.clone(),
                vec!["job-1".to_owned()],
                vec![],
            )
            .await
            .expect("finish A");
        assert_eq!((removed, failed), (1, 0));

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO pending_file_deletions (path_rel, job_id, target_kind, room_id, attachment_id, created_at)
                     VALUES ('files/new-room', 'job-2', 'room_dir', 'new-room', NULL, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("insert job 2");

        let (stale_removed, stale_failed) = store
            .finish_claimed_deletions(
                batch_a.claim_token,
                vec!["job-1".to_owned()],
                vec![("job-2".to_owned(), "stale_error".to_owned())],
            )
            .await
            .expect("replay stale finish");
        assert_eq!((stale_removed, stale_failed), (0, 0));

        let (still_present, attempts): (bool, i64) = store
            .read(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pending_file_deletions WHERE job_id = 'job-2'),
                            COALESCE((SELECT attempts FROM pending_file_deletions WHERE job_id = 'job-2'), -1)",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect("verify job-2 untouched");
        assert!(still_present);
        assert_eq!(attempts, 0);
    }

    #[tokio::test]
    async fn read_enforces_query_only_on_both_in_memory_and_file_backends() {
        let tmp_dir =
            std::env::temp_dir().join(format!("dot-nexus-readonly-test-{}", new_uuid_v7()));
        let db_path = NexusDataDir::new(&tmp_dir).db_path();

        let mem_store = HubStore::in_memory().expect("open in-memory");
        let file_store = HubStore::open_file(&db_path).expect("open file");

        for (label, store) in [("in_memory", mem_store), ("file", file_store)] {
            let count: i64 = store
                .read(|conn| {
                    conn.query_row("SELECT COUNT(*) FROM rooms", [], |r| r.get(0))
                        .map_err(super::map_sqlite_error)
                })
                .await
                .expect("read query succeeds");
            assert_eq!(count, 1, "{label}: initial #general room");

            let write_inside_read = store
                .read(|conn| {
                    conn.execute(
                        "INSERT INTO rooms (room_id, name, created_at, updated_at)
                         VALUES ('sneaky', 'sneaky', '2026-11-27T00:00:00Z', '2026-11-27T00:00:00Z')",
                        [],
                    )
                    .map_err(super::map_sqlite_error)
                })
                .await;
            assert!(
                write_inside_read.is_err(),
                "{label}: write inside read() must be rejected"
            );

            store
                .write(|tx| {
                    tx.execute(
                        "INSERT INTO rooms (room_id, name, created_at, updated_at)
                         VALUES ('after-read', 'after-read', ?1, ?1)",
                        params![TS],
                    )
                    .map_err(super::map_sqlite_error)?;
                    Ok(())
                })
                .await
                .expect("subsequent write after rejected read must succeed");
        }

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn enforces_schema_check_constraints_and_partial_unique_indexes() {
        let store = HubStore::in_memory().expect("open store");
        seed_base_fixtures(&store).await;

        let bad_mission_null = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO threads (thread_id, room_id, kind, status, max_turns, created_by, created_at, updated_at)
                     VALUES ('th-bad-null', 'general', 'mission', 'planning', NULL, 'admin', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(bad_mission_null.is_err());

        let bad_mission_two = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO threads (thread_id, room_id, kind, status, max_turns, created_by, created_at, updated_at)
                     VALUES ('th-bad-2', 'general', 'mission', 'planning', 2, 'admin', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(bad_mission_two.is_err());

        let bad_debate_turns = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO threads (thread_id, room_id, kind, status, max_turns, created_by, created_at, updated_at)
                     VALUES ('th-bad-deb', 'general', 'debate', 'planning', 10, 'admin', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(bad_debate_turns.is_err());

        let bad_approval = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO threads (thread_id, room_id, kind, status, max_turns, approved_plan_version, created_by, created_at, updated_at)
                     VALUES ('th-bad-app', 'general', 'mission', 'executing', 10, 1, 'admin', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(bad_approval.is_err());

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO threads (thread_id, room_id, kind, status, max_turns, created_by, created_at, updated_at)
                     VALUES ('th-ok', 'general', 'mission', 'executing', 10, 'admin', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect("valid mission thread");

        let bad_fanout = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO messages (message_id, room_id, sender_type, sender_id, body_md, auto_fanout_used, created_at)
                     VALUES ('msg-fanout', 'general', 'worker', '@w1', 'hi', 5, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(bad_fanout.is_err());

        let bad_running_outcome = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO worker_runs (run_id, worker_id, generation, adapter_kind, model_id, room_id, thread_id, trigger_kind, mission_phase, mission_task_id, mission_task_revision, mission_task_outcome, origin_actor_type, status, created_at)
                     VALUES ('run-bad-out', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'th-ok', 'mission', 'executing', 'task-1', 1, 'done', 'orchestrator', 'running', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(bad_running_outcome.is_err());

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO worker_runs (run_id, worker_id, generation, adapter_kind, model_id, room_id, thread_id, trigger_kind, mission_phase, mission_task_id, mission_task_revision, mission_task_outcome, origin_actor_type, status, created_at)
                     VALUES ('run-ok', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'th-ok', 'mission', 'executing', 'task-1', 1, 'done', 'orchestrator', 'succeeded', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect("valid succeeded mission run");

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO worker_runs (run_id, worker_id, generation, adapter_kind, model_id, room_id, trigger_message_id, trigger_kind, origin_actor_type, status, created_at)
                     VALUES ('run-amb-1', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'msg-trig-1', 'ambient', 'human', 'queued', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect("first ambient run");

        let dup_ambient = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO worker_runs (run_id, worker_id, generation, adapter_kind, model_id, room_id, trigger_message_id, trigger_kind, origin_actor_type, status, created_at)
                     VALUES ('run-amb-2', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'msg-trig-1', 'ambient', 'human', 'queued', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(dup_ambient.is_err());

        let bad_partial_snapshot = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO mission_tasks (task_id, thread_id, seq, title, status, completed_by_worker_id, completed_at, created_at, updated_at)
                     VALUES ('mt-bad', 'th-ok', 1, 'Bad', 'done', 'w1', ?1, ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(bad_partial_snapshot.is_err());

        let cross_room_attachment = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO attachments (attachment_id, message_id, room_id, original_filename, stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at)
                     VALUES ('att-x', NULL, 'room-b', 'x.txt', 'files/general/att-x', 'text/plain', 1, '00', 1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(cross_room_attachment.is_err());
    }

    #[tokio::test]
    async fn triggers_and_composite_fks_block_cross_room_and_message_mutations() {
        let store = HubStore::in_memory().expect("open store");
        seed_base_fixtures(&store).await;

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO messages (message_id, room_id, thread_id, sender_type, sender_id, kind, body_md, created_at)
                     VALUES ('msg-room-b', 'room-b', NULL, 'human', 'admin', 'mission_root', 'root in B', ?1),
                            ('msg-root-g', 'general', NULL, 'human', 'admin', 'mission_root', 'root in G', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO threads (thread_id, room_id, root_message_id, kind, status, max_turns, created_by, created_at, updated_at)
                     VALUES ('th-general', 'general', 'msg-root-g', 'mission', 'executing', 10, 'admin', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO messages (message_id, room_id, thread_id, sender_type, sender_id, kind, body_md, created_at)
                     VALUES ('msg-conc-g', 'general', 'th-general', 'worker', '@w1', 'conclusion', 'final answer', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "UPDATE threads SET conclusion_message_id = 'msg-conc-g' WHERE thread_id = 'th-general'",
                    [],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("seed messages and thread");

        let cross_root = store
            .write(|tx| {
                tx.execute(
                    "UPDATE threads SET root_message_id = 'msg-room-b' WHERE thread_id = 'th-general'",
                    [],
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect_err("cross-room root must be rejected");
        assert_eq!(cross_root.code, ErrorCode::ErrCrossRoomReference);

        let cross_msg = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO messages (message_id, room_id, thread_id, sender_type, sender_id, body_md, created_at)
                     VALUES ('msg-cross', 'room-b', 'th-general', 'human', 'admin', 'cross', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(cross_msg.is_err());

        let mutate_root_room = store
            .write(|tx| {
                tx.execute(
                    "UPDATE messages SET room_id = 'room-b' WHERE message_id = 'msg-root-g'",
                    [],
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect_err("moving root message to another room must fail");
        assert_eq!(mutate_root_room.code, ErrorCode::ErrCrossRoomReference);

        let mutate_root_thread = store
            .write(|tx| {
                tx.execute(
                    "UPDATE messages SET thread_id = 'th-general' WHERE message_id = 'msg-root-g'",
                    [],
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect_err("assigning thread_id to root message must fail");
        assert_eq!(mutate_root_thread.code, ErrorCode::ErrCrossRoomReference);

        let mutate_conc_kind = store
            .write(|tx| {
                tx.execute(
                    "UPDATE messages SET kind = 'text' WHERE message_id = 'msg-conc-g'",
                    [],
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect_err("changing conclusion message kind must fail");
        assert_eq!(mutate_conc_kind.code, ErrorCode::ErrCrossRoomReference);

        let mutate_conc_thread = store
            .write(|tx| {
                tx.execute(
                    "UPDATE messages SET thread_id = NULL WHERE message_id = 'msg-conc-g'",
                    [],
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect_err("detaching conclusion message from thread must fail");
        assert_eq!(mutate_conc_thread.code, ErrorCode::ErrCrossRoomReference);
    }

    #[tokio::test]
    async fn outbox_sweep_blocks_link_escape_and_preserves_adjacent_room_and_external_files() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-escape-test-{}", new_uuid_v7()));
        let nexus_root = base_tmp.join("nexus");
        let outside_dir = base_tmp.join("outside_secret");
        let data_dir = NexusDataDir::new(&nexus_root);
        let store = HubStore::in_memory().expect("open store");

        std::fs::create_dir_all(data_dir.files_dir().join("room-safe")).expect("create safe room");
        std::fs::create_dir_all(&outside_dir).expect("create outside dir");

        let safe_file = data_dir.files_dir().join("room-safe").join("keep.txt");
        let outside_sentinel = outside_dir.join("sentinel.txt");
        std::fs::write(&safe_file, b"keep-adjacent").expect("write adjacent room file");
        std::fs::write(&outside_sentinel, b"do-not-delete").expect("write outside sentinel");

        let link_room_dir = data_dir.files_dir().join("room-link");
        #[cfg(windows)]
        {
            let status = std::process::Command::new("cmd")
                .args([
                    "/C",
                    "mklink",
                    "/J",
                    &link_room_dir.to_string_lossy(),
                    &outside_dir.to_string_lossy(),
                ])
                .status()
                .expect("run mklink /J");
            assert!(status.success(), "mklink /J must succeed in temp dir");
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&outside_dir, &link_room_dir).expect("create symlink");
        }

        let valid_file = data_dir.files_dir().join("room-ok").join("att-ok");
        std::fs::create_dir_all(valid_file.parent().expect("parent")).expect("create room-ok");
        std::fs::write(&valid_file, b"removable").expect("write valid file");

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO pending_file_deletions (path_rel, job_id, target_kind, room_id, attachment_id, created_at)
                     VALUES ('files/room-link/sentinel.txt', 'j-link-f', 'attachment_file', 'room-link', 'sentinel.txt', ?1),
                            ('files/room-link', 'j-link-d', 'room_dir', 'room-link', NULL, ?1),
                            ('files/room-ok/att-ok', 'j-ok-f', 'attachment_file', 'room-ok', 'att-ok', ?1),
                            ('files/room-ok', 'j-ok-d', 'room_dir', 'room-ok', NULL, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("insert outbox entries");

        let mismatched = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO pending_file_deletions (path_rel, job_id, target_kind, room_id, attachment_id, created_at)
                     VALUES ('files/room-safe/keep.txt', 'j-bad', 'attachment_file', 'room-other', 'keep.txt', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(mismatched.is_err());

        let report = store
            .sweep_pending_file_deletions(&data_dir)
            .await
            .expect("sweep outbox");
        assert_eq!(report.removed, 2, "room-ok file + dir must be removed");
        assert_eq!(report.failed, 2, "room-link file + dir must be refused");
        assert!(
            outside_sentinel.exists(),
            "external sentinel behind link must remain untouched"
        );
        assert!(
            safe_file.exists(),
            "adjacent room file must remain untouched"
        );
        assert!(!valid_file.exists());
        assert!(!data_dir.files_dir().join("room-ok").exists());

        #[cfg(windows)]
        let _ = std::fs::remove_dir(&link_room_dir);
        #[cfg(unix)]
        let _ = std::fs::remove_file(&link_room_dir);
        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[tokio::test]
    async fn composite_fk_deletion_transactions_and_outbox_sweep_work_cleanly() {
        let tmp_dir = std::env::temp_dir().join(format!("dot-nexus-sweep-test-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&tmp_dir);
        let store = HubStore::in_memory().expect("open store");
        seed_base_fixtures(&store).await;

        let now = Utc.with_ymd_and_hms(2026, 11, 27, 10, 0, 0).unwrap();

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO messages (message_id, room_id, thread_id, sender_type, sender_id, kind, body_md, created_at)
                     VALUES ('m-root', 'room-b', NULL, 'human', 'admin', 'mission_root', 'start', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO threads (thread_id, room_id, root_message_id, kind, status, max_turns, created_by, created_at, updated_at)
                     VALUES ('th-b', 'room-b', 'm-root', 'mission', 'completed', 10, 'admin', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO messages (message_id, room_id, thread_id, sender_type, sender_id, kind, body_md, created_at)
                     VALUES ('m-conc', 'room-b', 'th-b', 'worker', '@w1', 'conclusion', 'done', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "UPDATE threads SET conclusion_message_id = 'm-conc' WHERE thread_id = 'th-b'",
                    [],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO attachments (attachment_id, message_id, room_id, original_filename, stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at)
                     VALUES ('att-1', 'm-conc', 'room-b', 'report.txt', 'files/room-b/att-1', 'text/plain', 5, 'abc', 1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO worker_runs (run_id, worker_id, generation, adapter_kind, model_id, room_id, thread_id, trigger_kind, mission_phase, mission_task_id, mission_task_revision, mission_task_outcome, origin_actor_type, status, created_at)
                     VALUES ('run-b1', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'room-b', 'th-b', 'mission', 'executing', 'mt-b1', 1, 'done', 'orchestrator', 'succeeded', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO mission_tasks (task_id, thread_id, seq, title, status, completed_run_id, completed_by_worker_id, completed_adapter_kind, completed_model_id, completed_at, created_at, updated_at)
                     VALUES ('mt-b1', 'th-b', 1, 'Task 1', 'done', 'run-b1', 'w1', 'claude_code', 'claude-sonnet-4-6', ?1, ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO worker_evaluations (eval_id, target_kind, worker_id, room_id, thread_id, run_id, adapter_kind, model_id, score, evaluator_human_id, created_at, updated_at)
                     VALUES ('ev-th', 'thread', 'w1', 'room-b', 'th-b', NULL, 'claude_code', 'claude-sonnet-4-6', 5, 'admin', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO worker_evaluations (eval_id, target_kind, worker_id, room_id, thread_id, run_id, adapter_kind, model_id, score, evaluator_human_id, created_at, updated_at)
                     VALUES ('ev-run', 'run', 'w1', 'room-b', NULL, 'run-b1', 'claude_code', 'claude-sonnet-4-6', 4, 'admin', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("seed room-b graph");

        let file_path = data_dir
            .resolve_under_files("files/room-b/att-1")
            .expect("resolve attachment path");
        std::fs::create_dir_all(file_path.parent().expect("parent")).expect("create files dir");
        std::fs::write(&file_path, b"hello").expect("write dummy attachment");

        assert!(store.delete_thread("th-b").await.expect("delete thread"));
        let (att_msg_is_null, run_th_is_null, eval_count): (bool, bool, i64) = store
            .read(|conn| {
                let att_null: bool = conn
                    .query_row(
                        "SELECT message_id IS NULL FROM attachments WHERE attachment_id = 'att-1'",
                        [],
                        |r| r.get(0),
                    )
                    .expect("att check");
                let run_null: bool = conn
                    .query_row(
                        "SELECT thread_id IS NULL FROM worker_runs WHERE run_id = 'run-b1'",
                        [],
                        |r| r.get(0),
                    )
                    .expect("run check");
                let ev_cnt: i64 = conn
                    .query_row("SELECT COUNT(*) FROM worker_evaluations", [], |r| r.get(0))
                    .expect("eval count");
                Ok((att_null, run_null, ev_cnt))
            })
            .await
            .expect("verify thread delete");
        assert!(att_msg_is_null);
        assert!(run_th_is_null);
        assert_eq!(eval_count, 1);

        assert!(store.delete_room("room-b", now).await.expect("delete room"));
        assert!(
            file_path.exists(),
            "file must remain on disk until post-commit sweep"
        );

        let sweep = store
            .sweep_pending_file_deletions(&data_dir)
            .await
            .expect("sweep outbox");
        assert_eq!(sweep.removed, 2);
        assert_eq!(sweep.failed, 0);
        assert_eq!(sweep.quarantined, 0);
        assert!(!file_path.exists());
        assert!(!data_dir.files_dir().join("room-b").exists());

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO threads (thread_id, room_id, kind, status, max_turns, created_by, created_at, updated_at)
                     VALUES ('th-g', 'general', 'mission', 'completed', 10, 'admin', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO worker_runs (run_id, worker_id, generation, adapter_kind, model_id, room_id, thread_id, trigger_kind, mission_phase, mission_task_id, mission_task_revision, mission_task_outcome, origin_actor_type, status, created_at)
                     VALUES ('run-g1', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'th-g', 'mission', 'executing', 'mt-g1', 1, 'done', 'orchestrator', 'succeeded', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO mission_tasks (task_id, thread_id, seq, title, status, completed_run_id, completed_by_worker_id, completed_adapter_kind, completed_model_id, completed_at, created_at, updated_at)
                     VALUES ('mt-g1', 'th-g', 1, 'Preserved snapshot', 'done', 'run-g1', 'w1', 'claude_code', 'claude-sonnet-4-6', ?1, ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("seed worker snapshot");

        assert!(store.delete_worker("w1").await.expect("delete worker"));
        let (run_id_null, by_worker, model_id): (bool, Option<String>, Option<String>) = store
            .read(|conn| {
                conn.query_row(
                    "SELECT completed_run_id IS NULL, completed_by_worker_id, completed_model_id
                     FROM mission_tasks WHERE task_id = 'mt-g1'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect("check preserved mission snapshot");
        assert!(run_id_null);
        assert_eq!(by_worker.as_deref(), Some("w1"));
        assert_eq!(model_id.as_deref(), Some("claude-sonnet-4-6"));

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn boot_recovery_uses_exact_literal_err_hub_restarted_prefix_and_preserves_budgets() {
        let store = HubStore::in_memory().expect("open store");
        seed_base_fixtures(&store).await;

        let boot_time = Utc.with_ymd_and_hms(2026, 11, 27, 12, 0, 0).unwrap();
        let expired_ts = format_utc_ts(boot_time - Duration::seconds(60));
        let active_ts = format_utc_ts(boot_time + Duration::seconds(300));

        store
            .write(move |tx| {
                tx.execute(
                    "UPDATE rooms SET auto_turn_count = 3 WHERE room_id = 'general'",
                    [],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "UPDATE workers SET status = 'busy', connection_id = 'conn-old' WHERE worker_id = 'w1'",
                    [],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO worker_runs (run_id, worker_id, generation, adapter_kind, model_id, room_id, trigger_kind, origin_actor_type, status, error_message, created_at)
                     VALUES ('run-q', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'mention', 'human', 'queued', NULL, ?1),
                            ('run-r', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'ambient', 'human', 'running', 'prior diagnostic note', ?1),
                            ('run-like-trap', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'mention', 'human', 'running', 'ERRXHUBXRESTARTED: lookalike', ?1),
                            ('run-lower-trap', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'mention', 'human', 'running', 'err_hub_restarted: lowercase', ?1),
                            ('run-already', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'mention', 'human', 'running', 'ERR_HUB_RESTARTED: already tagged', ?1),
                            ('run-s', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'mention', 'human', 'succeeded', NULL, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO locks (resource_name, lease_id, owner_worker_id, ttl_sec, acquired_at, expires_at, updated_at)
                     VALUES ('expired-res', 1, 'w1', 60, ?1, ?2, ?1),
                            ('active-res', 2, 'w1', 300, ?1, ?3, ?1)",
                    params![TS, expired_ts, active_ts],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO lock_waiters (resource_name, worker_id, connection_id, requested_ttl_sec, enqueued_at, expires_at)
                     VALUES ('active-res', 'w1', 'conn-old', 300, ?1, ?2)",
                    params![TS, active_ts],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("seed dirty restart state");

        let report = store
            .recover_on_boot(boot_time)
            .await
            .expect("recover on boot");
        assert_eq!(report.cancelled_runs, 5);
        assert_eq!(report.offlined_workers, 1);
        assert_eq!(report.cleared_waiters, 1);
        assert_eq!(report.expired_locks, 1);

        let fetch_err = |id: &'static str| {
            let store_clone = store.clone();
            async move {
                store_clone
                    .read(move |conn| {
                        conn.query_row(
                            "SELECT error_message FROM worker_runs WHERE run_id = ?1",
                            params![id],
                            |r| r.get::<_, Option<String>>(0),
                        )
                        .map_err(super::map_sqlite_error)
                    })
                    .await
                    .expect("fetch error_message")
            }
        };

        assert_eq!(
            fetch_err("run-q").await.as_deref(),
            Some("ERR_HUB_RESTARTED")
        );
        assert_eq!(
            fetch_err("run-r").await.as_deref(),
            Some("ERR_HUB_RESTARTED: prior diagnostic note")
        );
        assert_eq!(
            fetch_err("run-like-trap").await.as_deref(),
            Some("ERR_HUB_RESTARTED: ERRXHUBXRESTARTED: lookalike")
        );
        assert_eq!(
            fetch_err("run-lower-trap").await.as_deref(),
            Some("ERR_HUB_RESTARTED: err_hub_restarted: lowercase")
        );
        assert_eq!(
            fetch_err("run-already").await.as_deref(),
            Some("ERR_HUB_RESTARTED: already tagged")
        );

        let (succeeded_count, active_lock_count, auto_turn_count): (i64, i64, i64) = store
            .read(|conn| {
                let sc: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM worker_runs WHERE status = 'succeeded'",
                        [],
                        |r| r.get(0),
                    )
                    .expect("succeeded count");
                let lc: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM locks WHERE resource_name = 'active-res'",
                        [],
                        |r| r.get(0),
                    )
                    .expect("active lock count");
                let turns: i64 = conn
                    .query_row(
                        "SELECT auto_turn_count FROM rooms WHERE room_id = 'general'",
                        [],
                        |r| r.get(0),
                    )
                    .expect("auto_turn_count");
                Ok((sc, lc, turns))
            })
            .await
            .expect("verify post-boot state");
        assert_eq!(succeeded_count, 1);
        assert_eq!(active_lock_count, 1);
        assert_eq!(auto_turn_count, 3, "monotonic budget must not be refunded");
    }

    #[tokio::test]
    async fn delete_message_and_full_room_graph_deletion_satisfy_restrict_fks() {
        let store = HubStore::in_memory().expect("open store");
        seed_base_fixtures(&store).await;
        let now = Utc.with_ymd_and_hms(2026, 11, 27, 10, 30, 0).unwrap();

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO room_ambient_workers (room_id, worker_id, updated_by_human_id, updated_at)
                     VALUES ('room-b', 'w1', 'admin', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO messages (message_id, room_id, thread_id, sender_type, sender_id, kind, body_md, created_at)
                     VALUES ('m-single', 'general', NULL, 'human', 'admin', 'text', 'single', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO attachments (attachment_id, message_id, room_id, original_filename, stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at)
                     VALUES ('att-single', 'm-single', 'general', 'a.txt', 'files/general/att-single', 'text/plain', 1, '00', 1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO threads (thread_id, room_id, kind, status, max_turns, created_by, created_at, updated_at)
                     VALUES ('th-full', 'room-b', 'mission', 'completed', 10, 'admin', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO worker_runs (run_id, worker_id, generation, adapter_kind, model_id, room_id, thread_id, trigger_kind, mission_phase, mission_task_id, mission_task_revision, mission_task_outcome, origin_actor_type, status, created_at)
                     VALUES ('run-full', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'room-b', 'th-full', 'mission', 'executing', 'mt-full', 1, 'done', 'orchestrator', 'succeeded', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO mission_tasks (task_id, thread_id, seq, title, status, completed_run_id, completed_by_worker_id, completed_adapter_kind, completed_model_id, completed_at, created_at, updated_at)
                     VALUES ('mt-full', 'th-full', 1, 'Full Task', 'done', 'run-full', 'w1', 'claude_code', 'claude-sonnet-4-6', ?1, ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("seed full graph");

        assert!(
            store
                .delete_message("m-single")
                .await
                .expect("delete message")
        );
        let att_detached: bool = store
            .read(|conn| {
                conn.query_row(
                    "SELECT message_id IS NULL FROM attachments WHERE attachment_id = 'att-single'",
                    [],
                    |r| r.get(0),
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect("check detached attachment");
        assert!(att_detached);

        assert!(
            store
                .delete_room("room-b", now)
                .await
                .expect("delete full room")
        );
        assert!(
            !store
                .delete_room("room-b", now)
                .await
                .expect("repeat delete room")
        );
    }

    #[tokio::test]
    async fn single_writer_serializes_concurrent_lease_id_allocations() {
        let store = HubStore::in_memory().expect("open store");
        let mut handles = Vec::new();

        for _ in 0..16 {
            let store_clone = store.clone();
            handles.push(tokio::spawn(async move {
                store_clone
                    .write(|tx| {
                        let lease_id: i64 = tx
                            .query_row(
                                "SELECT next_lease_id FROM hub_state WHERE id = 1",
                                [],
                                |r| r.get(0),
                            )
                            .map_err(super::map_sqlite_error)?;
                        tx.execute(
                            "UPDATE hub_state SET next_lease_id = ?1 WHERE id = 1",
                            params![lease_id + 1],
                        )
                        .map_err(super::map_sqlite_error)?;
                        Ok(lease_id)
                    })
                    .await
            }));
        }

        let mut allocated = Vec::with_capacity(16);
        for handle in handles {
            allocated.push(handle.await.expect("task join").expect("tx succeeded"));
        }
        allocated.sort_unstable();
        assert_eq!(allocated, (1..=16).collect::<Vec<i64>>());
    }

    #[tokio::test]
    async fn single_attachment_outbox_sweeps_inside_live_room_and_serializes_concurrent_sweeps() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-live-att-sweep-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&base_tmp);
        let store = HubStore::open_file(data_dir.db_path()).expect("open file-backed store");
        seed_base_fixtures(&store).await;
        let t0 = Utc.with_ymd_and_hms(2026, 11, 27, 13, 0, 0).unwrap();

        let general_dir = data_dir.files_dir().join("general");
        std::fs::create_dir_all(&general_dir).expect("create general dir");
        let old_file = general_dir.join("att-old");
        let new_file = general_dir.join("att-new");
        std::fs::write(&old_file, b"old-attachment").expect("write old file");
        std::fs::write(&new_file, b"new-attachment").expect("write new file");

        // Enqueue a single attachment deletion inside live room `#general`.
        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO pending_file_deletions
                        (path_rel, job_id, target_kind, room_id, attachment_id, created_at)
                     VALUES ('files/general/att-old', ?1, 'attachment_file', 'general', 'att-old', ?2)",
                    params![new_uuid_v7(), TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("enqueue single attachment deletion");

        // Reusing the exact pending attachment path must be blocked by the trigger.
        let reuse_err = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO attachments (attachment_id, message_id, room_id, original_filename, stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at)
                     VALUES ('att-old', NULL, 'general', 'old.txt', 'files/general/att-old', 'text/plain', 3, 'aa', 1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect_err("reusing pending attachment path must fail");
        assert_eq!(reuse_err.code, ErrorCode::ErrValidation);

        // Uploading a distinct new attachment in the same live room MUST succeed.
        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO attachments (attachment_id, message_id, room_id, original_filename, stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at)
                     VALUES ('att-new', NULL, 'general', 'new.txt', 'files/general/att-new', 'text/plain', 3, 'bb', 1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("distinct attachment in live room must be allowed");

        // Concurrent sweeps serialize via `sweep_mutex` and delete only `att-old` while keeping `#general` and `att-new`.
        let (r1, r2) = tokio::join!(
            store.sweep_pending_file_deletions_at(&data_dir, t0),
            store.sweep_pending_file_deletions_at(&data_dir, t0),
        );
        let r1 = r1.expect("sweep 1");
        let r2 = r2.expect("sweep 2");
        assert_eq!(r1.removed + r2.removed, 1);
        assert_eq!(r1.failed + r2.failed, 0);
        assert_eq!(r1.quarantined, 0);
        assert_eq!(r2.quarantined, 0);
        assert!(
            !old_file.exists(),
            "deleted attachment file must be removed"
        );
        assert!(
            new_file.exists(),
            "live sibling attachment must stay intact"
        );

        drop(store);
        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[tokio::test]
    async fn cancelled_sweep_and_aliased_path_serialize_until_io_and_commit_finish() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-cancel-sweep-{}", new_uuid_v7()));
        let real_nexus = base_tmp.join("real").join("nexus");
        let real_sub = real_nexus.join("sub");
        let alias_parent = base_tmp.join("alias");
        std::fs::create_dir_all(&real_sub).expect("create real/nexus/sub");
        std::fs::create_dir_all(&alias_parent).expect("create alias parent");

        // Build an OS-level aliased path that resolves to `real_nexus`:
        // - POSIX: symlink to `real_nexus/sub` followed by `..` (must NOT be lexically folded!).
        // - Windows: NTFS junction to `real_nexus`.
        #[cfg(unix)]
        let alias_root = {
            let link_to_sub = alias_parent.join("link_to_sub");
            std::os::unix::fs::symlink(&real_sub, &link_to_sub).expect("create symlink to sub");
            link_to_sub.join("..")
        };
        #[cfg(windows)]
        let alias_root = {
            let link_root = alias_parent.join("link_root");
            let status = std::process::Command::new("cmd")
                .args([
                    "/C",
                    "mklink",
                    "/J",
                    &link_root.to_string_lossy(),
                    &real_nexus.to_string_lossy(),
                ])
                .status()
                .expect("run mklink /J");
            assert!(status.success(), "mklink /J must succeed");
            link_root
        };

        let (real_key, real_canon) =
            super::resolve_data_dir_for_sweep(&real_nexus).expect("resolve real_nexus");
        let (alias_key, alias_canon) =
            super::resolve_data_dir_for_sweep(&alias_root).expect("resolve alias_root");
        assert_eq!(
            real_key, alias_key,
            "aliased path and canonical path must resolve to the exact same sweep lock key"
        );
        assert_eq!(real_canon, alias_canon);

        let data_dir = NexusDataDir::new(&real_nexus);
        let alias_data_dir = NexusDataDir::new(&alias_root);
        let store1 = HubStore::open_file(data_dir.db_path()).expect("open store1");

        // Second open on the same data directory (direct or aliased) must be excluded by OS lock.
        let dup_err = HubStore::open_file(data_dir.db_path())
            .expect_err("duplicate HubStore::open_file on same dir must fail");
        assert_eq!(dup_err.code, ErrorCode::ErrInternal);
        let dup_alias_err = HubStore::open_file(alias_data_dir.db_path())
            .expect_err("duplicate HubStore::open_file via aliased path must fail");
        assert_eq!(dup_alias_err.code, ErrorCode::ErrInternal);

        seed_base_fixtures(&store1).await;

        let t0 = Utc.with_ymd_and_hms(2026, 11, 27, 14, 0, 0).unwrap();
        let t_after_lease = t0 + chrono::Duration::seconds(120);

        let room_dir = data_dir.files_dir().join("room-b");
        std::fs::create_dir_all(&room_dir).expect("create room-b dir");
        let old_att = room_dir.join("att-cancel");
        std::fs::write(&old_att, b"old-payload").expect("write old attachment");

        store1
            .write(|tx| {
                tx.execute(
                    "INSERT INTO attachments (attachment_id, message_id, room_id, original_filename, stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at)
                     VALUES ('att-cancel', NULL, 'room-b', 'old.txt', 'files/room-b/att-cancel', 'text/plain', 11, 'aa', 1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("insert attachment");
        assert!(
            store1
                .delete_room("room-b", t0)
                .await
                .expect("delete room-b")
        );

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();

        // Start sweep #1 using `data_dir` and pause deterministically on the OS sweep thread.
        let s1 = store1.clone();
        let dir1 = data_dir.clone();
        let cancelled_caller = tokio::spawn(async move {
            s1.sweep_pending_file_deletions_owned(
                &dir1,
                t0,
                Some(Box::new(move || {
                    let _ = entered_tx.send(());
                    let _ = release_rx.recv();
                })),
            )
            .await
        });

        entered_rx
            .await
            .expect("sweep #1 must enter blocking disk I/O phase");

        // Cancel/abort caller #1 while its OS sweep thread is still in flight.
        cancelled_caller.abort();
        let join_err = cancelled_caller
            .await
            .expect_err("caller future must be cancelled");
        assert!(join_err.is_cancelled());

        // Start retry sweep #2 via the ALIASED path well past lease expiry.
        let s2 = store1.clone();
        let dir2 = alias_data_dir.clone();
        let mut retry_handle = tokio::spawn(async move {
            s2.sweep_pending_file_deletions_at(&dir2, t_after_lease)
                .await
        });

        // While sweep #1's OS thread has not finished disk I/O, sweep #2 via alias path must stay
        // blocked on the shared canonical lock and room reuse in DB must remain blocked.
        let timed_out =
            tokio::time::timeout(std::time::Duration::from_millis(80), &mut retry_handle).await;
        assert!(
            timed_out.is_err(),
            "retry sweep via aliased path must stay blocked until cancelled sweep I/O finishes"
        );

        let reuse_err = store1
            .write(|tx| {
                tx.execute(
                    "INSERT INTO rooms (room_id, name, created_at, updated_at) VALUES ('room-b', 'Reused Too Early', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect_err("room reuse must stay blocked while cancelled sweep I/O is still active");
        assert_eq!(reuse_err.code, ErrorCode::ErrValidation);

        // Release sweep #1's disk I/O; it finishes deletion & DB commit, unblocking sweep #2.
        release_tx.send(()).expect("release blocking disk I/O");

        let retry_report = retry_handle
            .await
            .expect("retry task join")
            .expect("retry sweep ok");
        assert_eq!(
            retry_report.removed, 0,
            "sweep #1 OS thread already committed and cleared outbox rows"
        );
        assert_eq!(retry_report.failed, 0);
        assert!(!old_att.exists());
        assert!(!room_dir.exists());

        // Now recreating `room-b` and writing a brand-new file succeeds cleanly.
        store1
            .write(|tx| {
                tx.execute(
                    "INSERT INTO rooms (room_id, name, created_at, updated_at) VALUES ('room-b', 'Fresh Room B', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("recreating room-b after sweep completion must succeed");
        std::fs::create_dir_all(&room_dir).expect("recreate room-b dir");
        let fresh_file = room_dir.join("fresh.txt");
        std::fs::write(&fresh_file, b"brand-new").expect("write fresh file");
        assert!(fresh_file.exists());

        drop(store1);
        #[cfg(windows)]
        let _ = std::fs::remove_dir(alias_parent.join("link_root"));
        #[cfg(unix)]
        let _ = std::fs::remove_file(alias_parent.join("link_to_sub"));
        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[test]
    fn tokio_runtime_shutdown_keeps_os_owner_lock_until_inflight_sweep_finishes() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-rt-shutdown-sweep-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&base_tmp);
        let t0 = Utc.with_ymd_and_hms(2026, 11, 27, 14, 15, 0).unwrap();
        let t_after_lease = t0 + chrono::Duration::seconds(120);

        let room_dir = data_dir.files_dir().join("room-b");
        std::fs::create_dir_all(&room_dir).expect("create room-b dir");
        let old_att = room_dir.join("att-rt");
        std::fs::write(&old_att, b"rt-shutdown-payload").expect("write old file");

        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();

        // Start hub store and paused sweep inside dedicated Tokio runtime `rt1`.
        let rt1 = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build rt1");
        rt1.block_on(async {
            let store1 = HubStore::open_file(data_dir.db_path()).expect("open store1");
            seed_base_fixtures(&store1).await;
            store1
                .write(|tx| {
                    tx.execute(
                        "INSERT INTO attachments (attachment_id, message_id, room_id, original_filename, stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at)
                         VALUES ('att-rt', NULL, 'room-b', 'rt.txt', 'files/room-b/att-rt', 'text/plain', 19, 'aa', 1, ?1)",
                        params![TS],
                    )
                    .map_err(super::map_sqlite_error)?;
                    Ok(())
                })
                .await
                .expect("insert attachment");
            assert!(
                store1
                    .delete_room("room-b", t0)
                    .await
                    .expect("delete room-b")
            );

            let s1 = store1.clone();
            let dir1 = data_dir.clone();
            tokio::spawn(async move {
                let _ = s1
                    .sweep_pending_file_deletions_owned(
                        &dir1,
                        t0,
                        Some(Box::new(move || {
                            let _ = entered_tx.send(());
                            let _ = release_rx.recv();
                        })),
                    )
                    .await;
            });

            // Wait until the OS sweep thread has claimed the job and entered disk I/O, then drop store1.
            entered_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("sweep thread must enter disk I/O");
            drop(store1);
        });

        // Shut down `rt1` completely while the OS sweep thread is STILL paused inside disk I/O.
        rt1.shutdown_timeout(std::time::Duration::from_millis(20));

        // 1. A second hub opening the DB / attempting boot recovery MUST be rejected while I/O runs.
        let reopen_err = HubStore::open_file(data_dir.db_path())
            .expect_err("new hub open must fail while prior runtime's sweep OS thread holds lock");
        assert_eq!(reopen_err.code, ErrorCode::ErrInternal);

        // 2. OS-level `try_lock()` on `.nexus.lock` from an independent file handle MUST also fail.
        let probe_file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(data_dir.lock_file_path())
            .expect("open lock file probe");
        assert!(
            matches!(
                fs4::FileExt::try_lock(&probe_file),
                Err(fs4::TryLockError::WouldBlock)
            ),
            "OS exclusive lock must remain held across Tokio runtime shutdown until sweep I/O finishes"
        );
        drop(probe_file);

        // Release the OS sweep thread so it deletes files, commits DB removal without Tokio, and
        // releases the OS owner lock after joining the writer thread.
        release_tx.send(()).expect("release OS sweep thread");

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let store2 = loop {
            match HubStore::open_file(data_dir.db_path()) {
                Ok(s) => break s,
                Err(_) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(err) => panic!("hub reopen must succeed once sweep thread finishes: {err:?}"),
            }
        };

        let rt2 = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build rt2");
        rt2.block_on(async {
            let boot = store2
                .recover_on_boot(t_after_lease)
                .await
                .expect("recover on boot after clean handoff");
            assert_eq!(
                boot.pending_file_deletions, 0,
                "in-flight sweep must have completed and committed removal before releasing ownership"
            );
            assert!(!old_att.exists());
            assert!(!room_dir.exists());

            // Recreating `room-b` after ownership handoff succeeds cleanly.
            store2
                .write(|tx| {
                    tx.execute(
                        "INSERT INTO rooms (room_id, name, created_at, updated_at) VALUES ('room-b', 'Restarted Room B', ?1, ?1)",
                        params![TS],
                    )
                    .map_err(super::map_sqlite_error)?;
                    Ok(())
                })
                .await
                .expect("recreating room-b after restart must succeed");
        });

        drop(store2);
        drop(rt2);
        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[tokio::test]
    async fn same_store_boot_recovery_waits_for_inflight_sweep_and_reopen_succeeds_after_drop() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-boot-sweep-sync-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&base_tmp);
        let store = HubStore::open_file(data_dir.db_path()).expect("open store");
        seed_base_fixtures(&store).await;

        let t0 = Utc.with_ymd_and_hms(2026, 11, 27, 14, 20, 0).unwrap();
        let t_after_lease = t0 + chrono::Duration::seconds(120);

        let room_dir = data_dir.files_dir().join("room-b");
        std::fs::create_dir_all(&room_dir).expect("create room-b dir");
        std::fs::write(room_dir.join("att-boot"), b"payload").expect("write file");

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO attachments (attachment_id, message_id, room_id, original_filename, stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at)
                     VALUES ('att-boot', NULL, 'room-b', 'b.txt', 'files/room-b/att-boot', 'text/plain', 7, 'aa', 1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("insert attachment");
        assert!(
            store
                .delete_room("room-b", t0)
                .await
                .expect("delete room-b")
        );

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();

        let s_sweep = store.clone();
        let d_sweep = data_dir.clone();
        let sweep_handle = tokio::spawn(async move {
            s_sweep
                .sweep_pending_file_deletions_owned(
                    &d_sweep,
                    t0,
                    Some(Box::new(move || {
                        let _ = entered_tx.send(());
                        let _ = release_rx.recv();
                    })),
                )
                .await
        });

        entered_rx.await.expect("sweep entered disk I/O");

        // Concurrent recover_on_boot on the same store must wait rather than clear claim_token mid-I/O.
        let s_boot = store.clone();
        let mut boot_handle =
            tokio::spawn(async move { s_boot.recover_on_boot(t_after_lease).await });
        let timed_out =
            tokio::time::timeout(std::time::Duration::from_millis(80), &mut boot_handle).await;
        assert!(
            timed_out.is_err(),
            "recover_on_boot must wait for in-flight sweep before clearing leases"
        );

        release_tx.send(()).expect("release sweep");
        let sweep_report = sweep_handle.await.expect("sweep join").expect("sweep ok");
        assert_eq!(sweep_report.removed, 2);
        assert_eq!(sweep_report.failed, 0);

        let boot_report = boot_handle.await.expect("boot join").expect("boot ok");
        assert_eq!(boot_report.pending_file_deletions, 0);

        drop(store);
        let reopened = HubStore::open_file(data_dir.db_path())
            .expect("reopen must succeed immediately after store drop");
        drop(reopened);
        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[tokio::test]
    async fn update_reuse_guards_block_moving_live_room_or_attachment_into_pending_path_and_upgrade_v3_db()
     {
        let tmp_dir =
            std::env::temp_dir().join(format!("dot-nexus-v3-to-v4-test-{}", new_uuid_v7()));
        std::fs::create_dir_all(&tmp_dir).expect("create tmp dir");
        let db_path = tmp_dir.join("nexus.db");

        // Create a pre-v4 (v3) database without the BEFORE UPDATE reuse-guard triggers.
        {
            let store = HubStore::open_file(&db_path).expect("seed initial DB");
            drop(store);

            let conn = rusqlite::Connection::open(&db_path).expect("open raw v3 DB");
            conn.execute_batch(
                "DROP TRIGGER IF EXISTS trg_rooms_block_pending_deletion_reuse_update;
                 DROP TRIGGER IF EXISTS trg_attachments_block_pending_deletion_reuse_update;
                 DROP TABLE llm_profiles;
                 DELETE FROM schema_migrations WHERE version >= 4;",
            )
            .expect("downgrade to authentic v3 state");
        }

        // Reopen applies v4 migration and installs the UPDATE reuse-guard triggers.
        let store = HubStore::open_file(&db_path).expect("upgrade v3 DB to v4");
        let mig_count: i64 = store
            .read(|conn| {
                conn.query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| r.get(0))
                    .map_err(super::map_sqlite_error)
            })
            .await
            .expect("read migration count");
        assert_eq!(mig_count, 17);

        seed_base_fixtures(&store).await;
        let t0 = Utc.with_ymd_and_hms(2026, 11, 27, 14, 30, 0).unwrap();

        // Create `room-dead` and `room-live` (empty so FK does not interfere with room_id update test),
        // plus an attachment in `#general` and a pending single-attachment deletion in `#general`.
        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO rooms (room_id, name, created_at, updated_at) VALUES ('room-dead', 'Dead Room', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO rooms (room_id, name, created_at, updated_at) VALUES ('room-live', 'Live Room', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO messages (message_id, room_id, thread_id, sender_type, sender_id, kind, body_md, created_at)
                     VALUES ('m-upd', 'general', NULL, 'human', 'admin', 'text', 'hi', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO attachments (attachment_id, message_id, room_id, original_filename, stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at)
                     VALUES ('att-live', 'm-upd', 'general', 'live.txt', 'files/general/att-live', 'text/plain', 4, 'aa', 1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO pending_file_deletions
                        (path_rel, job_id, target_kind, room_id, attachment_id, created_at)
                     VALUES ('files/general/att-old', ?1, 'attachment_file', 'general', 'att-old', ?2)",
                    params![new_uuid_v7(), TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("seed rooms and attachments");

        assert!(
            store
                .delete_room("room-dead", t0)
                .await
                .expect("delete room-dead")
        );

        // 1. Moving `room-live`'s room_id onto pending `room-dead` must be blocked.
        let room_upd_err = store
            .write(|tx| {
                tx.execute(
                    "UPDATE rooms SET room_id = 'room-dead' WHERE room_id = 'room-live'",
                    [],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect_err("renaming live room_id into pending outbox room_id must fail");
        assert_eq!(room_upd_err.code, ErrorCode::ErrValidation);

        // Non-identifier metadata update on `room-live` and `general` (which has pending att-old) MUST succeed.
        store
            .write(|tx| {
                tx.execute(
                    "UPDATE rooms SET name = 'Live Room Updated' WHERE room_id = 'room-live'",
                    [],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "UPDATE rooms SET name = 'General Updated' WHERE room_id = 'general'",
                    [],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("updating non-key room metadata must remain allowed");

        // 2. Moving `att-live` onto pending `files/general/att-old` must be blocked.
        let att_upd_err = store
            .write(|tx| {
                tx.execute(
                    "UPDATE attachments
                     SET attachment_id = 'att-old', stored_rel_path = 'files/general/att-old'
                     WHERE attachment_id = 'att-live'",
                    [],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect_err("moving live attachment onto pending outbox path must fail");
        assert_eq!(att_upd_err.code, ErrorCode::ErrValidation);

        // Non-path metadata update on `att-live` (e.g. detaching message_id, updating original_filename) MUST succeed.
        store
            .write(|tx| {
                tx.execute(
                    "UPDATE attachments
                     SET message_id = NULL, original_filename = 'live-renamed.txt'
                     WHERE attachment_id = 'att-live'",
                    [],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("updating non-path attachment metadata must remain allowed");

        drop(store);
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn failed_room_dir_removal_is_not_counted_as_removed_and_keeps_reuse_blocked() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-failed-dir-sweep-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&base_tmp);
        let store = HubStore::open_file(data_dir.db_path()).expect("open store");
        seed_base_fixtures(&store).await;
        let t0 = Utc.with_ymd_and_hms(2026, 11, 27, 15, 0, 0).unwrap();

        let room_b_nested = data_dir
            .files_dir()
            .join("room-b")
            .join("unexpected-subdir");
        let sibling_dir = data_dir.files_dir().join("general");
        std::fs::create_dir_all(&room_b_nested).expect("create nested subdir");
        std::fs::create_dir_all(&sibling_dir).expect("create sibling dir");
        let nested_file = room_b_nested.join("keep.txt");
        let sibling_file = sibling_dir.join("safe.txt");
        std::fs::write(&nested_file, b"keep-me").expect("write nested file");
        std::fs::write(&sibling_file, b"safe-sibling").expect("write sibling file");

        assert!(
            store
                .delete_room("room-b", t0)
                .await
                .expect("delete room-b")
        );

        let report = store
            .sweep_pending_file_deletions_at(&data_dir, t0)
            .await
            .expect("sweep returns report with failure count");
        assert_eq!(
            report.removed, 0,
            "failed dir removal must not be counted as removed"
        );
        assert_eq!(
            report.failed, 1,
            "failed dir removal must be recorded as failed"
        );
        assert_eq!(report.quarantined, 0);

        let (attempts, claim_is_null, last_err): (i64, bool, Option<String>) = store
            .read(|conn| {
                conn.query_row(
                    "SELECT attempts, claim_token IS NULL, last_error
                     FROM pending_file_deletions
                     WHERE path_rel = 'files/room-b'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect("read retained outbox row");
        assert_eq!(attempts, 1);
        assert!(
            claim_is_null,
            "failed job must release its claim_token for retry"
        );
        assert_eq!(last_err.as_deref(), Some("ERR_PATH_TRAVERSAL"));

        // Reuse must stay blocked while the failed room_dir job remains pending.
        let reuse_err = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO rooms (room_id, name, created_at, updated_at) VALUES ('room-b', 'Retry', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect_err("room-b reuse must stay blocked until outbox deletion succeeds");
        assert_eq!(reuse_err.code, ErrorCode::ErrValidation);

        assert!(
            nested_file.exists(),
            "unexpected nested file must remain intact"
        );
        assert!(
            sibling_file.exists(),
            "sibling room file must remain intact"
        );

        drop(store);
        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[tokio::test]
    async fn file_store_sweep_rejects_mismatched_or_nonexistent_data_dir_without_claiming_or_deleting()
     {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-mismatch-sweep-{}", new_uuid_v7()));
        let dir_a = NexusDataDir::new(base_tmp.join("hub-a"));
        let dir_b = NexusDataDir::new(base_tmp.join("hub-b"));
        let dir_missing = NexusDataDir::new(base_tmp.join("hub-nonexistent"));

        std::fs::create_dir_all(dir_a.files_dir().join("room-b")).expect("create dir_a room-b");
        std::fs::create_dir_all(dir_b.files_dir().join("room-b")).expect("create dir_b room-b");
        let file_a = dir_a.files_dir().join("room-b").join("att-shared");
        let file_b = dir_b.files_dir().join("room-b").join("att-shared");
        std::fs::write(&file_a, b"hub-a-file").expect("write file_a");
        std::fs::write(&file_b, b"hub-b-file").expect("write file_b");

        let store = HubStore::open_file(dir_a.db_path()).expect("open hub-a store");
        seed_base_fixtures(&store).await;
        let t0 = Utc.with_ymd_and_hms(2026, 11, 27, 15, 30, 0).unwrap();

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO attachments (attachment_id, message_id, room_id, original_filename, stored_rel_path, mime_type, byte_size, sha256, is_inline_safe, created_at)
                     VALUES ('att-shared', NULL, 'room-b', 's.txt', 'files/room-b/att-shared', 'text/plain', 10, 'aa', 1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("insert attachment");
        assert!(
            store
                .delete_room("room-b", t0)
                .await
                .expect("delete room-b")
        );

        // 1. Passing a different existing data directory MUST fail before claiming or deleting.
        let err_b = store
            .sweep_pending_file_deletions_at(&dir_b, t0)
            .await
            .expect_err("mismatched existing data_dir must be rejected");
        assert_eq!(err_b.code, ErrorCode::ErrValidation);

        // 2. Passing a nonexistent data directory MUST fail instead of clearing outbox as NotFound.
        let err_missing = store
            .sweep_pending_file_deletions_at(&dir_missing, t0)
            .await
            .expect_err("nonexistent mismatched data_dir must be rejected");
        assert_eq!(err_missing.code, ErrorCode::ErrValidation);

        // Both files and all outbox rows (unclaimed, attempts = 0) must remain completely intact.
        assert!(file_a.exists(), "hub-a file must remain intact");
        assert!(file_b.exists(), "hub-b file must remain intact");
        let (pending_count, claimed_count): (i64, i64) = store
            .read(|conn| {
                let pc: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM pending_file_deletions WHERE attempts = 0",
                        [],
                        |r| r.get(0),
                    )
                    .expect("pc");
                let cc: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM pending_file_deletions WHERE claim_token IS NOT NULL",
                        [],
                        |r| r.get(0),
                    )
                    .expect("cc");
                Ok((pc, cc))
            })
            .await
            .expect("verify outbox untouched");
        assert_eq!(pending_count, 2);
        assert_eq!(claimed_count, 0);

        // 3. Sweeping with the matching data root removes only hub-a's files and preserves hub-b.
        let report = store
            .sweep_pending_file_deletions_at(&dir_a, t0)
            .await
            .expect("matching data_dir sweep must succeed");
        assert_eq!(report.removed, 2);
        assert_eq!(report.failed, 0);
        assert!(!file_a.exists());
        assert!(file_b.exists(), "hub-b file must never be touched");

        drop(store);
        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[tokio::test]
    async fn open_file_rejects_symlink_reparse_or_hardlink_db_and_lock_aliases() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-db-alias-guard-{}", new_uuid_v7()));
        let dir_real = base_tmp.join("real");
        let dir_other = base_tmp.join("other");
        let dir_lock_link = base_tmp.join("lock-link");
        std::fs::create_dir_all(&dir_real).expect("create dir_real");
        std::fs::create_dir_all(&dir_other).expect("create dir_other");
        std::fs::create_dir_all(&dir_lock_link).expect("create dir_lock_link");

        let real_db = dir_real.join("nexus.db");
        let store = HubStore::open_file(&real_db).expect("fresh DB creation must succeed");

        // 1. Cross-parent hard-link DB alias MUST be rejected on BOTH Unix and Windows NTFS
        //    before SQLite opens or migrates (including read-only connections and sidecars, REQ-020 R1).
        {
            let hard_db = dir_other.join("nexus-hard.db");
            std::fs::hard_link(&real_db, &hard_db).expect("create cross-parent DB hard link");

            let hard_open_err = HubStore::open_file(&hard_db)
                .expect_err("opening DB via cross-parent hard link must fail");
            assert_eq!(hard_open_err.code, ErrorCode::ErrPathTraversal);

            let hard_ro_err = super::open_readonly_connection(&hard_db)
                .expect_err("readonly open via hard link must fail");
            assert_eq!(hard_ro_err.code, ErrorCode::ErrPathTraversal);

            // Hard-linked WAL sidecar on a separate DB directory must also be rejected.
            let dir_sidecar = base_tmp.join("sidecar-hard");
            std::fs::create_dir_all(&dir_sidecar).expect("create dir_sidecar");
            let sidecar_db = dir_sidecar.join("nexus.db");
            let sidecar_wal = super::db_sidecar_path(&sidecar_db, "-wal");
            std::fs::hard_link(&real_db, &sidecar_wal).expect("create hard-linked -wal sidecar");
            let sidecar_err = HubStore::open_file(&sidecar_db)
                .expect_err("opening DB with hard-linked -wal sidecar must fail");
            assert_eq!(sidecar_err.code, ErrorCode::ErrPathTraversal);
            let _ = std::fs::remove_file(&sidecar_wal);

            // Clean up DB hard link so `real_db` returns to nlink == 1 for subsequent checks.
            let _ = std::fs::remove_file(&hard_db);
        }

        // 2. Cross-parent symlink / junction / reparse-point tests:
        #[cfg(unix)]
        {
            let sym_db = dir_other.join("nexus.db");
            std::os::unix::fs::symlink(&real_db, &sym_db).expect("create db symlink");
            let sym_err = HubStore::open_file(&sym_db)
                .expect_err("opening DB via symlink in another parent must fail");
            assert_eq!(sym_err.code, ErrorCode::ErrPathTraversal);
            let _ = std::fs::remove_file(&sym_db);
        }

        #[cfg(windows)]
        {
            // Junction / directory reparse point placed at DB path or lock path must be rejected.
            let junction_db = dir_other.join("nexus.db");
            let status = std::process::Command::new("cmd")
                .args([
                    "/C",
                    "mklink",
                    "/J",
                    &junction_db.to_string_lossy(),
                    &dir_real.to_string_lossy(),
                ])
                .status()
                .expect("run mklink /J for db path");
            assert!(status.success(), "mklink /J must succeed");
            let j_err = HubStore::open_file(&junction_db)
                .expect_err("reparse point / junction at DB path must be rejected");
            assert_eq!(j_err.code, ErrorCode::ErrPathTraversal);
            let _ = std::fs::remove_dir(&junction_db);

            // If file symlink privilege is available on this Windows host, also verify symlink rejection.
            let sym_db = dir_other.join("nexus-sym.db");
            if std::os::windows::fs::symlink_file(&real_db, &sym_db).is_ok() {
                let sym_err = HubStore::open_file(&sym_db)
                    .expect_err("Windows file symlink at DB path must be rejected");
                assert_eq!(sym_err.code, ErrorCode::ErrPathTraversal);
                let _ = std::fs::remove_file(&sym_db);
            }

            // Junction at `.nexus.lock` must also be rejected.
            let junction_lock = dir_lock_link.join(".nexus.lock");
            let lock_status = std::process::Command::new("cmd")
                .args([
                    "/C",
                    "mklink",
                    "/J",
                    &junction_lock.to_string_lossy(),
                    &dir_real.to_string_lossy(),
                ])
                .status()
                .expect("run mklink /J for lock path");
            assert!(lock_status.success(), "mklink /J for lock must succeed");
            let lock_err = HubStore::open_file(dir_lock_link.join("nexus.db"))
                .expect_err("reparse point at .nexus.lock must be rejected");
            assert_eq!(lock_err.code, ErrorCode::ErrPathTraversal);
            let _ = std::fs::remove_dir(&junction_lock);
        }

        // 2. Normal reopen of the legitimate DB after dropping `store` still works cleanly.
        drop(store);
        let reopened = HubStore::open_file(&real_db).expect("reopen legitimate DB must succeed");
        drop(reopened);
        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[tokio::test]
    async fn dropping_last_store_clone_inside_write_callback_closes_sqlite_and_releases_lock_without_self_join()
     {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-self-drop-writer-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&base_tmp);
        let store = HubStore::open_file(data_dir.db_path()).expect("open store");

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();

        // Capture a `HubStore` clone inside the `write` callback, then drop all external clones
        // while the callback is paused on the writer thread so the writer thread itself drops the
        // very last `Arc<StoreInner>` when the callback finishes (`REQ-019 R3`).
        let captured = store.clone();
        let write_task = tokio::spawn(async move {
            let store_for_call = store;
            let res = store_for_call
                .write(move |tx| {
                    let _last_clone = captured;
                    let _ = entered_tx.send(());
                    let _ = release_rx.recv();
                    tx.execute(
                        "INSERT INTO rooms (room_id, name, created_at, updated_at)
                         VALUES ('room-self-drop', 'Self Drop Room', ?1, ?1)",
                        params![TS],
                    )
                    .map_err(super::map_sqlite_error)?;
                    Ok(())
                })
                .await;
            drop(store_for_call);
            res
        });

        entered_rx
            .await
            .expect("write callback must run on SQLite writer thread");

        // Abort the caller task so `store_for_call` is dropped externally; ONLY `_last_clone`
        // inside the writer thread's callback remains alive!
        write_task.abort();
        let join_err = write_task.await.expect_err("caller task must be cancelled");
        assert!(join_err.is_cancelled());

        // While the write callback is still running, ownership lock must still be held.
        let busy_err = HubStore::open_file(data_dir.db_path())
            .expect_err("reopen must fail while writer callback still holds last store clone");
        assert_eq!(busy_err.code, ErrorCode::ErrInternal);

        // Release callback: commits tx, drops `_last_clone` ON the writer thread (no self-join
        // panic/deadlock), closes SQLite `Connection`, and releases `.nexus.lock`.
        release_tx.send(()).expect("release write callback");

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let reopened = loop {
            match HubStore::open_file(data_dir.db_path()) {
                Ok(s) => break s,
                Err(_) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(err) => {
                    panic!("reopen must succeed cleanly after writer thread exits: {err:?}")
                }
            }
        };

        let exists: bool = reopened
            .read(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = 'room-self-drop')",
                    [],
                    |r| r.get(0),
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect("verify committed row");
        assert!(
            exists,
            "write transaction must have committed cleanly before writer thread closed SQLite"
        );

        drop(reopened);
        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[test]
    fn r6_owner_lock_rejects_toctou_link_swap_before_open() {
        let base_tmp = std::env::temp_dir().join(format!("dot-nexus-r6-lock-{}", new_uuid_v7()));
        let data_root = base_tmp.join("hub-data");
        let unrelated_root = base_tmp.join("unrelated-hub");
        let outside_file = base_tmp.join("outside-victim.txt");
        std::fs::create_dir_all(&data_root).expect("create data_root");
        std::fs::create_dir_all(&unrelated_root).expect("create unrelated_root");
        std::fs::write(&outside_file, b"keep-untouched").expect("write outside file");

        let expected_lock_path = std::fs::canonicalize(&data_root)
            .expect("canonicalize data_root")
            .join(".nexus.lock");
        let outside_clone = outside_file.clone();
        let _hook_guard =
            crate::infra::fs::set_before_lock_open_hook(expected_lock_path, move |lock_path| {
                #[cfg(unix)]
                {
                    std::os::unix::fs::symlink(&outside_clone, lock_path)
                        .expect("inject symlink .nexus.lock");
                }
                #[cfg(windows)]
                {
                    std::fs::hard_link(&outside_clone, lock_path)
                        .expect("inject hard-link .nexus.lock");
                }
            });

        // Opening an unrelated store first MUST succeed without consuming the hook (`REQ-087 R2`).
        let unrelated_store = HubStore::open_file(unrelated_root.join("nexus.db"))
            .expect("unrelated store open must not consume hook registered for data_root");
        drop(unrelated_store);

        let err = HubStore::open_file(data_root.join("nexus.db"))
            .expect_err("link-swapped .nexus.lock must be rejected on open");
        assert_eq!(err.code, ErrorCode::ErrPathTraversal);
        assert_eq!(
            std::fs::read(&outside_file).expect("read outside file"),
            b"keep-untouched"
        );

        let _ = std::fs::remove_dir_all(&base_tmp);
    }
}
