//! Concrete SQLite WAL Unit-of-Work store (`HubStore`) with single-writer `BEGIN IMMEDIATE`
//! serialization, embedded migrations, boot recovery, and composite-FK safe deletion transactions
//! (`ADR-001`, `data_model.md` §0–§4, `TASK-002`).

use std::collections::HashSet;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, mpsc};
use std::thread;

use chrono::{DateTime, SecondsFormat, Utc};
use nexus_protocol::{DomainError, ErrorCode};
use rusqlite::{
    Connection, ErrorCode as SqliteErrorCode, OpenFlags, Transaction, TransactionBehavior, params,
};
use tokio::sync::oneshot;

use crate::infra::fs::NexusDataDir;

/// Embedded forward-only SQL schema migrations (`data_model.md` §4).
const MIGRATIONS: &[(i64, &str, &str)] = &[(
    1,
    "0001_initial_schema",
    include_str!("migrations/0001_initial_schema.sql"),
)];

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
    /// Non-terminal `queued`/`running` runs marked `cancelled` (`REQ-008 R4`).
    pub cancelled_runs: usize,
    /// Workers reset from `idle`/`busy` to `offline` with `connection_id = NULL`.
    pub offlined_workers: usize,
    /// Orphaned `lock_waiters` removed after restart (`NFR-006`).
    pub cleared_waiters: usize,
    /// Expired `locks` swept on boot (`NFR-006`).
    pub expired_locks: usize,
    /// Remaining `pending_file_deletions` outbox rows awaiting post-boot file sweep.
    pub pending_file_deletions: usize,
}

/// Outcome of an idempotent outbox file deletion sweep (`data_model.md` §1.18–§1.19).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FileSweepReport {
    /// Outbox rows whose filesystem targets were removed (or already absent) and cleared from DB.
    pub removed: usize,
    /// Outbox rows whose deletion failed transiently (attempts incremented for retry).
    pub failed: usize,
}

type WriterJob = Box<dyn FnOnce(&mut Connection) + Send + 'static>;

struct StoreInner {
    backend: StoreBackend,
    writer_tx: mpsc::Sender<WriterJob>,
}

/// Concrete Unit-of-Work SQLite persistence boundary directly injected into `service` modules
/// (`ADR-001`, `REQ-006 R5`).
///
/// All write operations are strictly serialized on a dedicated writer OS thread inside
/// `BEGIN IMMEDIATE` transactions, preventing `SQLITE_BUSY` races and avoiding blocking Tokio
/// async worker threads. File-backed reads execute on dedicated read-only WAL connections via
/// `spawn_blocking`.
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
    /// Opens an ephemeral in-memory SQLite store and applies all embedded migrations.
    pub fn in_memory() -> Result<Self, DomainError> {
        let mut conn = Connection::open_in_memory().map_err(map_sqlite_error)?;
        configure_connection(&conn, false)?;
        apply_migrations(&mut conn)?;
        Self::spawn_writer(StoreBackend::InMemory, conn)
    }

    /// Opens or creates a persistent file-backed SQLite WAL store and applies all embedded migrations.
    pub fn open_file(db_path: impl Into<PathBuf>) -> Result<Self, DomainError> {
        let path = db_path.into();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(map_io_error)?;
            }
        }

        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let mut conn = Connection::open_with_flags(&path, flags).map_err(map_sqlite_error)?;
        configure_connection(&conn, true)?;
        apply_migrations(&mut conn)?;
        Self::spawn_writer(StoreBackend::File(path), conn)
    }

    fn spawn_writer(backend: StoreBackend, mut conn: Connection) -> Result<Self, DomainError> {
        let (writer_tx, writer_rx) = mpsc::channel::<WriterJob>();
        thread::Builder::new()
            .name("nexus-sqlite-writer".to_owned())
            .spawn(move || {
                while let Ok(job) = writer_rx.recv() {
                    job(&mut conn);
                }
            })
            .map_err(|_| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    "Failed to spawn dedicated SQLite writer thread.",
                )
            })?;

        Ok(Self {
            inner: Arc::new(StoreInner { backend, writer_tx }),
        })
    }

    /// Returns the configured storage backend descriptor.
    #[must_use]
    pub fn backend(&self) -> &StoreBackend {
        &self.inner.backend
    }

    /// Executes an atomic `BEGIN IMMEDIATE` write transaction on the dedicated writer thread.
    pub async fn write<T, F>(&self, op: F) -> Result<T, DomainError>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T, DomainError> + Send + 'static,
    {
        let (reply_tx, reply_rx) = oneshot::channel();
        let job: WriterJob = Box::new(move |conn: &mut Connection| {
            let outcome = run_immediate_tx(conn, op);
            let _ = reply_tx.send(outcome);
        });

        self.inner.writer_tx.send(job).map_err(|_| {
            DomainError::new(ErrorCode::ErrInternal, "SQLite writer channel closed.")
        })?;

        reply_rx.await.map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "SQLite writer thread terminated before replying.",
            )
        })?
    }

    /// Executes a read-only query without blocking Tokio async worker threads.
    ///
    /// File-backed stores use an independent WAL read-only connection (`query_only = ON`) on
    /// `tokio::task::spawn_blocking` so reads run concurrently with writes. In-memory stores
    /// execute on the dedicated connection thread.
    pub async fn read<T, F>(&self, op: F) -> Result<T, DomainError>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T, DomainError> + Send + 'static,
    {
        match &self.inner.backend {
            StoreBackend::File(path) => {
                let db_path = path.clone();
                tokio::task::spawn_blocking(move || {
                    let conn = open_readonly_connection(&db_path)?;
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
            StoreBackend::InMemory => {
                let (reply_tx, reply_rx) = oneshot::channel();
                let job: WriterJob = Box::new(move |conn: &mut Connection| {
                    let outcome = op(conn);
                    let _ = reply_tx.send(outcome);
                });
                self.inner.writer_tx.send(job).map_err(|_| {
                    DomainError::new(ErrorCode::ErrInternal, "SQLite writer channel closed.")
                })?;
                reply_rx.await.map_err(|_| {
                    DomainError::new(
                        ErrorCode::ErrInternal,
                        "SQLite writer thread terminated before replying.",
                    )
                })?
            }
        }
    }

    /// Runs idempotent hub boot recovery in a single `BEGIN IMMEDIATE` transaction
    /// (`data_model.md` §1.10, §1.12, §1.18, `REQ-008 R4`, `NFR-006`).
    pub async fn recover_on_boot(
        &self,
        now: DateTime<Utc>,
    ) -> Result<BootRecoveryReport, DomainError> {
        let now_str = format_utc_ts(now);
        self.write(move |tx| {
            let cancelled_runs = tx
                .execute(
                    "UPDATE worker_runs
                     SET status = 'cancelled',
                         finished_at = ?1,
                         error_message = COALESCE(error_message, 'hub_restarted')
                     WHERE status IN ('queued', 'running')",
                    params![now_str],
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

            let cleared_waiters = tx
                .execute("DELETE FROM lock_waiters", [])
                .map_err(map_sqlite_error)?;

            let expired_locks = tx
                .execute("DELETE FROM locks WHERE expires_at <= ?1", params![now_str])
                .map_err(map_sqlite_error)?;

            let pending_file_deletions: i64 = tx
                .query_row("SELECT COUNT(*) FROM pending_file_deletions", [], |row| {
                    row.get(0)
                })
                .map_err(map_sqlite_error)?;

            Ok(BootRecoveryReport {
                cancelled_runs,
                offlined_workers,
                cleared_waiters,
                expired_locks,
                pending_file_deletions: usize::try_from(pending_file_deletions).unwrap_or(0),
            })
        })
        .await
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

    /// Deletes an entire room in the canonical 8-step `BEGIN IMMEDIATE` transaction and enqueues
    /// all room attachment paths + `files/<room_id>` into `pending_file_deletions` before commit
    /// (`data_model.md` §1.19, `REQ-004 R6`).
    ///
    /// Disk deletion is NEVER performed before DB commit; callers invoke
    /// [`HubStore::sweep_pending_file_deletions`] after this method returns `Ok(true)`.
    pub async fn delete_room(
        &self,
        room_id: impl Into<String>,
        now: DateTime<Utc>,
    ) -> Result<bool, DomainError> {
        let room_id = room_id.into();
        if room_id.is_empty()
            || room_id.contains("..")
            || room_id.contains('/')
            || room_id.contains('\\')
            || room_id.contains('\0')
        {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Room identifier contains disallowed path characters.",
            ));
        }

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

            // Step 1: Enqueue all attachment paths + room directory in outbox before any deletes.
            tx.execute(
                "INSERT OR IGNORE INTO pending_file_deletions(path_rel, created_at)
                 SELECT stored_rel_path, ?2 FROM attachments WHERE room_id = ?1",
                params![room_id, now_str],
            )
            .map_err(map_sqlite_error)?;

            tx.execute(
                "INSERT OR IGNORE INTO pending_file_deletions(path_rel, created_at)
                 VALUES (?1, ?2)",
                params![room_files_dir_rel, now_str],
            )
            .map_err(map_sqlite_error)?;

            // Step 2: Evaluations referencing room / threads / runs.
            tx.execute(
                "DELETE FROM worker_evaluations WHERE room_id = ?1",
                params![room_id],
            )
            .map_err(map_sqlite_error)?;

            // Step 3: Attachments referencing messages.
            tx.execute(
                "DELETE FROM attachments WHERE room_id = ?1",
                params![room_id],
            )
            .map_err(map_sqlite_error)?;

            // Step 4: Detach thread root/conclusion pointers.
            tx.execute(
                "UPDATE threads
                 SET root_message_id = NULL, conclusion_message_id = NULL
                 WHERE room_id = ?1",
                params![room_id],
            )
            .map_err(map_sqlite_error)?;

            // Step 5: Delete messages.
            tx.execute("DELETE FROM messages WHERE room_id = ?1", params![room_id])
                .map_err(map_sqlite_error)?;

            // Step 6: Delete mission_tasks first to release completed_run_id RESTRICT references.
            tx.execute(
                "DELETE FROM mission_tasks
                 WHERE thread_id IN (SELECT thread_id FROM threads WHERE room_id = ?1)",
                params![room_id],
            )
            .map_err(map_sqlite_error)?;

            // Step 7: Delete worker_runs to release (room_id, thread_id) RESTRICT references to threads.
            tx.execute(
                "DELETE FROM worker_runs WHERE room_id = ?1",
                params![room_id],
            )
            .map_err(map_sqlite_error)?;

            // Step 8: Delete threads (cascades thread_participants).
            tx.execute("DELETE FROM threads WHERE room_id = ?1", params![room_id])
                .map_err(map_sqlite_error)?;

            // Step 9: Delete room (cascades room_ambient_workers).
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

    /// Idempotently sweeps committed `pending_file_deletions` entries from disk (`NFR-006`).
    ///
    /// Deletes deeper file entries before parent room directories, treats `ErrorKind::NotFound`
    /// as success, removes cleared rows from SQLite, and increments `attempts` on transient I/O
    /// failures for retry on the next sweep or restart.
    pub async fn sweep_pending_file_deletions(
        &self,
        data_dir: &NexusDataDir,
    ) -> Result<FileSweepReport, DomainError> {
        let mut pending: Vec<String> = self
            .read(|conn| {
                let mut stmt = conn
                    .prepare("SELECT path_rel FROM pending_file_deletions ORDER BY path_rel DESC")
                    .map_err(map_sqlite_error)?;
                let rows = stmt
                    .query_map([], |row| row.get::<_, String>(0))
                    .map_err(map_sqlite_error)?;
                let mut paths = Vec::new();
                for row in rows {
                    paths.push(row.map_err(map_sqlite_error)?);
                }
                Ok(paths)
            })
            .await?;

        if pending.is_empty() {
            return Ok(FileSweepReport::default());
        }

        // Remove deeper entries (files/<room>/<att>) before parent directories (files/<room>).
        pending.sort_by(|a, b| {
            let depth_a = a.matches('/').count();
            let depth_b = b.matches('/').count();
            depth_b.cmp(&depth_a).then_with(|| a.cmp(b))
        });

        let dir_clone = data_dir.clone();
        let (succeeded, failed) = tokio::task::spawn_blocking(move || {
            let mut succeeded = Vec::new();
            let mut failed = Vec::new();

            for path_rel in pending {
                match dir_clone.resolve_under_files(&path_rel) {
                    Ok(abs_path) => {
                        if remove_path_idempotent(&abs_path) {
                            succeeded.push(path_rel);
                        } else {
                            failed.push(path_rel);
                        }
                    }
                    Err(_) => {
                        // Never touch unsafe paths; keep record with incremented attempts for audit.
                        failed.push(path_rel);
                    }
                }
            }
            (succeeded, failed)
        })
        .await
        .map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Pending file deletion sweep task failed unexpectedly.",
            )
        })?;

        let removed_count = succeeded.len();
        let failed_count = failed.len();

        self.write(move |tx| {
            for path_rel in succeeded {
                tx.execute(
                    "DELETE FROM pending_file_deletions WHERE path_rel = ?1",
                    params![path_rel],
                )
                .map_err(map_sqlite_error)?;
            }
            for path_rel in failed {
                tx.execute(
                    "UPDATE pending_file_deletions SET attempts = attempts + 1 WHERE path_rel = ?1",
                    params![path_rel],
                )
                .map_err(map_sqlite_error)?;
            }
            Ok(())
        })
        .await?;

        Ok(FileSweepReport {
            removed: removed_count,
            failed: failed_count,
        })
    }
}

fn remove_path_idempotent(path: &Path) -> bool {
    match std::fs::symlink_metadata(path) {
        Err(err) if err.kind() == ErrorKind::NotFound => true,
        Err(_) => false,
        Ok(meta) => {
            let result = if meta.file_type().is_dir() {
                std::fs::remove_dir_all(path)
            } else {
                std::fs::remove_file(path)
            };
            match result {
                Ok(()) => true,
                Err(err) => err.kind() == ErrorKind::NotFound,
            }
        }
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
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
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
             version INTEGER PRIMARY KEY,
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
        for &(version, name, sql) in MIGRATIONS {
            if applied.contains(&version) {
                continue;
            }
            tx.execute_batch(sql).map_err(map_sqlite_error)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at) VALUES (?1, ?2, ?3)",
                params![version, name, now_str],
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
    use rusqlite::params;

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
        assert_eq!(tables.len(), 20);
        assert_eq!(tables, expected_tables);

        // #general room and hub_state singleton seeded; humans intentionally empty (bootstrapped by TASK-003)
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

    #[tokio::test]
    async fn file_backed_store_enables_wal_full_sync_and_idempotent_reopen() {
        let tmp_dir = std::env::temp_dir().join(format!("dot-nexus-store-test-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&tmp_dir);
        let db_path = data_dir.db_path();

        {
            let store = HubStore::open_file(&db_path).expect("open file store");
            assert_eq!(store.backend(), &StoreBackend::File(db_path.clone()));

            let (journal_mode, synchronous, foreign_keys, mig_count): (String, i64, i64, i64) =
                store
                    .read(|conn| {
                        let jm: String = conn
                            .query_row("PRAGMA journal_mode;", [], |r| r.get(0))
                            .expect("journal_mode");
                        let sync: i64 = conn
                            .query_row("PRAGMA synchronous;", [], |r| r.get(0))
                            .expect("synchronous");
                        let fk: i64 = conn
                            .query_row("PRAGMA foreign_keys;", [], |r| r.get(0))
                            .expect("foreign_keys");
                        let mc: i64 = conn
                            .query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| r.get(0))
                            .expect("migrations");
                        Ok((jm, sync, fk, mc))
                    })
                    .await
                    .expect("read pragmas");

            assert!(journal_mode.eq_ignore_ascii_case("wal"));
            // Read-only connection verifies WAL + foreign_keys=1; synchronous=FULL verified on writer below.
            assert_eq!(foreign_keys, 1);
            assert_eq!(mig_count, 1);
            let _ = synchronous;

            // Verify writer connection has synchronous = FULL (2) and foreign_keys = 1.
            let writer_sync: i64 = store
                .write(|tx| {
                    tx.query_row("PRAGMA synchronous;", [], |r| r.get(0))
                        .map_err(super::map_sqlite_error)
                })
                .await
                .expect("writer synchronous");
            assert_eq!(writer_sync, 2);
        }

        // Re-opening existing DB must be idempotent without re-running v1 migration.
        {
            let reopened = HubStore::open_file(&db_path).expect("reopen file store");
            let mig_count: i64 = reopened
                .read(|conn| {
                    conn.query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| r.get(0))
                        .map_err(super::map_sqlite_error)
                })
                .await
                .expect("read migration count after reopen");
            assert_eq!(mig_count, 1);
        }

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn enforces_schema_check_constraints_and_partial_unique_indexes() {
        let store = HubStore::in_memory().expect("open store");
        seed_base_fixtures(&store).await;

        // 1. REQ-007 R6: mission with max_turns = NULL or < 3 rejected; valid 3..=100 accepted.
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

        // Non-mission thread with max_turns IS NOT NULL rejected.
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

        // Partial approval tuple rejected.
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

        // Valid mission thread succeeds.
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

        // 2. REQ-007 R5: messages.auto_fanout_used > 4 rejected.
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

        // 3. REQ-009 R1: worker_runs.mission_task_outcome prohibited while status != 'succeeded'.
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

        // Valid succeeded mission run with mission_task_outcome='done' succeeds.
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

        // 4. REQ-008 R4: uq_worker_runs_ambient_dedup blocks duplicate (trigger_message_id, worker_id).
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

        // 5. REQ-005 R2: mission_tasks partial snapshot rejected; full snapshot accepted.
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
    }

    #[tokio::test]
    async fn triggers_and_composite_fks_block_cross_room_references() {
        let store = HubStore::in_memory().expect("open store");
        seed_base_fixtures(&store).await;

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO messages (message_id, room_id, thread_id, sender_type, sender_id, kind, body_md, created_at)
                     VALUES ('msg-room-b', 'room-b', NULL, 'human', 'admin', 'mission_root', 'root in B', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO threads (thread_id, room_id, kind, status, max_turns, created_by, created_at, updated_at)
                     VALUES ('th-general', 'general', 'mission', 'executing', 10, 'admin', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("seed messages and thread");

        // Trigger rejects setting root_message_id from another room with ERR_CROSS_ROOM_REFERENCE.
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

        // Composite FK rejects posting a message in room-b linked to th-general.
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

        // Trigger rejects setting conclusion_message_id to a non-conclusion message in the same thread.
        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO messages (message_id, room_id, thread_id, sender_type, sender_id, kind, body_md, created_at)
                     VALUES ('msg-text-in-th', 'general', 'th-general', 'worker', '@w1', 'text', 'normal reply', ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect("insert text message");

        let bad_conclusion = store
            .write(|tx| {
                tx.execute(
                    "UPDATE threads SET conclusion_message_id = 'msg-text-in-th' WHERE thread_id = 'th-general'",
                    [],
                )
                .map_err(super::map_sqlite_error)
            })
            .await
            .expect_err("non-conclusion message must be rejected");
        assert_eq!(bad_conclusion.code, ErrorCode::ErrCrossRoomReference);
    }

    #[tokio::test]
    async fn composite_fk_deletion_transactions_and_outbox_sweep_work_cleanly() {
        let tmp_dir = std::env::temp_dir().join(format!("dot-nexus-sweep-test-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&tmp_dir);
        let store = HubStore::in_memory().expect("open store");
        seed_base_fixtures(&store).await;

        let now = Utc.with_ymd_and_hms(2026, 11, 27, 10, 0, 0).unwrap();

        // Populate room-b with thread, root/reply/conclusion messages, attachment, run, mission_task, and evaluations.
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

        // Create actual file on disk for outbox sweep verification.
        let file_path = data_dir
            .resolve_under_files("files/room-b/att-1")
            .expect("resolve attachment path");
        std::fs::create_dir_all(file_path.parent().expect("parent")).expect("create files dir");
        std::fs::write(&file_path, b"hello").expect("write dummy attachment");

        // 1. Delete thread: preserves attachment (message_id=NULL), worker_run (thread_id=NULL), and run eval; deletes thread eval.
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

        // 2. Delete room: enqueues outbox entries and removes DB rows without touching disk yet.
        assert!(store.delete_room("room-b", now).await.expect("delete room"));
        assert!(
            file_path.exists(),
            "file must remain on disk until post-commit sweep"
        );

        // 3. Sweep outbox removes both attachment file and room directory and clears outbox rows.
        let sweep = store
            .sweep_pending_file_deletions(&data_dir)
            .await
            .expect("sweep outbox");
        assert_eq!(sweep.removed, 2);
        assert_eq!(sweep.failed, 0);
        assert!(!file_path.exists());
        assert!(!data_dir.files_dir().join("room-b").exists());

        // 4. Delete worker preserves mission_tasks completion snapshot while detaching completed_run_id.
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
    async fn boot_recovery_cancels_unfinished_runs_offlines_workers_and_sweeps_locks() {
        let store = HubStore::in_memory().expect("open store");
        seed_base_fixtures(&store).await;

        let boot_time = Utc.with_ymd_and_hms(2026, 11, 27, 12, 0, 0).unwrap();
        let expired_ts = format_utc_ts(boot_time - Duration::seconds(60));
        let active_ts = format_utc_ts(boot_time + Duration::seconds(300));

        store
            .write(move |tx| {
                tx.execute(
                    "UPDATE workers SET status = 'busy', connection_id = 'conn-old' WHERE worker_id = 'w1'",
                    [],
                )
                .map_err(super::map_sqlite_error)?;
                tx.execute(
                    "INSERT INTO worker_runs (run_id, worker_id, generation, adapter_kind, model_id, room_id, trigger_kind, origin_actor_type, status, created_at)
                     VALUES ('run-q', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'mention', 'human', 'queued', ?1),
                            ('run-r', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'ambient', 'human', 'running', ?1),
                            ('run-s', 'w1', 1, 'claude_code', 'claude-sonnet-4-6', 'general', 'mention', 'human', 'succeeded', ?1)",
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
        assert_eq!(report.cancelled_runs, 2);
        assert_eq!(report.offlined_workers, 1);
        assert_eq!(report.cleared_waiters, 1);
        assert_eq!(report.expired_locks, 1);

        // Verify succeeded run remained intact and active non-expired lock survived restart.
        let (succeeded_count, active_lock_count): (i64, i64) = store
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
                Ok((sc, lc))
            })
            .await
            .expect("verify post-boot state");
        assert_eq!(succeeded_count, 1);
        assert_eq!(active_lock_count, 1);
    }

    #[tokio::test]
    async fn delete_message_and_full_room_graph_deletion_satisfy_restrict_fks() {
        let store = HubStore::in_memory().expect("open store");
        seed_base_fixtures(&store).await;
        let now = Utc.with_ymd_and_hms(2026, 11, 27, 10, 30, 0).unwrap();

        // Populate room-b with full active graph including room_ambient_workers and mission_task completed_run_id.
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

        // Deleting a single message detaches its attachment without deleting the attachment row.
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

        // Deleting room-b directly (while mission_tasks -> completed_run_id and room_ambient_workers exist) succeeds.
        assert!(
            store
                .delete_room("room-b", now)
                .await
                .expect("delete full room")
        );
        // Deleting a nonexistent room returns Ok(false) and does NOT add bogus outbox rows.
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
}
