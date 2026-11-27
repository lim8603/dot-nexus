//! Concrete SQLite WAL Unit-of-Work store (`HubStore`) with single-writer `BEGIN IMMEDIATE`
//! serialization, embedded migrations, boot recovery, and composite-FK safe deletion transactions
//! (`ADR-001`, `data_model.md` §0–§4, `TASK-002`).

use std::collections::HashSet;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, mpsc};
use std::thread;

use chrono::{DateTime, SecondsFormat, Utc};
use nexus_protocol::{DomainError, ErrorCode, InternalReasonCode};
use rusqlite::{
    Connection, ErrorCode as SqliteErrorCode, OpenFlags, Transaction, TransactionBehavior, params,
};
use tokio::sync::oneshot;

use crate::infra::fs::NexusDataDir;

/// Embedded forward-only SQL schema baseline migration v1 (`data_model.md` §4).
const MIGRATION_V1_SQL: &str = include_str!("migrations/0001_initial_schema.sql");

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
    /// Non-terminal `queued`/`running` runs marked `cancelled` with `ERR_HUB_RESTARTED` (`REQ-008 R4`, `REQ-014 R5`).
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
}

/// Outcome of an idempotent outbox file deletion sweep (`data_model.md` §1.18–§1.19).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FileSweepReport {
    /// Outbox rows whose filesystem targets were removed (or already absent) and cleared from DB.
    pub removed: usize,
    /// Outbox rows whose deletion was refused or failed transiently (attempts incremented for retry).
    pub failed: usize,
    /// Quarantined rows skipped safely without blocking valid rows (`REQ-014 R2`).
    pub quarantined: usize,
}

#[derive(Debug, Clone)]
struct PendingDeletionRow {
    rowid: i64,
    path_rel: Option<String>,
    target_kind: Option<String>,
    room_id: Option<String>,
    attachment_id: Option<String>,
}

type WriterJob = Box<dyn FnOnce(&mut Connection) + Send + 'static>;

struct StoreInner {
    backend: StoreBackend,
    writer_tx: mpsc::Sender<WriterJob>,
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

/// Concrete Unit-of-Work SQLite persistence boundary directly injected into `service` modules
/// (`ADR-001`, `REQ-006 R5`).
///
/// All write operations are strictly serialized on a dedicated writer OS thread inside
/// `BEGIN IMMEDIATE` transactions, preventing `SQLITE_BUSY` races and avoiding blocking Tokio
/// async worker threads. File-backed reads execute on dedicated read-only WAL connections via
/// `spawn_blocking`, and in-memory reads enforce `PRAGMA query_only = ON`.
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

    /// Executes a strictly read-only query without blocking Tokio async worker threads.
    ///
    /// Both `File` (separate read-only WAL connection) and `InMemory` (RAII `PRAGMA query_only = ON`)
    /// reject any write statements inside `op` (`REQ-014 R4`).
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
                    let outcome = match QueryOnlyGuard::enter(conn) {
                        Ok(_guard) => op(conn),
                        Err(err) => Err(err),
                    };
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
    /// (`data_model.md` §1.10, §1.12, §1.18, `ADR-006`, `REQ-008 R4`, `REQ-014 R5`, `NFR-006`).
    pub async fn recover_on_boot(
        &self,
        now: DateTime<Utc>,
    ) -> Result<BootRecoveryReport, DomainError> {
        let now_str = format_utc_ts(now);
        let restart_reason = InternalReasonCode::ErrHubRestarted.as_str();

        self.write(move |tx| {
            let cancelled_runs = tx
                .execute(
                    "UPDATE worker_runs
                     SET status = 'cancelled',
                         finished_at = ?1,
                         error_message = CASE
                             WHEN error_message IS NULL OR TRIM(error_message) = '' THEN ?2
                             WHEN error_message = ?2 OR error_message LIKE (?2 || ':%') THEN error_message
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

            let cleared_waiters = tx
                .execute("DELETE FROM lock_waiters", [])
                .map_err(map_sqlite_error)?;

            let expired_locks = tx
                .execute("DELETE FROM locks WHERE expires_at <= ?1", params![now_str])
                .map_err(map_sqlite_error)?;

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

            Ok(BootRecoveryReport {
                cancelled_runs,
                offlined_workers,
                cleared_waiters,
                expired_locks,
                pending_file_deletions: usize::try_from(pending_file_deletions).unwrap_or(0),
                quarantined_file_deletions: usize::try_from(quarantined_file_deletions)
                    .unwrap_or(0),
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

    /// Deletes an entire room in the canonical 9-step `BEGIN IMMEDIATE` transaction and enqueues
    /// strictly scoped (`target_kind`, `room_id`, `attachment_id`) outbox records into
    /// `pending_file_deletions` before commit (`data_model.md` §1.19, `REQ-004 R6`, `REQ-014 R1`).
    ///
    /// Disk deletion is NEVER performed before DB commit; callers invoke
    /// [`HubStore::sweep_pending_file_deletions`] after this method returns `Ok(true)`.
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

            // Step 1: Enqueue attachment file entries verified against (room_id, attachment_id),
            // quarantining any corrupted metadata rather than deleting outside room scope.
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
                let segment_ok =
                    NexusDataDir::validate_single_segment(&attachment_id, "attachment_id").is_ok();
                if segment_ok && stored_rel_path == expected_rel {
                    tx.execute(
                        "INSERT OR IGNORE INTO pending_file_deletions
                            (path_rel, target_kind, room_id, attachment_id, created_at)
                         VALUES (?1, 'attachment_file', ?2, ?3, ?4)",
                        params![expected_rel, room_id, attachment_id, now_str],
                    )
                    .map_err(map_sqlite_error)?;
                } else {
                    let quarantine_key = format!("quarantined:room_{room_id}_att_{attachment_id}");
                    tx.execute(
                        "INSERT OR IGNORE INTO pending_file_deletions
                            (path_rel, target_kind, room_id, attachment_id, created_at, last_error)
                         VALUES (?1, 'quarantined', ?2, ?3, ?4, 'mismatched_attachment_stored_rel_path')",
                        params![quarantine_key, room_id, attachment_id, now_str],
                    )
                    .map_err(map_sqlite_error)?;
                }
            }

            tx.execute(
                "INSERT OR IGNORE INTO pending_file_deletions
                    (path_rel, target_kind, room_id, attachment_id, created_at)
                 VALUES (?1, 'room_dir', ?2, NULL, ?3)",
                params![room_files_dir_rel, room_id, now_str],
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

    /// Idempotently sweeps committed `pending_file_deletions` entries from disk (`NFR-006`,
    /// `REQ-014 R1/R2`).
    ///
    /// - Skips `quarantined` rows without blocking valid deletions.
    /// - Executes `attachment_file` deletions before `room_dir` deletions.
    /// - Enforces strict `(target_kind, room_id, attachment_id)` binding and symlink/reparse-point
    ///   containment via [`NexusDataDir::delete_attachment_file`] and [`NexusDataDir::delete_room_dir`].
    /// - Tolerates corrupt rows without aborting the sweep, recording `last_error` and incrementing `attempts`.
    pub async fn sweep_pending_file_deletions(
        &self,
        data_dir: &NexusDataDir,
    ) -> Result<FileSweepReport, DomainError> {
        let (mut actionable, quarantined_count): (Vec<PendingDeletionRow>, usize) = self
            .read(|conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT rowid, path_rel, target_kind, room_id, attachment_id
                         FROM pending_file_deletions
                         ORDER BY rowid ASC",
                    )
                    .map_err(map_sqlite_error)?;
                let rows = stmt
                    .query_map([], |row| {
                        Ok(PendingDeletionRow {
                            rowid: row.get::<_, i64>(0)?,
                            path_rel: row.get::<_, Option<String>>(1)?,
                            target_kind: row.get::<_, Option<String>>(2)?,
                            room_id: row.get::<_, Option<String>>(3)?,
                            attachment_id: row.get::<_, Option<String>>(4)?,
                        })
                    })
                    .map_err(map_sqlite_error)?;

                let mut actionable = Vec::new();
                let mut quarantined = 0usize;
                for entry in rows.flatten() {
                    if entry.target_kind.as_deref() == Some("quarantined") {
                        quarantined += 1;
                    } else {
                        actionable.push(entry);
                    }
                }
                Ok((actionable, quarantined))
            })
            .await?;

        if actionable.is_empty() {
            return Ok(FileSweepReport {
                removed: 0,
                failed: 0,
                quarantined: quarantined_count,
            });
        }

        // Process `attachment_file` entries strictly before `room_dir` entries.
        actionable.sort_by_key(|row| match row.target_kind.as_deref() {
            Some("attachment_file") => 0u8,
            Some("room_dir") => 1u8,
            _ => 2u8,
        });

        let dir_clone = data_dir.clone();
        let (succeeded_rowids, failed_rows) = tokio::task::spawn_blocking(move || {
            let mut succeeded = Vec::new();
            let mut failed: Vec<(i64, String)> = Vec::new();

            for entry in actionable {
                match execute_scoped_deletion(&dir_clone, &entry) {
                    Ok(()) => succeeded.push(entry.rowid),
                    Err(reason) => failed.push((entry.rowid, reason)),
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

        let removed_count = succeeded_rowids.len();
        let failed_count = failed_rows.len();

        self.write(move |tx| {
            for rowid in succeeded_rowids {
                tx.execute(
                    "DELETE FROM pending_file_deletions WHERE rowid = ?1",
                    params![rowid],
                )
                .map_err(map_sqlite_error)?;
            }
            for (rowid, reason) in failed_rows {
                tx.execute(
                    "UPDATE pending_file_deletions
                     SET attempts = attempts + 1,
                         last_error = ?2
                     WHERE rowid = ?1",
                    params![rowid, reason],
                )
                .map_err(map_sqlite_error)?;
            }
            Ok(())
        })
        .await?;

        Ok(FileSweepReport {
            removed: removed_count,
            failed: failed_count,
            quarantined: quarantined_count,
        })
    }
}

fn execute_scoped_deletion(
    data_dir: &NexusDataDir,
    entry: &PendingDeletionRow,
) -> Result<(), String> {
    let path_rel = entry
        .path_rel
        .as_deref()
        .ok_or_else(|| "missing_path_rel".to_owned())?;
    let target_kind = entry
        .target_kind
        .as_deref()
        .ok_or_else(|| "missing_target_kind".to_owned())?;
    let room_id = entry
        .room_id
        .as_deref()
        .ok_or_else(|| "missing_room_id".to_owned())?;

    match target_kind {
        "attachment_file" => {
            let attachment_id = entry
                .attachment_id
                .as_deref()
                .ok_or_else(|| "missing_attachment_id".to_owned())?;
            let expected = format!("files/{room_id}/{attachment_id}");
            if path_rel != expected {
                return Err("outbox_path_room_attachment_mismatch".to_owned());
            }
            data_dir
                .delete_attachment_file(room_id, attachment_id)
                .map_err(|err| err.code.as_str().to_owned())
        }
        "room_dir" => {
            if entry.attachment_id.is_some() {
                return Err("room_dir_must_not_specify_attachment_id".to_owned());
            }
            let expected = format!("files/{room_id}");
            if path_rel != expected {
                return Err("outbox_path_room_dir_mismatch".to_owned());
            }
            data_dir
                .delete_room_dir(room_id)
                .map_err(|err| err.code.as_str().to_owned())
        }
        _ => Err("unsupported_target_kind".to_owned()),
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

        // v2: upgrade any legacy v1 DB with structured pending_file_deletions, quarantine corrupt
        // legacy NULL/malformed outbox rows, install NOT NULL TEXT PK guards, and add reverse
        // message integrity triggers (REQ-014 R1, R2, R3).
        if !applied.contains(&2) {
            apply_v2_hardening(tx, &now_str)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at)
                 VALUES (2, '0002_pk_outbox_and_message_hardening', ?1)",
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

fn apply_v2_hardening(tx: &Transaction<'_>, now_str: &str) -> Result<(), DomainError> {
    // 1. Rebuild legacy pending_file_deletions if it lacks `target_kind`.
    let has_target_kind = table_has_column(tx, "pending_file_deletions", "target_kind")?;
    if !has_target_kind {
        let legacy_rows: Vec<(i64, Option<String>, Option<String>, i64)> = {
            let mut stmt = tx
                .prepare("SELECT rowid, path_rel, created_at, attempts FROM pending_file_deletions ORDER BY rowid ASC")
                .map_err(map_sqlite_error)?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, i64>(3).unwrap_or(0),
                    ))
                })
                .map_err(map_sqlite_error)?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r.map_err(map_sqlite_error)?);
            }
            out
        };

        tx.execute_batch(
            "DROP TABLE pending_file_deletions;
             CREATE TABLE pending_file_deletions (
                 path_rel TEXT PRIMARY KEY NOT NULL,
                 target_kind TEXT NOT NULL CHECK (target_kind IN ('attachment_file', 'room_dir', 'quarantined')),
                 room_id TEXT NOT NULL,
                 attachment_id TEXT NULL,
                 created_at TEXT NOT NULL,
                 attempts INTEGER NOT NULL DEFAULT 0,
                 last_error TEXT NULL,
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
             );",
        )
        .map_err(map_sqlite_error)?;

        for (rowid, path_opt, created_opt, attempts) in legacy_rows {
            let created_at = created_opt.unwrap_or_else(|| now_str.to_owned());
            match classify_legacy_outbox_path(path_opt.as_deref()) {
                LegacyOutboxClassification::AttachmentFile {
                    path_rel,
                    room_id,
                    attachment_id,
                } => {
                    tx.execute(
                        "INSERT OR IGNORE INTO pending_file_deletions
                            (path_rel, target_kind, room_id, attachment_id, created_at, attempts)
                         VALUES (?1, 'attachment_file', ?2, ?3, ?4, ?5)",
                        params![path_rel, room_id, attachment_id, created_at, attempts],
                    )
                    .map_err(map_sqlite_error)?;
                }
                LegacyOutboxClassification::RoomDir { path_rel, room_id } => {
                    tx.execute(
                        "INSERT OR IGNORE INTO pending_file_deletions
                            (path_rel, target_kind, room_id, attachment_id, created_at, attempts)
                         VALUES (?1, 'room_dir', ?2, NULL, ?3, ?4)",
                        params![path_rel, room_id, created_at, attempts],
                    )
                    .map_err(map_sqlite_error)?;
                }
                LegacyOutboxClassification::Quarantine(reason) => {
                    let quarantine_key = format!("quarantined:legacy_rowid_{rowid}");
                    tx.execute(
                        "INSERT OR IGNORE INTO pending_file_deletions
                            (path_rel, target_kind, room_id, attachment_id, created_at, attempts, last_error)
                         VALUES (?1, 'quarantined', '', NULL, ?2, ?3, ?4)",
                        params![quarantine_key, created_at, attempts, reason],
                    )
                    .map_err(map_sqlite_error)?;
                }
            }
        }
    }

    // 2. For any legacy v1 table whose TEXT PK column lacks NOT NULL, install strict BEFORE INSERT/UPDATE guards.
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

    // 3. Ensure reverse message update integrity triggers exist on upgraded v1 DBs (REQ-014 R3).
    tx.execute_batch(MESSAGE_INTEGRITY_TRIGGERS_SQL)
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

fn classify_legacy_outbox_path(path_opt: Option<&str>) -> LegacyOutboxClassification {
    let Some(path) = path_opt else {
        return LegacyOutboxClassification::Quarantine("legacy_null_path_rel".to_owned());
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
            assert_eq!(mig_count, 2);

            let writer_sync: i64 = store
                .write(|tx| {
                    tx.query_row("PRAGMA synchronous;", [], |r| r.get(0))
                        .map_err(super::map_sqlite_error)
                })
                .await
                .expect("writer synchronous");
            assert_eq!(writer_sync, 2);
        }

        // Re-opening existing DB must be idempotent without re-running migrations.
        {
            let reopened = HubStore::open_file(&db_path).expect("reopen file store");
            let mig_count: i64 = reopened
                .read(|conn| {
                    conn.query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| r.get(0))
                        .map_err(super::map_sqlite_error)
                })
                .await
                .expect("read migration count after reopen");
            assert_eq!(mig_count, 2);
        }

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn enforces_not_null_on_all_13_text_primary_keys() {
        let store = HubStore::in_memory().expect("open store");
        seed_base_fixtures(&store).await;

        // Every one of the 13 TEXT PK columns must have notnull = 1 in PRAGMA table_info.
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

        // Verify explicit NULL and omitted PK inserts are rejected by SQLite.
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
                    "INSERT INTO pending_file_deletions (path_rel, target_kind, room_id, attachment_id, created_at)
                     VALUES (NULL, 'room_dir', 'room-b', NULL, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(null_outbox.is_err());
    }

    #[tokio::test]
    async fn legacy_v1_fixture_upgrades_via_v2_quarantines_null_row_and_sweeps_valid_files() {
        let tmp_dir =
            std::env::temp_dir().join(format!("dot-nexus-legacy-v1-test-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(&tmp_dir);
        let db_path = data_dir.db_path();
        std::fs::create_dir_all(&tmp_dir).expect("create temp dir");

        // Build an authentic legacy v1 DB (TEXT PRIMARY KEY without NOT NULL, old pending_file_deletions)
        // containing BOTH a corrupt NULL-key outbox row AND a valid file deletion row.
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
                 INSERT INTO pending_file_deletions (path_rel, created_at, attempts) VALUES (NULL, '2026-11-27T00:00:00Z', 0);
                 INSERT INTO pending_file_deletions (path_rel, created_at, attempts) VALUES ('files/legacy-room/att-valid', '2026-11-27T00:00:00Z', 0);
                 INSERT INTO pending_file_deletions (path_rel, created_at, attempts) VALUES ('files/legacy-room', '2026-11-27T00:00:00Z', 0);",
            )
            .expect("create legacy v1 fixture");
        }

        // Create the valid legacy attachment file on disk.
        let valid_file = data_dir.files_dir().join("legacy-room").join("att-valid");
        std::fs::create_dir_all(valid_file.parent().expect("parent")).expect("mkdir");
        std::fs::write(&valid_file, b"legacy").expect("write valid file");

        // Re-opening runs v2 migration: quarantines the NULL row, preserves valid rows, adds NOT NULL PK triggers.
        let store = HubStore::open_file(&db_path).expect("upgrade legacy v1 store");

        let sweep = store
            .sweep_pending_file_deletions(&data_dir)
            .await
            .expect("sweep upgraded outbox");
        assert_eq!(sweep.removed, 2);
        assert_eq!(sweep.failed, 0);
        assert_eq!(sweep.quarantined, 1);
        assert!(!valid_file.exists());
        assert!(!data_dir.files_dir().join("legacy-room").exists());

        // Upgraded legacy tables must now reject NULL PK inserts via v2 NOT NULL triggers.
        let null_room = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO rooms (room_id, name, created_at, updated_at)
                     VALUES (NULL, 'bad-legacy-null', ?1, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)
            })
            .await;
        assert!(null_room.is_err());

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn read_enforces_query_only_on_both_in_memory_and_file_backends() {
        let tmp_dir =
            std::env::temp_dir().join(format!("dot-nexus-readonly-test-{}", new_uuid_v7()));
        let db_path = NexusDataDir::new(&tmp_dir).db_path();

        let mem_store = HubStore::in_memory().expect("open in-memory");
        let file_store = HubStore::open_file(&db_path).expect("open file");

        for (label, store) in [("in_memory", mem_store), ("file", file_store)] {
            // Normal SELECT succeeds inside read().
            let count: i64 = store
                .read(|conn| {
                    conn.query_row("SELECT COUNT(*) FROM rooms", [], |r| r.get(0))
                        .map_err(super::map_sqlite_error)
                })
                .await
                .expect("read query succeeds");
            assert_eq!(count, 1, "{label}: initial #general room");

            // Any write inside read() MUST fail on both backends.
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

            // Follow-up write() MUST still succeed (verifying QueryOnlyGuard restored query_only=OFF).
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

        // 5. REQ-005 R2: mission_tasks partial snapshot rejected.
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

        // 6. REQ-014 R1: attachments.stored_rel_path cross-room mismatch rejected by DB CHECK.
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

        // Trigger rejects setting root_message_id from another room.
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

        // REQ-014 R3: Mutating linked root message's room_id or thread_id is rejected.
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

        // REQ-014 R3: Mutating linked conclusion message's kind or thread_id is rejected.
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

        // Create a real OS link (NTFS junction on Windows, symlink on Unix) from files/room-link -> outside_dir.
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

        // Enqueue both attachment_file and room_dir targeting the linked room, plus a valid room to ensure sweep keeps working.
        let valid_file = data_dir.files_dir().join("room-ok").join("att-ok");
        std::fs::create_dir_all(valid_file.parent().expect("parent")).expect("create room-ok");
        std::fs::write(&valid_file, b"removable").expect("write valid file");

        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO pending_file_deletions (path_rel, target_kind, room_id, attachment_id, created_at)
                     VALUES ('files/room-link/sentinel.txt', 'attachment_file', 'room-link', 'sentinel.txt', ?1),
                            ('files/room-link', 'room_dir', 'room-link', NULL, ?1),
                            ('files/room-ok/att-ok', 'attachment_file', 'room-ok', 'att-ok', ?1),
                            ('files/room-ok', 'room_dir', 'room-ok', NULL, ?1)",
                    params![TS],
                )
                .map_err(super::map_sqlite_error)?;
                Ok(())
            })
            .await
            .expect("insert outbox entries");

        // Also confirm DB CHECK rejects mismatched room_id vs path_rel targeting adjacent room-safe.
        let mismatched = store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO pending_file_deletions (path_rel, target_kind, room_id, attachment_id, created_at)
                     VALUES ('files/room-safe/keep.txt', 'attachment_file', 'room-other', 'keep.txt', ?1)",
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

        // Remove the junction/symlink itself before cleaning up temp directory.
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

        // Delete worker preserves mission_tasks completion snapshot while detaching completed_run_id.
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
    async fn boot_recovery_records_canonical_err_hub_restarted_and_preserves_budgets() {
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
        assert_eq!(report.cancelled_runs, 2);
        assert_eq!(report.offlined_workers, 1);
        assert_eq!(report.cleared_waiters, 1);
        assert_eq!(report.expired_locks, 1);

        let (err_q, err_r, succeeded_count, active_lock_count, auto_turn_count): (
            Option<String>,
            Option<String>,
            i64,
            i64,
            i64,
        ) = store
            .read(|conn| {
                let err_q: Option<String> = conn
                    .query_row(
                        "SELECT error_message FROM worker_runs WHERE run_id = 'run-q'",
                        [],
                        |r| r.get(0),
                    )
                    .expect("err_q");
                let err_r: Option<String> = conn
                    .query_row(
                        "SELECT error_message FROM worker_runs WHERE run_id = 'run-r'",
                        [],
                        |r| r.get(0),
                    )
                    .expect("err_r");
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
                Ok((err_q, err_r, sc, lc, turns))
            })
            .await
            .expect("verify post-boot state");
        assert_eq!(err_q.as_deref(), Some("ERR_HUB_RESTARTED"));
        assert_eq!(
            err_r.as_deref(),
            Some("ERR_HUB_RESTARTED: prior diagnostic note")
        );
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
}
