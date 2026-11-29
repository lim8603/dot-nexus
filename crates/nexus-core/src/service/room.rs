//! Room, monotonic message timeline, streaming attachment persistence, and UI snapshot service
//! (`TASK-004`, `TASK-007`, `interface_contract.md` §2.2 & §3.1).

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use cap_std::fs::Dir;
use chrono::{DateTime, Utc};
use nexus_protocol::ws::UiSnapshotInit;
use nexus_protocol::{
    AdapterKind, AttachmentDto, ContextMetricKind, CreateRoomRequest, DomainError, ErrorCode,
    HumanIdentity, HumanPresenceDto, KillSwitchStateDto, LeaderType, LockWaiterDto, MessageDto,
    MessageListResponse, PostMessageRequest, ResourceLockDto, RoomSummary, SenderType, ThreadKind,
    ThreadStatus, WorkerMode, WorkerStatus, WorkerSummary, new_uuid_v7,
};
use rusqlite::{OptionalExtension, params};

use crate::domain::blind_guard::filter_blind_messages;
use crate::domain::media::sanitize_original_filename;
use crate::domain::mention::validate_slug;
use crate::domain::model::{
    ActorContext, DEFAULT_ROOM_TURN_BUDGET, DomainEvent, MAX_MESSAGE_BYTES, MAX_ROOM_TURN_BUDGET,
};
use crate::infra::fs::NexusDataDir;
use crate::infra::store::{HubStore, format_utc_ts};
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
    /// Optional thread filter (`None` returns main room timeline where `thread_id IS NULL`).
    pub thread_id: Option<String>,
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

/// Service coordinating rooms, monotonic message timelines, attachments, and UI snapshots.
#[derive(Clone)]
pub struct RoomService {
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
    data_dir: NexusDataDir,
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
        }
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
                    })
                },
                move |room| {
                    events.publish(DomainEvent::RoomUpdated(room.clone()));
                },
            )
            .await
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

                let limit_i64 = i64::try_from(limit).unwrap_or(50);
                let mut messages = query_messages_page(
                    conn,
                    &target_room,
                    target_thread.as_deref(),
                    after_seq,
                    before_seq,
                    limit_i64,
                )?;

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

                let next_seq = messages.last().map(|m| m.seq_id);
                Ok(MessageListResponse { messages, next_seq })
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
        let created_at = self.clock.now_utc();
        let created_at_str = format_utc_ts(created_at);
        let actor_owned = actor.clone();
        let events = Arc::clone(&self.events);

        self.store
            .write_with_post_commit(
                move |tx| {
                    let room_exists: bool = tx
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
                            ActorContext::Worker { worker_id, .. } => {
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

                    tx.execute(
                        "INSERT INTO messages (
                            message_id, room_id, thread_id, sender_type, sender_id,
                            kind, body_md, mentions_json, auto_fanout_used, created_at
                         ) VALUES (?1, ?2, ?3, ?4, ?5, 'text', ?6, '[]', 0, ?7)",
                        params![
                            message_id,
                            target_room,
                            thread_id,
                            sender_type_sql,
                            sender_id,
                            body_md,
                            created_at_str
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

                    // Human intervention on main room timeline resets autonomous turn budget counter (`BR-006`).
                    if sender_type == SenderType::Human && thread_id.is_none() {
                        tx.execute(
                            "UPDATE rooms
                             SET auto_turn_count = 0, updated_at = ?1
                             WHERE room_id = ?2",
                            params![created_at_str, target_room],
                        )
                        .map_err(map_sqlite_err)?;
                    }

                    Ok(MessageDto {
                        message_id,
                        room_id: target_room,
                        thread_id,
                        seq_id,
                        sender_type,
                        sender_id,
                        sender_display_name,
                        body_md,
                        attachments: linked_attachments,
                        created_at,
                    })
                },
                move |msg| {
                    events.publish(DomainEvent::MessagePosted(msg.clone()));
                },
            )
            .await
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
    /// (`attachments` table). If the DB transaction fails (e.g., room deleted concurrently or
    /// pending deletion), the published disk file is removed directly on the writer error path
    /// (even if the HTTP caller cancelled mid-commit) so zero orphan files remain (`FR-003`).
    pub async fn commit_uploaded_attachment(
        &self,
        _actor: &ActorContext,
        room_dir: Arc<Dir>,
        record: UploadedAttachmentCommit,
    ) -> Result<AttachmentDto, DomainError> {
        NexusDataDir::validate_single_segment(&record.room_id, "room_id")?;
        NexusDataDir::validate_single_segment(&record.attachment_id, "attachment_id")?;

        let sanitized_filename = sanitize_original_filename(&record.original_filename);
        let stored_rel_path = format!("files/{}/{}", record.room_id, record.attachment_id);
        let now_str = format_utc_ts(self.clock.now_utc());
        let byte_size_i64 = match i64::try_from(record.byte_size) {
            Ok(v) => v,
            Err(_) => {
                let _ = room_dir.remove_file(&record.attachment_id);
                return Err(DomainError::validation(
                    "Attachment byte size exceeds supported 64-bit signed range.",
                ));
            }
        };
        let att_for_cleanup = record.attachment_id.clone();

        self.store
            .write(move |tx| {
                let tx_res = (|| -> Result<AttachmentDto, DomainError> {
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
                })();

                if tx_res.is_err() {
                    // Clean up relative to the verified room_dir handle even if caller cancelled.
                    let _ = room_dir.remove_file(&att_for_cleanup);
                }
                tx_res
            })
            .await
    }

    /// Loads attachment metadata and opens its backing file handle strictly through capability
    /// handles (`open_dir_nofollow` + `FollowSymlinks::No` + single-link check) for streaming
    /// HTTP `Range` downloads (`GET /api/v1/files/{attachment_id}`, `NFR-005`).
    pub async fn open_attachment_for_download(
        &self,
        _actor: &ActorContext,
        attachment_id: &str,
    ) -> Result<OpenedAttachmentDownload, DomainError> {
        NexusDataDir::validate_single_segment(attachment_id, "attachment_id")?;
        let target_id = attachment_id.to_owned();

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
                let row: Option<AttachmentDownloadRow> = conn
                    .query_row(
                        "SELECT attachment_id, room_id, original_filename, stored_rel_path,
                                mime_type, byte_size, sha256, is_inline_safe
                         FROM attachments
                         WHERE attachment_id = ?1",
                        params![target_id],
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
    /// (`interface_contract.md` §3.1).
    pub async fn build_ui_snapshot(
        &self,
        actor: &ActorContext,
        me: HumanIdentity,
        humans_online: Vec<HumanPresenceDto>,
    ) -> Result<UiSnapshotInit, DomainError> {
        actor.require_human()?;
        self.store
            .read(move |conn| {
                let rooms = query_all_rooms(conn)?;
                let workers = query_all_workers(conn)?;
                let locks = query_all_locks(conn)?;
                let waiters = query_all_lock_waiters(conn)?;
                let global_ks: bool = conn
                    .query_row(
                        "SELECT global_kill_switch FROM hub_state WHERE id = 1",
                        [],
                        |row| row.get::<_, i64>(0).map(|v| v != 0),
                    )
                    .optional()
                    .map_err(map_sqlite_err)?
                    .unwrap_or(false);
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
                    kill_switch: KillSwitchStateDto {
                        global: global_ks,
                        rooms: killed_rooms,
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
                    (SELECT COUNT(*)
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

fn query_room_by_id(
    conn: &rusqlite::Connection,
    room_id: &str,
) -> Result<Option<RoomSummary>, DomainError> {
    conn.query_row(
        "SELECT r.room_id, r.name, r.description, r.leader_type, r.leader_id,
                r.turn_budget, r.auto_turn_count, r.kill_switch,
                (SELECT COUNT(*)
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
    Ok(RoomSummary {
        room_id: row.get(0)?,
        name: row.get(1)?,
        description: row.get(2)?,
        leader_type,
        leader_id: row.get(4)?,
        turn_budget: u32::try_from(row.get::<_, i64>(5)?).unwrap_or(0),
        auto_turn_count: u32::try_from(row.get::<_, i64>(6)?).unwrap_or(0),
        kill_switch: row.get::<_, i64>(7)? != 0,
        ambient_worker_count: u32::try_from(row.get::<_, i64>(8)?).unwrap_or(0),
    })
}

fn query_messages_page(
    conn: &rusqlite::Connection,
    room_id: &str,
    thread_id: Option<&str>,
    after_seq: Option<i64>,
    before_seq: Option<i64>,
    limit: i64,
) -> Result<Vec<MessageDto>, DomainError> {
    let mut raw_messages = Vec::new();
    let reverse_after = after_seq.is_none();

    let sql = match (
        thread_id.is_some(),
        after_seq.is_some(),
        before_seq.is_some(),
    ) {
        (true, true, _) => {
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
             LEFT JOIN workers w ON m.sender_type = 'worker' AND w.worker_id = m.sender_id
             WHERE m.room_id = ?1 AND m.thread_id = ?2 AND m.seq_id > ?3
             ORDER BY m.seq_id ASC
             LIMIT ?4"
        }
        (true, false, true) => {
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
             LEFT JOIN workers w ON m.sender_type = 'worker' AND w.worker_id = m.sender_id
             WHERE m.room_id = ?1 AND m.thread_id = ?2 AND m.seq_id < ?3
             ORDER BY m.seq_id DESC
             LIMIT ?4"
        }
        (true, false, false) => {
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
             LEFT JOIN workers w ON m.sender_type = 'worker' AND w.worker_id = m.sender_id
             WHERE m.room_id = ?1 AND m.thread_id = ?2
             ORDER BY m.seq_id DESC
             LIMIT ?3"
        }
        (false, true, _) => {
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
             LEFT JOIN workers w ON m.sender_type = 'worker' AND w.worker_id = m.sender_id
             WHERE m.room_id = ?1 AND m.thread_id IS NULL AND m.seq_id > ?2
             ORDER BY m.seq_id ASC
             LIMIT ?3"
        }
        (false, false, true) => {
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
             LEFT JOIN workers w ON m.sender_type = 'worker' AND w.worker_id = m.sender_id
             WHERE m.room_id = ?1 AND m.thread_id IS NULL AND m.seq_id < ?2
             ORDER BY m.seq_id DESC
             LIMIT ?3"
        }
        (false, false, false) => {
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
             LEFT JOIN workers w ON m.sender_type = 'worker' AND w.worker_id = m.sender_id
             WHERE m.room_id = ?1 AND m.thread_id IS NULL
             ORDER BY m.seq_id DESC
             LIMIT ?2"
        }
    };

    let mut stmt = conn.prepare(sql).map_err(map_sqlite_err)?;
    let rows = match (thread_id, after_seq, before_seq) {
        (Some(tid), Some(after), _) => stmt
            .query_map(params![room_id, tid, after, limit], map_message_row)
            .map_err(map_sqlite_err)?,
        (Some(tid), None, Some(before)) => stmt
            .query_map(params![room_id, tid, before, limit], map_message_row)
            .map_err(map_sqlite_err)?,
        (Some(tid), None, None) => stmt
            .query_map(params![room_id, tid, limit], map_message_row)
            .map_err(map_sqlite_err)?,
        (None, Some(after), _) => stmt
            .query_map(params![room_id, after, limit], map_message_row)
            .map_err(map_sqlite_err)?,
        (None, None, Some(before)) => stmt
            .query_map(params![room_id, before, limit], map_message_row)
            .map_err(map_sqlite_err)?,
        (None, None, None) => stmt
            .query_map(params![room_id, limit], map_message_row)
            .map_err(map_sqlite_err)?,
    };

    for row in rows {
        raw_messages.push(row.map_err(map_sqlite_err)?);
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

        for msg in &mut raw_messages {
            if let Some(atts) = att_by_msg.remove(&msg.message_id) {
                msg.attachments = atts;
            }
        }
    }

    Ok(raw_messages)
}

fn map_message_row(row: &rusqlite::Row<'_>) -> Result<MessageDto, rusqlite::Error> {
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

fn query_all_workers(conn: &rusqlite::Connection) -> Result<Vec<WorkerSummary>, DomainError> {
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
            "SELECT worker_id, display_name, mode, adapter_kind, model_id,
                    supports_readonly_plan, status, active_generation,
                    context_pct, context_metric_kind, host_name
             FROM workers
             ORDER BY worker_id ASC",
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

fn parse_utc_ts_sql(raw: &str, col_idx: usize) -> Result<DateTime<Utc>, rusqlite::Error> {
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
