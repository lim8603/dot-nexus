//! Two-phase atomic context handoff service (`ADR-005`, `FR-009`, `US-006`, `TASK-012`).
//!
//! Coordinates:
//! - `POST /api/v1/workers/{worker_id}/handoff` (`Human | Room Leader Worker`, `mcp_only` 409 hint,
//!   `Busy` scheduling vs `Idle` immediate `handoff.trigger` delivery via `WorkerOutboundGate`),
//! - Phase 1 durable persistence (`.nexus/handoffs/<worker_id>/<handoff_id>.md` atomic write +
//!   SQLite `handoffs(status = 'pending')`),
//! - Phase 2 atomic generation transition (`#N -> #N+1`, `active_session_handle`, `context_pct = 0`,
//!   `turn_count_in_gen = 0`, `handoff_requested = 0`, single room system announcement +
//!   `announced_at` in one `BEGIN IMMEDIATE` transaction),
//! - Phase 3 idempotent `handoff.commit` ACK replay without duplicate transitions or announcements.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use nexus_protocol::ws::WorkerServerFrame;
use nexus_protocol::{
    DomainError, ErrorCode, HandoffTriggerKind, MessageDto, TriggerHandoffRequest,
    TriggerHandoffResponse, WorkerSummary, new_uuid_v7,
};
use rusqlite::{Connection, OptionalExtension, params};

use crate::domain::auth::validate_worker_id;
use crate::domain::model::{ActorContext, DEFAULT_ROOM_ID, DomainEvent, MAX_MESSAGE_BYTES};
use crate::infra::fs::NexusDataDir;
use crate::infra::store::{HubStore, format_utc_ts};
use crate::ports::{Clock, EventPublisher};
use crate::service::dispatch::DispatchService;
use crate::service::room::{
    insert_room_system_event_in_tx, query_messages_page, query_worker_by_id,
    verify_active_worker_connection_in_tx,
};
use crate::service::worker::WorkerSessionIdentity;

/// Maximum UTF-8 byte length for an optional handoff trigger note.
const MAX_HANDOFF_NOTE_BYTES: usize = 2048;

/// Maximum UTF-8 byte length for a backend `new_session_handle`.
const MAX_SESSION_HANDLE_BYTES: usize = 512;

/// Maximum UTF-8 byte length for a handoff failure diagnostic.
const MAX_HANDOFF_ERROR_BYTES: usize = 2048;

/// Maximum number of recent room messages attached to `handoff.trigger` for fallback & bootstrap
/// (`ADR-005` Phase 1).
const HANDOFF_RECENT_CONTEXT_LIMIT: i64 = 30;

/// Manual structured summary prompt returned in `409 ERR_HANDOFF_CONFLICT` details when a caller
/// attempts `/handoff` on an `mcp_only` worker whose LLM session lifecycle is not daemon-managed
/// (`ADR-005` §4, `interface_contract.md` §2.5).
pub const MANUAL_HANDOFF_SUMMARY_PROMPT: &str = "\
This worker runs in `mcp_only` mode (session lifecycle is managed by your IDE/CLI host, not `dot-nexus agent`). \
To hand off context manually, ask your active session to summarize its state using the 5 required sections:\n\
## Goal\n\
## Confirmed Decisions\n\
## Changed Files & State\n\
## Open Tasks\n\
## Next Action\n\
Then open a fresh host session and paste the summary as your opening context.";

/// In-memory metadata for a scheduled or in-flight handoff trigger.
#[derive(Debug, Clone)]
struct ScheduledHandoff {
    handoff_id: String,
    trigger_kind: HandoffTriggerKind,
    room_id: String,
    /// Connection ID to which `handoff.trigger` has already been dispatched, or `None` while
    /// deferred behind an active `Busy` run.
    dispatched_connection_id: Option<String>,
}

/// Result returned by [`HandoffService::handle_phase1_saved`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Phase1SavedOutcome {
    /// Handoff identifier.
    pub handoff_id: String,
    /// Source generation `#N`.
    pub from_generation: u64,
    /// Canonical relative summary path (`handoffs/<worker_id>/<handoff_id>.md`).
    pub summary_rel_path: String,
}

/// Result returned by [`HandoffService::handle_commit`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandoffCommitOutcome {
    /// Handoff identifier.
    pub handoff_id: String,
    /// New authoritative active generation `#N+1`.
    pub active_generation: u64,
    /// `true` when this commit was an idempotent ACK replay of an already-completed handoff.
    pub was_idempotent: bool,
}

/// Prepared deferred handoff candidate read from a single SQLite snapshot before serialized
/// outbound gate re-verification and dispatch (`REQ-075 R1`).
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct DeferredHandoffCandidate {
    /// Target worker identifier.
    pub worker_id: String,
    /// Worker connection identifier observed in the read snapshot.
    pub connection_id: String,
    /// Active generation observed in the read snapshot.
    pub active_generation: u64,
    /// Reserved handoff identifier.
    pub handoff_id: String,
    /// Trigger kind (`threshold`, `manual`, or `boundary`).
    pub trigger_kind: HandoffTriggerKind,
    /// Originating room identifier for context and completion announcement.
    pub room_id: String,
    /// Optional human/leader handoff note.
    pub note: Option<String>,
    /// Recent room context items loaded in the same snapshot.
    pub recent_context: Vec<serde_json::Value>,
    /// Previous completed handoff ID whose summary markdown may be attached.
    pub previous_handoff_id: Option<String>,
}

/// Outcome of attempting to roll back an unsent immediate manual trigger (`REQ-077 R1/R2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RevertUnsentOutcome {
    /// Confirmed the reservation was never dispatched and cleared `workers.handoff_requested`.
    Reverted,
    /// Another concurrent task already dispatched (or progressed) this exact `handoff_id`.
    AlreadyDispatched,
    /// Reservation was already cleared or superseded by another `handoff_id`.
    NoOp,
}

type TestPauseHook = (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);

/// Service coordinating `#N -> #N+1` generation handoffs and idempotent commit acknowledgements.
#[derive(Clone)]
pub struct HandoffService {
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
    dispatch: DispatchService,
    data_dir: NexusDataDir,
    scheduled: Arc<Mutex<HashMap<String, ScheduledHandoff>>>,
    /// Per-worker async serialization guard for Phase 1 disk writes + DB commits (`REQ-073 R3`).
    phase1_locks: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    /// Optional one-shot test pause before immediate trigger dispatch (`REQ-077 R2`).
    pause_before_immediate_send: Arc<Mutex<Option<TestPauseHook>>>,
    /// Optional one-shot test pause before unsent rollback after send error (`REQ-077 R1`).
    pause_before_revert: Arc<Mutex<Option<TestPauseHook>>>,
    /// Optional test counter forcing the next N `revert_unsent_trigger_once` SQLite writes to
    /// fail with `ERR_INTERNAL` (`REQ-078 R2`).
    fail_next_revert_writes: Arc<std::sync::atomic::AtomicUsize>,
    /// Deferred `(worker_id, handoff_id)` rollbacks that still need reconciliation after
    /// transient SQLite write failures (`REQ-078 R2`).
    pending_unsent_reverts: Arc<Mutex<Vec<(String, String)>>>,
    /// Single-flight flag ensuring at most one background reconciler task runs at a time.
    unsent_revert_reconciler_running: Arc<std::sync::atomic::AtomicBool>,
}

impl HandoffService {
    /// Creates a new `HandoffService` wired to `HubStore`, ports, `DispatchService`, and `.nexus/`.
    #[must_use]
    pub fn new(
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
        dispatch: DispatchService,
        data_dir: impl Into<PathBuf>,
    ) -> Self {
        Self {
            store,
            clock,
            events,
            dispatch,
            data_dir: NexusDataDir::new(data_dir),
            scheduled: Arc::new(Mutex::new(HashMap::new())),
            phase1_locks: Arc::new(Mutex::new(HashMap::new())),
            pause_before_immediate_send: Arc::new(Mutex::new(None)),
            pause_before_revert: Arc::new(Mutex::new(None)),
            fail_next_revert_writes: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            pending_unsent_reverts: Arc::new(Mutex::new(Vec::new())),
            unsent_revert_reconciler_running: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// Test hook: forces the next `count` `revert_unsent_trigger_once` SQLite writes to fail with
    /// `ERR_INTERNAL` so transient rollback write recovery can be verified deterministically
    /// (`REQ-078 R2`).
    #[doc(hidden)]
    pub fn fail_next_revert_writes_for_test(&self, count: usize) {
        self.fail_next_revert_writes
            .store(count, std::sync::atomic::Ordering::SeqCst);
    }

    /// Test hook: pauses the next immediate `trigger_handoff` right after SQLite reservation
    /// commit and before `enqueue_handoff_trigger_if_reserved` (`REQ-077 R2`).
    #[doc(hidden)]
    pub fn pause_next_before_immediate_send_for_test(
        &self,
    ) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        let reached = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        *self
            .pause_before_immediate_send
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) =
            Some((Arc::clone(&reached), Arc::clone(&release)));
        (reached, release)
    }

    /// Test hook: pauses the next `trigger_handoff` rollback right after `enqueue_handoff_trigger_if_reserved`
    /// fails/returns `false` and before `revert_unsent_trigger` acquires the worker gate (`REQ-077 R1`).
    #[doc(hidden)]
    pub fn pause_next_before_revert_for_test(
        &self,
    ) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        let reached = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        *self
            .pause_before_revert
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) =
            Some((Arc::clone(&reached), Arc::clone(&release)));
        (reached, release)
    }

    fn phase1_lock(&self, worker_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self
            .phase1_locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Arc::clone(
            map.entry(worker_id.to_owned())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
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

    /// Handles `POST /api/v1/workers/{worker_id}/handoff` (`interface_contract.md` §2.5, `ADR-005`).
    ///
    /// Authorization: any authenticated Human (`Admin` | `Member`) or a connected Worker that
    /// currently holds Room Leader status (`403 ERR_NOT_LEADER` otherwise).
    ///
    /// - Rejects `mcp_only` workers with `409 ERR_HANDOFF_CONFLICT` + manual summary prompt hint.
    /// - Rejects workers with queued or running mission planning with `409 ERR_PLAN_LOCKED`.
    /// - Rejects offline workers or workers with an existing scheduled/pending handoff with `409`.
    /// - Schedules `handoff_requested = 1` when `Busy` (`status = "scheduled"`), or immediately
    ///   dispatches `handoff.trigger` via `WorkerOutboundGate` when `Idle` (`status = "pending"`).
    pub async fn trigger_handoff(
        &self,
        actor: &ActorContext,
        worker_id: &str,
        req: TriggerHandoffRequest,
    ) -> Result<TriggerHandoffResponse, DomainError> {
        // Run the entire reservation -> immediate delivery -> unsent rollback flow inside a
        // cancellation-safe owned task so an HTTP disconnect at ANY await point (during SQLite
        // commit, immediate send, or rollback) can never leave an orphaned reservation or miss
        // post-commit queue drain (`REQ-078 R1`).
        let svc = self.clone();
        let actor_owned = actor.clone();
        let worker_id_owned = worker_id.to_owned();
        let handle = tokio::spawn(async move {
            svc.trigger_handoff_inner(&actor_owned, &worker_id_owned, req)
                .await
        });
        handle.await.map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Handoff trigger task terminated unexpectedly: {err}"),
            )
        })?
    }

    async fn trigger_handoff_inner(
        &self,
        actor: &ActorContext,
        worker_id: &str,
        req: TriggerHandoffRequest,
    ) -> Result<TriggerHandoffResponse, DomainError> {
        self.reconcile_pending_unsent_reverts_for_worker(worker_id)
            .await;
        validate_worker_id(worker_id)?;
        let note = normalize_optional_text(req.note, MAX_HANDOFF_NOTE_BYTES, "note")?;
        let requested_room_id = req
            .room_id
            .map(|r| r.trim().to_owned())
            .filter(|r| !r.is_empty());

        let actor_owned = actor.clone();
        let worker_id_owned = worker_id.to_owned();
        let trigger_kind = req.trigger_kind;
        let note_tx = note.clone();
        let handoff_id = new_uuid_v7();
        let handoff_id_tx = handoff_id.clone();
        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let scheduled_post = Arc::clone(&self.scheduled);

        struct ImmediateTriggerData {
            connection_id: String,
            recent_context: Vec<serde_json::Value>,
            previous_handoff_id: Option<String>,
        }
        struct TriggerCommit {
            handoff_id: String,
            worker_id: String,
            room_id: String,
            from_generation: u64,
            status_label: String,
            worker_summary: Option<WorkerSummary>,
            immediate: Option<ImmediateTriggerData>,
        }

        let commit = self
            .store
            .write_with_post_commit(
                move |tx| -> Result<TriggerCommit, DomainError> {
                    let now_str = format_utc_ts(clock_tx.now_utc());

                    // 1. Verify caller authorization & resolve target room.
                    let resolved_room_id = match &actor_owned {
                        ActorContext::Human { .. } => {
                            if let Some(ref rid) = requested_room_id {
                                let exists: bool = tx
                                    .query_row(
                                        "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
                                        params![rid],
                                        |r| r.get::<_, i64>(0).map(|v| v != 0),
                                    )
                                    .map_err(map_sqlite_err)?;
                                if !exists {
                                    return Err(DomainError::not_found(format!(
                                        "Room '{rid}' was not found."
                                    )));
                                }
                                rid.clone()
                            } else {
                                DEFAULT_ROOM_ID.to_owned()
                            }
                        }
                        ActorContext::Worker {
                            worker_id: caller_wid,
                            connection_id,
                            conn_epoch,
                        } => {
                            verify_active_worker_connection_in_tx(
                                tx,
                                caller_wid,
                                connection_id,
                                *conn_epoch,
                            )?;
                            if let Some(ref rid) = requested_room_id {
                                let leader: Option<(String, Option<String>)> = tx
                                    .query_row(
                                        "SELECT leader_type, leader_id
                                         FROM rooms
                                         WHERE room_id = ?1",
                                        params![rid],
                                        |r| Ok((r.get(0)?, r.get(1)?)),
                                    )
                                    .optional()
                                    .map_err(map_sqlite_err)?;
                                let Some((ltype, lid)) = leader else {
                                    return Err(DomainError::not_found(format!(
                                        "Room '{rid}' was not found."
                                    )));
                                };
                                if ltype != "worker" || lid.as_deref() != Some(caller_wid.as_str())
                                {
                                    return Err(DomainError::new(
                                        ErrorCode::ErrNotLeader,
                                        format!(
                                            "Only a Human or the current leader of room '{rid}' can trigger handoff."
                                        ),
                                    ));
                                }
                                rid.clone()
                            } else {
                                let led_room: Option<String> = tx
                                    .query_row(
                                        "SELECT room_id
                                         FROM rooms
                                         WHERE leader_type = 'worker' AND leader_id = ?1
                                         ORDER BY CASE WHEN room_id = ?2 THEN 0 ELSE 1 END, room_id ASC
                                         LIMIT 1",
                                        params![caller_wid, DEFAULT_ROOM_ID],
                                        |r| r.get(0),
                                    )
                                    .optional()
                                    .map_err(map_sqlite_err)?;
                                led_room.ok_or_else(|| {
                                    DomainError::new(
                                        ErrorCode::ErrNotLeader,
                                        "Only a Human or an active Room Leader worker can trigger handoff.",
                                    )
                                })?
                            }
                        }
                    };

                    // 2. Inspect target worker state.
                    struct TargetWorkerRow {
                        mode: String,
                        status: String,
                        connection_id: Option<String>,
                        active_generation: u64,
                        handoff_requested: bool,
                    }
                    let target: Option<TargetWorkerRow> = tx
                        .query_row(
                            "SELECT mode, status, connection_id, active_generation, handoff_requested
                             FROM workers
                             WHERE worker_id = ?1",
                            params![worker_id_owned],
                            |r| {
                                let gen_i: i64 = r.get(3)?;
                                Ok(TargetWorkerRow {
                                    mode: r.get(0)?,
                                    status: r.get(1)?,
                                    connection_id: r.get(2)?,
                                    active_generation: u64::try_from(gen_i).unwrap_or(1).max(1),
                                    handoff_requested: r.get::<_, i64>(4)? != 0,
                                })
                            },
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;

                    let Some(target) = target else {
                        return Err(DomainError::not_found(format!(
                            "Worker '@{worker_id_owned}' was not found."
                        )));
                    };

                    if target.mode == "mcp_only" {
                        return Err(DomainError::with_details(
                            ErrorCode::ErrHandoffConflict,
                            format!(
                                "Worker '@{worker_id_owned}' runs in mcp_only mode and does not support daemon-managed context handoff."
                            ),
                            serde_json::json!({
                                "worker_id": worker_id_owned,
                                "worker_mode": "mcp_only",
                                "manual_summary_prompt": MANUAL_HANDOFF_SUMMARY_PROMPT,
                            }),
                        ));
                    }

                    let Some(active_conn_id) = target
                        .connection_id
                        .filter(|_| target.status != "offline")
                    else {
                        return Err(DomainError::new(
                            ErrorCode::ErrHandoffConflict,
                            format!(
                                "Worker '@{worker_id_owned}' is offline; cannot initiate context handoff."
                            ),
                        ));
                    };

                    if has_active_planning_run(tx, &worker_id_owned)? {
                        return Err(DomainError::new(
                            ErrorCode::ErrPlanLocked,
                            "Context handoff is blocked while mission planning is queued or running.",
                        ));
                    }

                    let has_pending: bool = tx
                        .query_row(
                            "SELECT EXISTS(
                                 SELECT 1 FROM handoffs
                                 WHERE worker_id = ?1 AND status = 'pending'
                             )",
                            params![worker_id_owned],
                            |r| r.get::<_, i64>(0).map(|v| v != 0),
                        )
                        .map_err(map_sqlite_err)?;
                    if has_pending || target.handoff_requested {
                        return Err(DomainError::new(
                            ErrorCode::ErrHandoffConflict,
                            format!(
                                "A context handoff is already scheduled or pending for '@{worker_id_owned}'."
                            ),
                        ));
                    }

                    let running_count: i64 = tx
                        .query_row(
                            "SELECT COUNT(*) FROM worker_runs
                             WHERE worker_id = ?1 AND status = 'running'",
                            params![worker_id_owned],
                            |r| r.get(0),
                        )
                        .map_err(map_sqlite_err)?;
                    let is_busy = target.status == "busy" || running_count > 0;

                    tx.execute(
                        "UPDATE workers
                         SET handoff_requested = 1,
                             handoff_requested_id = ?1,
                             handoff_requested_kind = ?2,
                             handoff_requested_room_id = ?3,
                             handoff_requested_note = ?4,
                             updated_at = ?5
                         WHERE worker_id = ?6",
                        params![
                            handoff_id_tx,
                            trigger_kind.as_str(),
                            resolved_room_id,
                            note_tx,
                            now_str,
                            worker_id_owned
                        ],
                    )
                    .map_err(map_sqlite_err)?;

                    let (status_label, immediate) = if is_busy {
                        ("scheduled".to_owned(), None)
                    } else {
                        let recent_context = load_recent_handoff_context_in_tx(
                            tx,
                            &resolved_room_id,
                            &worker_id_owned,
                        )?;
                        let previous_handoff_id =
                            query_latest_completed_handoff_id_in_tx(tx, &worker_id_owned)?;
                        (
                            "pending".to_owned(),
                            Some(ImmediateTriggerData {
                                connection_id: active_conn_id,
                                recent_context,
                                previous_handoff_id,
                            }),
                        )
                    };

                    let worker_summary = query_worker_by_id(tx, &worker_id_owned)?;

                    Ok(TriggerCommit {
                        handoff_id: handoff_id_tx,
                        worker_id: worker_id_owned,
                        room_id: resolved_room_id,
                        from_generation: target.active_generation,
                        status_label,
                        worker_summary,
                        immediate,
                    })
                },
                move |commit| {
                    {
                        let mut map = scheduled_post
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        // Record reservation metadata with `dispatched_connection_id: None`;
                        // dispatch ownership is claimed ONLY once `enqueue_handoff_trigger_if_reserved`
                        // verifies SQLite state and enqueues the frame (`REQ-076 R2`).
                        map.insert(
                            commit.worker_id.clone(),
                            ScheduledHandoff {
                                handoff_id: commit.handoff_id.clone(),
                                trigger_kind,
                                room_id: commit.room_id.clone(),
                                dispatched_connection_id: None,
                            },
                        );
                    }
                    if let Some(worker) = &commit.worker_summary {
                        events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                    }
                    events_post.publish(DomainEvent::HandoffUpdated {
                        worker_id: commit.worker_id.clone(),
                        handoff_id: commit.handoff_id.clone(),
                        status: commit.status_label.clone(),
                    });
                },
            )
            .await?;

        if let Some(imm) = commit.immediate {
            let pre_send_pause = self
                .pause_before_immediate_send
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take();
            if let Some((reached, release)) = pre_send_pause {
                reached.notify_one();
                release.notified().await;
            }
            let previous_summary_md = if let Some(prev_id) = imm.previous_handoff_id {
                self.read_summary_async(&commit.worker_id, &prev_id).await
            } else {
                None
            };
            let frame = WorkerServerFrame::HandoffTrigger {
                handoff_id: commit.handoff_id.clone(),
                trigger_kind: trigger_kind.as_str().to_owned(),
                from_generation: commit.from_generation,
                note,
                recent_context: imm.recent_context,
                previous_summary_md,
            };
            let scheduled_claim = Arc::clone(&self.scheduled);
            let scheduled_rollback = Arc::clone(&self.scheduled);
            let pending_reverts_claim = Arc::clone(&self.pending_unsent_reverts);
            let wid_claim = commit.worker_id.clone();
            let wid_rollback = commit.worker_id.clone();
            let hid_claim = commit.handoff_id.clone();
            let hid_rollback = commit.handoff_id.clone();
            let cid_claim = imm.connection_id.clone();
            let room_claim = commit.room_id.clone();

            let enqueue_res = self
                .dispatch
                .enqueue_handoff_trigger_if_reserved(
                    &commit.worker_id,
                    &imm.connection_id,
                    &commit.handoff_id,
                    commit.from_generation,
                    frame,
                    move || {
                        let is_pending_revert = pending_reverts_claim
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .iter()
                            .any(|(w, h)| w == &wid_claim && h == &hid_claim);
                        if is_pending_revert {
                            return false;
                        }
                        let mut map = scheduled_claim
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        let already_dispatched = map.get(&wid_claim).is_some_and(|e| {
                            e.handoff_id == hid_claim
                                && e.dispatched_connection_id.as_deref() == Some(cid_claim.as_str())
                        });
                        if already_dispatched {
                            return false;
                        }
                        map.insert(
                            wid_claim,
                            ScheduledHandoff {
                                handoff_id: hid_claim,
                                trigger_kind,
                                room_id: room_claim,
                                dispatched_connection_id: Some(cid_claim),
                            },
                        );
                        true
                    },
                    move || {
                        let mut map = scheduled_rollback
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if let Some(entry) = map.get_mut(&wid_rollback) {
                            if entry.handoff_id == hid_rollback {
                                entry.dispatched_connection_id = None;
                            }
                        }
                    },
                )
                .await;

            match enqueue_res {
                Ok(true) => {}
                Ok(false) => {
                    let pre_revert_pause = self
                        .pause_before_revert
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .take();
                    if let Some((reached, release)) = pre_revert_pause {
                        reached.notify_one();
                        release.notified().await;
                    }
                    match self
                        .revert_unsent_trigger(
                            &commit.worker_id,
                            &commit.handoff_id,
                            &imm.connection_id,
                        )
                        .await
                    {
                        RevertUnsentOutcome::AlreadyDispatched => {}
                        RevertUnsentOutcome::Reverted | RevertUnsentOutcome::NoOp => {
                            return Err(DomainError::new(
                                ErrorCode::ErrHandoffConflict,
                                format!(
                                    "Worker '@{}' disconnected or its outbound queue saturated before handoff.trigger could be delivered.",
                                    commit.worker_id
                                ),
                            ));
                        }
                    }
                }
                Err(err) => {
                    let pre_revert_pause = self
                        .pause_before_revert
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .take();
                    if let Some((reached, release)) = pre_revert_pause {
                        reached.notify_one();
                        release.notified().await;
                    }
                    match self
                        .revert_unsent_trigger(
                            &commit.worker_id,
                            &commit.handoff_id,
                            &imm.connection_id,
                        )
                        .await
                    {
                        RevertUnsentOutcome::AlreadyDispatched => {}
                        RevertUnsentOutcome::Reverted | RevertUnsentOutcome::NoOp => {
                            return Err(err);
                        }
                    }
                }
            }
        }

        Ok(TriggerHandoffResponse {
            handoff_id: commit.handoff_id,
            status: commit.status_label,
            from_generation: commit.from_generation,
        })
    }

    /// Reads a reserved pre-Phase-1 handoff candidate from a single SQLite snapshot (`REQ-075 R1`).
    #[doc(hidden)]
    pub async fn prepare_deferred_handoff_candidate(
        &self,
        worker_id: &str,
    ) -> Result<Option<DeferredHandoffCandidate>, DomainError> {
        // Flush any pending rollback for this worker before considering deferred dispatch so an
        // already-failed immediate reservation can never be lazily sent after SQLite recovers
        // (`REQ-078 R2`).
        self.reconcile_pending_unsent_reverts_for_worker(worker_id)
            .await;

        let worker_id_owned = worker_id.to_owned();
        let pending_reverts_check = Arc::clone(&self.pending_unsent_reverts);

        // Read the reservation flag AND its atomically committed `(handoff_id, trigger_kind,
        // room_id, note)` metadata in ONE SQLite read snapshot so concurrent drain tasks NEVER
        // fall back to `#general` or `manual` (`REQ-074 R6`).
        let candidate = self
            .store
            .read(move |conn| {
                struct ReservedRow {
                    status: String,
                    connection_id: Option<String>,
                    active_generation: i64,
                    handoff_requested: i64,
                    handoff_requested_id: Option<String>,
                    handoff_requested_kind: Option<String>,
                    handoff_requested_room_id: Option<String>,
                    handoff_requested_note: Option<String>,
                }
                let row: Option<ReservedRow> = conn
                    .query_row(
                        "SELECT status, connection_id, active_generation, handoff_requested,
                                handoff_requested_id, handoff_requested_kind,
                                handoff_requested_room_id, handoff_requested_note
                         FROM workers
                         WHERE worker_id = ?1",
                        params![worker_id_owned],
                        |r| {
                            Ok(ReservedRow {
                                status: r.get(0)?,
                                connection_id: r.get(1)?,
                                active_generation: r.get(2)?,
                                handoff_requested: r.get(3)?,
                                handoff_requested_id: r.get(4)?,
                                handoff_requested_kind: r.get(5)?,
                                handoff_requested_room_id: r.get(6)?,
                                handoff_requested_note: r.get(7)?,
                            })
                        },
                    )
                    .optional()
                    .map_err(map_sqlite_err)?;

                let Some(row) = row else {
                    return Ok(None);
                };
                let Some(conn_id) = row.connection_id else {
                    return Ok(None);
                };
                if row.status == "offline" || row.handoff_requested == 0 {
                    return Ok(None);
                }
                let Some(handoff_id) = row.handoff_requested_id.filter(|s| !s.trim().is_empty())
                else {
                    return Ok(None);
                };

                let has_running: bool = conn
                    .query_row(
                        "SELECT EXISTS(
                             SELECT 1 FROM worker_runs
                             WHERE worker_id = ?1 AND status = 'running'
                         )",
                        params![worker_id_owned],
                        |r| r.get::<_, i64>(0).map(|v| v != 0),
                    )
                    .map_err(map_sqlite_err)?;
                if has_running {
                    return Ok(None);
                }

                let has_pending: bool = conn
                    .query_row(
                        "SELECT EXISTS(
                             SELECT 1 FROM handoffs
                             WHERE worker_id = ?1 AND status = 'pending'
                         )",
                        params![worker_id_owned],
                        |r| r.get::<_, i64>(0).map(|v| v != 0),
                    )
                    .map_err(map_sqlite_err)?;
                if has_pending {
                    return Ok(None);
                }

                let id_exists: bool = conn
                    .query_row(
                        "SELECT EXISTS(
                             SELECT 1 FROM handoffs
                             WHERE handoff_id = ?1
                         )",
                        params![handoff_id],
                        |r| r.get::<_, i64>(0).map(|v| v != 0),
                    )
                    .map_err(map_sqlite_err)?;
                if id_exists {
                    return Ok(None);
                }

                let trigger_kind = parse_trigger_kind_opt(row.handoff_requested_kind.as_deref())
                    .unwrap_or(HandoffTriggerKind::Manual);
                let room_id = row
                    .handoff_requested_room_id
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| DEFAULT_ROOM_ID.to_owned());

                let recent_context =
                    load_recent_handoff_context_in_tx(conn, &room_id, &worker_id_owned)?;
                let previous_handoff_id =
                    query_latest_completed_handoff_id_in_tx(conn, &worker_id_owned)?;

                Ok(Some(DeferredHandoffCandidate {
                    worker_id: worker_id_owned,
                    connection_id: conn_id,
                    active_generation: u64::try_from(row.active_generation).unwrap_or(1).max(1),
                    handoff_id,
                    trigger_kind,
                    room_id,
                    note: row.handoff_requested_note,
                    recent_context,
                    previous_handoff_id,
                }))
            })
            .await?;

        if let Some(ref c) = candidate {
            let is_pending_revert = pending_reverts_check
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .iter()
                .any(|(w, h)| w == &c.worker_id && h == &c.handoff_id);
            if is_pending_revert {
                return Ok(None);
            }
        }

        Ok(candidate)
    }

    /// Re-verifies a prepared deferred candidate inside `DispatchFence.read() ->
    /// WorkerOutboundGate(worker_id) -> HubStore` before claiming in-memory dispatch ownership
    /// and enqueuing `handoff.trigger` (`REQ-075 R1`).
    #[doc(hidden)]
    pub async fn finish_deferred_handoff_dispatch(
        &self,
        cand: DeferredHandoffCandidate,
    ) -> Result<bool, DomainError> {
        let previous_summary_md = if let Some(prev_id) = cand.previous_handoff_id.as_deref() {
            self.read_summary_async(&cand.worker_id, prev_id).await
        } else {
            None
        };
        let frame = WorkerServerFrame::HandoffTrigger {
            handoff_id: cand.handoff_id.clone(),
            trigger_kind: cand.trigger_kind.as_str().to_owned(),
            from_generation: cand.active_generation,
            note: cand.note.clone(),
            recent_context: cand.recent_context,
            previous_summary_md,
        };

        let scheduled_claim = Arc::clone(&self.scheduled);
        let scheduled_rollback = Arc::clone(&self.scheduled);
        let pending_reverts_claim = Arc::clone(&self.pending_unsent_reverts);
        let wid_claim = cand.worker_id.clone();
        let wid_rollback = cand.worker_id.clone();
        let hid_claim = cand.handoff_id.clone();
        let hid_rollback = cand.handoff_id.clone();
        let cid_claim = cand.connection_id.clone();
        let kind_claim = cand.trigger_kind;
        let room_claim = cand.room_id.clone();

        let sent = self
            .dispatch
            .enqueue_handoff_trigger_if_reserved(
                &cand.worker_id,
                &cand.connection_id,
                &cand.handoff_id,
                cand.active_generation,
                frame,
                move || {
                    // Re-check `pending_unsent_reverts` inside the EXACT same
                    // `DispatchFence.read() -> WorkerOutboundGate(worker_id)` critical section
                    // where final rollback failure registers pending cleanup (`REQ-079 R1`).
                    let is_pending_revert = pending_reverts_claim
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .iter()
                        .any(|(w, h)| w == &wid_claim && h == &hid_claim);
                    if is_pending_revert {
                        return false;
                    }
                    let mut map = scheduled_claim
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let already_dispatched = map.get(&wid_claim).is_some_and(|e| {
                        e.handoff_id == hid_claim
                            && e.dispatched_connection_id.as_deref() == Some(cid_claim.as_str())
                    });
                    if already_dispatched {
                        return false;
                    }
                    map.insert(
                        wid_claim,
                        ScheduledHandoff {
                            handoff_id: hid_claim,
                            trigger_kind: kind_claim,
                            room_id: room_claim,
                            dispatched_connection_id: Some(cid_claim),
                        },
                    );
                    true
                },
                move || {
                    let mut map = scheduled_rollback
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    if let Some(entry) = map.get_mut(&wid_rollback) {
                        if entry.handoff_id == hid_rollback {
                            entry.dispatched_connection_id = None;
                        }
                    }
                },
            )
            .await?;

        if !sent {
            return Ok(false);
        }

        self.events.publish(DomainEvent::HandoffUpdated {
            worker_id: cand.worker_id,
            handoff_id: cand.handoff_id,
            status: "pending".to_owned(),
        });
        Ok(true)
    }

    /// Dispatches a deferred (`Busy`-scheduled) `handoff.trigger` as soon as `worker_id` has zero
    /// `running` executions and no persisted `pending` handoff yet (`ADR-005` §2).
    ///
    /// Returns `Ok(true)` when a `handoff.trigger` was enqueued onto the worker's outbound gate.
    pub async fn dispatch_scheduled_if_idle(&self, worker_id: &str) -> Result<bool, DomainError> {
        let Some(cand) = self.prepare_deferred_handoff_candidate(worker_id).await? else {
            return Ok(false);
        };
        self.finish_deferred_handoff_dispatch(cand).await
    }

    /// Processes `handoff.phase1_saved` (`ADR-005` Phase 1, `interface_contract.md` §3.2):
    /// - Verifies active `(connection_id, conn_epoch)` and canonical `summary_rel_path`.
    /// - Atomically writes `summary_md` (when provided) to `.nexus/handoffs/<worker_id>/<handoff_id>.md`.
    /// - Persists `handoffs(status = 'pending', from_generation = N, to_generation = N + 1)`
    ///   idempotently in SQLite.
    #[allow(clippy::too_many_arguments)]
    pub async fn handle_phase1_saved(
        &self,
        session: &WorkerSessionIdentity,
        handoff_id: String,
        conn_epoch: u64,
        from_generation: u64,
        summary_rel_path: String,
        cowork_linked: bool,
        trigger_kind_override: Option<HandoffTriggerKind>,
        summary_md: Option<String>,
        room_id_override: Option<String>,
    ) -> Result<Phase1SavedOutcome, DomainError> {
        if conn_epoch != session.conn_epoch {
            return Err(DomainError::new(
                ErrorCode::ErrStaleConnection,
                "handoff.phase1_saved conn_epoch does not match the active worker connection.",
            ));
        }
        let canonical_rel_path = NexusDataDir::validate_handoff_rel_path(
            &session.worker_id,
            &handoff_id,
            &summary_rel_path,
        )?;
        if from_generation == 0 {
            return Err(DomainError::validation(
                "handoff.phase1_saved from_generation must be >= 1.",
            ));
        }

        // Serialize Phase 1 disk writes + DB commits per worker so a stale connection's rollback
        // can NEVER overwrite or delete a live connection's committed summary file (`REQ-073 R3`).
        let _phase1_guard = self.phase1_lock(&session.worker_id).lock_owned().await;

        // Pre-check DB state before performing any disk write so stale or completed frames never
        // overwrite an existing summary file.
        let wid_pre = session.worker_id.clone();
        let cid_pre = session.connection_id.clone();
        let hid_pre = handoff_id.clone();
        enum PreCheck {
            Proceed,
            AlreadyPending(String),
        }
        let precheck = self
            .store
            .read(move |conn| -> Result<PreCheck, DomainError> {
                struct PreCheckWorkerRow {
                    status: String,
                    conn_id: Option<String>,
                    conn_epoch: i64,
                    active_gen_i: i64,
                    handoff_req: i64,
                    req_id: Option<String>,
                }
                let worker_row: Option<PreCheckWorkerRow> = conn
                    .query_row(
                        "SELECT status, connection_id, conn_epoch, active_generation,
                                handoff_requested, handoff_requested_id
                         FROM workers
                         WHERE worker_id = ?1",
                        params![wid_pre],
                        |r| {
                            Ok(PreCheckWorkerRow {
                                status: r.get(0)?,
                                conn_id: r.get(1)?,
                                conn_epoch: r.get(2)?,
                                active_gen_i: r.get(3)?,
                                handoff_req: r.get(4)?,
                                req_id: r.get(5)?,
                            })
                        },
                    )
                    .optional()
                    .map_err(map_sqlite_err)?;

                let (active_gen, handoff_req_flag, db_req_id) = match worker_row {
                    Some(row)
                        if row.status != "offline"
                            && row.conn_id.as_deref() == Some(cid_pre.as_str())
                            && u64::try_from(row.conn_epoch).ok() == Some(conn_epoch) =>
                    {
                        (
                            u64::try_from(row.active_gen_i).unwrap_or(1).max(1),
                            row.handoff_req != 0,
                            row.req_id,
                        )
                    }
                    _ => {
                        return Err(DomainError::new(
                            ErrorCode::ErrStaleConnection,
                            "Worker connection is no longer active.",
                        ));
                    }
                };

                let existing: Option<(String, String, i64, String)> = conn
                    .query_row(
                        "SELECT worker_id, status, from_generation, summary_rel_path
                         FROM handoffs
                         WHERE handoff_id = ?1",
                        params![hid_pre],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                    )
                    .optional()
                    .map_err(map_sqlite_err)?;
                if let Some((db_wid, db_status, db_from_gen, db_path)) = existing {
                    if db_wid != wid_pre {
                        return Err(DomainError::new(
                            ErrorCode::ErrHandoffConflict,
                            format!("Handoff '{hid_pre}' belongs to another worker."),
                        ));
                    }
                    if db_status == "pending"
                        && u64::try_from(db_from_gen).ok() == Some(from_generation)
                        && active_gen == from_generation
                    {
                        return Ok(PreCheck::AlreadyPending(db_path));
                    }
                    return Err(DomainError::new(
                        ErrorCode::ErrHandoffConflict,
                        format!(
                            "Handoff '{hid_pre}' is already in status '{db_status}' (from_generation={db_from_gen})."
                        ),
                    ));
                }

                if active_gen != from_generation {
                    return Err(DomainError::new(
                        ErrorCode::ErrHandoffConflict,
                        format!(
                            "Active generation for '@{wid_pre}' is #{active_gen}, not #{from_generation}."
                        ),
                    ));
                }

                if !handoff_req_flag || db_req_id.as_deref() != Some(hid_pre.as_str()) {
                    return Err(DomainError::new(
                        ErrorCode::ErrHandoffConflict,
                        format!(
                            "Handoff '{hid_pre}' does not own an active reservation for '@{wid_pre}'."
                        ),
                    ));
                }

                Ok(PreCheck::Proceed)
            })
            .await?;

        if let PreCheck::AlreadyPending(existing_path) = precheck {
            return Ok(Phase1SavedOutcome {
                handoff_id,
                from_generation,
                summary_rel_path: existing_path,
            });
        }

        // Persist summary markdown atomically to `.nexus/handoffs/<worker_id>/<handoff_id>.md`
        // BEFORE registering `status = 'pending'` in SQLite (`ADR-005` Phase 1).
        let wrote_summary_file = if let Some(md) = summary_md {
            let fs_dir = self.data_dir.clone();
            let wid_fs = session.worker_id.clone();
            let hid_fs = handoff_id.clone();
            tokio::task::spawn_blocking(move || {
                fs_dir.write_handoff_summary_atomic(&wid_fs, &hid_fs, &md, MAX_MESSAGE_BYTES)
            })
            .await
            .map_err(|err| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    format!("Handoff summary write task failed: {err}"),
                )
            })??;
            true
        } else {
            false
        };

        let (fallback_trigger_kind, fallback_room_id) = {
            let map = self
                .scheduled
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let matched = map
                .get(&session.worker_id)
                .filter(|s| s.handoff_id == handoff_id);
            let kind = matched
                .map(|s| s.trigger_kind)
                .or(trigger_kind_override)
                .unwrap_or(HandoffTriggerKind::Threshold);
            let room = matched
                .map(|s| s.room_id.clone())
                .or_else(|| {
                    room_id_override
                        .map(|r| r.trim().to_owned())
                        .filter(|r| !r.is_empty())
                })
                .unwrap_or_else(|| DEFAULT_ROOM_ID.to_owned());
            (kind, room)
        };

        let worker_id = session.worker_id.clone();
        let connection_id = session.connection_id.clone();
        let handoff_id_tx = handoff_id.clone();
        let rel_path_tx = canonical_rel_path.clone();
        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);

        struct Phase1Commit {
            worker_id: String,
            outcome: Phase1SavedOutcome,
            worker_summary: Option<WorkerSummary>,
            emit_events: bool,
        }

        let tx_res = self
            .store
            .write_with_post_commit(
                move |tx| -> Result<Phase1Commit, DomainError> {
                    verify_active_worker_connection_in_tx(
                        tx,
                        &worker_id,
                        &connection_id,
                        conn_epoch,
                    )?;
                    let now_str = format_utc_ts(clock_tx.now_utc());

                    let (active_gen_i, db_handoff_req, db_req_id, db_req_kind, db_req_room): (
                        i64,
                        i64,
                        Option<String>,
                        Option<String>,
                        Option<String>,
                    ) = tx
                        .query_row(
                            "SELECT active_generation, handoff_requested, handoff_requested_id,
                                    handoff_requested_kind, handoff_requested_room_id
                             FROM workers
                             WHERE worker_id = ?1",
                            params![worker_id],
                            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                        )
                        .map_err(map_sqlite_err)?;
                    let active_gen = u64::try_from(active_gen_i).unwrap_or(1).max(1);
                    let db_matches = db_handoff_req != 0
                        && db_req_id.as_deref() == Some(handoff_id_tx.as_str());
                    let resolved_trigger_kind = if db_matches {
                        parse_trigger_kind_opt(db_req_kind.as_deref())
                            .unwrap_or(fallback_trigger_kind)
                    } else {
                        fallback_trigger_kind
                    };
                    let preferred_room_id = if db_matches {
                        db_req_room
                            .filter(|r| !r.trim().is_empty())
                            .unwrap_or(fallback_room_id)
                    } else {
                        fallback_room_id
                    };

                    // Idempotent re-check inside `BEGIN IMMEDIATE`.
                    let existing: Option<(String, String, i64, String)> = tx
                        .query_row(
                            "SELECT worker_id, status, from_generation, summary_rel_path
                             FROM handoffs
                             WHERE handoff_id = ?1",
                            params![handoff_id_tx],
                            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;
                    if let Some((db_wid, db_status, db_from_gen, db_path)) = existing {
                        if db_wid == worker_id
                            && db_status == "pending"
                            && u64::try_from(db_from_gen).ok() == Some(from_generation)
                            && active_gen == from_generation
                        {
                            return Ok(Phase1Commit {
                                worker_id,
                                outcome: Phase1SavedOutcome {
                                    handoff_id: handoff_id_tx,
                                    from_generation,
                                    summary_rel_path: db_path,
                                },
                                worker_summary: None,
                                emit_events: false,
                            });
                        }
                        return Err(DomainError::new(
                            ErrorCode::ErrHandoffConflict,
                            format!(
                                "Handoff '{handoff_id_tx}' conflicts with existing status '{db_status}'."
                            ),
                        ));
                    }

                    if active_gen != from_generation {
                        return Err(DomainError::new(
                            ErrorCode::ErrHandoffConflict,
                            format!(
                                "Active generation for '@{worker_id}' is #{active_gen}, not #{from_generation}."
                            ),
                        ));
                    }

                    // Bind brand-new `pending` creation strictly to the active reservation
                    // ownership so late/stale triggers for a failed or superseded reservation
                    // can never resurrect a `pending` row (`REQ-075 R1`).
                    if !db_matches {
                        return Err(DomainError::new(
                            ErrorCode::ErrHandoffConflict,
                            format!(
                                "Handoff '{handoff_id_tx}' does not own an active reservation for '@{worker_id}'."
                            ),
                        ));
                    }

                    let other_pending: Option<String> = tx
                        .query_row(
                            "SELECT handoff_id FROM handoffs
                             WHERE worker_id = ?1 AND status = 'pending'
                             LIMIT 1",
                            params![worker_id],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;
                    if let Some(existing_id) = other_pending {
                        return Err(DomainError::new(
                            ErrorCode::ErrHandoffConflict,
                            format!(
                                "Worker '@{worker_id}' already has pending handoff '{existing_id}'."
                            ),
                        ));
                    }

                    let to_generation = from_generation.checked_add(1).ok_or_else(|| {
                        DomainError::validation("Generation counter overflow.")
                    })?;
                    let from_gen_i = i64::try_from(from_generation).map_err(|_| {
                        DomainError::validation("from_generation exceeds SQLite integer range.")
                    })?;
                    let to_gen_i = i64::try_from(to_generation).map_err(|_| {
                        DomainError::validation("to_generation exceeds SQLite integer range.")
                    })?;

                    let persisted_room_id =
                        resolve_announcement_room_in_tx(tx, &preferred_room_id)?
                            .unwrap_or_else(|| DEFAULT_ROOM_ID.to_owned());

                    tx.execute(
                        "INSERT INTO handoffs (
                            handoff_id, worker_id, from_generation, to_generation,
                            trigger_kind, status, summary_rel_path, cowork_linked,
                            room_id, announced_at, error_message, created_at, updated_at
                         ) VALUES (
                            ?1, ?2, ?3, ?4,
                            ?5, 'pending', ?6, ?7,
                            ?8, NULL, NULL, ?9, ?9
                         )",
                        params![
                            handoff_id_tx,
                            worker_id,
                            from_gen_i,
                            to_gen_i,
                            resolved_trigger_kind.as_str(),
                            rel_path_tx,
                            i64::from(cowork_linked),
                            persisted_room_id,
                            now_str
                        ],
                    )
                    .map_err(map_handoff_write_err)?;

                    tx.execute(
                        "UPDATE workers
                         SET handoff_requested = 1,
                             last_heartbeat_at = ?1,
                             updated_at = ?1
                         WHERE worker_id = ?2",
                        params![now_str, worker_id],
                    )
                    .map_err(map_sqlite_err)?;

                    let worker_summary = query_worker_by_id(tx, &worker_id)?;

                    Ok(Phase1Commit {
                        worker_id,
                        outcome: Phase1SavedOutcome {
                            handoff_id: handoff_id_tx,
                            from_generation,
                            summary_rel_path: rel_path_tx,
                        },
                        worker_summary,
                        emit_events: true,
                    })
                },
                move |commit| {
                    if commit.emit_events {
                        if let Some(worker) = &commit.worker_summary {
                            events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                        }
                        events_post.publish(DomainEvent::HandoffUpdated {
                            worker_id: commit.worker_id.clone(),
                            handoff_id: commit.outcome.handoff_id.clone(),
                            status: "pending".to_owned(),
                        });
                    }
                },
            )
            .await;

        let committed = match tx_res {
            Ok(c) => c,
            Err(err) => {
                if wrote_summary_file {
                    // Never unlink a summary file if a durable `handoffs` row already exists in
                    // SQLite for `handoff_id` (`REQ-073 R3`).
                    let hid_check = handoff_id.clone();
                    let row_exists = self
                        .store
                        .read(move |conn| {
                            conn.query_row(
                                "SELECT EXISTS(SELECT 1 FROM handoffs WHERE handoff_id = ?1)",
                                params![hid_check],
                                |r| r.get::<_, i64>(0).map(|v| v != 0),
                            )
                            .map_err(map_sqlite_err)
                        })
                        .await
                        .unwrap_or(true);
                    if !row_exists {
                        let fs_dir = self.data_dir.clone();
                        let wid_fs = session.worker_id.clone();
                        let hid_fs = handoff_id.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            let _ = fs_dir.delete_handoff_summary_no_link(&wid_fs, &hid_fs);
                        })
                        .await;
                    }
                }
                return Err(err);
            }
        };

        Ok(committed.outcome)
    }

    /// Processes `handoff.commit` (`ADR-005` Phase 2 & 3, `interface_contract.md` §3.2):
    /// - Atomically transitions `workers` (`active_generation = N+1`, `active_session_handle`,
    ///   `context_pct = 0`, `turn_count_in_gen = 0`, `handoff_requested = 0`), inserts the room
    ///   completion system message, and marks `handoffs.status = 'completed'` + `announced_at`
    ///   within a single `BEGIN IMMEDIATE` transaction.
    /// - Idempotently replies `HandoffCommitOutcome { was_idempotent: true }` with zero duplicate
    ///   generation bump or duplicate room announcement if `handoff_id` is already `completed`.
    pub async fn handle_commit(
        &self,
        session: &WorkerSessionIdentity,
        handoff_id: String,
        conn_epoch: u64,
        from_generation: u64,
        new_session_handle: Option<String>,
    ) -> Result<HandoffCommitOutcome, DomainError> {
        if conn_epoch != session.conn_epoch {
            return Err(DomainError::new(
                ErrorCode::ErrStaleConnection,
                "handoff.commit conn_epoch does not match the active worker connection.",
            ));
        }
        let normalized_handle = validate_required_session_handle(new_session_handle)?;

        let fallback_room_id = {
            let map = self
                .scheduled
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            map.get(&session.worker_id)
                .filter(|s| s.handoff_id == handoff_id)
                .map_or_else(|| DEFAULT_ROOM_ID.to_owned(), |s| s.room_id.clone())
        };

        let worker_id = session.worker_id.clone();
        let connection_id = session.connection_id.clone();
        let handoff_id_tx = handoff_id.clone();
        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let scheduled_post = Arc::clone(&self.scheduled);

        struct CommitTxResult {
            outcome: HandoffCommitOutcome,
            worker_id: String,
            system_message: Option<MessageDto>,
            worker_summary: Option<WorkerSummary>,
        }

        let res = self
            .store
            .write_with_post_commit(
                move |tx| -> Result<CommitTxResult, DomainError> {
                    verify_active_worker_connection_in_tx(
                        tx,
                        &worker_id,
                        &connection_id,
                        conn_epoch,
                    )?;
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);

                    struct HandoffRow {
                        worker_id: String,
                        from_generation: u64,
                        to_generation: u64,
                        status: String,
                        announced_at: Option<String>,
                        room_id: String,
                    }
                    let row: Option<HandoffRow> = tx
                        .query_row(
                            "SELECT worker_id, from_generation, to_generation, status,
                                    announced_at, room_id
                             FROM handoffs
                             WHERE handoff_id = ?1",
                            params![handoff_id_tx],
                            |r| {
                                let fg: i64 = r.get(1)?;
                                let tg: i64 = r.get(2)?;
                                Ok(HandoffRow {
                                    worker_id: r.get(0)?,
                                    from_generation: u64::try_from(fg).unwrap_or(1).max(1),
                                    to_generation: u64::try_from(tg).unwrap_or(2).max(2),
                                    status: r.get(3)?,
                                    announced_at: r.get(4)?,
                                    room_id: r.get(5)?,
                                })
                            },
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;

                    let Some(handoff) = row else {
                        return Err(DomainError::not_found(format!(
                            "Handoff '{handoff_id_tx}' was not found."
                        )));
                    };
                    if handoff.worker_id != worker_id {
                        return Err(DomainError::not_found(format!(
                            "Handoff '{handoff_id_tx}' does not belong to '@{worker_id}'."
                        )));
                    }

                    let preferred_room_id = if !handoff.room_id.trim().is_empty() {
                        handoff.room_id.as_str()
                    } else {
                        fallback_room_id.as_str()
                    };

                    // Phase 3 idempotent ACK replay (`ADR-005`): if already committed for this
                    // generation, return `handoff.committed` without bumping generation or
                    // duplicating the announcement.
                    if handoff.status == "completed" && handoff.from_generation == from_generation {
                        let mut reconciled_msg = None;
                        if handoff.announced_at.is_none() {
                            let announce_room =
                                resolve_announcement_room_in_tx(tx, preferred_room_id)?;
                            if let Some(room_id) = announce_room {
                                let body = format!(
                                    "@{worker_id} 핸드오프 완료 (세대 #{} → #{})",
                                    handoff.from_generation, handoff.to_generation
                                );
                                reconciled_msg = Some(insert_room_system_event_in_tx(
                                    tx, &room_id, &body, now, &now_str,
                                )?);
                            }
                            tx.execute(
                                "UPDATE handoffs
                                 SET announced_at = ?1,
                                     updated_at = ?1
                                 WHERE handoff_id = ?2 AND announced_at IS NULL",
                                params![now_str, handoff_id_tx],
                            )
                            .map_err(map_sqlite_err)?;
                        }
                        return Ok(CommitTxResult {
                            outcome: HandoffCommitOutcome {
                                handoff_id: handoff_id_tx,
                                active_generation: handoff.to_generation,
                                was_idempotent: true,
                            },
                            worker_id,
                            system_message: reconciled_msg,
                            worker_summary: None,
                        });
                    }

                    if handoff.status != "pending" {
                        return Err(DomainError::new(
                            ErrorCode::ErrHandoffConflict,
                            format!(
                                "Handoff '{handoff_id_tx}' is in status '{}', not 'pending'.",
                                handoff.status
                            ),
                        ));
                    }
                    if handoff.from_generation != from_generation {
                        return Err(DomainError::new(
                            ErrorCode::ErrHandoffConflict,
                            format!(
                                "Handoff '{handoff_id_tx}' expected from_generation #{}, got #{from_generation}.",
                                handoff.from_generation
                            ),
                        ));
                    }

                    let from_gen_i = i64::try_from(handoff.from_generation).map_err(|_| {
                        DomainError::validation("from_generation exceeds SQLite integer range.")
                    })?;
                    let to_gen_i = i64::try_from(handoff.to_generation).map_err(|_| {
                        DomainError::validation("to_generation exceeds SQLite integer range.")
                    })?;

                    // Atomic CAS generation advance (`ADR-005` Phase 2).
                    let updated_workers = tx
                        .execute(
                            "UPDATE workers
                             SET active_generation = ?1,
                                 active_session_handle = ?2,
                                 context_pct = 0,
                                 turn_count_in_gen = 0,
                                 handoff_requested = 0,
                                 handoff_requested_id = NULL,
                                 handoff_requested_kind = NULL,
                                 handoff_requested_room_id = NULL,
                                 handoff_requested_note = NULL,
                                 status = CASE
                                     WHEN EXISTS (
                                         SELECT 1 FROM worker_runs
                                         WHERE worker_id = ?3
                                           AND connection_id = ?4
                                           AND status = 'running'
                                     ) THEN 'busy'
                                     ELSE 'idle'
                                 END,
                                 last_heartbeat_at = ?5,
                                 updated_at = ?5
                             WHERE worker_id = ?3
                               AND active_generation = ?6
                               AND connection_id = ?4",
                            params![
                                to_gen_i,
                                normalized_handle,
                                worker_id,
                                connection_id,
                                now_str,
                                from_gen_i
                            ],
                        )
                        .map_err(map_sqlite_err)?;

                    if updated_workers != 1 {
                        return Err(DomainError::new(
                            ErrorCode::ErrHandoffConflict,
                            format!(
                                "Concurrent generation change or connection mismatch prevented committing handoff '{handoff_id_tx}'."
                            ),
                        ));
                    }

                    let announce_room = resolve_announcement_room_in_tx(tx, preferred_room_id)?;
                    let system_message = if let Some(room_id) = announce_room {
                        let sys_body = format!(
                            "@{worker_id} 핸드오프 완료 (세대 #{} → #{})",
                            handoff.from_generation, handoff.to_generation
                        );
                        Some(insert_room_system_event_in_tx(
                            tx, &room_id, &sys_body, now, &now_str,
                        )?)
                    } else {
                        None
                    };

                    let updated_handoff = tx
                        .execute(
                            "UPDATE handoffs
                             SET status = 'completed',
                                 announced_at = ?1,
                                 error_message = NULL,
                                 updated_at = ?1
                             WHERE handoff_id = ?2 AND status = 'pending'",
                            params![now_str, handoff_id_tx],
                        )
                        .map_err(map_handoff_write_err)?;
                    if updated_handoff != 1 {
                        return Err(DomainError::new(
                            ErrorCode::ErrHandoffConflict,
                            format!("Handoff '{handoff_id_tx}' was modified concurrently."),
                        ));
                    }

                    let worker_summary = query_worker_by_id(tx, &worker_id)?;

                    Ok(CommitTxResult {
                        outcome: HandoffCommitOutcome {
                            handoff_id: handoff_id_tx,
                            active_generation: handoff.to_generation,
                            was_idempotent: false,
                        },
                        worker_id,
                        system_message,
                        worker_summary,
                    })
                },
                move |commit| {
                    {
                        let mut map = scheduled_post
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if map
                            .get(&commit.worker_id)
                            .is_some_and(|s| s.handoff_id == commit.outcome.handoff_id)
                        {
                            map.remove(&commit.worker_id);
                        }
                    }
                    if let Some(msg) = &commit.system_message {
                        events_post.publish(DomainEvent::MessagePosted(msg.clone()));
                    }
                    if let Some(worker) = &commit.worker_summary {
                        events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                    }
                    if !commit.outcome.was_idempotent {
                        events_post.publish(DomainEvent::HandoffUpdated {
                            worker_id: commit.worker_id.clone(),
                            handoff_id: commit.outcome.handoff_id.clone(),
                            status: "completed".to_owned(),
                        });
                    }
                },
            )
            .await?;

        Ok(res.outcome)
    }

    /// Processes `handoff.failed` when the daemon exhausts retries prior to commit, clearing
    /// `handoff_requested` and recording the failure so queued runs can resume without wedging.
    pub async fn handle_failed(
        &self,
        session: &WorkerSessionIdentity,
        handoff_id: String,
        conn_epoch: u64,
        from_generation: u64,
        error_message: String,
    ) -> Result<(), DomainError> {
        if conn_epoch != session.conn_epoch {
            return Err(DomainError::new(
                ErrorCode::ErrStaleConnection,
                "handoff.failed conn_epoch does not match the active worker connection.",
            ));
        }
        let err_clean = truncate_utf8_clean(error_message.trim(), MAX_HANDOFF_ERROR_BYTES);
        let err_display = if err_clean.is_empty() {
            "Context handoff failed before commit.".to_owned()
        } else {
            err_clean
        };

        // Serialize reservation failure + in-memory dispatch clearing under the EXACT same
        // `DispatchFence.read() -> WorkerOutboundGate(worker_id)` critical section used by
        // `enqueue_handoff_trigger_if_reserved` so a concurrent deferred dispatch task can NEVER
        // observe pre-failure SQLite state and send a stale trigger after failure commits
        // (`REQ-076 R1`).
        let worker_id_gate = session.worker_id.clone();
        self.dispatch
            .serialize_worker_handoff(&worker_id_gate, || async {
                let scheduled_matches = {
                    let map = self
                        .scheduled
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    map.get(&session.worker_id)
                        .is_some_and(|s| s.handoff_id == handoff_id)
                };

                let worker_id = session.worker_id.clone();
                let connection_id = session.connection_id.clone();
                let handoff_id_tx = handoff_id.clone();
                let clock_tx = Arc::clone(&self.clock);
                let events_post = Arc::clone(&self.events);
                let scheduled_post = Arc::clone(&self.scheduled);

                struct FailedTxResult {
                    worker_id: String,
                    handoff_id: String,
                    worker_summary: Option<WorkerSummary>,
                    emit_events: bool,
                }

                self.store
                    .write_with_post_commit(
                        move |tx| -> Result<FailedTxResult, DomainError> {
                            verify_active_worker_connection_in_tx(
                                tx,
                                &worker_id,
                                &connection_id,
                                conn_epoch,
                            )?;
                            let now_str = format_utc_ts(clock_tx.now_utc());

                            let existing: Option<(String, String, i64)> = tx
                                .query_row(
                                    "SELECT worker_id, status, from_generation
                                     FROM handoffs
                                     WHERE handoff_id = ?1",
                                    params![handoff_id_tx],
                                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                                )
                                .optional()
                                .map_err(map_sqlite_err)?;

                            let mut owns_reservation = false;
                            let mut emit_events = false;

                            if let Some((db_wid, db_status, db_from_gen)) = existing {
                                if db_wid != worker_id {
                                    return Err(DomainError::not_found(format!(
                                        "Handoff '{handoff_id_tx}' does not belong to '@{worker_id}'."
                                    )));
                                }
                                if db_status == "completed" {
                                    return Err(DomainError::new(
                                        ErrorCode::ErrHandoffConflict,
                                        format!("Handoff '{handoff_id_tx}' is already completed."),
                                    ));
                                }
                                if u64::try_from(db_from_gen).ok() != Some(from_generation) {
                                    return Err(DomainError::new(
                                        ErrorCode::ErrHandoffConflict,
                                        format!("Handoff '{handoff_id_tx}' generation mismatch."),
                                    ));
                                }
                                if db_status == "pending" {
                                    let updated = tx
                                        .execute(
                                            "UPDATE handoffs
                                             SET status = 'failed',
                                                 error_message = ?1,
                                                 updated_at = ?2
                                             WHERE handoff_id = ?3 AND status = 'pending'",
                                            params![err_display, now_str, handoff_id_tx],
                                        )
                                        .map_err(map_sqlite_err)?;
                                    if updated == 1 {
                                        owns_reservation = true;
                                        emit_events = true;
                                    }
                                }
                                // `db_status == "failed"`: idempotent retry; do NOT clear another handoff's
                                // `handoff_requested` reservation (`REQ-073 R5`).
                            } else {
                                struct ReservedFailRow {
                                    active_gen_i: i64,
                                    req_id: Option<String>,
                                    req_kind: Option<String>,
                                    req_room: Option<String>,
                                }
                                let req_row: Option<ReservedFailRow> = tx
                                    .query_row(
                                        "SELECT active_generation, handoff_requested_id,
                                                handoff_requested_kind, handoff_requested_room_id
                                         FROM workers
                                         WHERE worker_id = ?1 AND handoff_requested != 0",
                                        params![worker_id],
                                        |r| {
                                            Ok(ReservedFailRow {
                                                active_gen_i: r.get(0)?,
                                                req_id: r.get(1)?,
                                                req_kind: r.get(2)?,
                                                req_room: r.get(3)?,
                                            })
                                        },
                                    )
                                    .optional()
                                    .map_err(map_sqlite_err)?;
                                let (db_active_gen_i, db_req_id, db_req_kind, db_req_room) =
                                    match req_row {
                                        Some(row) => (
                                            Some(row.active_gen_i),
                                            row.req_id,
                                            row.req_kind,
                                            row.req_room,
                                        ),
                                        None => (None, None, None, None),
                                    };
                                let reservation_matches = db_req_id.as_deref()
                                    == Some(handoff_id_tx.as_str())
                                    || (db_active_gen_i.is_some()
                                        && db_req_id.is_none()
                                        && scheduled_matches);
                                if reservation_matches {
                                    let has_other_pending: bool = tx
                                        .query_row(
                                            "SELECT EXISTS(
                                                 SELECT 1 FROM handoffs
                                                 WHERE worker_id = ?1 AND status = 'pending'
                                             )",
                                            params![worker_id],
                                            |r| r.get::<_, i64>(0).map(|v| v != 0),
                                        )
                                        .map_err(map_sqlite_err)?;
                                    if !has_other_pending {
                                        // Persist a durable terminal `failed` row even for pre-Phase-1
                                        // failures so late deferred tasks or stale retries for the same
                                        // `handoff_id` can never re-trigger or resurrect it (`REQ-075 R1`).
                                        let rec_from_gen = db_active_gen_i
                                            .and_then(|g| u64::try_from(g).ok())
                                            .unwrap_or(from_generation)
                                            .max(1);
                                        let rec_to_gen = rec_from_gen.saturating_add(1);
                                        let rec_kind =
                                            parse_trigger_kind_opt(db_req_kind.as_deref())
                                                .unwrap_or(HandoffTriggerKind::Manual);
                                        let preferred_room = db_req_room
                                            .filter(|r| !r.trim().is_empty())
                                            .unwrap_or_else(|| DEFAULT_ROOM_ID.to_owned());
                                        let persisted_room_id =
                                            resolve_announcement_room_in_tx(tx, &preferred_room)?
                                                .unwrap_or_else(|| DEFAULT_ROOM_ID.to_owned());
                                        tx.execute(
                                            "INSERT OR IGNORE INTO handoffs (
                                                handoff_id, worker_id, from_generation, to_generation,
                                                trigger_kind, status, summary_rel_path, cowork_linked,
                                                room_id, announced_at, error_message, created_at, updated_at
                                             ) VALUES (
                                                ?1, ?2, ?3, ?4,
                                                ?5, 'failed', '', 0,
                                                ?6, NULL, ?7, ?8, ?8
                                             )",
                                            params![
                                                handoff_id_tx,
                                                worker_id,
                                                i64::try_from(rec_from_gen).unwrap_or(1),
                                                i64::try_from(rec_to_gen).unwrap_or(2),
                                                rec_kind.as_str(),
                                                persisted_room_id,
                                                err_display,
                                                now_str
                                            ],
                                        )
                                        .map_err(map_sqlite_err)?;

                                        owns_reservation = true;
                                        emit_events = true;
                                    }
                                }
                            }

                            let worker_summary = if owns_reservation {
                                tx.execute(
                                    "UPDATE workers
                                     SET handoff_requested = 0,
                                         handoff_requested_id = NULL,
                                         handoff_requested_kind = NULL,
                                         handoff_requested_room_id = NULL,
                                         handoff_requested_note = NULL,
                                         last_heartbeat_at = ?1,
                                         updated_at = ?1
                                     WHERE worker_id = ?2
                                       AND NOT EXISTS (
                                           SELECT 1 FROM handoffs
                                           WHERE worker_id = ?2 AND status = 'pending'
                                       )",
                                    params![now_str, worker_id],
                                )
                                .map_err(map_sqlite_err)?;
                                query_worker_by_id(tx, &worker_id)?
                            } else {
                                None
                            };

                            Ok(FailedTxResult {
                                worker_id,
                                handoff_id: handoff_id_tx,
                                worker_summary,
                                emit_events,
                            })
                        },
                        move |commit| {
                            {
                                let mut map = scheduled_post
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                                if map
                                    .get(&commit.worker_id)
                                    .is_some_and(|s| s.handoff_id == commit.handoff_id)
                                {
                                    map.remove(&commit.worker_id);
                                }
                            }
                            if commit.emit_events {
                                if let Some(worker) = &commit.worker_summary {
                                    events_post
                                        .publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                                }
                                events_post.publish(DomainEvent::HandoffUpdated {
                                    worker_id: commit.worker_id.clone(),
                                    handoff_id: commit.handoff_id.clone(),
                                    status: "failed".to_owned(),
                                });
                            }
                        },
                    )
                    .await
            })
            .await?;

        Ok(())
    }

    async fn read_summary_async(&self, worker_id: &str, handoff_id: &str) -> Option<String> {
        let fs_dir = self.data_dir.clone();
        let wid = worker_id.to_owned();
        let hid = handoff_id.to_owned();
        tokio::task::spawn_blocking(move || {
            fs_dir.read_handoff_summary_no_link(&wid, &hid, MAX_MESSAGE_BYTES)
        })
        .await
        .ok()
        .and_then(Result::ok)
        .flatten()
    }

    async fn revert_unsent_trigger_once(
        &self,
        worker_id: &str,
        handoff_id: &str,
        enqueue_on_err: bool,
    ) -> Result<RevertUnsentOutcome, DomainError> {
        let wid = worker_id.to_owned();
        let hid = handoff_id.to_owned();
        let wid_err = worker_id.to_owned();
        let hid_err = handoff_id.to_owned();
        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);
        let scheduled_check = Arc::clone(&self.scheduled);
        let scheduled_post = Arc::clone(&self.scheduled);
        let fail_counter = Arc::clone(&self.fail_next_revert_writes);

        struct RevertResult {
            worker_id: String,
            handoff_id: String,
            outcome: RevertUnsentOutcome,
            worker_summary: Option<WorkerSummary>,
        }

        // Run inside the EXACT same `DispatchFence.read() -> WorkerOutboundGate(worker_id)`
        // critical section used by `enqueue_handoff_trigger_if_reserved` and `handle_failed` so
        // the "already dispatched vs unsent vs superseded" check and final `pending_unsent_reverts`
        // registration (`REQ-079 R1`) are completely atomic with concurrent deferred dispatchers
        // (`REQ-076 R1/R2`, `REQ-077 R1`).
        //
        // Publish BOTH `WorkerPresenceChanged` and `HandoffUpdated(failed)` inside SQLite's
        // serialized `post_commit` hook (`REQ-078 R1/R3`):
        // - `WorkerPresenceChanged` is strictly ordered with subsequent reservations in SQLite
        //   commit order, so an older rollback can never overwrite a newer reservation in the UI.
        // - `HandoffUpdated(failed)` wakes `WS /ws/worker`'s asynchronous `spawn_drain_next_queued_run`
        //   task even if the HTTP caller drops/cancels mid-flight.
        self.dispatch
            .serialize_worker_handoff(worker_id, || async {
                let already_dispatched_in_mem = {
                    let map = scheduled_check
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    map.get(&wid).is_some_and(|s| {
                        s.handoff_id == hid && s.dispatched_connection_id.is_some()
                    })
                };
                if already_dispatched_in_mem {
                    return Ok(RevertUnsentOutcome::AlreadyDispatched);
                }

                // Optional deterministic fault injection for transient rollback write failures
                // (`REQ-078 R2`).
                let mut inject_write_failure = false;
                loop {
                    let remaining = fail_counter.load(std::sync::atomic::Ordering::SeqCst);
                    if remaining == 0 {
                        break;
                    }
                    if fail_counter
                        .compare_exchange(
                            remaining,
                            remaining - 1,
                            std::sync::atomic::Ordering::SeqCst,
                            std::sync::atomic::Ordering::SeqCst,
                        )
                        .is_ok()
                    {
                        inject_write_failure = true;
                        break;
                    }
                }
                let write_res: Result<RevertResult, DomainError> = if inject_write_failure {
                    Err(DomainError::new(
                        ErrorCode::ErrInternal,
                        "Simulated SQLite write error during unsent handoff rollback.",
                    ))
                } else {
                    self.store
                        .write_with_post_commit(
                            move |tx| -> Result<RevertResult, DomainError> {
                                let existing_status: Option<String> = tx
                                    .query_row(
                                        "SELECT status FROM handoffs WHERE handoff_id = ?1",
                                        params![hid],
                                        |r| r.get(0),
                                    )
                                    .optional()
                                    .map_err(map_sqlite_err)?;
                                if matches!(
                                    existing_status.as_deref(),
                                    Some("pending" | "completed")
                                ) {
                                    return Ok(RevertResult {
                                        worker_id: wid,
                                        handoff_id: hid,
                                        outcome: RevertUnsentOutcome::AlreadyDispatched,
                                        worker_summary: None,
                                    });
                                }

                                let now_str = format_utc_ts(clock_tx.now_utc());
                                let updated = tx
                                    .execute(
                                        "UPDATE workers
                                         SET handoff_requested = 0,
                                             handoff_requested_id = NULL,
                                             handoff_requested_kind = NULL,
                                             handoff_requested_room_id = NULL,
                                             handoff_requested_note = NULL,
                                             updated_at = ?1
                                         WHERE worker_id = ?2
                                           AND handoff_requested_id = ?3
                                           AND NOT EXISTS (
                                               SELECT 1 FROM handoffs
                                               WHERE worker_id = ?2 AND status = 'pending'
                                           )",
                                        params![now_str, wid, hid],
                                    )
                                    .map_err(map_sqlite_err)?;
                                let (outcome, worker_summary) = if updated == 1 {
                                    (RevertUnsentOutcome::Reverted, query_worker_by_id(tx, &wid)?)
                                } else {
                                    (RevertUnsentOutcome::NoOp, None)
                                };
                                Ok(RevertResult {
                                    worker_id: wid,
                                    handoff_id: hid,
                                    outcome,
                                    worker_summary,
                                })
                            },
                            move |res| {
                                if res.outcome == RevertUnsentOutcome::Reverted {
                                    {
                                        let mut map = scheduled_post
                                            .lock()
                                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                                        if map
                                            .get(&res.worker_id)
                                            .is_some_and(|s| s.handoff_id == res.handoff_id)
                                        {
                                            map.remove(&res.worker_id);
                                        }
                                    }
                                    if let Some(worker) = &res.worker_summary {
                                        events_post.publish(DomainEvent::WorkerPresenceChanged(
                                            worker.clone(),
                                        ));
                                    }
                                    events_post.publish(DomainEvent::HandoffUpdated {
                                        worker_id: res.worker_id.clone(),
                                        handoff_id: res.handoff_id.clone(),
                                        status: "failed".to_owned(),
                                    });
                                }
                            },
                        )
                        .await
                };

                match write_res {
                    Ok(res) => Ok(res.outcome),
                    Err(err) => {
                        if enqueue_on_err {
                            // Register pending rollback BEFORE releasing `WorkerOutboundGate` so
                            // any already-prepared deferred candidate that enters the gate next
                            // is deterministically rejected (`REQ-079 R1`).
                            self.enqueue_pending_unsent_revert(&wid_err, &hid_err);
                        }
                        Err(err)
                    }
                }
            })
            .await
    }

    async fn revert_unsent_trigger(
        &self,
        worker_id: &str,
        handoff_id: &str,
        _connection_id: &str,
    ) -> RevertUnsentOutcome {
        const RETRY_BACKOFFS_MS: [u64; 3] = [0, 40, 80];
        for (attempt, delay_ms) in RETRY_BACKOFFS_MS.iter().copied().enumerate() {
            if delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
            }
            let is_last_attempt = attempt + 1 == RETRY_BACKOFFS_MS.len();
            match self
                .revert_unsent_trigger_once(worker_id, handoff_id, is_last_attempt)
                .await
            {
                Ok(outcome) => return outcome,
                Err(err) => {
                    tracing::warn!(
                        worker_id = %worker_id,
                        handoff_id = %handoff_id,
                        attempt = attempt + 1,
                        error = %err,
                        "transient SQLite error rolling back unsent handoff reservation"
                    );
                }
            }
        }

        // The final attempt atomically registered `(worker_id, handoff_id)` in
        // `pending_unsent_reverts` inside `WorkerOutboundGate` before returning `Err`, guaranteeing
        // no concurrent deferred candidate can dispatch it after the HTTP error (`REQ-079 R1`).
        RevertUnsentOutcome::NoOp
    }

    async fn reconcile_pending_unsent_reverts_for_worker(&self, worker_id: &str) {
        let matching: Vec<(String, String)> = {
            let q = self
                .pending_unsent_reverts
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            q.iter().filter(|(w, _)| w == worker_id).cloned().collect()
        };
        if matching.is_empty() {
            return;
        }
        let mut settled = Vec::new();
        for (wid, hid) in matching {
            if self
                .revert_unsent_trigger_once(&wid, &hid, false)
                .await
                .is_ok()
            {
                settled.push((wid, hid));
            }
        }
        if !settled.is_empty() {
            let mut q = self
                .pending_unsent_reverts
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            q.retain(|pair| !settled.contains(pair));
        }
    }

    fn enqueue_pending_unsent_revert(&self, worker_id: &str, handoff_id: &str) {
        {
            let mut q = self
                .pending_unsent_reverts
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if !q.iter().any(|(w, h)| w == worker_id && h == handoff_id) {
                q.push((worker_id.to_owned(), handoff_id.to_owned()));
            }
        }
        if self
            .unsent_revert_reconciler_running
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
        {
            let svc = self.clone();
            tokio::spawn(async move {
                svc.run_unsent_revert_reconciler().await;
            });
        }
    }

    async fn run_unsent_revert_reconciler(&self) {
        let mut backoff_ms: u64 = 120;
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
            let batch: Vec<(String, String)> = {
                let q = self
                    .pending_unsent_reverts
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                q.clone()
            };
            if batch.is_empty() {
                self.unsent_revert_reconciler_running
                    .store(false, std::sync::atomic::Ordering::SeqCst);
                // Re-check once after clearing the flag to avoid losing a concurrent enqueue.
                let still_empty = self
                    .pending_unsent_reverts
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .is_empty();
                if still_empty {
                    return;
                }
                if self
                    .unsent_revert_reconciler_running
                    .compare_exchange(
                        false,
                        true,
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                    )
                    .is_err()
                {
                    return;
                }
                backoff_ms = 120;
                continue;
            }

            let mut settled = Vec::new();
            for (wid, hid) in batch {
                match self.revert_unsent_trigger_once(&wid, &hid, false).await {
                    Ok(_) => settled.push((wid, hid)),
                    Err(err) => {
                        tracing::debug!(
                            worker_id = %wid,
                            handoff_id = %hid,
                            error = %err,
                            "deferred unsent handoff rollback still retrying"
                        );
                    }
                }
            }
            if !settled.is_empty() {
                let mut q = self
                    .pending_unsent_reverts
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                q.retain(|pair| !settled.contains(pair));
                backoff_ms = 120;
            } else {
                backoff_ms = (backoff_ms.saturating_mul(2)).min(1_000);
            }
        }
    }
}

/// Reports whether a normal-mode context handoff would interfere with mission planning.
pub(crate) fn has_active_planning_run(
    conn: &Connection,
    worker_id: &str,
) -> Result<bool, DomainError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM worker_runs WHERE worker_id = ?1
             AND trigger_kind = 'mission' AND mission_phase = 'planning'
             AND status IN ('queued', 'running'))",
        [worker_id],
        |row| row.get(0),
    )
    .map_err(map_sqlite_err)
}

fn load_recent_handoff_context_in_tx(
    conn: &rusqlite::Connection,
    room_id: &str,
    worker_id: &str,
) -> Result<Vec<serde_json::Value>, DomainError> {
    let target_room = match resolve_announcement_room_in_tx(conn, room_id)? {
        Some(r) => r,
        None => return Ok(Vec::new()),
    };
    let (recent_msgs, _) = query_messages_page(
        conn,
        &target_room,
        None,
        false,
        None,
        None,
        HANDOFF_RECENT_CONTEXT_LIMIT,
        false,
        Some(worker_id),
    )?;
    Ok(recent_msgs
        .into_iter()
        .filter_map(|m| serde_json::to_value(m).ok())
        .collect())
}

fn query_latest_completed_handoff_id_in_tx(
    conn: &rusqlite::Connection,
    worker_id: &str,
) -> Result<Option<String>, DomainError> {
    conn.query_row(
        "SELECT handoff_id
         FROM handoffs
         WHERE worker_id = ?1 AND status = 'completed'
         ORDER BY to_generation DESC, updated_at DESC
         LIMIT 1",
        params![worker_id],
        |r| r.get(0),
    )
    .optional()
    .map_err(map_sqlite_err)
}

fn resolve_announcement_room_in_tx(
    conn: &rusqlite::Connection,
    preferred_room_id: &str,
) -> Result<Option<String>, DomainError> {
    let preferred_exists: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
            params![preferred_room_id],
            |r| r.get::<_, i64>(0).map(|v| v != 0),
        )
        .map_err(map_sqlite_err)?;
    if preferred_exists {
        return Ok(Some(preferred_room_id.to_owned()));
    }
    if preferred_room_id != DEFAULT_ROOM_ID {
        let general_exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
                params![DEFAULT_ROOM_ID],
                |r| r.get::<_, i64>(0).map(|v| v != 0),
            )
            .map_err(map_sqlite_err)?;
        if general_exists {
            return Ok(Some(DEFAULT_ROOM_ID.to_owned()));
        }
    }
    Ok(None)
}

fn parse_trigger_kind_opt(raw: Option<&str>) -> Option<HandoffTriggerKind> {
    match raw? {
        "boundary" => Some(HandoffTriggerKind::Boundary),
        "threshold" | "auto" => Some(HandoffTriggerKind::Threshold),
        "manual" => Some(HandoffTriggerKind::Manual),
        _ => None,
    }
}

fn validate_required_session_handle(input: Option<String>) -> Result<String, DomainError> {
    let Some(raw) = input else {
        return Err(DomainError::validation(
            "new_session_handle is required to commit a context handoff.",
        ));
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DomainError::validation(
            "new_session_handle must not be empty.",
        ));
    }
    if trimmed.len() > MAX_SESSION_HANDLE_BYTES {
        return Err(DomainError::validation(format!(
            "new_session_handle exceeds maximum size of {MAX_SESSION_HANDLE_BYTES} bytes."
        )));
    }
    if trimmed.chars().any(char::is_control) {
        return Err(DomainError::validation(
            "new_session_handle must not contain control characters.",
        ));
    }
    Ok(trimmed.to_owned())
}

fn normalize_optional_text(
    input: Option<String>,
    max_bytes: usize,
    field_name: &str,
) -> Result<Option<String>, DomainError> {
    let Some(raw) = input else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() > max_bytes {
        return Err(DomainError::validation(format!(
            "{field_name} exceeds maximum size of {max_bytes} bytes."
        )));
    }
    Ok(Some(trimmed.to_owned()))
}

fn truncate_utf8_clean(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    input[..end].to_owned()
}

fn map_handoff_write_err(err: rusqlite::Error) -> DomainError {
    if let rusqlite::Error::SqliteFailure(code, _) = &err {
        if code.code == rusqlite::ErrorCode::ConstraintViolation {
            return DomainError::new(
                ErrorCode::ErrHandoffConflict,
                format!("Handoff uniqueness or state constraint conflict: {err}"),
            );
        }
    }
    map_sqlite_err(err)
}

fn map_sqlite_err(err: rusqlite::Error) -> DomainError {
    DomainError::new(
        ErrorCode::ErrInternal,
        format!("SQLite handoff operation failed: {err}"),
    )
}
