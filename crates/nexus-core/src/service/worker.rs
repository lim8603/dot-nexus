//! Worker WebSocket lifecycle service (`WS /ws/worker`, `TASK-009`, `interface_contract.md` §3.2).
//!
//! Coordinates atomic registration + outbound gate attachment (`DispatchFence` ->
//! `WorkerOutboundGate` -> `HubStore`), heartbeat & generation guards (`R4`), streaming delta
//! relay with ambient suppression (`REQ-006 R8`), `run.completed` / `run.failed` persistence
//! (`R7`, `US-005 AC-3`), and mention-triggered dispatch payload assembly with `BlindGuard` (`R8`).

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use nexus_protocol::ws::{
    DispatchRequestPayload, RunCompletedPayload, WorkerHeartbeatPayload, WorkerRegisterPayload,
    WorkerRegisteredPayload,
};
use nexus_protocol::{
    ContextMetricKind, DomainError, ErrorCode, ExecutionMode, MessageDto, MissionPhase,
    RoomSummary, RunTriggerKind, SecretToken, SenderType, ThreadSummary, WorkerMode, WorkerRunDto,
    WorkerRunListResponse, WorkerRunStatus, WorkerStatus, WorkerSummary, new_uuid_v7,
};
use rusqlite::{OptionalExtension, params};
use tokio_util::sync::CancellationToken;

use crate::domain::auth::validate_worker_id;
use crate::domain::mention::extract_dispatchable_mentions;
use crate::domain::model::{
    ActorContext, DEFAULT_ROOM_TURN_BUDGET, DomainEvent, MAX_AUTO_FANOUT, MAX_MESSAGE_BYTES,
};
use crate::infra::fs::NexusDataDir;
use crate::infra::orchestration::{
    WorkerRunsSqlFilter, query_worker_run_dto_in_tx, query_worker_runs_page,
};
use crate::infra::store::{HubStore, format_utc_ts};
use crate::ports::{Clock, EventPublisher};
use crate::service::ambient::{DEFAULT_INTERJECTION_POLICY, NO_REPLY_MARKER};
use crate::service::auth::{AuthService, load_verified_worker_skills_in_tx};
use crate::service::dispatch::{
    DispatchNextOutcome, DispatchService, DispatchStartOutcome, WorkerOutboundReceiver,
};
use crate::service::room::{
    block_queued_autonomous_runs_in_room_tx, insert_room_system_event_in_tx, query_all_workers,
    query_messages_page, query_room_by_id, query_worker_by_id,
    verify_active_worker_connection_in_tx,
};

/// Maximum UTF-8 byte length persisted for an adapter failure summary.
const MAX_RUN_ERROR_BYTES: usize = 2048;

/// Maximum number of recent context messages attached to a `dispatch.request`.
const DISPATCH_RECENT_CONTEXT_LIMIT: i64 = 20;

/// Verified identity of an active `WS /ws/worker` connection after `worker.register`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerSessionIdentity {
    /// Fixed worker identifier (`@worker-id` without leading `@`).
    pub worker_id: String,
    /// Unique active WebSocket connection UUID.
    pub connection_id: String,
    /// Monotonic connection epoch persisted in SQLite `workers.conn_epoch`.
    pub conn_epoch: u64,
    /// Operational mode (`daemon` or `mcp_only`).
    pub mode: WorkerMode,
}

/// Result of atomic registration + `WorkerOutboundGate` attachment for `WS /ws/worker`.
pub struct AttachedWorkerSession {
    /// Verified session identity for all subsequent WS frames on this socket.
    pub session: WorkerSessionIdentity,
    /// Authoritative `worker.registered` response payload to transmit first on the socket.
    pub registered: WorkerRegisteredPayload,
    /// Gate-owned single-FIFO outbound receiver for `dispatch.request` / `dispatch.cancel`.
    /// Its `disconnect_token()` is a child of `revoke_token` so queue saturation only tears down
    /// the socket (`Close 4002`) without marking credentials revoked (`REQ-047 R3`).
    pub outbound_rx: WorkerOutboundReceiver,
    /// Credential/session revocation token fired ONLY on Admin `kick`, approved takeover, or
    /// worker token rotation (`Close 4001`, `REQ-047 R3`).
    pub revoke_token: CancellationToken,
}

/// Atomic threshold handoff reservation committed alongside `run.completed` (`REQ-073 R2/R6`, `REQ-074 R6`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThresholdHandoffReservation {
    /// Reserved handoff identifier committed atomically in SQLite `workers.handoff_requested_id`.
    pub handoff_id: String,
    /// Originating room ID of the completed run.
    pub room_id: String,
    /// Retiring generation `#N` reserved for handoff.
    pub from_generation: u64,
}

/// Outcome returned by [`WorkerService::handle_run_completed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunCompletedOutcome {
    /// Committed terminal run status (`Succeeded` or `Failed` on payload validation fallback).
    pub status: WorkerRunStatus,
    /// Populated when `payload.request_handoff` atomically reserved `workers.handoff_requested = 1`
    /// in the same SQLite transaction as the run completion (`REQ-073 R2/R6`).
    pub threshold_handoff: Option<ThresholdHandoffReservation>,
}

/// Default page size for `GET /api/v1/workers/{worker_id}/runs` (`interface_contract.md` §2.5).
pub const DEFAULT_WORKER_RUNS_LIMIT: usize = 50;

/// Maximum page size for `GET /api/v1/workers/{worker_id}/runs`.
pub const MAX_WORKER_RUNS_LIMIT: usize = 200;

/// Query filter for [`WorkerService::list_worker_runs`] (`FR-016`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerRunListQuery {
    /// Optional status filter (`queued`, `running`, `succeeded`, `failed`, `cancelled`, `blocked_budget`).
    pub status: Option<WorkerRunStatus>,
    /// Optional room identifier filter.
    pub room_id: Option<String>,
    /// When `true`, omits ambient runs suppressed via `[[NO_REPLY]]` (`SCR-004`).
    pub hide_no_reply: bool,
    /// Optional keyset cursor (`run_id` from previous page's `next_before_run_id`).
    pub before_run_id: Option<String>,
    /// Maximum number of runs to return (`1..=200`, default `50`).
    pub limit: Option<usize>,
}

/// Service orchestrating `WS /ws/worker` registration, heartbeat, run lifecycle, and dispatch
/// payload assembly (`ADR-001`, `TASK-009`).
#[derive(Clone)]
pub struct WorkerService {
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
    auth: AuthService,
    dispatch: DispatchService,
    data_dir: NexusDataDir,
}

impl WorkerService {
    /// Creates a new `WorkerService` wired with concrete `HubStore`, ports, and sibling services.
    #[must_use]
    pub fn new(
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
        auth: AuthService,
        dispatch: DispatchService,
        data_dir: impl Into<PathBuf>,
    ) -> Self {
        Self {
            store,
            clock,
            events,
            auth,
            dispatch,
            data_dir: NexusDataDir::new(data_dir),
        }
    }

    /// Lists all registered workers ordered by `worker_id` (`GET /api/v1/workers`).
    pub async fn list_workers(
        &self,
        _actor: &ActorContext,
    ) -> Result<Vec<WorkerSummary>, DomainError> {
        self.store.read(query_all_workers).await
    }

    /// Lists newest-first run history records for a worker (`GET /api/v1/workers/{worker_id}/runs`,
    /// `FR-016`, `interface_contract.md` §2.5).
    ///
    /// Applies `BlindGuard` (`R8`): while a blind `parallel_ask` thread is `open`, a peer worker
    /// querying another worker's run history cannot observe that peer's open blind runs (nor probe
    /// them via `status` or `before_run_id` cursor).
    pub async fn list_worker_runs(
        &self,
        actor: &ActorContext,
        worker_id: &str,
        query: WorkerRunListQuery,
    ) -> Result<WorkerRunListResponse, DomainError> {
        validate_worker_id(worker_id)?;
        let limit = query.limit.unwrap_or(DEFAULT_WORKER_RUNS_LIMIT);
        if limit == 0 || limit > MAX_WORKER_RUNS_LIMIT {
            return Err(DomainError::validation(format!(
                "Query parameter 'limit' must be between 1 and {MAX_WORKER_RUNS_LIMIT}."
            )));
        }

        let room_id = match query.room_id {
            Some(raw) => {
                let trimmed = raw.trim().to_owned();
                if trimmed.is_empty() {
                    return Err(DomainError::validation(
                        "Query parameter 'room_id' must not be empty.",
                    ));
                }
                Some(trimmed)
            }
            None => None,
        };

        let before_run_id = match query.before_run_id {
            Some(raw) => {
                let trimmed = raw.trim().to_owned();
                if trimmed.is_empty() {
                    return Err(DomainError::validation(
                        "Query parameter 'before_run_id' must not be empty.",
                    ));
                }
                Some(trimmed)
            }
            None => None,
        };

        let hide_open_blind_parallel_ask = match actor {
            ActorContext::Worker {
                worker_id: actor_worker_id,
                ..
            } => actor_worker_id != worker_id,
            ActorContext::Human { .. } => false,
        };

        let worker_id_owned = worker_id.to_owned();
        let status = query.status;
        let hide_no_reply = query.hide_no_reply;

        let (runs, has_more, next_before_run_id) = self
            .store
            .read(move |conn| {
                query_worker_runs_page(
                    conn,
                    &WorkerRunsSqlFilter {
                        worker_id: &worker_id_owned,
                        status,
                        room_id: room_id.as_deref(),
                        hide_no_reply,
                        before_run_id: before_run_id.as_deref(),
                        hide_open_blind_parallel_ask,
                        limit,
                    },
                )
            })
            .await?;

        Ok(WorkerRunListResponse {
            runs,
            has_more,
            next_before_run_id,
        })
    }

    /// Atomically registers a worker connection and attaches its single-FIFO `WorkerOutboundGate`
    /// channel inside `DispatchFence.read() -> WorkerOutboundGate(worker_id) -> HubStore`
    /// (`REQ-003 R6`, `REQ-009 R2`, `REQ-010 R1`, `TASK-009`).
    pub async fn register_and_attach(
        &self,
        payload: WorkerRegisterPayload,
        handshake_token: Option<SecretToken>,
    ) -> Result<AttachedWorkerSession, DomainError> {
        validate_worker_id(&payload.worker_id)?;
        let worker_id = payload.worker_id.clone();
        let mode = payload.mode;
        let auth_reg = self.auth.clone();
        let auth_undo = self.auth.clone();

        let (registered, outbound_rx) = self
            .dispatch
            .register_and_attach_worker(
                &worker_id,
                move || async move {
                    let outcome = auth_reg
                        .register_worker_session(payload, handshake_token.as_ref())
                        .await?;
                    let conn_id = outcome.registered.connection_id.clone();
                    let cancel_token = outcome.cancel_token.clone();
                    Ok((
                        (outcome.registered, cancel_token.clone()),
                        conn_id,
                        cancel_token,
                    ))
                },
                move |connection_id| async move {
                    let _ = auth_undo.disconnect_worker_session(&connection_id).await;
                },
            )
            .await?;

        let (registered, revoke_token) = registered;
        let session = WorkerSessionIdentity {
            worker_id,
            connection_id: registered.connection_id.clone(),
            conn_epoch: registered.conn_epoch,
            mode,
        };

        Ok(AttachedWorkerSession {
            session,
            registered,
            outbound_rx,
            revoke_token,
        })
    }

    /// Detaches the worker's outbound FIFO gate (flushing any unsent dispatches to `failed`) and
    /// disconnects its session in SQLite + in-memory `dnx_c_` registry (`REQ-022 R1`, `REQ-040 R1`).
    pub async fn detach_and_disconnect(
        &self,
        worker_id: &str,
        connection_id: &str,
    ) -> Result<(), DomainError> {
        let detach_res = self
            .dispatch
            .detach_worker_channel(worker_id, connection_id)
            .await;
        let disconnect_res = self.auth.disconnect_worker_session(connection_id).await;
        detach_res.and(disconnect_res)
    }

    /// Processes a `worker.heartbeat` frame (`interface_contract.md` §3.2, `R2`, `R4`):
    /// - Rejects stale `conn_epoch` or mismatched active `connection_id` (`409 ERR_STALE_CONNECTION`).
    /// - Rejects `status == offline` (`400 ERR_VALIDATION`).
    /// - Updates liveness timestamps unconditionally, and updates status/context metrics ONLY when
    ///   `payload.generation == workers.active_generation` (`R4`).
    pub async fn handle_heartbeat(
        &self,
        session: &WorkerSessionIdentity,
        payload: WorkerHeartbeatPayload,
    ) -> Result<(), DomainError> {
        if payload.conn_epoch != session.conn_epoch {
            return Err(DomainError::new(
                ErrorCode::ErrStaleConnection,
                "Heartbeat conn_epoch does not match the active worker connection.",
            ));
        }
        if payload.status == WorkerStatus::Offline {
            return Err(DomainError::validation(
                "worker.heartbeat status must be 'idle' or 'busy'.",
            ));
        }
        let clamped_pct = match payload.context_pct {
            Some(pct) => {
                if !pct.is_finite() {
                    return Err(DomainError::validation(
                        "context_pct must be a finite number between 0 and 100.",
                    ));
                }
                Some(pct.clamp(0.0, 100.0).round() as i64)
            }
            None => None,
        };
        let status_sql = match payload.status {
            WorkerStatus::Idle => "idle",
            WorkerStatus::Busy => "busy",
            WorkerStatus::Offline => "offline",
        };
        let metric_kind_sql = payload.context_metric_kind.map(context_metric_kind_to_sql);

        let worker_id = session.worker_id.clone();
        let connection_id = session.connection_id.clone();
        let conn_epoch = session.conn_epoch;
        let generation = payload.generation;
        let turn_count = i64::from(payload.turn_count_in_gen);
        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);

        self.store
            .write_with_post_commit(
                move |tx| {
                    verify_active_worker_connection_in_tx(
                        tx,
                        &worker_id,
                        &connection_id,
                        conn_epoch,
                    )?;
                    let now_str = format_utc_ts(clock_tx.now_utc());
                    let active_gen_i: i64 = tx
                        .query_row(
                            "SELECT active_generation FROM workers WHERE worker_id = ?1",
                            params![worker_id],
                            |r| r.get(0),
                        )
                        .map_err(map_sqlite_err)?;
                    let active_gen = u64::try_from(active_gen_i).unwrap_or(1).max(1);

                    if generation == active_gen {
                        // Never regress committed `turn_count_in_gen` within the same generation
                        // on stale heartbeats (e.g. mixed-version reconnects, `REQ-051 R1`).
                        tx.execute(
                            "UPDATE workers
                             SET status = ?1,
                                 context_pct = COALESCE(?2, context_pct),
                                 context_metric_kind = COALESCE(?3, context_metric_kind),
                                 turn_count_in_gen = MAX(turn_count_in_gen, ?4),
                                 last_heartbeat_at = ?5,
                                 updated_at = ?5
                             WHERE worker_id = ?6",
                            params![
                                status_sql,
                                clamped_pct,
                                metric_kind_sql,
                                turn_count,
                                now_str,
                                worker_id
                            ],
                        )
                        .map_err(map_sqlite_err)?;
                    } else {
                        // Stale generation heartbeat: refresh liveness only without overwriting
                        // active generation metrics (`R4`).
                        tx.execute(
                            "UPDATE workers
                             SET last_heartbeat_at = ?1,
                                 updated_at = ?1
                             WHERE worker_id = ?2",
                            params![now_str, worker_id],
                        )
                        .map_err(map_sqlite_err)?;
                    }

                    query_worker_by_id(tx, &worker_id)
                },
                move |maybe_worker| {
                    if let Some(worker) = maybe_worker {
                        events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                    }
                },
            )
            .await?;

        Ok(())
    }

    /// Processes a `run.started` frame (`interface_contract.md` §3.2).
    pub async fn handle_run_started(
        &self,
        session: &WorkerSessionIdentity,
        run_id: &str,
        conn_epoch: u64,
        generation: u64,
    ) -> Result<(), DomainError> {
        if conn_epoch != session.conn_epoch {
            return Err(DomainError::new(
                ErrorCode::ErrStaleConnection,
                "run.started conn_epoch does not match the active worker connection.",
            ));
        }

        let worker_id = session.worker_id.clone();
        let connection_id = session.connection_id.clone();
        let run_id_owned = run_id.to_owned();
        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);

        self.store
            .write_with_post_commit(
                move |tx| {
                    verify_active_worker_connection_in_tx(
                        tx,
                        &worker_id,
                        &connection_id,
                        conn_epoch,
                    )?;
                    let now_str = format_utc_ts(clock_tx.now_utc());

                    let run_row: Option<(String, i64, Option<String>, String)> = tx
                        .query_row(
                            "SELECT worker_id, generation, connection_id, status
                             FROM worker_runs
                             WHERE run_id = ?1",
                            params![run_id_owned],
                            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;

                    let Some((db_worker_id, db_gen_i, db_conn_id, db_status)) = run_row else {
                        return Err(DomainError::not_found(format!(
                            "Worker run '{run_id_owned}' was not found."
                        )));
                    };
                    if db_worker_id != worker_id {
                        return Err(DomainError::not_found(format!(
                            "Worker run '{run_id_owned}' does not belong to '@{worker_id}'."
                        )));
                    }
                    if db_status == "cancelled" {
                        return Err(DomainError::new(
                            ErrorCode::ErrRunCancelled,
                            format!("Worker run '{run_id_owned}' has already been cancelled."),
                        ));
                    }
                    if db_status != "running" {
                        return Err(DomainError::validation(format!(
                            "Worker run '{run_id_owned}' is in status '{db_status}', not 'running'."
                        )));
                    }
                    if db_conn_id.as_deref() != Some(connection_id.as_str()) {
                        return Err(DomainError::new(
                            ErrorCode::ErrStaleConnection,
                            format!("Worker run '{run_id_owned}' is not bound to this connection."),
                        ));
                    }
                    if u64::try_from(db_gen_i).unwrap_or(1) != generation {
                        return Err(DomainError::validation(format!(
                            "Worker run '{run_id_owned}' generation mismatch."
                        )));
                    }

                    tx.execute(
                        "UPDATE worker_runs
                         SET started_at = COALESCE(started_at, ?1)
                         WHERE run_id = ?2 AND status = 'running'",
                        params![now_str, run_id_owned],
                    )
                    .map_err(map_sqlite_err)?;

                    let active_gen_i: i64 = tx
                        .query_row(
                            "SELECT active_generation FROM workers WHERE worker_id = ?1",
                            params![worker_id],
                            |r| r.get(0),
                        )
                        .map_err(map_sqlite_err)?;
                    if u64::try_from(active_gen_i).unwrap_or(1) == generation {
                        tx.execute(
                            "UPDATE workers
                             SET status = 'busy',
                                 last_heartbeat_at = ?1,
                                 updated_at = ?1
                             WHERE worker_id = ?2",
                            params![now_str, worker_id],
                        )
                        .map_err(map_sqlite_err)?;
                    } else {
                        tx.execute(
                            "UPDATE workers
                             SET last_heartbeat_at = ?1,
                                 updated_at = ?1
                             WHERE worker_id = ?2",
                            params![now_str, worker_id],
                        )
                        .map_err(map_sqlite_err)?;
                    }

                    let worker_summary = query_worker_by_id(tx, &worker_id)?;
                    let run_dto = query_worker_run_dto_in_tx(tx, &run_id_owned)?;
                    Ok((worker_summary, run_dto))
                },
                move |(worker_summary, run_dto)| {
                    if let Some(worker) = worker_summary {
                        events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                    }
                    if let Some(run) = run_dto {
                        events_post.publish(DomainEvent::WorkerRunUpdated(Box::new(run.clone())));
                    }
                },
            )
            .await?;

        Ok(())
    }

    /// Relays a `run.stream_delta` chunk to `WS /ws/ui` (`message.stream_delta`) while strictly
    /// suppressing streaming exposure for `trigger_kind == 'ambient'` runs until final verdict
    /// (`FR-020`, `REQ-006 R8`).
    pub async fn handle_run_stream_delta(
        &self,
        session: &WorkerSessionIdentity,
        run_id: &str,
        conn_epoch: u64,
        generation: u64,
        delta: String,
    ) -> Result<(), DomainError> {
        if conn_epoch != session.conn_epoch {
            return Err(DomainError::new(
                ErrorCode::ErrStaleConnection,
                "run.stream_delta conn_epoch does not match the active worker connection.",
            ));
        }
        if delta.len() > MAX_MESSAGE_BYTES {
            return Err(DomainError::validation(format!(
                "Stream delta exceeds maximum size of {MAX_MESSAGE_BYTES} bytes."
            )));
        }

        let worker_id = session.worker_id.clone();
        let connection_id = session.connection_id.clone();
        let run_id_owned = run_id.to_owned();

        let maybe_target: Option<(String, Option<String>, String)> = self
            .store
            .read(move |conn| {
                let worker_row: Option<(String, Option<String>, i64)> = conn
                    .query_row(
                        "SELECT status, connection_id, conn_epoch
                         FROM workers
                         WHERE worker_id = ?1",
                        params![worker_id],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()
                    .map_err(map_sqlite_err)?;

                let valid_conn = matches!(
                    worker_row,
                    Some((status, Some(db_cid), db_epoch))
                        if status != "offline"
                            && db_cid == connection_id
                            && u64::try_from(db_epoch).ok() == Some(conn_epoch)
                );
                if !valid_conn {
                    return Err(DomainError::new(
                        ErrorCode::ErrStaleConnection,
                        "Worker connection is no longer active.",
                    ));
                }

                struct StreamRunRow {
                    worker_id: String,
                    generation: i64,
                    connection_id: Option<String>,
                    room_id: String,
                    thread_id: Option<String>,
                    trigger_kind: String,
                    status: String,
                }
                let run_row: Option<StreamRunRow> = conn
                    .query_row(
                        "SELECT worker_id, generation, connection_id, room_id, thread_id, trigger_kind, status
                         FROM worker_runs
                         WHERE run_id = ?1",
                        params![run_id_owned],
                        |r| {
                            Ok(StreamRunRow {
                                worker_id: r.get(0)?,
                                generation: r.get(1)?,
                                connection_id: r.get(2)?,
                                room_id: r.get(3)?,
                                thread_id: r.get(4)?,
                                trigger_kind: r.get(5)?,
                                status: r.get(6)?,
                            })
                        },
                    )
                    .optional()
                    .map_err(map_sqlite_err)?;

                let Some(StreamRunRow {
                    worker_id: db_wid,
                    generation: db_gen_i,
                    connection_id: db_cid,
                    room_id,
                    thread_id,
                    trigger_kind,
                    status,
                }) = run_row
                else {
                    return Err(DomainError::not_found(format!(
                        "Worker run '{run_id_owned}' was not found."
                    )));
                };
                if db_wid != worker_id {
                    return Err(DomainError::not_found(format!(
                        "Worker run '{run_id_owned}' does not belong to '@{worker_id}'."
                    )));
                }
                if status == "cancelled" {
                    return Err(DomainError::new(
                        ErrorCode::ErrRunCancelled,
                        format!("Worker run '{run_id_owned}' has already been cancelled."),
                    ));
                }
                if status != "running" {
                    return Err(DomainError::validation(format!(
                        "Worker run '{run_id_owned}' is not running."
                    )));
                }
                if db_cid.as_deref() != Some(connection_id.as_str()) {
                    return Err(DomainError::new(
                        ErrorCode::ErrStaleConnection,
                        format!("Worker run '{run_id_owned}' is not bound to this connection."),
                    ));
                }
                if u64::try_from(db_gen_i).unwrap_or(1) != generation {
                    return Err(DomainError::validation(format!(
                        "Worker run '{run_id_owned}' generation mismatch."
                    )));
                }

                // A moderator's structured payload is shown only after it becomes a conclusion.
                if trigger_kind == "ambient" || (trigger_kind == "debate" &&
                    super::dispatch::debate::is_moderator_run(conn, &run_id_owned)?)
                    || (trigger_kind == "mission" &&
                    super::dispatch::mission_summary::is_summary_run(conn, &run_id_owned)?) {
                    return Ok(None);
                }

                Ok(Some((room_id, thread_id, worker_id)))
            })
            .await?;

        if let Some((room_id, thread_id, worker_id)) = maybe_target {
            if !delta.is_empty() {
                self.events.publish(DomainEvent::MessageStreamDelta {
                    run_id: run_id.to_owned(),
                    room_id,
                    thread_id,
                    worker_id,
                    delta,
                });
            }
        }

        Ok(())
    }

    /// Atomically commits a `run.completed` report (`interface_contract.md` §3.2, `R4`, `R7`, `FR-020`):
    /// - Rejects stale `conn_epoch` / unbound `connection_id` (`409 ERR_STALE_CONNECTION`).
    /// - Rejects already-cancelled runs (`409 ERR_RUN_CANCELLED`) with zero message persisted.
    /// - Suppresses `[[NO_REPLY]]` for `ambient` runs without posting a room message.
    /// - Persists the worker's reply message, parses follow-up `@worker-id` mentions with room
    ///   turn budget & Fan-out `4` guardrails (`BR-006`), and updates active-generation handle /
    ///   metrics ONLY when `payload.generation == workers.active_generation` (`R4`).
    pub async fn handle_run_completed(
        &self,
        session: &WorkerSessionIdentity,
        payload: RunCompletedPayload,
    ) -> Result<RunCompletedOutcome, DomainError> {
        if payload.conn_epoch != session.conn_epoch {
            return Err(DomainError::new(
                ErrorCode::ErrStaleConnection,
                "run.completed conn_epoch does not match the active worker connection.",
            ));
        }
        // Payload constraint violations (`final_text > 256 KiB` or non-finite `context_pct`) MUST
        // NOT leave an authorized active run stuck in `running` blocking the worker's queue
        // (`REQ-049 R1`). Delegate through `handle_run_failed`, which verifies connection,
        // ownership, cancellation, generation, and idempotency before transitioning the run to
        // `failed`, posting a failure summary, and returning `WorkerRunStatus::Failed` for
        // `run.acked` + queue drain.
        if payload.final_text.len() > MAX_MESSAGE_BYTES {
            let reason = format!(
                "ERR_VALIDATION: final_text exceeds maximum size of {MAX_MESSAGE_BYTES} bytes (got {} bytes).",
                payload.final_text.len()
            );
            let status = self
                .handle_run_failed(
                    session,
                    &payload.run_id,
                    payload.conn_epoch,
                    payload.generation,
                    reason,
                )
                .await?;
            return Ok(RunCompletedOutcome {
                status,
                threshold_handoff: None,
            });
        }
        let clamped_pct = match payload.context_pct {
            Some(pct) => {
                if !pct.is_finite() {
                    let reason =
                        "ERR_VALIDATION: context_pct must be a finite number between 0 and 100."
                            .to_owned();
                    let status = self
                        .handle_run_failed(
                            session,
                            &payload.run_id,
                            payload.conn_epoch,
                            payload.generation,
                            reason,
                        )
                        .await?;
                    return Ok(RunCompletedOutcome {
                        status,
                        threshold_handoff: None,
                    });
                }
                Some(pct.clamp(0.0, 100.0).round() as i64)
            }
            None => None,
        };
        let metric_kind_sql = payload.context_metric_kind.map(context_metric_kind_to_sql);
        let input_tokens = payload
            .usage
            .map(|u| i64::try_from(u.input_tokens).unwrap_or(i64::MAX));
        let output_tokens = payload
            .usage
            .map(|u| i64::try_from(u.output_tokens).unwrap_or(i64::MAX));

        let worker_id = session.worker_id.clone();
        let connection_id = session.connection_id.clone();
        let conn_epoch = session.conn_epoch;
        let run_id = payload.run_id.clone();
        let generation = payload.generation;
        let final_text = payload.final_text;
        let session_handle = payload.session_handle;
        let request_handoff = payload.request_handoff;
        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);

        struct CompletedCommit {
            reply_message: Option<MessageDto>,
            system_message: Option<MessageDto>,
            updated_room: Option<RoomSummary>,
            concluded_thread: Option<ThreadSummary>,
            mission_events: Vec<DomainEvent>,
            run_updates: Vec<WorkerRunDto>,
            worker_summary: Option<WorkerSummary>,
            threshold_handoff: Option<ThresholdHandoffReservation>,
        }

        let commit = self
            .store
            .write_with_post_commit(
                move |tx| -> Result<CompletedCommit, DomainError> {
                    verify_active_worker_connection_in_tx(
                        tx,
                        &worker_id,
                        &connection_id,
                        conn_epoch,
                    )?;
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);

                    let (worker_display_name, active_gen_i, handoff_requested_i): (
                        String,
                        i64,
                        i64,
                    ) = tx
                        .query_row(
                            "SELECT display_name, active_generation, handoff_requested
                             FROM workers
                             WHERE worker_id = ?1",
                            params![worker_id],
                            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                        )
                        .map_err(map_sqlite_err)?;
                    let active_gen = u64::try_from(active_gen_i).unwrap_or(1).max(1);
                    let handoff_already_requested = handoff_requested_i != 0;

                    struct RunRow {
                        worker_id: String,
                        generation: u64,
                        connection_id: Option<String>,
                        room_id: String,
                        thread_id: Option<String>,
                        trigger_kind: String,
                        mission_phase: Option<String>,
                        status: String,
                        started_at: Option<String>,
                    }
                    let run_row: Option<RunRow> = tx
                        .query_row(
                            "SELECT worker_id, generation, connection_id, room_id, thread_id,
                                    trigger_kind, status, started_at, mission_phase
                             FROM worker_runs
                             WHERE run_id = ?1",
                            params![run_id],
                            |r| {
                                let gen_i: i64 = r.get(1)?;
                                Ok(RunRow {
                                    worker_id: r.get(0)?,
                                    generation: u64::try_from(gen_i).unwrap_or(1).max(1),
                                    connection_id: r.get(2)?,
                                    room_id: r.get(3)?,
                                    thread_id: r.get(4)?,
                                    trigger_kind: r.get(5)?,
                                    status: r.get(6)?,
                                    started_at: r.get(7)?,
                                    mission_phase: r.get(8)?,
                                })
                            },
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;

                    let Some(run) = run_row else {
                        return Err(DomainError::not_found(format!(
                            "Worker run '{run_id}' was not found."
                        )));
                    };
                    if run.worker_id != worker_id {
                        return Err(DomainError::not_found(format!(
                            "Worker run '{run_id}' does not belong to '@{worker_id}'."
                        )));
                    }
                    let planning = run.mission_phase.as_deref() == Some("planning");
                    let executing = run.mission_phase.as_deref() == Some("executing");
                    let summarizing = run.mission_phase.as_deref() == Some("summarizing");
                    if run.status == "cancelled" || (run.status == "running" && (
                        (run.trigger_kind == "debate" && super::dispatch::debate::expired(tx, &run_id, &now_str)?)
                        || (planning && super::dispatch::mission_lifecycle::stale_planning_run(tx, &run_id, &now_str)?)
                        || (summarizing && super::dispatch::mission_summary::stale_summary_run(tx, &run_id, &now_str)?)
                    )) {
                        return Err(DomainError::new(
                            ErrorCode::ErrRunCancelled,
                            format!(
                                "Worker run '{run_id}' was cancelled; late completion discarded."
                            ),
                        ));
                    }
                    // Idempotent re-acknowledgement if this exact connection/generation already
                    // committed `succeeded` (e.g., duplicate frame before ack arrived, `REQ-047 R2`).
                    if run.status == "succeeded"
                        && run.connection_id.as_deref() == Some(connection_id.as_str())
                        && run.generation == generation
                    {
                        return Ok(CompletedCommit {
                            reply_message: None,
                            system_message: None,
                            updated_room: None,
                            concluded_thread: None,
                            mission_events: Vec::new(),
                            run_updates: Vec::new(),
                            worker_summary: None,
                            threshold_handoff: None,
                        });
                    }
                    if run.status != "running" {
                        return Err(DomainError::validation(format!(
                            "Worker run '{run_id}' is in status '{}', not 'running'.",
                            run.status
                        )));
                    }
                    if run.connection_id.as_deref() != Some(connection_id.as_str()) {
                        return Err(DomainError::new(
                            ErrorCode::ErrStaleConnection,
                            format!("Worker run '{run_id}' is not bound to this connection."),
                        ));
                    }
                    if run.generation != generation {
                        return Err(DomainError::validation(format!(
                            "Worker run '{run_id}' generation mismatch (expected {}, got {generation}).",
                            run.generation
                        )));
                    }

                    let duration_ms = compute_duration_ms(run.started_at.as_deref(), now);

                    let mut reply_message = None;
                    let mut system_message = None;
                    let mut updated_room = None;
                    let mut concluded_thread = None;
                    let mut mission_events = Vec::new();
                    let mut run_updates = Vec::new();

                    let suppress_no_reply =
                        run.trigger_kind == "ambient" && final_text.trim() == NO_REPLY_MARKER;

                    if suppress_no_reply {
                        tx.execute(
                            "UPDATE worker_runs
                             SET status = 'succeeded',
                                 suppressed_no_reply = 1,
                                 finished_at = ?1,
                                 duration_ms = ?2,
                                 input_tokens = ?3,
                                 output_tokens = ?4
                             WHERE run_id = ?5 AND status = 'running'",
                            params![now_str, duration_ms, input_tokens, output_tokens, run_id],
                        )
                        .map_err(map_sqlite_err)?;
                    } else {
                        let (room_budget, room_auto_count, room_kill_switch) = tx
                            .query_row(
                                "SELECT turn_budget, auto_turn_count, kill_switch
                                 FROM rooms
                                 WHERE room_id = ?1",
                                params![run.room_id],
                                |r| {
                                    let b: i64 = r.get(0)?;
                                    let c: i64 = r.get(1)?;
                                    let k: i64 = r.get(2)?;
                                    Ok((
                                        u32::try_from(b).unwrap_or(DEFAULT_ROOM_TURN_BUDGET),
                                        u32::try_from(c).unwrap_or(0),
                                        k != 0,
                                    ))
                                },
                            )
                            .map_err(map_sqlite_err)?;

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
                        let registered_ids: HashSet<String> =
                            registered_map.keys().cloned().collect();
                        let report = if run.trigger_kind == "debate" {
                            super::dispatch::debate::moderator_report(tx, &run_id, &final_text)?
                        } else if summarizing {
                            super::dispatch::mission_summary::moderator_report(tx, &run_id, &final_text)?
                        } else {
                            None
                        };
                        let (body_md, kind) = report.as_ref().map_or((final_text.as_str(), "text"), |(body, _)| (body.as_str(), "conclusion"));
                        let valid_mentions = if report.is_some() || planning || executing || summarizing { Vec::new() } else {
                            extract_dispatchable_mentions(&final_text, Some(&worker_id), &registered_ids)
                        };
                        let mentions_json = serde_json::to_string(&valid_mentions)
                            .unwrap_or_else(|_| "[]".to_owned());

                        let message_id = new_uuid_v7();
                        tx.execute(
                            "INSERT INTO messages (
                                message_id, room_id, thread_id, sender_type, sender_id,
                                kind, body_md, mentions_json, auto_fanout_used, created_at
                             ) VALUES (?1, ?2, ?3, 'worker', ?4, ?8, ?5, ?6, 0, ?7)",
                            params![
                                message_id,
                                run.room_id,
                                run.thread_id,
                                worker_id,
                                body_md,
                                mentions_json,
                                now_str,
                                kind,
                            ],
                        )
                        .map_err(map_sqlite_err)?;

                        if let (Some(thread_id), Some((_, fallback))) = (&run.thread_id, &report) {
                            concluded_thread = Some(if summarizing {
                                super::dispatch::mission_summary::pin_conclusion(
                                    tx, thread_id, &message_id, *fallback, &now_str,
                                )?
                            } else {
                                super::dispatch::debate::pin_conclusion(
                                    tx, thread_id, &message_id, *fallback, &now_str,
                                )?
                            });
                        }
                        let seq_id = tx.last_insert_rowid();

                        tx.execute(
                            "UPDATE worker_runs
                             SET status = 'succeeded',
                                 result_message_id = ?1,
                                 finished_at = ?2,
                                 duration_ms = ?3,
                                 input_tokens = ?4,
                                 output_tokens = ?5
                             WHERE run_id = ?6 AND status = 'running'",
                            params![
                                message_id,
                                now_str,
                                duration_ms,
                                input_tokens,
                                output_tokens,
                                run_id
                            ],
                        )
                        .map_err(map_sqlite_err)?;

                        if run.trigger_kind == "ambient" {
                            tx.execute(
                                "UPDATE room_ambient_workers SET last_triggered_at = ?1
                                 WHERE room_id = ?2 AND worker_id = ?3",
                                params![now_str, run.room_id, worker_id],
                            )
                            .map_err(map_sqlite_err)?;
                        }

                        reply_message = Some(MessageDto {
is_interjection: run.trigger_kind == "ambient",
                            message_id: message_id.clone(),
                            room_id: run.room_id.clone(),
                            thread_id: run.thread_id.clone(),
                            seq_id,
                            sender_type: SenderType::Worker,
                            sender_id: worker_id.clone(),
                            sender_display_name: worker_display_name,
                            body_md: body_md.to_owned(),
                            attachments: Vec::new(),
                            created_at: now,
                        });

                        if planning && let Some(thread_id) = &run.thread_id {
                            mission_events = super::dispatch::mission_lifecycle::finish_planning_run(
                                tx, thread_id, now, Ok(&final_text),
                            )?;
                        } else if executing {
                            mission_events = super::mission_completion::record_daemon_task_outcome(
                                tx, &run_id, &final_text, now,
                            )?;
                            if let Some(id) = &run.thread_id
                                && let Some(entry) = super::dispatch::mission_execution::enter_summary_if_ready(tx, id, now)?
                            {
                                mission_events.extend(entry.into_events());
                            }
                        }

                        // Reserve follow-up `@worker-id` mentions on main timeline under room
                        // turn budget and Fan-out 4 guardrails (`BR-006`, `ADR-006`).
                        if run.thread_id.is_none() {
                            let global_ks: bool = tx
                                .query_row(
                                    "SELECT global_kill_switch FROM hub_state WHERE id = 1",
                                    [],
                                    |r| r.get::<_, i64>(0).map(|v| v != 0),
                                )
                                .optional()
                                .map_err(map_sqlite_err)?
                                .unwrap_or(false);
                            let kill_switch_active = global_ks || room_kill_switch;
                            let daemon_mentions: Vec<&String> = valid_mentions
                                .iter()
                                .filter(|wid| {
                                    registered_map
                                        .get(wid.as_str())
                                        .is_some_and(|meta| meta.mode == "daemon")
                                })
                                .collect();

                            if !kill_switch_active && !daemon_mentions.is_empty() {
                                let prompt_preview: String = final_text.chars().take(240).collect();
                                let remaining_budget = room_budget.saturating_sub(room_auto_count);
                                let admitted_count = daemon_mentions
                                    .len()
                                    .min(MAX_AUTO_FANOUT as usize)
                                    .min(remaining_budget as usize);

                                let mut admitted_run_ids = Vec::with_capacity(admitted_count);
                                for wid in &daemon_mentions[..admitted_count] {
                                    if let Some(meta) = registered_map.get(wid.as_str()) {
                                        let next_run_id = new_uuid_v7();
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
                                                next_run_id,
                                                *wid,
                                                meta.active_generation.max(1),
                                                meta.connection_id,
                                                meta.adapter_kind,
                                                meta.model_id,
                                                run.room_id,
                                                message_id,
                                                prompt_preview,
                                                now_str
                                            ],
                                        )
                                        .map_err(map_sqlite_err)?;
                                        if let Some(dto) =
                                            query_worker_run_dto_in_tx(tx, &next_run_id)?
                                        {
                                            run_updates.push(dto);
                                        }
                                        admitted_run_ids.push(next_run_id);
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
                                        params![
                                            i64::from(new_auto_count),
                                            now_str,
                                            run.room_id
                                        ],
                                    )
                                    .map_err(map_sqlite_err)?;
                                    updated_room = query_room_by_id(tx, &run.room_id)?;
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
                                            let blocked_run_id = new_uuid_v7();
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
                                                    blocked_run_id,
                                                    *wid,
                                                    meta.active_generation.max(1),
                                                    meta.connection_id,
                                                    meta.adapter_kind,
                                                    meta.model_id,
                                                    run.room_id,
                                                    message_id,
                                                    prompt_preview,
                                                    now_str,
                                                    err_msg
                                                ],
                                            )
                                            .map_err(map_sqlite_err)?;
                                            if let Some(dto) =
                                                query_worker_run_dto_in_tx(tx, &blocked_run_id)?
                                            {
                                                run_updates.push(dto);
                                            }
                                        }
                                    }
                                }

                                let mut extra_blocked_count = 0usize;
                                if reached_budget_limit {
                                    let extra_blocked = block_queued_autonomous_runs_in_room_tx(
                                        tx,
                                        &run.room_id,
                                        &admitted_run_ids,
                                        &now_str,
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
                                        let blocked_list: Vec<String> = blocked_targets
                                            .iter()
                                            .map(|w| format!("@{w}"))
                                            .collect();
                                        format!(
                                            "Autonomous fan-out limit ({MAX_AUTO_FANOUT}) reached for message; skipped: {}.",
                                            blocked_list.join(", ")
                                        )
                                    };
                                    system_message = Some(insert_room_system_event_in_tx(
                                        tx,
                                        &run.room_id,
                                        &sys_body,
                                        now,
                                        &now_str,
                                    )?);
                                }
                            }
                        }
                    }

                    if let Some(dto) = query_worker_run_dto_in_tx(tx, &run_id)? {
                        run_updates.insert(0, dto);
                    }

                    let remaining_running: i64 = tx
                        .query_row(
                            "SELECT COUNT(*) FROM worker_runs
                             WHERE worker_id = ?1 AND connection_id = ?2 AND status = 'running'",
                            params![worker_id, connection_id],
                            |r| r.get(0),
                        )
                        .map_err(map_sqlite_err)?;
                    let next_worker_status = if remaining_running > 0 { "busy" } else { "idle" };

                    // Generation guard (`R4`, `ADR-005`): never let a stale generation completion
                    // overwrite the active generation's session handle, context %, or turn counter.
                    let mut threshold_handoff = None;
                    if generation == active_gen {
                        // Handoff resumes the session in normal mode, outside the planning budget.
                        let reserve_threshold = if !planning && request_handoff && !handoff_already_requested
                            && !super::handoff::has_active_planning_run(tx, &worker_id)?
                        {
                            let has_pending: bool = tx
                                .query_row(
                                    "SELECT EXISTS(
                                         SELECT 1 FROM handoffs
                                         WHERE worker_id = ?1 AND status = 'pending'
                                     )",
                                    params![worker_id],
                                    |r| r.get::<_, i64>(0).map(|v| v != 0),
                                )
                                .map_err(map_sqlite_err)?;
                            !has_pending
                        } else {
                            false
                        };
                        let reserved_handoff_id = reserve_threshold.then(new_uuid_v7);
                        let reserved_room_id =
                            reserve_threshold.then(|| run.room_id.clone());
                        tx.execute(
                            "UPDATE workers
                             SET status = ?1,
                                 active_session_handle = COALESCE(?2, active_session_handle),
                                 context_pct = COALESCE(?3, context_pct),
                                 context_metric_kind = COALESCE(?4, context_metric_kind),
                                 turn_count_in_gen = turn_count_in_gen + 1,
                                 handoff_requested = CASE WHEN ?7 != 0 THEN 1 ELSE handoff_requested END,
                                 handoff_requested_id = CASE WHEN ?7 != 0 THEN ?8 ELSE handoff_requested_id END,
                                 handoff_requested_kind = CASE WHEN ?7 != 0 THEN 'threshold' ELSE handoff_requested_kind END,
                                 handoff_requested_room_id = CASE WHEN ?7 != 0 THEN ?9 ELSE handoff_requested_room_id END,
                                 handoff_requested_note = CASE WHEN ?7 != 0 THEN NULL ELSE handoff_requested_note END,
                                 last_heartbeat_at = ?5,
                                 updated_at = ?5
                             WHERE worker_id = ?6",
                            params![
                                next_worker_status,
                                session_handle,
                                clamped_pct,
                                metric_kind_sql,
                                now_str,
                                worker_id,
                                i64::from(reserve_threshold),
                                reserved_handoff_id,
                                reserved_room_id
                            ],
                        )
                        .map_err(map_sqlite_err)?;
                        if let Some(hid) = reserved_handoff_id {
                            threshold_handoff = Some(ThresholdHandoffReservation {
                                handoff_id: hid,
                                room_id: run.room_id.clone(),
                                from_generation: active_gen,
                            });
                        }
                    } else {
                        tx.execute(
                            "UPDATE workers
                             SET status = ?1,
                                 last_heartbeat_at = ?2,
                                 updated_at = ?2
                             WHERE worker_id = ?3",
                            params![next_worker_status, now_str, worker_id],
                        )
                        .map_err(map_sqlite_err)?;
                    }

                    let worker_summary = query_worker_by_id(tx, &worker_id)?;

                    Ok(CompletedCommit {
                        reply_message,
                        system_message,
                        updated_room,
                        concluded_thread,
                        mission_events,
                        run_updates,
                        worker_summary,
                        threshold_handoff,
                    })
                },
                move |commit| {
                    if let Some(msg) = &commit.reply_message {
                        events_post.publish(DomainEvent::MessagePosted(msg.clone()));
                    }
                    if let Some(sys) = &commit.system_message {
                        events_post.publish(DomainEvent::MessagePosted(sys.clone()));
                    }
                    if let Some(room) = &commit.updated_room {
                        events_post.publish(DomainEvent::RoomUpdated(room.clone()));
                    }
                    for run in &commit.run_updates {
                        events_post.publish(DomainEvent::WorkerRunUpdated(Box::new(run.clone())));
                    }
                    if let Some(thread) = &commit.concluded_thread {
                        events_post.publish(DomainEvent::ThreadStateChanged(thread.clone()));
                    }
                    for event in &commit.mission_events {
                        events_post.publish(event.clone());
                    }
                    if let Some(worker) = &commit.worker_summary {
                        events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                    }
                    if let Some(res) = &commit.threshold_handoff {
                        if let Some(worker) = &commit.worker_summary {
                            events_post.publish(DomainEvent::HandoffUpdated {
                                worker_id: worker.worker_id.clone(),
                                handoff_id: res.handoff_id.clone(),
                                status: "scheduled".to_owned(),
                            });
                        }
                    }
                },
            )
            .await?;

        Ok(RunCompletedOutcome {
            status: WorkerRunStatus::Succeeded,
            threshold_handoff: commit.threshold_handoff,
        })
    }

    /// Processes a `run.failed` report (`interface_contract.md` §3.2, `US-005 AC-3`):
    /// transitions the run to `failed`, posts a system failure summary to the target room/thread
    /// so failures are visible without crashing the daemon, and returns the worker to `idle` if no
    /// other runs remain active.
    pub async fn handle_run_failed(
        &self,
        session: &WorkerSessionIdentity,
        run_id: &str,
        conn_epoch: u64,
        generation: u64,
        error_message: String,
    ) -> Result<WorkerRunStatus, DomainError> {
        if conn_epoch != session.conn_epoch {
            return Err(DomainError::new(
                ErrorCode::ErrStaleConnection,
                "run.failed conn_epoch does not match the active worker connection.",
            ));
        }

        let err_clean = truncate_utf8_clean(error_message.trim(), MAX_RUN_ERROR_BYTES);
        let err_display = if err_clean.is_empty() {
            "Adapter execution failed without details.".to_owned()
        } else {
            err_clean
        };

        let worker_id = session.worker_id.clone();
        let connection_id = session.connection_id.clone();
        let run_id_owned = run_id.to_owned();
        let clock_tx = Arc::clone(&self.clock);
        let events_post = Arc::clone(&self.events);

        struct FailedCommit {
            run_dto: Option<WorkerRunDto>,
            system_message: Option<MessageDto>,
            worker_summary: Option<WorkerSummary>,
            mission_events: Vec<DomainEvent>,
        }

        self.store
            .write_with_post_commit(
                move |tx| -> Result<FailedCommit, DomainError> {
                    verify_active_worker_connection_in_tx(
                        tx,
                        &worker_id,
                        &connection_id,
                        conn_epoch,
                    )?;
                    let now = clock_tx.now_utc();
                    let now_str = format_utc_ts(now);

                    struct FailedRunRow {
                        worker_id: String,
                        generation: i64,
                        connection_id: Option<String>,
                        room_id: String,
                        thread_id: Option<String>,
                        status: String,
                        started_at: Option<String>,
                        trigger_kind: String,
                        mission_phase: Option<String>,
                    }
                    let run_row: Option<FailedRunRow> = tx
                        .query_row(
                            "SELECT worker_id, generation, connection_id, room_id, thread_id, status, started_at, trigger_kind, mission_phase
                             FROM worker_runs
                             WHERE run_id = ?1",
                            params![run_id_owned],
                            |r| {
                                Ok(FailedRunRow {
                                    worker_id: r.get(0)?,
                                    generation: r.get(1)?,
                                    connection_id: r.get(2)?,
                                    room_id: r.get(3)?,
                                    thread_id: r.get(4)?,
                                    status: r.get(5)?,
                                    started_at: r.get(6)?,
                                    trigger_kind: r.get(7)?,
                                    mission_phase: r.get(8)?,
                                })
                            },
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;

                    let Some(FailedRunRow {
                        worker_id: db_wid,
                        generation: db_gen_i,
                        connection_id: db_cid,
                        room_id,
                        thread_id,
                        status: db_status,
                        started_at,
                        trigger_kind,
                        mission_phase,
                    }) = run_row
                    else {
                        return Err(DomainError::not_found(format!(
                            "Worker run '{run_id_owned}' was not found."
                        )));
                    };
                    if db_wid != worker_id {
                        return Err(DomainError::not_found(format!(
                            "Worker run '{run_id_owned}' does not belong to '@{worker_id}'."
                        )));
                    }
                    let planning = mission_phase.as_deref() == Some("planning");
                    let summarizing = mission_phase.as_deref() == Some("summarizing");
                    if db_status == "cancelled" || (db_status == "running" && (
                        (trigger_kind == "debate" && super::dispatch::debate::expired(tx, &run_id_owned, &now_str)?)
                        || (planning && super::dispatch::mission_lifecycle::stale_planning_run(tx, &run_id_owned, &now_str)?)
                        || (summarizing && super::dispatch::mission_summary::stale_summary_run(tx, &run_id_owned, &now_str)?)
                    )) {
                        return Err(DomainError::new(
                            ErrorCode::ErrRunCancelled,
                            format!(
                                "Worker run '{run_id_owned}' was already cancelled."
                            ),
                        ));
                    }
                    // Idempotent re-acknowledgement if this exact connection/generation already
                    // committed `failed` (`REQ-047 R2`).
                    if db_status == "failed"
                        && db_cid.as_deref() == Some(connection_id.as_str())
                        && u64::try_from(db_gen_i).unwrap_or(1) == generation
                    {
                        return Ok(FailedCommit {
                            run_dto: None,
                            system_message: None,
                            worker_summary: None,
                            mission_events: Vec::new(),
                        });
                    }
                    if db_status != "running" {
                        return Err(DomainError::validation(format!(
                            "Worker run '{run_id_owned}' is in status '{db_status}', not 'running'."
                        )));
                    }
                    if db_cid.as_deref() != Some(connection_id.as_str()) {
                        return Err(DomainError::new(
                            ErrorCode::ErrStaleConnection,
                            format!(
                                "Worker run '{run_id_owned}' is not bound to this connection."
                            ),
                        ));
                    }
                    if u64::try_from(db_gen_i).unwrap_or(1) != generation {
                        return Err(DomainError::validation(format!(
                            "Worker run '{run_id_owned}' generation mismatch."
                        )));
                    }

                    let duration_ms = compute_duration_ms(started_at.as_deref(), now);

                    tx.execute(
                        "UPDATE worker_runs
                         SET status = 'failed',
                             finished_at = ?1,
                             duration_ms = ?2,
                             error_message = ?3
                         WHERE run_id = ?4 AND status = 'running'",
                        params![now_str, duration_ms, err_display, run_id_owned],
                    )
                    .map_err(map_sqlite_err)?;

                    let planning_thread = thread_id.as_deref().filter(|_| planning);
                    let mission_events = if let Some(id) = planning_thread {
                        super::dispatch::mission_lifecycle::finish_planning_run(tx, id, now, Err(&err_display))?
                    } else if mission_phase.as_deref() == Some("executing") && let Some(id) = &thread_id {
                        super::dispatch::mission_execution::enter_summary_if_ready(tx, id, now)?
                            .map(super::dispatch::mission_execution::SummaryEntry::into_events)
                            .unwrap_or_default()
                    } else {
                        Vec::new()
                    };

                    // Planning publishes its own failure notice. Parallel Ask uses participant progress.
                    // Nobody asked for an ambient run, so its failure stays in the run history: a
                    // broken listener would otherwise post an error after every message.
                    let system_message = if planning_thread.is_some()
                        || matches!(trigger_kind.as_str(), "parallel_ask" | "ambient")
                    {
                        None
                    } else {
                        let sys_body = format!(
                            "Worker @{worker_id} failed run `{run_id_owned}`: {err_display}"
                        );
                        let sys_msg_id = new_uuid_v7();
                        tx.execute(
                            "INSERT INTO messages (
                                message_id, room_id, thread_id, sender_type, sender_id,
                                kind, body_md, mentions_json, auto_fanout_used, created_at
                             ) VALUES (?1, ?2, ?3, 'system', 'system', 'system_event', ?4, '[]', 0, ?5)",
                            params![sys_msg_id, room_id, thread_id, sys_body, now_str],
                        )
                        .map_err(map_sqlite_err)?;
                        Some(MessageDto {
is_interjection: false,
                            message_id: sys_msg_id,
                            room_id,
                            thread_id,
                            seq_id: tx.last_insert_rowid(),
                            sender_type: SenderType::System,
                            sender_id: "system".to_owned(),
                            sender_display_name: "System".to_owned(),
                            body_md: sys_body,
                            attachments: Vec::new(),
                            created_at: now,
                        })
                    };

                    let remaining_running: i64 = tx
                        .query_row(
                            "SELECT COUNT(*) FROM worker_runs
                             WHERE worker_id = ?1 AND connection_id = ?2 AND status = 'running'",
                            params![worker_id, connection_id],
                            |r| r.get(0),
                        )
                        .map_err(map_sqlite_err)?;
                    let next_worker_status = if remaining_running > 0 { "busy" } else { "idle" };
                    tx.execute(
                        "UPDATE workers
                         SET status = ?1,
                             last_heartbeat_at = ?2,
                             updated_at = ?2
                         WHERE worker_id = ?3",
                        params![next_worker_status, now_str, worker_id],
                    )
                    .map_err(map_sqlite_err)?;

                    let run_dto = query_worker_run_dto_in_tx(tx, &run_id_owned)?;
                    let worker_summary = query_worker_by_id(tx, &worker_id)?;

                    Ok(FailedCommit {
                        run_dto,
                        system_message,
                        worker_summary,
                        mission_events,
                    })
                },
                move |commit| {
                    if let Some(run) = &commit.run_dto {
                        events_post.publish(DomainEvent::WorkerRunUpdated(Box::new(run.clone())));
                    }
                    if let Some(sys) = &commit.system_message {
                        events_post.publish(DomainEvent::MessagePosted(sys.clone()));
                    }
                    for event in &commit.mission_events {
                        events_post.publish(event.clone());
                    }
                    if let Some(worker) = &commit.worker_summary {
                        events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                    }
                },
            )
            .await?;

        Ok(WorkerRunStatus::Failed)
    }

    /// Atomically checks Busy state (`running == 0`) and dispatches the oldest eligible `queued`
    /// run for `worker_id` inside `DispatchFence.read() -> WorkerOutboundGate(worker_id) ->
    /// HubStore` (`REQ-047 R1`).
    pub async fn drain_next_queued_run(
        &self,
        worker_id: &str,
    ) -> Result<DispatchNextOutcome, DomainError> {
        let wid = worker_id.to_owned();
        let data_dir = self.data_dir.clone();
        self.dispatch
            .dispatch_next_queued_for_worker(worker_id, move |tx, run_id| {
                build_dispatch_payload_in_conn(tx, &data_dir, &wid, run_id)?.ok_or_else(|| {
                    DomainError::not_found(format!(
                        "Queued worker run '{run_id}' for '@{wid}' disappeared before dispatch."
                    ))
                })
            })
            .await
    }

    /// Assembles a `BlindGuard`-filtered `DispatchRequestPayload` for a queued `worker_runs` entry
    /// and dispatches it through `DispatchService::dispatch_start` (`REQ-009 R2`, `REQ-010 R1`).
    pub async fn dispatch_queued_run(
        &self,
        worker_id: &str,
        run_id: &str,
    ) -> Result<DispatchStartOutcome, DomainError> {
        let worker_id_owned = worker_id.to_owned();
        let run_id_owned = run_id.to_owned();
        let data_dir = self.data_dir.clone();

        let payload_opt: Option<DispatchRequestPayload> = self
            .store
            .read(move |conn| {
                build_dispatch_payload_in_conn(conn, &data_dir, &worker_id_owned, &run_id_owned)
            })
            .await?;

        let Some(payload) = payload_opt else {
            return Ok(DispatchStartOutcome::SkippedNotQueued);
        };

        self.dispatch
            .dispatch_start(worker_id, run_id, payload)
            .await
    }

    /// Returns all currently `queued` run IDs for `worker_id` (used for lag recovery on `WS /ws/worker`).
    pub async fn list_queued_run_ids_for_worker(
        &self,
        worker_id: &str,
    ) -> Result<Vec<String>, DomainError> {
        let wid = worker_id.to_owned();
        self.store
            .read(move |conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT run_id FROM worker_runs
                         WHERE worker_id = ?1 AND status = 'queued'
                         ORDER BY created_at ASC, run_id ASC",
                    )
                    .map_err(map_sqlite_err)?;
                let rows = stmt
                    .query_map(params![wid], |r| r.get::<_, String>(0))
                    .map_err(map_sqlite_err)?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(row.map_err(map_sqlite_err)?);
                }
                Ok(out)
            })
            .await
    }
}

fn build_dispatch_payload_in_conn(
    conn: &rusqlite::Connection,
    data_dir: &NexusDataDir,
    worker_id: &str,
    run_id: &str,
) -> Result<Option<DispatchRequestPayload>, DomainError> {
    struct QueuedRunMeta {
        worker_id: String,
        generation: u64,
        room_id: String,
        thread_id: Option<String>,
        trigger_message_id: Option<String>,
        trigger_kind: RunTriggerKind,
        mission_phase: Option<MissionPhase>,
        mission_task_id: Option<String>,
        mission_task_revision: Option<u32>,
        status: String,
        prompt_preview: String,
    }
    let row: Option<QueuedRunMeta> = conn
        .query_row(
            "SELECT worker_id, generation, room_id, thread_id, trigger_message_id,
                    trigger_kind, mission_phase, mission_task_id, mission_task_revision,
                    status, prompt_preview
             FROM worker_runs
             WHERE run_id = ?1",
            params![run_id],
            |r| {
                let gen_i: i64 = r.get(1)?;
                let tk_s: String = r.get(5)?;
                let mp_s: Option<String> = r.get(6)?;
                let rev_i: Option<i64> = r.get(8)?;
                Ok(QueuedRunMeta {
                    worker_id: r.get(0)?,
                    generation: u64::try_from(gen_i).unwrap_or(1).max(1),
                    room_id: r.get(2)?,
                    thread_id: r.get(3)?,
                    trigger_message_id: r.get(4)?,
                    trigger_kind: parse_trigger_kind(&tk_s),
                    mission_phase: mp_s.as_deref().and_then(parse_mission_phase),
                    mission_task_id: r.get(7)?,
                    mission_task_revision: rev_i.and_then(|v| u32::try_from(v).ok()),
                    status: r.get(9)?,
                    prompt_preview: r.get(10)?,
                })
            },
        )
        .optional()
        .map_err(map_sqlite_err)?;

    let Some(meta) = row else {
        return Ok(None);
    };
    if meta.worker_id != worker_id || meta.status != "queued" {
        return Ok(None);
    }

    let prompt_md: String = if let Some(msg_id) = meta.trigger_message_id.as_deref() {
        conn.query_row(
            "SELECT body_md FROM messages WHERE message_id = ?1",
            params![msg_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_sqlite_err)?
        .unwrap_or(meta.prompt_preview)
    } else {
        meta.prompt_preview
    };

    let prompt_md = match (meta.trigger_kind, meta.thread_id.as_deref()) {
        (RunTriggerKind::Debate, Some(tid)) => {
            super::dispatch::debate::prompt(conn, tid, &prompt_md)?
        }
        (RunTriggerKind::Mission, Some(tid))
            if meta.mission_phase == Some(MissionPhase::Planning) =>
        {
            super::dispatch::mission::prompt(conn, tid, &prompt_md)?
        }
        (RunTriggerKind::Mission, Some(tid))
            if meta.mission_phase == Some(MissionPhase::Summarizing) =>
        {
            super::dispatch::mission_summary::prompt(conn, tid, &prompt_md)?
        }
        (RunTriggerKind::Mission, Some(tid))
            if meta.mission_phase == Some(MissionPhase::Executing) =>
        {
            match (meta.mission_task_id.as_deref(), meta.mission_task_revision) {
                (Some(task_id), Some(revision)) => {
                    super::dispatch::mission_execution::execution_prompt(
                        conn, tid, task_id, revision, &prompt_md,
                    )?
                }
                _ => prompt_md,
            }
        }
        _ => prompt_md,
    };
    let session_handle: Option<String> = conn
        .query_row(
            "SELECT active_session_handle FROM workers WHERE worker_id = ?1",
            params![worker_id],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()
        .map_err(map_sqlite_err)?
        .flatten();

    let blind_mode: bool = if let Some(tid) = meta.thread_id.as_deref() {
        conn.query_row(
            "SELECT kind = 'parallel_ask' AND status = 'open' AND blind_mode = 1
             FROM threads
             WHERE thread_id = ?1",
            params![tid],
            |r| r.get::<_, i64>(0).map(|v| v != 0),
        )
        .optional()
        .map_err(map_sqlite_err)?
        .unwrap_or(false)
    } else {
        false
    };

    let ambient_policy_md: Option<String> = if meta.trigger_kind == RunTriggerKind::Ambient {
        conn.query_row(
            "SELECT interjection_policy_md
             FROM room_ambient_workers
             WHERE room_id = ?1 AND worker_id = ?2",
            params![meta.room_id, worker_id],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .map_err(map_sqlite_err)?
        .filter(|s| !s.trim().is_empty())
        // The daemon explains the silence marker only when it receives a policy.
        .or_else(|| Some(DEFAULT_INTERJECTION_POLICY.to_owned()))
    } else {
        None
    };

    // Build `BlindGuard`-filtered recent context for this worker (`R8`).
    let (recent_msgs, _) = query_messages_page(
        conn,
        &meta.room_id,
        meta.thread_id.as_deref(),
        false,
        None,
        None,
        DISPATCH_RECENT_CONTEXT_LIMIT,
        blind_mode,
        Some(worker_id),
    )?;
    let recent_context: Vec<serde_json::Value> = recent_msgs
        .into_iter()
        .filter_map(|m| serde_json::to_value(m).ok())
        .collect();

    let assigned_skills = load_verified_worker_skills_in_tx(conn, data_dir, worker_id)?;

    let execution_mode = if meta.trigger_kind == RunTriggerKind::Mission
        && meta.mission_phase == Some(MissionPhase::Planning)
    {
        ExecutionMode::ReadOnlyPlan
    } else {
        ExecutionMode::Normal
    };

    Ok(Some(DispatchRequestPayload {
        run_id: run_id.to_owned(),
        generation: meta.generation,
        execution_mode,
        room_id: meta.room_id,
        thread_id: meta.thread_id,
        trigger_kind: meta.trigger_kind,
        mission_phase: meta.mission_phase,
        mission_task_id: meta.mission_task_id,
        mission_task_revision: meta.mission_task_revision,
        prompt_md,
        ambient_policy_md,
        recent_context,
        assigned_skills,
        session_handle,
        blind_mode,
    }))
}

const fn context_metric_kind_to_sql(kind: ContextMetricKind) -> &'static str {
    match kind {
        ContextMetricKind::Exact => "exact",
        ContextMetricKind::Estimated => "estimated",
    }
}

fn parse_trigger_kind(raw: &str) -> RunTriggerKind {
    match raw {
        "mention" => RunTriggerKind::Mention,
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

fn compute_duration_ms(started_at: Option<&str>, finished_at: DateTime<Utc>) -> Option<i64> {
    let raw = started_at?;
    let parsed = DateTime::parse_from_rfc3339(raw).ok()?;
    let delta = finished_at.signed_duration_since(parsed.with_timezone(&Utc));
    Some(delta.num_milliseconds().max(0))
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

fn map_sqlite_err(err: rusqlite::Error) -> DomainError {
    DomainError::new(
        ErrorCode::ErrInternal,
        format!("SQLite worker operation failed: {err}"),
    )
}
