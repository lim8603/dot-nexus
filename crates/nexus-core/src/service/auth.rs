//! Authentication, 3-tier RBAC (`Admin` / `Member` / `Worker`), multi-Human account management,
//! connection-bound `dnx_c_` tokens, `up` ephemeral admin tokens, and host-local recovery
//! (`ADR-002`, `BR-007`, `FR-019`, `REQ-006 R3`, `REQ-007 R4`, `REQ-008 R3`, `REQ-022 R1~R3/R6`, `TASK-003`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, RwLock};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Duration, Utc};
use nexus_protocol::ws::{
    PendingHandoffInfo, ReboundRun, RunAckedPayload, SyncedSkillPayload, WorkerRegisterPayload,
    WorkerRegisteredPayload,
};
use nexus_protocol::{
    AdapterKind, AuthModeResponse, CreateHumanRequest, DomainError, ErrorCode, HealthResponse,
    HumanAccountDto, HumanIdentity, HumanPresenceDto, HumanRole, HumanWithTokenResponse,
    KillSwitchStateDto, NoAuthSessionRequest, PROTOCOL_VERSION, SecretToken,
    TakeoverTicketResponse, UpdateHumanRequest, WorkerKickResponse, WorkerMode, WorkerRunDto,
    WorkerSummary, WorkerTokenResponse, new_uuid_v7,
};
use rand::RngCore;
use rand::rngs::OsRng;
use rusqlite::{OptionalExtension, Transaction, params};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::domain::auth::{
    DEFAULT_ADMIN_HUMAN_ID, NO_AUTH_ADMIN_HUMAN_ID, SESSION_SLIDE_MIN_INTERVAL_SEC,
    SESSION_TTL_DAYS, TAKEOVER_TICKET_TTL_SEC, TOKEN_PREFIX_CONNECTION, TOKEN_PREFIX_HUMAN,
    TOKEN_PREFIX_TAKEOVER, TOKEN_PREFIX_WORKER, TokenKind, account_revoked_error, classify_token,
    constant_time_eq_digest, constant_time_eq_str, encode_hex_lower, is_origin_matching_host,
    is_same_origin_fetch_site, is_worker_client_header, no_active_admin_credential_error,
    validate_creatable_human_id, validate_display_name, validate_worker_id,
};
use crate::domain::model::{ActorContext, BootstrapMode, DomainEvent, HubConfig};
use crate::infra::fs::{AuthJsonFile, NexusDataDir};
use crate::infra::orchestration::query_worker_run_dto_in_tx;
use crate::infra::store::{HubStore, StoreBackend, format_utc_ts};
use crate::infra::tls::{ExportedCaInfo, export_ca_pem};
use crate::ports::{Clock, EventPublisher};
use crate::service::dispatch::query_kill_switch_state;
use crate::service::lock::{
    LockNotifierRegistry, UnconfirmedLockSelector, bump_and_query_lock_snapshot_in_tx,
    collect_waiter_resources_by_conn_in_tx, collect_waiter_resources_by_worker_in_tx,
    release_unconfirmed_locks_in_tx,
};
use crate::service::room::query_worker_by_id;

/// Maximum number of revoked/superseded `dnx_c_` hashes retained for deterministic `409 ERR_STALE_CONNECTION`.
const MAX_STALE_CONN_TOKEN_TOMBSTONES: usize = 4096;

/// Extracted HTTP/WS authentication & origin headers passed from transport into `AuthService`.
#[derive(Debug, Clone, Default)]
pub struct AuthHeaders {
    /// Raw bearer token from `Authorization: Bearer <token>`, if present.
    pub bearer_token: Option<SecretToken>,
    /// Raw `dnx_session` cookie value, if present.
    pub session_cookie: Option<SecretToken>,
    /// Value of `X-Nexus-Client` header, if present.
    pub client_header: Option<String>,
    /// Value of `Sec-Fetch-Site` header, if present.
    pub sec_fetch_site: Option<String>,
    /// Value of `Origin` header, if present (`REQ-022 R3`).
    pub origin: Option<String>,
    /// Value of `Host` header, if present (`REQ-022 R3`).
    pub host: Option<String>,
    /// `true` for state-changing HTTP methods (`POST`/`PUT`/`PATCH`/`DELETE`, `REQ-022 R3`).
    pub is_mutating: bool,
}

/// Authorization tier enforced by a protected route (`ADR-002` §4, `interface_contract.md` §2.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteAuthTier {
    /// Shared Worker (`dnx_c_`) + Human (`Admin` | `Member`) routes.
    Shared,
    /// Human-only routes (`Admin` | `Member`; rejects Workers with `403 ERR_HUMAN_PRIVILEGE_REQUIRED`).
    Human,
    /// Admin-only routes (`/api/v1/admin/*`; rejects `Member` with `403 ERR_ADMIN_PRIVILEGE_REQUIRED`
    /// and `Worker` with `403 ERR_HUMAN_PRIVILEGE_REQUIRED`).
    Admin,
}

/// Authenticated actor plus optional session metadata bound to the current request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedRequest {
    /// Server-derived actor identity.
    pub actor: ActorContext,
    /// SHA-256 hex of the `dnx_session` cookie when authenticated via browser session.
    pub session_id_hash: Option<String>,
    /// Present when server slid `human_sessions.expires_at` forward so HTTP transport refreshes
    /// the browser cookie `Max-Age` in lockstep (`REQ-022 R6`).
    pub refreshed_session_cookie: Option<SecretToken>,
}

/// One-time credential material returned by [`AuthService::bootstrap`].
#[derive(Debug, Clone, Default)]
pub struct BootstrapOutcome {
    /// Newly minted `admin` token shown exactly once (ephemeral in `up`, persistent in `hub`/`up --save-tokens`).
    pub initial_admin_token: Option<SecretToken>,
    /// `true` when `initial_admin_token` exists only in process memory (`up` without `--save-tokens`).
    pub admin_token_ephemeral: bool,
    /// `true` when an existing memory-only `up` DB was automatically upgraded to persistent `admin`
    /// (`REQ-007 R4`, `REQ-008 R3` — CLI must flush stdout and display local recovery command).
    pub admin_auto_persisted_from_up: bool,
    /// Newly minted cluster worker registration token (`dnx_w_...`) when `.nexus/auth.json` was created.
    pub initial_worker_token: Option<SecretToken>,
}

/// Active WebSocket registration guard for a Human UI connection (`WS /ws/ui`).
#[derive(Debug, Clone)]
pub struct HumanWsRegistration {
    /// Unique WebSocket connection ID.
    pub ws_conn_id: String,
    /// Authenticated Human identity verified at registration commit time.
    pub identity: HumanIdentity,
    /// Cancellation token fired immediately upon `revoke`, `rotate-token`, `logout`, or session expiry.
    pub cancel_token: CancellationToken,
}

/// Active WebSocket registration grant for a Worker connection (`WS /ws/worker`).
#[derive(Debug, Clone)]
pub struct WorkerSessionGrant {
    /// Newly assigned worker connection identifier.
    pub connection_id: String,
    /// Monotonically incremented connection epoch persisted in SQLite `workers.conn_epoch`.
    pub conn_epoch: u64,
    /// Ephemeral memory-only connection-bound REST token (`dnx_c_...`).
    pub conn_token: SecretToken,
    /// Cancellation token fired immediately upon `kick`, approved takeover, or worker token rotation.
    pub cancel_token: CancellationToken,
}

/// Complete hub registration & reconnect reconciliation result for `WS /ws/worker` (`TASK-009`).
#[derive(Debug, Clone)]
pub struct WorkerRegistrationOutcome {
    /// Canonical `worker.registered` payload to transmit to the connecting worker.
    pub registered: WorkerRegisteredPayload,
    /// Cancellation token fired immediately upon `kick`, approved takeover, or worker token rotation.
    pub cancel_token: CancellationToken,
}

#[derive(Debug, Clone)]
struct ActiveWorkerConn {
    worker_id: String,
    connection_id: String,
    conn_epoch: u64,
    cancel_token: CancellationToken,
}

#[derive(Debug, Clone)]
struct TakeoverTicketRecord {
    worker_id: String,
    expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
struct ActiveHumanWs {
    human_id: String,
    display_name: String,
    role: HumanRole,
    session_id_hash: Option<String>,
    expires_at: Option<DateTime<Utc>>,
    active_room_id: Option<String>,
    connected_at: DateTime<Utc>,
    cancel_token: CancellationToken,
    /// Watch channel waking this connection's active expiry watcher when a sliding refresh
    /// extends `expires_at` (`REQ-023 R2`).
    expiry_watch_tx: Option<tokio::sync::watch::Sender<Option<DateTime<Utc>>>>,
}

#[derive(Debug, Default)]
struct AuthRuntimeInner {
    /// Ephemeral `up`-mode memory-only `admin` token SHA-256 digest (cleared on rotate/revoke).
    ephemeral_admin_token_hash: Option<[u8; 32]>,
    /// Cluster-wide long-lived `dnx_w_` registration token SHA-256 digest (`.nexus/auth.json`).
    cluster_worker_token_hash: Option<[u8; 32]>,
    /// Active connection-bound `dnx_c_` token hashes -> worker connection state.
    active_worker_conns: HashMap<[u8; 32], ActiveWorkerConn>,
    /// Latest committed `(connection_id, conn_epoch)` per worker synchronized on the SQLite writer thread (`REQ-022 R1`).
    worker_committed_sessions: HashMap<String, (String, u64)>,
    /// Bounded FIFO set of revoked/superseded `dnx_c_` hashes -> `409 ERR_STALE_CONNECTION`.
    stale_worker_conn_order: VecDeque<[u8; 32]>,
    stale_worker_conn_set: HashSet<[u8; 32]>,
    /// One-time Admin takeover tickets (`sha256(dnx_t_...)` -> record).
    takeover_tickets: HashMap<[u8; 32], TakeoverTicketRecord>,
    /// Live Human `WS /ws/ui` connections for presence and instant disconnect on revoke/rotate/logout/expiry.
    human_ws_conns: HashMap<String, ActiveHumanWs>,
    /// Undelivered worker registrations whose immediate SQLite rollback failed transiently and must
    /// be retried/reconciled (`WHERE worker_id = ? AND connection_id = ?`) without affecting newer
    /// generations (`REQ-024 R1`). Key: `connection_id`, Value: `(worker_id, updated_at)`.
    pending_worker_cleanups: HashMap<String, (String, String)>,
    /// Guards spawning at most one background retry loop for `pending_worker_cleanups`.
    worker_cleanup_retry_running: bool,
    #[cfg(test)]
    fail_next_worker_cleanup_attempts: usize,
    #[cfg(test)]
    disable_background_worker_cleanup_retry: bool,
}

impl AuthRuntimeInner {
    fn mark_stale_conn_hash(&mut self, hash: [u8; 32]) {
        if self.stale_worker_conn_set.insert(hash) {
            self.stale_worker_conn_order.push_back(hash);
            while self.stale_worker_conn_order.len() > MAX_STALE_CONN_TOKEN_TOMBSTONES {
                if let Some(evicted) = self.stale_worker_conn_order.pop_front() {
                    self.stale_worker_conn_set.remove(&evicted);
                }
            }
        }
    }

    fn revoke_worker_connections(&mut self, worker_id: &str) -> usize {
        let hashes: Vec<[u8; 32]> = self
            .active_worker_conns
            .iter()
            .filter_map(|(&hash, conn)| (conn.worker_id == worker_id).then_some(hash))
            .collect();
        let count = hashes.len();
        for hash in hashes {
            if let Some(conn) = self.active_worker_conns.remove(&hash) {
                conn.cancel_token.cancel();
            }
            self.mark_stale_conn_hash(hash);
        }
        self.worker_committed_sessions.remove(worker_id);
        count
    }

    fn disconnect_worker_connection(&mut self, connection_id: &str) -> bool {
        let maybe_hash = self
            .active_worker_conns
            .iter()
            .find_map(|(&hash, conn)| (conn.connection_id == connection_id).then_some(hash));
        if let Some(hash) = maybe_hash {
            if let Some(conn) = self.active_worker_conns.remove(&hash) {
                conn.cancel_token.cancel();
                if self
                    .worker_committed_sessions
                    .get(&conn.worker_id)
                    .is_some_and(|(cid, _)| cid == connection_id)
                {
                    self.worker_committed_sessions.remove(&conn.worker_id);
                }
            }
            self.mark_stale_conn_hash(hash);
            true
        } else {
            false
        }
    }

    fn disconnect_human_ws(&mut self, human_id: &str) -> usize {
        let ids: Vec<String> = self
            .human_ws_conns
            .iter()
            .filter_map(|(id, ws)| (ws.human_id == human_id).then_some(id.clone()))
            .collect();
        let count = ids.len();
        for id in ids {
            if let Some(ws) = self.human_ws_conns.remove(&id) {
                ws.cancel_token.cancel();
            }
        }
        count
    }

    fn disconnect_session_ws(&mut self, session_id_hash: &str) -> usize {
        let ids: Vec<String> = self
            .human_ws_conns
            .iter()
            .filter_map(|(id, ws)| {
                (ws.session_id_hash.as_deref() == Some(session_id_hash)).then_some(id.clone())
            })
            .collect();
        let count = ids.len();
        for id in ids {
            if let Some(ws) = self.human_ws_conns.remove(&id) {
                ws.cancel_token.cancel();
            }
        }
        count
    }

    fn sweep_expired_human_ws(&mut self, now: DateTime<Utc>) -> usize {
        let expired_ids: Vec<String> = self
            .human_ws_conns
            .iter()
            .filter_map(|(id, ws)| {
                ws.expires_at
                    .is_some_and(|exp| exp <= now)
                    .then_some(id.clone())
            })
            .collect();
        let count = expired_ids.len();
        for id in expired_ids {
            if let Some(ws) = self.human_ws_conns.remove(&id) {
                ws.cancel_token.cancel();
            }
        }
        count
    }

    fn extend_session_ws_expiry(&mut self, session_id_hash: &str, new_expires_at: DateTime<Utc>) {
        for ws in self.human_ws_conns.values_mut() {
            if ws.session_id_hash.as_deref() == Some(session_id_hash) {
                ws.expires_at = Some(new_expires_at);
                if let Some(tx) = &ws.expiry_watch_tx {
                    let _ = tx.send(Some(new_expires_at));
                }
            }
        }
    }

    fn update_human_ws_profile(
        &mut self,
        human_id: &str,
        display_name: &str,
        role: HumanRole,
    ) -> usize {
        let mut updated = 0usize;
        for ws in self.human_ws_conns.values_mut() {
            if ws.human_id == human_id {
                ws.display_name = display_name.to_owned();
                ws.role = role;
                updated += 1;
            }
        }
        updated
    }

    fn snapshot_online_humans(&self) -> Vec<HumanPresenceDto> {
        let mut out: Vec<HumanPresenceDto> = self
            .human_ws_conns
            .values()
            .map(|ws| HumanPresenceDto {
                human_id: ws.human_id.clone(),
                display_name: ws.display_name.clone(),
                role: ws.role,
                active_room_id: ws.active_room_id.clone(),
                connected_at: ws.connected_at,
            })
            .collect();
        out.sort_by(|a, b| {
            a.connected_at
                .cmp(&b.connected_at)
                .then_with(|| a.human_id.cmp(&b.human_id))
        });
        out
    }
}

struct BootstrapTxOutcome {
    initial_admin_token: Option<SecretToken>,
    admin_token_ephemeral: bool,
    admin_auto_persisted_from_up: bool,
    ephemeral_admin_digest: Option<[u8; 32]>,
}

/// Service coordinating hub authentication, sessions, multi-Human RBAC, `dnx_c_`, and local recovery.
#[derive(Clone)]
pub struct AuthService {
    config: HubConfig,
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
    runtime: Arc<RwLock<AuthRuntimeInner>>,
    lock_notifiers: LockNotifierRegistry,
}

impl AuthService {
    /// Creates a new `AuthService` wired with concrete `HubStore` and core ports.
    #[must_use]
    pub fn new(
        config: HubConfig,
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
    ) -> Self {
        Self::with_lock_notifiers(
            config,
            store,
            clock,
            events,
            LockNotifierRegistry::default(),
        )
    }

    /// Creates a new `AuthService` sharing `LockService`'s per-resource `Notify` registry so
    /// worker disconnects/kicks immediately wake any bounded-wait lock callers (`ADR-004`).
    #[must_use]
    pub(crate) fn with_lock_notifiers(
        config: HubConfig,
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
        lock_notifiers: LockNotifierRegistry,
    ) -> Self {
        Self {
            config,
            store,
            clock,
            events,
            runtime: Arc::new(RwLock::new(AuthRuntimeInner::default())),
            lock_notifiers,
        }
    }

    /// Returns the cancellation token for an active worker WebSocket `connection_id`, if live.
    #[must_use]
    pub fn worker_connection_cancel_token(&self, connection_id: &str) -> Option<CancellationToken> {
        let rt = self
            .runtime
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        rt.active_worker_conns
            .values()
            .find(|conn| conn.connection_id == connection_id)
            .map(|conn| conn.cancel_token.clone())
    }

    /// Builds the public `GET /api/v1/health` response payload.
    #[must_use]
    pub fn health(&self) -> HealthResponse {
        HealthResponse {
            status: "ok".to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            protocol_version: PROTOCOL_VERSION,
            tls_enabled: self.config.tls_enabled,
            timestamp_utc: self.clock.now_utc(),
        }
    }

    /// Builds the public `GET /api/v1/auth/mode` response payload.
    #[must_use]
    pub fn auth_mode(&self) -> AuthModeResponse {
        AuthModeResponse {
            auth_enabled: self.config.auth_enabled,
            tls_enabled: self.config.tls_enabled,
            is_up_mode: self.config.is_up_mode,
        }
    }

    /// Returns a reference to the active `HubConfig`.
    #[must_use]
    pub fn config(&self) -> &HubConfig {
        &self.config
    }

    /// Returns a reference to the backing `HubStore`.
    #[must_use]
    pub fn store(&self) -> &Arc<HubStore> {
        &self.store
    }

    /// Returns a reference to the `EventPublisher` port.
    #[must_use]
    pub fn events(&self) -> &Arc<dyn EventPublisher> {
        &self.events
    }

    /// Runs idempotent startup credential bootstrap (`ADR-002` §1, `REQ-006 R3`, `REQ-007 R4`):
    /// - SQLite `humans` is the single authoritative store for all Human credentials.
    /// - `.nexus/auth.json` stores ONLY `worker_token_hash` (for file-backed stores).
    /// - Case A (`COUNT(*) == 0` excluding synthetic `local-admin`): seed `admin`.
    /// - Case B (`COUNT(*) > 0`, `up` memory-only): mint ephemeral token ONLY if `admin` has
    ///   `is_active = 1 AND role = 'admin' AND token_hash IS NULL` (never restores rotated/revoked `admin`).
    /// - Case C (`COUNT(*) > 0`, persistent): keep active persistent admin(s) unchanged; if 0 active
    ///   persistent admins and active memory-only `admin` exists, auto-persist in a single transaction;
    ///   otherwise refuse startup with `ERR_NO_ACTIVE_ADMIN_CREDENTIAL`.
    pub async fn bootstrap(&self) -> Result<BootstrapOutcome, DomainError> {
        let mode = self.config.bootstrap_mode();
        let now = self.clock.now_utc();
        let now_str = format_utc_ts(now);
        let data_dir_display = self.config.data_dir.display().to_string();

        // Prepare cluster worker registration token hash (`.nexus/auth.json` for file-backed stores)
        // BEFORE installing runtime state so post-commit updates both hashes atomically.
        let (cluster_worker_hash, initial_worker_token) = if self.config.auth_enabled {
            match self.store.backend() {
                StoreBackend::File(_) => {
                    let data_dir = NexusDataDir::new(&self.config.data_dir);
                    if let Some(auth_file) = AuthJsonFile::load(&data_dir)? {
                        (Some(decode_hex_32(&auth_file.worker_token_hash)?), None)
                    } else {
                        let raw_worker = generate_cluster_worker_token();
                        let digest = sha256_bytes(raw_worker.expose().as_bytes());
                        let auth_file = AuthJsonFile {
                            worker_token_hash: encode_hex_lower(&digest),
                        };
                        auth_file.save(&data_dir)?;
                        (Some(digest), Some(raw_worker))
                    }
                }
                StoreBackend::InMemory => {
                    let raw_worker = generate_cluster_worker_token();
                    let digest = sha256_bytes(raw_worker.expose().as_bytes());
                    (Some(digest), Some(raw_worker))
                }
            }
        } else {
            (None, None)
        };

        let candidate_admin_token = generate_human_token(DEFAULT_ADMIN_HUMAN_ID);
        let candidate_admin_digest = sha256_bytes(candidate_admin_token.expose().as_bytes());
        let candidate_admin_hash_hex = encode_hex_lower(&candidate_admin_digest);
        let runtime_arc = Arc::clone(&self.runtime);

        let tx_outcome = self
            .store
            .write_with_post_commit(
                move |tx| -> Result<BootstrapTxOutcome, DomainError> {
                    tx.execute(
                        "DELETE FROM human_sessions WHERE expires_at <= ?1",
                        params![now_str],
                    )
                    .map_err(map_sqlite_err)?;

                    match mode {
                        BootstrapMode::NoAuth => {
                            tracing::warn!(
                                "Hub authentication is disabled (--no-auth); use only on trusted local/LAN environments. Worker channels remain isolated."
                            );
                            tx.execute(
                                "INSERT OR IGNORE INTO humans
                                    (human_id, display_name, role, token_hash, is_active, created_by_human_id, created_at, revoked_at, updated_at)
                                 VALUES (?1, 'Local Admin', 'admin', NULL, 1, NULL, ?2, NULL, ?2)",
                                params![NO_AUTH_ADMIN_HUMAN_ID, now_str],
                            )
                            .map_err(map_sqlite_err)?;
                            Ok(BootstrapTxOutcome {
                                initial_admin_token: None,
                                admin_token_ephemeral: false,
                                admin_auto_persisted_from_up: false,
                                ephemeral_admin_digest: None,
                            })
                        }
                        BootstrapMode::UpMemoryOnly => {
                            tx.execute("DELETE FROM human_sessions WHERE is_no_auth = 1", [])
                                .map_err(map_sqlite_err)?;

                            let total_real_humans: i64 = tx
                                .query_row(
                                    "SELECT COUNT(*) FROM humans WHERE human_id != ?1",
                                    params![NO_AUTH_ADMIN_HUMAN_ID],
                                    |row| row.get(0),
                                )
                                .map_err(map_sqlite_err)?;

                            if total_real_humans == 0 {
                                tx.execute(
                                    "INSERT INTO humans
                                        (human_id, display_name, role, token_hash, is_active, created_by_human_id, created_at, revoked_at, updated_at)
                                     VALUES (?1, 'Admin', 'admin', NULL, 1, NULL, ?2, NULL, ?2)",
                                    params![DEFAULT_ADMIN_HUMAN_ID, now_str],
                                )
                                .map_err(map_sqlite_err)?;
                                return Ok(BootstrapTxOutcome {
                                    initial_admin_token: Some(candidate_admin_token),
                                    admin_token_ephemeral: true,
                                    admin_auto_persisted_from_up: false,
                                    ephemeral_admin_digest: Some(candidate_admin_digest),
                                });
                            }

                            let eligible_memory_admin: bool = tx
                                .query_row(
                                    "SELECT EXISTS(
                                         SELECT 1 FROM humans
                                         WHERE human_id = ?1
                                           AND role = 'admin'
                                           AND is_active = 1
                                           AND token_hash IS NULL
                                     )",
                                    params![DEFAULT_ADMIN_HUMAN_ID],
                                    |row| row.get(0),
                                )
                                .map_err(map_sqlite_err)?;

                            if eligible_memory_admin {
                                tx.execute(
                                    "DELETE FROM human_sessions WHERE human_id = ?1",
                                    params![DEFAULT_ADMIN_HUMAN_ID],
                                )
                                .map_err(map_sqlite_err)?;
                                Ok(BootstrapTxOutcome {
                                    initial_admin_token: Some(candidate_admin_token),
                                    admin_token_ephemeral: true,
                                    admin_auto_persisted_from_up: false,
                                    ephemeral_admin_digest: Some(candidate_admin_digest),
                                })
                            } else {
                                Ok(BootstrapTxOutcome {
                                    initial_admin_token: None,
                                    admin_token_ephemeral: false,
                                    admin_auto_persisted_from_up: false,
                                    ephemeral_admin_digest: None,
                                })
                            }
                        }
                        BootstrapMode::Persistent => {
                            tx.execute("DELETE FROM human_sessions WHERE is_no_auth = 1", [])
                                .map_err(map_sqlite_err)?;

                            let total_real_humans: i64 = tx
                                .query_row(
                                    "SELECT COUNT(*) FROM humans WHERE human_id != ?1",
                                    params![NO_AUTH_ADMIN_HUMAN_ID],
                                    |row| row.get(0),
                                )
                                .map_err(map_sqlite_err)?;

                            if total_real_humans == 0 {
                                tx.execute(
                                    "INSERT INTO humans
                                        (human_id, display_name, role, token_hash, is_active, created_by_human_id, created_at, revoked_at, updated_at)
                                     VALUES (?1, 'Admin', 'admin', ?2, 1, NULL, ?3, NULL, ?3)",
                                    params![DEFAULT_ADMIN_HUMAN_ID, candidate_admin_hash_hex, now_str],
                                )
                                .map_err(map_sqlite_err)?;
                                return Ok(BootstrapTxOutcome {
                                    initial_admin_token: Some(candidate_admin_token),
                                    admin_token_ephemeral: false,
                                    admin_auto_persisted_from_up: false,
                                    ephemeral_admin_digest: None,
                                });
                            }

                            let active_persistent_admins: i64 = tx
                                .query_row(
                                    "SELECT COUNT(*) FROM humans
                                     WHERE role = 'admin'
                                       AND is_active = 1
                                       AND token_hash IS NOT NULL
                                       AND human_id != ?1",
                                    params![NO_AUTH_ADMIN_HUMAN_ID],
                                    |row| row.get(0),
                                )
                                .map_err(map_sqlite_err)?;

                            if active_persistent_admins > 0 {
                                return Ok(BootstrapTxOutcome {
                                    initial_admin_token: None,
                                    admin_token_ephemeral: false,
                                    admin_auto_persisted_from_up: false,
                                    ephemeral_admin_digest: None,
                                });
                            }

                            let updated = tx
                                .execute(
                                    "UPDATE humans
                                     SET token_hash = ?1,
                                         updated_at = ?2
                                     WHERE human_id = ?3
                                       AND role = 'admin'
                                       AND is_active = 1
                                       AND token_hash IS NULL",
                                    params![
                                        candidate_admin_hash_hex,
                                        now_str,
                                        DEFAULT_ADMIN_HUMAN_ID
                                    ],
                                )
                                .map_err(map_sqlite_err)?;

                            if updated == 1 {
                                tx.execute(
                                    "DELETE FROM human_sessions WHERE human_id = ?1",
                                    params![DEFAULT_ADMIN_HUMAN_ID],
                                )
                                .map_err(map_sqlite_err)?;
                                return Ok(BootstrapTxOutcome {
                                    initial_admin_token: Some(candidate_admin_token),
                                    admin_token_ephemeral: false,
                                    admin_auto_persisted_from_up: true,
                                    ephemeral_admin_digest: None,
                                });
                            }

                            Err(no_active_admin_credential_error(&data_dir_display))
                        }
                    }
                },
                move |outcome| {
                    let mut rt = runtime_arc
                        .write()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    rt.ephemeral_admin_token_hash = outcome.ephemeral_admin_digest;
                    rt.cluster_worker_token_hash = cluster_worker_hash;
                },
            )
            .await?;

        Ok(BootstrapOutcome {
            initial_admin_token: tx_outcome.initial_admin_token,
            admin_token_ephemeral: tx_outcome.admin_token_ephemeral,
            admin_auto_persisted_from_up: tx_outcome.admin_auto_persisted_from_up,
            initial_worker_token,
        })
    }

    /// Host-local recovery command (`REQ-008 R3`, `ADR-002` §1): resets an active `admin`'s token
    /// directly in SQLite `humans` and invalidates all existing sessions.
    ///
    /// NEVER reactivates a revoked (`is_active = 0`) account (`ERR_ACCOUNT_REVOKED`).
    pub async fn reset_admin_token_local(
        store: &HubStore,
        clock: &dyn Clock,
        human_id: &str,
    ) -> Result<HumanWithTokenResponse, DomainError> {
        validate_creatable_human_id(human_id)?;
        let now_str = format_utc_ts(clock.now_utc());
        let target_id = human_id.to_owned();
        let new_token = generate_human_token(&target_id);
        let new_hash_hex = sha256_hex(new_token.expose().as_bytes());

        let human = store
            .write(move |tx| {
                let row: Option<(String, bool)> = tx
                    .query_row(
                        "SELECT role, is_active FROM humans WHERE human_id = ?1",
                        params![target_id],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? != 0)),
                    )
                    .optional()
                    .map_err(map_sqlite_err)?;

                let Some((role_str, is_active)) = row else {
                    return Err(DomainError::not_found(format!(
                        "Human account '{target_id}' does not exist."
                    )));
                };

                if !is_active {
                    return Err(account_revoked_error(&target_id));
                }

                if role_str != "admin" {
                    return Err(DomainError::validation(format!(
                        "Account '{target_id}' is not an admin (role='{role_str}')."
                    )));
                }

                tx.execute(
                    "UPDATE humans
                     SET token_hash = ?1, updated_at = ?2
                     WHERE human_id = ?3 AND role = 'admin' AND is_active = 1",
                    params![new_hash_hex, now_str, target_id],
                )
                .map_err(map_sqlite_err)?;

                tx.execute(
                    "DELETE FROM human_sessions WHERE human_id = ?1",
                    params![target_id],
                )
                .map_err(map_sqlite_err)?;

                query_human_account_tx(tx, &target_id)?.ok_or_else(|| {
                    DomainError::not_found("Admin account disappeared during reset.")
                })
            })
            .await?;

        Ok(HumanWithTokenResponse {
            human,
            token: new_token,
        })
    }

    /// Host-local emergency recovery command (`REQ-008 R3`, `ADR-002` §1): creates a brand-new active
    /// `admin` account ONLY when zero active real `admin` accounts remain in SQLite `humans`.
    pub async fn create_emergency_admin_local(
        store: &HubStore,
        clock: &dyn Clock,
        new_human_id: &str,
        display_name: Option<&str>,
    ) -> Result<HumanWithTokenResponse, DomainError> {
        validate_creatable_human_id(new_human_id)?;
        let validated_display = match display_name {
            Some(raw) => validate_display_name(raw)?,
            None => format!("Emergency Admin ({new_human_id})"),
        };
        let now_str = format_utc_ts(clock.now_utc());
        let target_id = new_human_id.to_owned();
        let new_token = generate_human_token(&target_id);
        let new_hash_hex = sha256_hex(new_token.expose().as_bytes());

        let human = store
            .write(move |tx| {
                let active_admins: i64 = tx
                    .query_row(
                        "SELECT COUNT(*) FROM humans
                         WHERE role = 'admin'
                           AND is_active = 1
                           AND human_id != ?1",
                        params![NO_AUTH_ADMIN_HUMAN_ID],
                        |row| row.get(0),
                    )
                    .map_err(map_sqlite_err)?;

                if active_admins > 0 {
                    return Err(DomainError::validation(
                        "Active admin account(s) still exist; use `reset-admin-token --human-id <active_admin_id>` instead of `--create-emergency-admin`.",
                    ));
                }

                let existing_id: Option<bool> = tx
                    .query_row(
                        "SELECT is_active FROM humans WHERE human_id = ?1",
                        params![target_id],
                        |row| Ok(row.get::<_, i64>(0)? != 0),
                    )
                    .optional()
                    .map_err(map_sqlite_err)?;

                if let Some(is_active) = existing_id {
                    return Err(if !is_active {
                        account_revoked_error(&target_id)
                    } else {
                        DomainError::validation(format!(
                            "Account '{target_id}' already exists; choose a brand-new emergency admin ID."
                        ))
                    });
                }

                tx.execute(
                    "INSERT INTO humans
                        (human_id, display_name, role, token_hash, is_active, created_by_human_id, created_at, revoked_at, updated_at)
                     VALUES (?1, ?2, 'admin', ?3, 1, NULL, ?4, NULL, ?4)",
                    params![target_id, validated_display, new_hash_hex, now_str],
                )
                .map_err(map_sqlite_err)?;

                query_human_account_tx(tx, &target_id)?.ok_or_else(|| {
                    DomainError::new(ErrorCode::ErrInternal, "Failed to load emergency admin.")
                })
            })
            .await?;

        Ok(HumanWithTokenResponse {
            human,
            token: new_token,
        })
    }

    /// Authenticates an HTTP or WS request and enforces the requested 3-tier authorization scope
    /// (`ADR-002` §4–§5, `interface_contract.md` §2.1, `REQ-022 R1/R3/R6`).
    pub async fn authenticate_request(
        &self,
        headers: &AuthHeaders,
        tier: RouteAuthTier,
    ) -> Result<AuthenticatedRequest, DomainError> {
        let worker_client_hdr = headers
            .client_header
            .as_deref()
            .is_some_and(is_worker_client_header);

        // 1. Explicit Authorization Bearer token takes precedence over cookies.
        if let Some(bearer) = &headers.bearer_token {
            let raw = bearer.expose();
            match classify_token(raw) {
                TokenKind::Connection => {
                    let worker_actor = self.authenticate_connection_token(raw).await?;
                    return enforce_route_tier(worker_actor, None, None, tier);
                }
                TokenKind::Worker => {
                    if self.config.auth_enabled
                        && !self.is_valid_any_worker_registration_token(raw).await?
                    {
                        return Err(DomainError::unauthorized(
                            "Invalid or revoked Worker token.",
                        ));
                    }
                    return match tier {
                        RouteAuthTier::Shared => Err(DomainError::new(
                            ErrorCode::ErrConnectionTokenRequired,
                            "Long-lived dnx_w_ tokens are restricted to WS /ws/worker handshake; use dnx_c_ connection token.",
                        )),
                        RouteAuthTier::Human | RouteAuthTier::Admin => Err(DomainError::new(
                            ErrorCode::ErrHumanPrivilegeRequired,
                            "Worker credentials cannot access Human or Admin endpoints.",
                        )),
                    };
                }
                TokenKind::Human => {
                    let identity = self.verify_human_token(raw).await?;
                    if worker_client_hdr
                        && matches!(tier, RouteAuthTier::Human | RouteAuthTier::Admin)
                    {
                        return Err(DomainError::new(
                            ErrorCode::ErrHumanPrivilegeRequired,
                            "Worker/MCP client headers cannot access Human or Admin endpoints.",
                        ));
                    }
                    let actor = ActorContext::Human {
                        human_id: identity.human_id,
                        display_name: identity.display_name,
                        role: identity.role,
                    };
                    return enforce_route_tier(actor, None, None, tier);
                }
                TokenKind::Takeover | TokenKind::Unknown => {
                    return Err(DomainError::unauthorized(
                        "Invalid or unsupported Authorization bearer token.",
                    ));
                }
            }
        }

        // 2. Worker/MCP client header without a `dnx_c_` token is ALWAYS blocked in `--no-auth`,
        //    and blocked on Human/Admin routes even if a cookie was attached.
        if worker_client_hdr && !self.config.auth_enabled {
            return match tier {
                RouteAuthTier::Shared => Err(DomainError::new(
                    ErrorCode::ErrConnectionTokenRequired,
                    "Worker REST requests require an active dnx_c_ connection token even in --no-auth mode.",
                )),
                RouteAuthTier::Human | RouteAuthTier::Admin => Err(DomainError::new(
                    ErrorCode::ErrHumanPrivilegeRequired,
                    "Worker/MCP clients cannot access Human or Admin endpoints.",
                )),
            };
        }

        // 3. Session cookie (`dnx_session`) when no Bearer token was supplied.
        if let Some(cookie) = &headers.session_cookie {
            let session_hash = sha256_hex(cookie.expose().as_bytes());
            if let Some((identity, slid)) = self.resolve_session_cookie(&session_hash).await? {
                if worker_client_hdr && matches!(tier, RouteAuthTier::Human | RouteAuthTier::Admin)
                {
                    return Err(DomainError::new(
                        ErrorCode::ErrHumanPrivilegeRequired,
                        "Worker/MCP client headers cannot access Human or Admin endpoints.",
                    ));
                }

                // In `--no-auth` mode, enforce browser same-origin / CSRF origin checks on cookie
                // requests — strictly mandatory on Admin & mutating endpoints (`REQ-022 R3`).
                if !self.config.auth_enabled {
                    self.verify_no_auth_browser_origin(headers, tier)?;
                }

                let actor = ActorContext::Human {
                    human_id: identity.human_id,
                    display_name: identity.display_name,
                    role: identity.role,
                };
                let refreshed = slid.then(|| cookie.clone());
                return enforce_route_tier(actor, Some(session_hash), refreshed, tier);
            }
        }

        // 4. Unauthenticated request:
        //    - In auth mode: always `401 ERR_UNAUTHORIZED`.
        //    - In `--no-auth` mode (`REQ-022 R3`): NEVER silently grant `local-admin` to unauthenticated
        //      requests (defending against cross-origin and unverifiable-origin browser requests).
        //      Reject explicit cross-origin headers with `403`, otherwise require `no-auth-session` (`401`).
        if !self.config.auth_enabled && self.has_explicit_cross_origin_header(headers) {
            return Err(DomainError::new(
                ErrorCode::ErrHumanPrivilegeRequired,
                "Cross-origin request rejected in --no-auth mode.",
            ));
        }

        Err(DomainError::unauthorized(if self.config.auth_enabled {
            "Authentication is required for this endpoint."
        } else {
            "Establish a same-origin session via POST /api/v1/auth/no-auth-session first."
        }))
    }

    /// Authenticates `POST /api/v1/auth/login` with an individual Human token (`dnx_h_...`) and
    /// creates a sliding 7-day `human_sessions` record atomically in ONE `BEGIN IMMEDIATE`
    /// transaction (`REQ-022 R2`) so concurrent `rotate-token`/`revoke` can never interleave.
    pub async fn login(&self, token: &SecretToken) -> Result<(HumanIdentity, String), DomainError> {
        let raw = token.expose();
        if classify_token(raw) != TokenKind::Human {
            return Err(DomainError::unauthorized(
                "Invalid Human authentication token.",
            ));
        }

        let token_digest = sha256_bytes(raw.as_bytes());
        let token_hex = encode_hex_lower(&token_digest);
        let raw_cookie = generate_random_b64url_32();
        let session_hash = sha256_hex(raw_cookie.as_bytes());
        let now = self.clock.now_utc();
        let now_str = format_utc_ts(now);
        let expires_str = format_utc_ts(now + Duration::days(SESSION_TTL_DAYS));
        let runtime_arc = Arc::clone(&self.runtime);

        let identity = self
            .store
            .write(move |tx| {
                let identity =
                    verify_human_token_in_tx(tx, &runtime_arc, &token_digest, &token_hex)?;
                tx.execute(
                    "INSERT INTO human_sessions
                        (session_id, human_id, display_name_override, is_no_auth, created_at, expires_at, last_seen_at)
                     VALUES (?1, ?2, NULL, 0, ?3, ?4, ?3)",
                    params![session_hash, identity.human_id, now_str, expires_str],
                )
                .map_err(map_sqlite_err)?;
                Ok(identity)
            })
            .await?;

        Ok((identity, raw_cookie))
    }

    /// Issues a `local-admin` session cookie for Web UI in `--no-auth` mode (`ADR-002` §5, `REQ-022 R3`).
    /// Enforces `Sec-Fetch-Site: same-origin` (and matching `Origin` vs `Host` if present) and blocks worker headers/tokens.
    pub async fn create_no_auth_session(
        &self,
        req: &NoAuthSessionRequest,
        headers: &AuthHeaders,
    ) -> Result<(HumanIdentity, String), DomainError> {
        if self.config.auth_enabled {
            return Err(DomainError::not_found(
                "no-auth-session is only available when the hub runs with --no-auth.",
            ));
        }

        let worker_client_hdr = headers
            .client_header
            .as_deref()
            .is_some_and(is_worker_client_header);
        let worker_bearer = headers.bearer_token.as_ref().is_some_and(|tok| {
            matches!(
                classify_token(tok.expose()),
                TokenKind::Worker | TokenKind::Connection
            )
        });
        if worker_client_hdr || worker_bearer {
            return Err(DomainError::new(
                ErrorCode::ErrHumanPrivilegeRequired,
                "Worker/MCP clients cannot open a Human no-auth session.",
            ));
        }

        self.verify_strict_same_origin(headers)?;

        let display_override = match &req.display_name {
            Some(raw) => Some(validate_display_name(raw)?),
            None => None,
        };
        let effective_display = display_override
            .clone()
            .unwrap_or_else(|| "Local Admin".to_owned());

        let raw_cookie = generate_random_b64url_32();
        let session_hash = sha256_hex(raw_cookie.as_bytes());
        let now = self.clock.now_utc();
        let now_str = format_utc_ts(now);
        let expires_str = format_utc_ts(now + Duration::days(SESSION_TTL_DAYS));

        self.store
            .write(move |tx| {
                tx.execute(
                    "INSERT OR IGNORE INTO humans
                        (human_id, display_name, role, token_hash, is_active, created_by_human_id, created_at, revoked_at, updated_at)
                     VALUES (?1, 'Local Admin', 'admin', NULL, 1, NULL, ?2, NULL, ?2)",
                    params![NO_AUTH_ADMIN_HUMAN_ID, now_str],
                )
                .map_err(map_sqlite_err)?;

                tx.execute(
                    "INSERT INTO human_sessions
                        (session_id, human_id, display_name_override, is_no_auth, created_at, expires_at, last_seen_at)
                     VALUES (?1, ?2, ?3, 1, ?4, ?5, ?4)",
                    params![
                        session_hash,
                        NO_AUTH_ADMIN_HUMAN_ID,
                        display_override,
                        now_str,
                        expires_str
                    ],
                )
                .map_err(map_sqlite_err)?;
                Ok(())
            })
            .await?;

        Ok((
            HumanIdentity {
                human_id: NO_AUTH_ADMIN_HUMAN_ID.to_owned(),
                display_name: effective_display,
                role: HumanRole::Admin,
            },
            raw_cookie,
        ))
    }

    /// Revokes the active browser session cookie and terminates any `WS /ws/ui` sockets bound to it
    /// atomically on the SQLite writer thread post-commit (`REQ-022 R2`).
    pub async fn logout(&self, session_id_hash: Option<&str>) -> Result<(), DomainError> {
        if let Some(hash) = session_id_hash {
            let owned_tx = hash.to_owned();
            let owned_post = hash.to_owned();
            let runtime_arc = Arc::clone(&self.runtime);
            let events_post = Arc::clone(&self.events);
            self.store
                .write_with_post_commit(
                    move |tx| {
                        tx.execute(
                            "DELETE FROM human_sessions WHERE session_id = ?1",
                            params![owned_tx],
                        )
                        .map_err(map_sqlite_err)?;
                        Ok(())
                    },
                    move |_| {
                        let maybe_snapshot = {
                            let mut rt = runtime_arc
                                .write()
                                .unwrap_or_else(|poisoned| poisoned.into_inner());
                            let removed = rt.disconnect_session_ws(&owned_post);
                            (removed > 0).then(|| rt.snapshot_online_humans())
                        };
                        if let Some(snapshot) = maybe_snapshot {
                            events_post.publish(DomainEvent::HumanPresenceUpdated(snapshot));
                        }
                    },
                )
                .await?;
        }
        Ok(())
    }

    /// Authenticates and registers a live `WS /ws/ui` Human connection atomically on the SQLite
    /// writer thread (`REQ-022 R2`): verifies the caller's live token or non-expired session right
    /// inside the serialized transaction boundary and records `expires_at` in `post_commit` so
    /// concurrent `rotate-token`, `revoke`, `logout`, or expiry can never leave a stale socket alive.
    pub async fn register_human_ws(
        &self,
        headers: &AuthHeaders,
        active_room_id: Option<String>,
    ) -> Result<HumanWsRegistration, DomainError> {
        let worker_client_hdr = headers
            .client_header
            .as_deref()
            .is_some_and(is_worker_client_header);
        if worker_client_hdr {
            return Err(DomainError::new(
                ErrorCode::ErrHumanPrivilegeRequired,
                "Worker/MCP clients cannot connect to WS /ws/ui.",
            ));
        }

        enum WsCred {
            BearerHuman([u8; 32], String),
            SessionCookie(String),
        }

        let cred = if let Some(bearer) = &headers.bearer_token {
            let raw = bearer.expose();
            match classify_token(raw) {
                TokenKind::Human => {
                    let digest = sha256_bytes(raw.as_bytes());
                    let hex = encode_hex_lower(&digest);
                    WsCred::BearerHuman(digest, hex)
                }
                TokenKind::Worker | TokenKind::Connection => {
                    return Err(DomainError::new(
                        ErrorCode::ErrHumanPrivilegeRequired,
                        "Worker credentials cannot connect to WS /ws/ui.",
                    ));
                }
                TokenKind::Takeover | TokenKind::Unknown => {
                    return Err(DomainError::unauthorized(
                        "Invalid Authorization bearer token for WS /ws/ui.",
                    ));
                }
            }
        } else if let Some(cookie) = &headers.session_cookie {
            if self.has_explicit_cross_origin_header(headers) {
                return Err(DomainError::new(
                    ErrorCode::ErrHumanPrivilegeRequired,
                    "Cross-origin browser WebSocket upgrade rejected.",
                ));
            }
            if !self.config.auth_enabled {
                self.verify_no_auth_browser_origin(headers, RouteAuthTier::Human)?;
            }
            WsCred::SessionCookie(sha256_hex(cookie.expose().as_bytes()))
        } else {
            return Err(DomainError::unauthorized(
                "WS /ws/ui requires an authenticated Human session cookie or dnx_h_ token.",
            ));
        };

        let now = self.clock.now_utc();
        let now_str = format_utc_ts(now);
        let auth_enabled = self.config.auth_enabled;
        let ws_conn_id = new_uuid_v7();
        let cancel_token = CancellationToken::new();

        let runtime_tx = Arc::clone(&self.runtime);
        let runtime_post = Arc::clone(&self.runtime);
        let runtime_cleanup = Arc::clone(&self.runtime);
        let events_post = Arc::clone(&self.events);
        let events_cleanup = Arc::clone(&self.events);
        let ws_id_post = ws_conn_id.clone();
        let ws_id_cleanup = ws_conn_id.clone();
        let cancel_post = cancel_token.clone();
        let (expiry_watch_tx, expiry_watch_rx) =
            tokio::sync::watch::channel::<Option<DateTime<Utc>>>(None);

        struct VerifiedWsOutcome {
            identity: HumanIdentity,
            session_id_hash: Option<String>,
            expires_at: Option<DateTime<Utc>>,
        }

        let verified = self
            .store
            .write_cancellable_delivery(
                move |tx| -> Result<VerifiedWsOutcome, DomainError> {
                    match cred {
                        WsCred::BearerHuman(digest, hex) => {
                            let identity =
                                verify_human_token_in_tx(tx, &runtime_tx, &digest, &hex)?;
                            Ok(VerifiedWsOutcome {
                                identity,
                                session_id_hash: None,
                                expires_at: None,
                            })
                        }
                        WsCred::SessionCookie(session_hash) => {
                            let has_ephemeral_admin = runtime_tx
                                .read()
                                .unwrap_or_else(|p| p.into_inner())
                                .ephemeral_admin_token_hash
                                .is_some();
                            let Some(row) = lookup_session_row_in_tx(tx, &session_hash)? else {
                                return Err(DomainError::unauthorized(
                                    "Session is missing, expired, or revoked.",
                                ));
                            };
                            let (identity, expires_at) = validate_session_row(
                                &row,
                                &session_hash,
                                &now_str,
                                auth_enabled,
                                has_ephemeral_admin,
                            )?
                            .ok_or_else(|| {
                                DomainError::unauthorized(
                                    "Session is missing, expired, or revoked.",
                                )
                            })?;
                            Ok(VerifiedWsOutcome {
                                identity,
                                session_id_hash: Some(session_hash),
                                expires_at: Some(expires_at),
                            })
                        }
                    }
                },
                move |outcome| {
                    if outcome.expires_at.is_some() {
                        let _ = expiry_watch_tx.send(outcome.expires_at);
                    }
                    let snapshot = {
                        let mut rt = runtime_post
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        rt.sweep_expired_human_ws(now);
                        rt.human_ws_conns.insert(
                            ws_id_post,
                            ActiveHumanWs {
                                human_id: outcome.identity.human_id.clone(),
                                display_name: outcome.identity.display_name.clone(),
                                role: outcome.identity.role,
                                session_id_hash: outcome.session_id_hash.clone(),
                                expires_at: outcome.expires_at,
                                active_room_id,
                                connected_at: now,
                                cancel_token: cancel_post,
                                expiry_watch_tx: outcome.expires_at.map(|_| expiry_watch_tx),
                            },
                        );
                        rt.snapshot_online_humans()
                    };
                    events_post.publish(DomainEvent::HumanPresenceUpdated(snapshot));
                },
                move |_conn, _undelivered| {
                    // Caller cancelled before receiving `HumanWsRegistration`; immediately remove
                    // and cancel ONLY this undelivered `ws_conn_id` (`REQ-023 R1`).
                    let maybe_snapshot = {
                        let mut rt = runtime_cleanup
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if let Some(ws) = rt.human_ws_conns.remove(&ws_id_cleanup) {
                            ws.cancel_token.cancel();
                            Some(rt.snapshot_online_humans())
                        } else {
                            None
                        }
                    };
                    if let Some(snapshot) = maybe_snapshot {
                        events_cleanup.publish(DomainEvent::HumanPresenceUpdated(snapshot));
                    }
                },
            )
            .await?;

        // Spawn active expiry watcher for session-backed Human WebSockets so idle sockets
        // disconnect automatically when `expires_at` passes with zero polling (`REQ-023 R2`).
        if verified.expires_at.is_some() && !cancel_token.is_cancelled() {
            tokio::spawn(run_human_ws_expiry_watcher(
                ws_conn_id.clone(),
                cancel_token.clone(),
                expiry_watch_rx,
                Arc::clone(&self.clock),
                Arc::clone(&self.runtime),
                Arc::clone(&self.events),
            ));
        }

        Ok(HumanWsRegistration {
            ws_conn_id,
            identity: verified.identity,
            cancel_token,
        })
    }

    /// Removes a closed `WS /ws/ui` Human connection from presence tracking, cancels its token
    /// so any active expiry watcher exits immediately, and broadcasts updated Human presence.
    pub fn unregister_human_ws(&self, ws_conn_id: &str) {
        let maybe_snapshot = {
            let mut rt = self
                .runtime
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(ws) = rt.human_ws_conns.remove(ws_conn_id) {
                ws.cancel_token.cancel();
                Some(rt.snapshot_online_humans())
            } else {
                None
            }
        };
        if let Some(snapshot) = maybe_snapshot {
            self.events
                .publish(DomainEvent::HumanPresenceUpdated(snapshot));
        }
    }

    /// Updates the subscribed room (`room.subscribe`) for an active `WS /ws/ui` Human connection
    /// and broadcasts `human.presence_updated` (`FR-019`, `interface_contract.md` §3.1).
    pub fn update_human_ws_active_room(
        &self,
        ws_conn_id: &str,
        active_room_id: Option<String>,
    ) -> bool {
        let maybe_snapshot = {
            let mut rt = self
                .runtime
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(ws) = rt.human_ws_conns.get_mut(ws_conn_id) {
                if ws.active_room_id != active_room_id {
                    ws.active_room_id = active_room_id;
                    Some(rt.snapshot_online_humans())
                } else {
                    None
                }
            } else {
                return false;
            }
        };
        if let Some(snapshot) = maybe_snapshot {
            self.events
                .publish(DomainEvent::HumanPresenceUpdated(snapshot));
        }
        true
    }

    /// Cancels and removes any `WS /ws/ui` connections whose backing session has expired (`REQ-022 R2`).
    #[must_use]
    pub fn sweep_expired_human_ws(&self) -> usize {
        let now = self.clock.now_utc();
        let (removed, snapshot) = {
            let mut rt = self
                .runtime
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let removed = rt.sweep_expired_human_ws(now);
            let snap = (removed > 0).then(|| rt.snapshot_online_humans());
            (removed, snap)
        };
        if let Some(snap) = snapshot {
            self.events.publish(DomainEvent::HumanPresenceUpdated(snap));
        }
        removed
    }

    /// Returns currently online Human accounts (`GET /api/v1/humans/presence`, `FR-019`),
    /// first sweeping any expired Human WS sessions (`REQ-022 R2`).
    #[must_use]
    pub fn online_humans(&self) -> Vec<HumanPresenceDto> {
        let now = self.clock.now_utc();
        let (out, changed) = {
            let mut rt = self
                .runtime
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let removed = rt.sweep_expired_human_ws(now);
            (rt.snapshot_online_humans(), removed > 0)
        };
        if changed {
            self.events
                .publish(DomainEvent::HumanPresenceUpdated(out.clone()));
        }
        out
    }

    /// Lists all persisted Human accounts (`GET /api/v1/admin/humans`, `Admin` ONLY).
    pub async fn list_humans(
        &self,
        actor: &ActorContext,
    ) -> Result<Vec<HumanAccountDto>, DomainError> {
        actor.require_admin()?;
        self.store
            .read(|conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT human_id, display_name, role, token_hash IS NOT NULL, is_active,
                                created_by_human_id, created_at, revoked_at, updated_at
                         FROM humans
                         ORDER BY created_at ASC, human_id ASC",
                    )
                    .map_err(map_sqlite_err)?;
                let rows = stmt
                    .query_map([], map_human_account_row)
                    .map_err(map_sqlite_err)?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(row.map_err(map_sqlite_err)?);
                }
                Ok(out)
            })
            .await
    }

    /// Creates a new Human account with a fresh 256-bit `dnx_h_<id>_...` token (`POST /api/v1/admin/humans`).
    pub async fn create_human(
        &self,
        actor: &ActorContext,
        req: CreateHumanRequest,
    ) -> Result<HumanWithTokenResponse, DomainError> {
        actor.require_admin()?;
        validate_creatable_human_id(&req.human_id)?;
        let display_name = validate_display_name(&req.display_name)?;
        let creator_id = match actor {
            ActorContext::Human { human_id, .. } => human_id.clone(),
            ActorContext::Worker { .. } => {
                return Err(DomainError::new(
                    ErrorCode::ErrHumanPrivilegeRequired,
                    "Worker cannot create Human accounts.",
                ));
            }
        };

        let human_id = req.human_id;
        let role = req.role;
        let role_str = role_to_str(role);
        let raw_token = generate_human_token(&human_id);
        let token_hash_hex = sha256_hex(raw_token.expose().as_bytes());
        let now_str = format_utc_ts(self.clock.now_utc());

        let human = self
            .store
            .write(move |tx| {
                let exists: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM humans WHERE human_id = ?1)",
                        params![human_id],
                        |row| row.get(0),
                    )
                    .map_err(map_sqlite_err)?;
                if exists {
                    return Err(DomainError::validation(format!(
                        "Human account '{human_id}' already exists."
                    )));
                }

                let creator_exists: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM humans WHERE human_id = ?1)",
                        params![creator_id],
                        |row| row.get(0),
                    )
                    .map_err(map_sqlite_err)?;
                let created_by = creator_exists.then_some(creator_id);

                tx.execute(
                    "INSERT INTO humans
                        (human_id, display_name, role, token_hash, is_active, created_by_human_id, created_at, revoked_at, updated_at)
                     VALUES (?1, ?2, ?3, ?4, 1, ?5, ?6, NULL, ?6)",
                    params![
                        human_id,
                        display_name,
                        role_str,
                        token_hash_hex,
                        created_by,
                        now_str
                    ],
                )
                .map_err(map_sqlite_err)?;

                query_human_account_tx(tx, &human_id)?.ok_or_else(|| {
                    DomainError::new(
                        ErrorCode::ErrInternal,
                        "Failed to read newly created human.",
                    )
                })
            })
            .await?;

        Ok(HumanWithTokenResponse {
            human,
            token: raw_token,
        })
    }

    /// Updates a Human account's `display_name` and/or `role` (`PATCH /api/v1/admin/humans/:human_id`).
    /// Protects the last active `admin` from demotion with `409 ERR_LAST_ADMIN_PROTECTED`.
    pub async fn update_human(
        &self,
        actor: &ActorContext,
        human_id: &str,
        req: UpdateHumanRequest,
    ) -> Result<HumanAccountDto, DomainError> {
        actor.require_admin()?;
        validate_creatable_human_id(human_id)?;

        let new_display = match req.display_name {
            Some(raw) => Some(validate_display_name(&raw)?),
            None => None,
        };
        let new_role = req.role;
        if new_display.is_none() && new_role.is_none() {
            return Err(DomainError::validation(
                "At least one of display_name or role must be supplied.",
            ));
        }

        let target_id = human_id.to_owned();
        let now_str = format_utc_ts(self.clock.now_utc());
        let runtime_tx = Arc::clone(&self.runtime);
        let runtime_post = Arc::clone(&self.runtime);
        let events_post = Arc::clone(&self.events);

        self.store
            .write_with_post_commit(
                move |tx| {
                    let has_ephemeral_admin = runtime_tx
                        .read()
                        .unwrap_or_else(|p| p.into_inner())
                        .ephemeral_admin_token_hash
                        .is_some();
                    let current = query_human_account_tx(tx, &target_id)?.ok_or_else(|| {
                        DomainError::not_found(format!("Human account '{target_id}' not found."))
                    })?;

                    if !current.is_active {
                        return Err(account_revoked_error(&target_id));
                    }

                    if current.role == HumanRole::Admin && new_role == Some(HumanRole::Member) {
                        let usable_admins = count_usable_active_admins_tx(tx, has_ephemeral_admin)?;
                        if usable_admins <= 1 {
                            return Err(DomainError::new(
                                ErrorCode::ErrLastAdminProtected,
                                "Cannot demote the last active admin account.",
                            ));
                        }
                    }

                    let final_display = new_display.unwrap_or(current.display_name);
                    let final_role = new_role.unwrap_or(current.role);
                    tx.execute(
                        "UPDATE humans
                         SET display_name = ?1, role = ?2, updated_at = ?3
                         WHERE human_id = ?4",
                        params![final_display, role_to_str(final_role), now_str, target_id],
                    )
                    .map_err(map_sqlite_err)?;

                    query_human_account_tx(tx, &target_id)?.ok_or_else(|| {
                        DomainError::not_found("Human account disappeared during update.")
                    })
                },
                move |updated| {
                    let maybe_snapshot = {
                        let mut rt = runtime_post
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if updated.human_id == DEFAULT_ADMIN_HUMAN_ID
                            && updated.role != HumanRole::Admin
                        {
                            rt.ephemeral_admin_token_hash = None;
                        }
                        let changed = rt.update_human_ws_profile(
                            &updated.human_id,
                            &updated.display_name,
                            updated.role,
                        );
                        (changed > 0).then(|| rt.snapshot_online_humans())
                    };
                    if let Some(snapshot) = maybe_snapshot {
                        events_post.publish(DomainEvent::HumanPresenceUpdated(snapshot));
                    }
                },
            )
            .await
    }

    /// Rotates a Human account's token (`POST /api/v1/admin/humans/:human_id/rotate-token`),
    /// invalidates all existing `human_sessions`, and disconnects active `WS /ws/ui` sockets
    /// synchronously in `post_commit` on the SQLite writer thread (`REQ-022 R2`).
    pub async fn rotate_human_token(
        &self,
        actor: &ActorContext,
        human_id: &str,
    ) -> Result<HumanWithTokenResponse, DomainError> {
        actor.require_admin()?;
        validate_creatable_human_id(human_id)?;

        let target_id = human_id.to_owned();
        let target_post = target_id.clone();
        let new_token = generate_human_token(&target_id);
        let new_hash_hex = sha256_hex(new_token.expose().as_bytes());
        let now_str = format_utc_ts(self.clock.now_utc());
        let runtime_post = Arc::clone(&self.runtime);
        let events_post = Arc::clone(&self.events);

        let human = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let current = query_human_account_tx(tx, &target_id)?.ok_or_else(|| {
                        DomainError::not_found(format!("Human account '{target_id}' not found."))
                    })?;

                    if !current.is_active {
                        return Err(account_revoked_error(&target_id));
                    }

                    tx.execute(
                        "UPDATE humans
                         SET token_hash = ?1, updated_at = ?2
                         WHERE human_id = ?3 AND is_active = 1",
                        params![new_hash_hex, now_str, target_id],
                    )
                    .map_err(map_sqlite_err)?;

                    tx.execute(
                        "DELETE FROM human_sessions WHERE human_id = ?1",
                        params![target_id],
                    )
                    .map_err(map_sqlite_err)?;

                    query_human_account_tx(tx, &target_id)?.ok_or_else(|| {
                        DomainError::not_found("Human account disappeared during token rotation.")
                    })
                },
                move |_| {
                    let maybe_snapshot = {
                        let mut rt = runtime_post
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if target_post == DEFAULT_ADMIN_HUMAN_ID {
                            rt.ephemeral_admin_token_hash = None;
                        }
                        let removed = rt.disconnect_human_ws(&target_post);
                        (removed > 0).then(|| rt.snapshot_online_humans())
                    };
                    if let Some(snapshot) = maybe_snapshot {
                        events_post.publish(DomainEvent::HumanPresenceUpdated(snapshot));
                    }
                },
            )
            .await?;

        Ok(HumanWithTokenResponse {
            human,
            token: new_token,
        })
    }

    /// Soft-revokes a Human account (`POST /api/v1/admin/humans/:human_id/revoke`), preserving all
    /// historical rows (`ON DELETE RESTRICT`), protecting the last active `admin`
    /// (`409 ERR_LAST_ADMIN_PROTECTED`), clearing `human_sessions`, and terminating `WS /ws/ui`
    /// synchronously in `post_commit` on the SQLite writer thread (`REQ-022 R2`).
    pub async fn revoke_human(
        &self,
        actor: &ActorContext,
        human_id: &str,
    ) -> Result<HumanAccountDto, DomainError> {
        actor.require_admin()?;
        validate_creatable_human_id(human_id)?;

        let target_id = human_id.to_owned();
        let target_post = target_id.clone();
        let now_str = format_utc_ts(self.clock.now_utc());
        let runtime_tx = Arc::clone(&self.runtime);
        let runtime_post = Arc::clone(&self.runtime);
        let events_post = Arc::clone(&self.events);

        self.store
            .write_with_post_commit(
                move |tx| {
                    let has_ephemeral_admin = runtime_tx
                        .read()
                        .unwrap_or_else(|p| p.into_inner())
                        .ephemeral_admin_token_hash
                        .is_some();
                    let current = query_human_account_tx(tx, &target_id)?.ok_or_else(|| {
                        DomainError::not_found(format!("Human account '{target_id}' not found."))
                    })?;

                    if !current.is_active {
                        return Ok(current);
                    }

                    if current.role == HumanRole::Admin {
                        let usable_admins = count_usable_active_admins_tx(tx, has_ephemeral_admin)?;
                        if usable_admins <= 1 {
                            return Err(DomainError::new(
                                ErrorCode::ErrLastAdminProtected,
                                "Cannot revoke the last active admin account.",
                            ));
                        }
                    }

                    tx.execute(
                        "UPDATE humans
                         SET is_active = 0,
                             token_hash = NULL,
                             revoked_at = ?1,
                             updated_at = ?1
                         WHERE human_id = ?2",
                        params![now_str, target_id],
                    )
                    .map_err(map_sqlite_err)?;

                    tx.execute(
                        "DELETE FROM human_sessions WHERE human_id = ?1",
                        params![target_id],
                    )
                    .map_err(map_sqlite_err)?;

                    query_human_account_tx(tx, &target_id)?.ok_or_else(|| {
                        DomainError::not_found("Human account disappeared during revoke.")
                    })
                },
                move |_| {
                    let maybe_snapshot = {
                        let mut rt = runtime_post
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if target_post == DEFAULT_ADMIN_HUMAN_ID {
                            rt.ephemeral_admin_token_hash = None;
                        }
                        let removed = rt.disconnect_human_ws(&target_post);
                        (removed > 0).then(|| rt.snapshot_online_humans())
                    };
                    if let Some(snapshot) = maybe_snapshot {
                        events_post.publish(DomainEvent::HumanPresenceUpdated(snapshot));
                    }
                },
            )
            .await
    }

    /// Issues or rotates a worker-specific long-lived registration token (`dnx_w_<worker_id>_...`),
    /// increments `conn_epoch`, and immediately kicks active sessions + invalidates `dnx_c_`
    /// synchronously in `post_commit` on the SQLite writer thread (`REQ-022 R1`).
    pub async fn issue_worker_token(
        &self,
        actor: &ActorContext,
        worker_id: &str,
    ) -> Result<WorkerTokenResponse, DomainError> {
        self.rotate_worker_token(actor, worker_id, None).await
    }

    /// Retires a local daemon credential and fences its connection without disclosing a replacement.
    pub(super) async fn revoke_local_worker_credential(
        &self,
        actor: &ActorContext,
        worker_id: &str,
        expected_digest: String,
    ) -> Result<(), DomainError> {
        self.rotate_worker_token(actor, worker_id, Some(expected_digest))
            .await
            .map(drop)
    }

    async fn rotate_worker_token(
        &self,
        actor: &ActorContext,
        worker_id: &str,
        expected_digest: Option<String>,
    ) -> Result<WorkerTokenResponse, DomainError> {
        actor.require_admin()?;
        validate_worker_id(worker_id)?;

        let target_id = worker_id.to_owned();
        let target_post = target_id.clone();
        let raw_token = generate_worker_specific_token(&target_id);
        let token_hash_hex = sha256_hex(raw_token.expose().as_bytes());
        let now = self.clock.now_utc();
        let now_str = format_utc_ts(now);
        let runtime_post = Arc::clone(&self.runtime);
        let events_post = Arc::clone(&self.events);
        let lock_notifiers_post = self.lock_notifiers.clone();
        let publishing_grace_sec = self.config.lock_publishing_grace_sec;

        let (new_epoch, _, _, _, _, _) = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let managed: bool = tx
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM llm_profiles WHERE worker_id = ?1)",
                            [&target_id],
                            |row| row.get(0),
                        )
                        .map_err(map_sqlite_err)?;
                    if managed != expected_digest.is_some() {
                        return Err(DomainError::new(
                            ErrorCode::ErrWorkerIdConflict,
                            "Local model worker credentials are managed by the hub.",
                        ));
                    }
                    let updated = tx
                        .execute(
                            "UPDATE workers
                             SET worker_token_hash = ?1,
                                 conn_epoch = conn_epoch + 1,
                                 status = 'offline',
                                 connection_id = NULL,
                                 updated_at = ?2
                             WHERE worker_id = ?3 AND (?4 IS NULL OR worker_token_hash = ?4)",
                            params![token_hash_hex, now_str, target_id, expected_digest],
                        )
                        .map_err(map_sqlite_err)?;

                    if updated == 0 {
                        return Err(DomainError::not_found(format!(
                            "Worker '{target_id}' not found."
                        )));
                    }

                    // Remote workers may reconnect. A managed daemon has exited permanently.
                    let mut terminal_runs = Vec::new();
                    if managed {
                        let mut statement = tx
                            .prepare(
                                "UPDATE worker_runs SET status = 'cancelled', finished_at = ?1,
                             error_message = 'Local model worker stopped.'
                             WHERE worker_id = ?2 AND status IN ('queued', 'running')
                             RETURNING run_id",
                            )
                            .map_err(map_sqlite_err)?;
                        let ids = statement
                            .query_map(params![now_str, target_id], |row| row.get::<_, String>(0))
                            .map_err(map_sqlite_err)?
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(map_sqlite_err)?;
                        for id in ids {
                            if let Some(dto) =
                                crate::infra::orchestration::query_worker_run_dto_in_tx(tx, &id)?
                            {
                                terminal_runs.push(dto);
                            }
                        }
                    }

                    // Purge FIFO lock waiters AND unconfirmed locks for the revoked worker atomically
                    // (`US-003 AC-2`, `REQ-058 R3`).
                    let mut affected_resources =
                        collect_waiter_resources_by_worker_in_tx(tx, &target_id)?;
                    let removed_waiters = tx
                        .execute(
                            "DELETE FROM lock_waiters WHERE worker_id = ?1",
                            params![target_id],
                        )
                        .map_err(map_sqlite_err)?;
                    let unconfirmed = release_unconfirmed_locks_in_tx(
                        tx,
                        UnconfirmedLockSelector::Worker(&target_id),
                        now,
                        &now_str,
                        publishing_grace_sec,
                    )?;
                    affected_resources.extend(unconfirmed.affected_resources);
                    let lock_snapshot = if removed_waiters > 0 || unconfirmed.released_count > 0 {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };

                    let epoch: i64 = tx
                        .query_row(
                            "SELECT conn_epoch FROM workers WHERE worker_id = ?1",
                            params![target_id],
                            |row| row.get(0),
                        )
                        .map_err(map_sqlite_err)?;
                    let worker_summary = query_worker_by_id(tx, &target_id)?;
                    Ok((
                        u64::try_from(epoch).unwrap_or(0),
                        lock_snapshot,
                        affected_resources,
                        unconfirmed.promoted,
                        worker_summary,
                        terminal_runs,
                    ))
                },
                move |(
                    _,
                    lock_snapshot,
                    affected_resources,
                    promoted,
                    worker_summary,
                    terminal_runs,
                )| {
                    {
                        let mut rt = runtime_post
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        rt.revoke_worker_connections(&target_post);
                    }
                    for run in terminal_runs {
                        events_post.publish(DomainEvent::WorkerRunUpdated(Box::new(run.clone())));
                    }
                    if let Some(worker) = worker_summary {
                        events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                    }
                    if let Some(snap) = lock_snapshot {
                        events_post.publish(DomainEvent::LockStateChanged {
                            locks: snap.locks.clone(),
                            waiters: snap.waiters.clone(),
                            revision: snap.revision,
                        });
                    }
                    for (wid, cid, lock) in promoted {
                        events_post.publish(DomainEvent::LockPromoted {
                            worker_id: wid.clone(),
                            connection_id: cid.clone(),
                            resource_name: lock.resource_name.clone(),
                            lock: lock.clone(),
                        });
                    }
                    if !affected_resources.is_empty() {
                        lock_notifiers_post
                            .notify_resources(affected_resources.iter().map(String::as_str));
                    }
                },
            )
            .await?;

        Ok(WorkerTokenResponse {
            worker_id: worker_id.to_owned(),
            token: raw_token,
            conn_epoch: new_epoch,
        })
    }

    /// Forces termination of an active worker connection (`conn_epoch += 1`, invalidates `dnx_c_`
    /// and cancels its active WS session synchronously in `post_commit`, `REQ-022 R1`).
    pub async fn kick_worker(
        &self,
        actor: &ActorContext,
        worker_id: &str,
    ) -> Result<WorkerKickResponse, DomainError> {
        actor.require_admin()?;
        validate_worker_id(worker_id)?;

        let target_id = worker_id.to_owned();
        let target_post = target_id.clone();
        let now = self.clock.now_utc();
        let now_str = format_utc_ts(now);
        let runtime_post = Arc::clone(&self.runtime);
        let events_post = Arc::clone(&self.events);
        let lock_notifiers_post = self.lock_notifiers.clone();
        let publishing_grace_sec = self.config.lock_publishing_grace_sec;

        let (new_epoch, _, _, _, _) = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let updated = tx
                        .execute(
                            "UPDATE workers
                             SET conn_epoch = conn_epoch + 1,
                                 status = 'offline',
                                 connection_id = NULL,
                                 updated_at = ?1
                             WHERE worker_id = ?2",
                            params![now_str, target_id],
                        )
                        .map_err(map_sqlite_err)?;

                    if updated == 0 {
                        return Err(DomainError::not_found(format!(
                            "Worker '{target_id}' not found."
                        )));
                    }

                    // Purge FIFO lock waiters AND unconfirmed locks for the kicked worker atomically
                    // (`US-003 AC-2`, `REQ-058 R3`).
                    let mut affected_resources =
                        collect_waiter_resources_by_worker_in_tx(tx, &target_id)?;
                    let removed_waiters = tx
                        .execute(
                            "DELETE FROM lock_waiters WHERE worker_id = ?1",
                            params![target_id],
                        )
                        .map_err(map_sqlite_err)?;
                    let unconfirmed = release_unconfirmed_locks_in_tx(
                        tx,
                        UnconfirmedLockSelector::Worker(&target_id),
                        now,
                        &now_str,
                        publishing_grace_sec,
                    )?;
                    affected_resources.extend(unconfirmed.affected_resources);
                    let lock_snapshot = if removed_waiters > 0 || unconfirmed.released_count > 0 {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };

                    let epoch: i64 = tx
                        .query_row(
                            "SELECT conn_epoch FROM workers WHERE worker_id = ?1",
                            params![target_id],
                            |row| row.get(0),
                        )
                        .map_err(map_sqlite_err)?;
                    let worker_summary = query_worker_by_id(tx, &target_id)?;
                    Ok((
                        u64::try_from(epoch).unwrap_or(0),
                        lock_snapshot,
                        affected_resources,
                        unconfirmed.promoted,
                        worker_summary,
                    ))
                },
                move |(_, lock_snapshot, affected_resources, promoted, worker_summary)| {
                    {
                        let mut rt = runtime_post
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        rt.revoke_worker_connections(&target_post);
                    }
                    if let Some(worker) = worker_summary {
                        events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                    }
                    if let Some(snap) = lock_snapshot {
                        events_post.publish(DomainEvent::LockStateChanged {
                            locks: snap.locks.clone(),
                            waiters: snap.waiters.clone(),
                            revision: snap.revision,
                        });
                    }
                    for (wid, cid, lock) in promoted {
                        events_post.publish(DomainEvent::LockPromoted {
                            worker_id: wid.clone(),
                            connection_id: cid.clone(),
                            resource_name: lock.resource_name.clone(),
                            lock: lock.clone(),
                        });
                    }
                    if !affected_resources.is_empty() {
                        lock_notifiers_post
                            .notify_resources(affected_resources.iter().map(String::as_str));
                    }
                },
            )
            .await?;

        Ok(WorkerKickResponse {
            worker_id: worker_id.to_owned(),
            conn_epoch: new_epoch,
            kicked: true,
        })
    }

    /// Issues a single-use 60-second Admin takeover ticket (`dnx_t_...`) bound to `worker_id`
    /// (`POST /api/v1/admin/workers/:worker_id/takeover-ticket`).
    pub async fn issue_takeover_ticket(
        &self,
        actor: &ActorContext,
        worker_id: &str,
    ) -> Result<TakeoverTicketResponse, DomainError> {
        actor.require_admin()?;
        validate_worker_id(worker_id)?;

        let target_id = worker_id.to_owned();
        let exists = self
            .store
            .read(move |conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM workers WHERE worker_id = ?1)",
                    params![target_id],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(map_sqlite_err)
            })
            .await?;

        if !exists {
            return Err(DomainError::not_found(format!(
                "Worker '{worker_id}' not found."
            )));
        }

        let now = self.clock.now_utc();
        let expires_at = now + Duration::seconds(TAKEOVER_TICKET_TTL_SEC);
        let raw_ticket = generate_takeover_ticket();
        let ticket_hash = sha256_bytes(raw_ticket.expose().as_bytes());

        {
            let mut rt = self
                .runtime
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            rt.takeover_tickets
                .retain(|_, record| record.expires_at > now);
            rt.takeover_tickets.insert(
                ticket_hash,
                TakeoverTicketRecord {
                    worker_id: worker_id.to_owned(),
                    expires_at,
                },
            );
        }

        Ok(TakeoverTicketResponse {
            worker_id: worker_id.to_owned(),
            ticket: raw_ticket,
            expires_at,
        })
    }

    /// Verifies HTTP upgrade credentials on `GET /ws/worker` (`interface_contract.md` §3.2):
    /// accepts a valid cluster `dnx_w_` token or any active worker-specific `dnx_w_<id>_` token,
    /// rejecting missing, Human (`dnx_h_`), connection (`dnx_c_`), or invalid tokens with `401`.
    /// Under `--no-auth`, upgrade authentication is bypassed while `dnx_c_` enforcement stays active.
    pub async fn verify_worker_upgrade_token(
        &self,
        headers: &AuthHeaders,
    ) -> Result<Option<SecretToken>, DomainError> {
        if !self.config.auth_enabled {
            return Ok(None);
        }

        let Some(token) = headers.bearer_token.as_ref() else {
            return Err(DomainError::unauthorized(
                "WS /ws/worker requires Authorization: Bearer dnx_w_... token.",
            ));
        };
        let raw = token.expose();
        if classify_token(raw) != TokenKind::Worker {
            return Err(DomainError::unauthorized(
                "WS /ws/worker handshake requires a long-lived dnx_w_ token.",
            ));
        }
        if !self.is_valid_any_worker_registration_token(raw).await? {
            return Err(DomainError::unauthorized(
                "Invalid worker registration token.",
            ));
        }
        Ok(Some(token.clone()))
    }

    /// Atomically registers or reconnects a worker from `WS /ws/worker` (`worker.register`),
    /// upserting metadata, enforcing duplicate `@worker-id` conflict & single-use `dnx_t_`
    /// takeover tickets, reconciling `active_run_ids` into `rebound_runs` / `cancelled_run_ids` /
    /// `unknown_run_ids` (`REQ-003 R6`), cleaning orphaned running runs and lock waiters, minting
    /// `dnx_c_`, and returning the authoritative `WorkerRegisteredPayload` in one `BEGIN IMMEDIATE`
    /// transaction (`REQ-022 R1`, `REQ-024 R1`, `TASK-009`).
    pub async fn register_worker_session(
        &self,
        payload: WorkerRegisterPayload,
        handshake_token: Option<&SecretToken>,
    ) -> Result<WorkerRegistrationOutcome, DomainError> {
        validate_worker_id(&payload.worker_id)?;
        let display_name = validate_display_name(&payload.display_name)?;
        let model_id = validate_worker_field(&payload.model_id, "model_id", 128)?;
        let host_name = validate_worker_field(&payload.host_name, "host_name", 255)?;
        let os_arch = validate_worker_field(&payload.os_arch, "os_arch", 64)?;
        let instance_id = validate_worker_field(&payload.instance_id, "instance_id", 128)?;
        let worktree_path = payload.worktree_path.unwrap_or_default();
        if worktree_path.len() > 1024 || worktree_path.chars().any(char::is_control) {
            return Err(DomainError::validation(
                "worktree_path exceeds maximum length (1024) or contains control characters.",
            ));
        }
        if payload.active_run_ids.len() > 256 {
            return Err(DomainError::validation(
                "active_run_ids may contain at most 256 entries.",
            ));
        }
        let mut seen_runs = HashSet::with_capacity(payload.active_run_ids.len());
        let mut active_run_ids = Vec::with_capacity(payload.active_run_ids.len());
        for rid in payload.active_run_ids {
            let trimmed = rid.trim();
            if trimmed.is_empty() || trimmed.len() > 128 || trimmed.chars().any(char::is_control) {
                return Err(DomainError::validation(
                    "active_run_ids contains an invalid run_id.",
                ));
            }
            if seen_runs.insert(trimmed.to_owned()) {
                active_run_ids.push(trimmed.to_owned());
            }
        }

        let target_id = payload.worker_id.clone();
        let target_post = target_id.clone();
        let target_cleanup = target_id.clone();
        let mode_sql = match payload.mode {
            WorkerMode::Daemon => "daemon",
            WorkerMode::McpOnly => "mcp_only",
        };
        let adapter_sql = match payload.adapter_kind {
            AdapterKind::ClaudeCode => "claude_code",
            AdapterKind::Codex => "codex",
            AdapterKind::Gemini => "gemini",
            AdapterKind::OpenAiCompatible => "openai_compatible",
            AdapterKind::GenericCommand => "generic_command",
        };
        let supports_readonly_i: i64 = i64::from(payload.supports_readonly_plan);

        let connection_id = new_uuid_v7();
        let conn_id_tx = connection_id.clone();
        let conn_id_post = connection_id.clone();
        let conn_id_cleanup = connection_id.clone();
        let now = self.clock.now_utc();
        let now_str = format_utc_ts(now);
        let now_str_cleanup = now_str.clone();
        let auth_enabled = self.config.auth_enabled;
        let data_dir = NexusDataDir::new(&self.config.data_dir);
        let handshake_owned = handshake_token.cloned();
        let ticket_owned = payload.takeover_ticket;

        let raw_conn_token = generate_connection_token();
        let conn_token_hash = sha256_bytes(raw_conn_token.expose().as_bytes());
        let payload_worker_id_for_handoff = target_id.clone();
        let cancel_token = CancellationToken::new();
        let cancel_post = cancel_token.clone();

        let runtime_tx = Arc::clone(&self.runtime);
        let runtime_post = Arc::clone(&self.runtime);
        let runtime_cleanup = Arc::clone(&self.runtime);
        let events_post = Arc::clone(&self.events);
        let lock_notifiers_post = self.lock_notifiers.clone();
        let publishing_grace_sec = self.config.lock_publishing_grace_sec;
        let store_cleanup = Arc::clone(&self.store);
        let tokio_handle_cleanup = tokio::runtime::Handle::try_current().ok();

        struct RegisteredTx {
            conn_epoch: u64,
            active_generation: u64,
            active_session_handle: Option<String>,
            assigned_skills: Vec<SyncedSkillPayload>,
            pending_handoff: Option<PendingHandoffInfo>,
            rebound_runs: Vec<ReboundRun>,
            acknowledged_run_ids: Vec<String>,
            acknowledged_runs: Vec<RunAckedPayload>,
            cancelled_run_ids: Vec<String>,
            unknown_run_ids: Vec<String>,
            kill_switch: KillSwitchStateDto,
            consumed_ticket_key: Option<[u8; 32]>,
            reconciled_cleanup_ids: Vec<String>,
            lock_snapshot: Option<nexus_protocol::LockListResponse>,
            affected_lock_resources: Vec<String>,
            promoted_locks: Vec<(String, String, nexus_protocol::ResourceLockDto)>,
            worker_summary: Option<WorkerSummary>,
            updated_runs: Vec<WorkerRunDto>,
        }

        let established = self
            .store
            .write_cancellable_delivery(
                move |tx| -> Result<RegisteredTx, DomainError> {
                    // Drain any pending undelivered cleanup for this worker BEFORE conflict checks (`REQ-024 R1`).
                    let pending_for_worker: Vec<(String, String)> = {
                        let rt = runtime_tx
                            .read()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        rt.pending_worker_cleanups
                            .iter()
                            .filter(|(_, (wid, _))| wid == &target_id)
                            .map(|(cid, (_, ts))| (cid.clone(), ts.clone()))
                            .collect()
                    };
                    let mut reconciled_cleanup_ids = Vec::with_capacity(pending_for_worker.len());
                    for (stale_conn_id, stale_ts) in pending_for_worker {
                        tx.execute(
                            "UPDATE workers
                             SET status = 'offline',
                                 connection_id = NULL,
                                 updated_at = ?1
                             WHERE worker_id = ?2 AND connection_id = ?3",
                            params![stale_ts, target_id, stale_conn_id],
                        )
                        .map_err(map_sqlite_err)?;
                        reconciled_cleanup_ids.push(stale_conn_id);
                    }

                    struct ExistingWorkerRow {
                        status: String,
                        instance_id: Option<String>,
                        dedicated_token_hash: Option<String>,
                        active_generation: u64,
                        active_session_handle: Option<String>,
                    }
                    let existing: Option<ExistingWorkerRow> = tx
                        .query_row(
                            "SELECT status, instance_id, worker_token_hash, active_generation, active_session_handle
                             FROM workers
                             WHERE worker_id = ?1",
                            params![target_id],
                            |row| {
                                let gen_i: i64 = row.get(3)?;
                                Ok(ExistingWorkerRow {
                                    status: row.get(0)?,
                                    instance_id: row.get(1)?,
                                    dedicated_token_hash: row.get(2)?,
                                    active_generation: u64::try_from(gen_i).unwrap_or(1).max(1),
                                    active_session_handle: row.get(4)?,
                                })
                            },
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;

                    // Verify latest committed worker registration token inside `BEGIN IMMEDIATE` (`REQ-022 R1`).
                    if auth_enabled {
                        let dedicated_hash = existing
                            .as_ref()
                            .and_then(|e| e.dedicated_token_hash.as_deref());
                        verify_worker_token_against_hash(
                            &runtime_tx,
                            dedicated_hash,
                            handshake_owned.as_ref(),
                        )?;
                    }

                    let is_conflict = existing.as_ref().is_some_and(|e| {
                        e.status != "offline"
                            && e.instance_id.as_deref() != Some(instance_id.as_str())
                    });

                    let consumed_ticket_key = if is_conflict {
                        let Some(ticket) = ticket_owned.as_ref() else {
                            return Err(DomainError::new(
                                ErrorCode::ErrWorkerIdConflict,
                                format!(
                                    "Worker '@{target_id}' is already active under another instance; \
                                     use Admin `worker kick` or a one-time takeover ticket."
                                ),
                            ));
                        };
                        Some(validate_takeover_ticket_in_runtime(
                            &runtime_tx,
                            &target_id,
                            ticket,
                            now,
                        )?)
                    } else {
                        None
                    };

                    let is_same_instance = existing
                        .as_ref()
                        .is_some_and(|e| e.instance_id.as_deref() == Some(instance_id.as_str()));

                    let kill_switch = query_kill_switch_state(tx)?;
                    let killed_room_set: HashSet<&str> =
                        kill_switch.rooms.iter().map(String::as_str).collect();

                    // Reconcile locally-active run IDs atomically (`REQ-003 R6`, `REQ-047 R2`).
                    let mut rebound_runs = Vec::new();
                    let mut rebound_id_set = HashSet::new();
                    let mut acknowledged_run_ids = Vec::new();
                    let mut acknowledged_runs = Vec::new();
                    let mut cancelled_run_ids = Vec::new();
                    let mut unknown_run_ids = Vec::new();
                    let mut updated_runs = Vec::new();

                    for rid in &active_run_ids {
                        let run_row: Option<(String, i64, String, String)> = tx
                            .query_row(
                                "SELECT worker_id, generation, status, room_id
                                 FROM worker_runs
                                 WHERE run_id = ?1",
                                params![rid],
                                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?;

                        let Some((run_worker_id, run_gen_i, run_status, run_room_id)) = run_row
                        else {
                            unknown_run_ids.push(rid.clone());
                            continue;
                        };
                        if run_worker_id != target_id {
                            unknown_run_ids.push(rid.clone());
                            continue;
                        }

                        match run_status.as_str() {
                            "cancelled" => {
                                cancelled_run_ids.push(rid.clone());
                            }
                            "running" => {
                                if kill_switch.global
                                    || killed_room_set.contains(run_room_id.as_str())
                                {
                                    tx.execute(
                                        "UPDATE worker_runs
                                         SET status = 'cancelled',
                                             finished_at = ?1,
                                             error_message = 'kill_switch'
                                         WHERE run_id = ?2 AND status = 'running'",
                                        params![now_str, rid],
                                    )
                                    .map_err(map_sqlite_err)?;
                                    if let Some(dto) = query_worker_run_dto_in_tx(tx, rid)? {
                                        updated_runs.push(dto);
                                    }
                                    cancelled_run_ids.push(rid.clone());
                                } else if is_same_instance {
                                    tx.execute(
                                        "UPDATE worker_runs
                                         SET connection_id = ?1
                                         WHERE run_id = ?2 AND status = 'running'",
                                        params![conn_id_tx, rid],
                                    )
                                    .map_err(map_sqlite_err)?;
                                    rebound_id_set.insert(rid.clone());
                                    rebound_runs.push(ReboundRun {
                                        run_id: rid.clone(),
                                        generation: u64::try_from(run_gen_i).unwrap_or(1).max(1),
                                    });
                                } else {
                                    unknown_run_ids.push(rid.clone());
                                }
                            }
                            "succeeded" if is_same_instance => {
                                acknowledged_run_ids.push(rid.clone());
                                acknowledged_runs.push(RunAckedPayload {
                                    run_id: rid.clone(),
                                    status: nexus_protocol::WorkerRunStatus::Succeeded,
                                });
                            }
                            "failed" if is_same_instance => {
                                acknowledged_run_ids.push(rid.clone());
                                acknowledged_runs.push(RunAckedPayload {
                                    run_id: rid.clone(),
                                    status: nexus_protocol::WorkerRunStatus::Failed,
                                });
                            }
                            _ => {
                                unknown_run_ids.push(rid.clone());
                            }
                        }
                    }

                    // Clean up any orphaned DB `running` runs for this worker not reported/rebound
                    // (e.g., daemon crashed and restarted, or another instance took over).
                    let orphaned_running_ids: Vec<String> = {
                        let mut stmt = tx
                            .prepare(
                                "SELECT run_id FROM worker_runs
                                 WHERE worker_id = ?1 AND status = 'running'",
                            )
                            .map_err(map_sqlite_err)?;
                        let rows = stmt
                            .query_map(params![target_id], |r| r.get::<_, String>(0))
                            .map_err(map_sqlite_err)?;
                        let mut out = Vec::new();
                        for row in rows {
                            let rid = row.map_err(map_sqlite_err)?;
                            if !rebound_id_set.contains(&rid) {
                                out.push(rid);
                            }
                        }
                        out
                    };
                    for orphan_rid in orphaned_running_ids {
                        tx.execute(
                            "UPDATE worker_runs
                             SET status = 'failed',
                                 finished_at = ?1,
                                 error_message = 'worker_disconnected_lost_run'
                             WHERE run_id = ?2 AND status = 'running'",
                            params![now_str, orphan_rid],
                        )
                        .map_err(map_sqlite_err)?;
                        if let Some(dto) = query_worker_run_dto_in_tx(tx, &orphan_rid)? {
                            updated_runs.push(dto);
                        }
                    }

                    let new_status = if rebound_runs.is_empty() {
                        "idle"
                    } else {
                        "busy"
                    };

                    let (active_generation, active_session_handle) = if let Some(prev) = existing {
                        tx.execute(
                            "UPDATE workers
                             SET display_name = ?1,
                                 mode = ?2,
                                 adapter_kind = ?3,
                                 model_id = ?4,
                                 supports_readonly_plan = ?5,
                                 host_name = ?6,
                                 os_arch = ?7,
                                 worktree_path = ?8,
                                 status = ?9,
                                 instance_id = ?10,
                                 connection_id = ?11,
                                 conn_epoch = conn_epoch + 1,
                                 last_heartbeat_at = ?12,
                                 updated_at = ?12
                             WHERE worker_id = ?13",
                            params![
                                display_name,
                                mode_sql,
                                adapter_sql,
                                model_id,
                                supports_readonly_i,
                                host_name,
                                os_arch,
                                worktree_path,
                                new_status,
                                instance_id,
                                conn_id_tx,
                                now_str,
                                target_id
                            ],
                        )
                        .map_err(map_sqlite_err)?;
                        (prev.active_generation, prev.active_session_handle)
                    } else {
                        tx.execute(
                            "INSERT INTO workers (
                                worker_id, display_name, mode, adapter_kind, model_id,
                                supports_readonly_plan, host_name, os_arch, worktree_path,
                                status, instance_id, connection_id, conn_epoch, worker_token_hash,
                                active_generation, active_session_handle, context_pct,
                                context_metric_kind, turn_count_in_gen, handoff_requested,
                                last_heartbeat_at, updated_at
                             ) VALUES (
                                ?1, ?2, ?3, ?4, ?5,
                                ?6, ?7, ?8, ?9,
                                ?10, ?11, ?12, 1, NULL,
                                1, NULL, 0,
                                'estimated', 0, 0,
                                ?13, ?13
                             )",
                            params![
                                target_id,
                                display_name,
                                mode_sql,
                                adapter_sql,
                                model_id,
                                supports_readonly_i,
                                host_name,
                                os_arch,
                                worktree_path,
                                new_status,
                                instance_id,
                                conn_id_tx,
                                now_str
                            ],
                        )
                        .map_err(map_sqlite_err)?;
                        (1, None)
                    };

                    // Remove any orphaned FIFO lock wait entries AND unconfirmed locks from superseded
                    // connections (`US-003 AC-2`, `REQ-058 R3`).
                    let mut affected_lock_resources =
                        collect_waiter_resources_by_worker_in_tx(tx, &target_id)?;
                    let removed_waiters = tx
                        .execute(
                            "DELETE FROM lock_waiters
                             WHERE worker_id = ?1 AND connection_id != ?2",
                            params![target_id, conn_id_tx],
                        )
                        .map_err(map_sqlite_err)?;
                    let unconfirmed = release_unconfirmed_locks_in_tx(
                        tx,
                        UnconfirmedLockSelector::WorkerExceptConnection {
                            worker_id: &target_id,
                            active_connection_id: &conn_id_tx,
                        },
                        now,
                        &now_str,
                        publishing_grace_sec,
                    )?;
                    affected_lock_resources.extend(unconfirmed.affected_resources);
                    let lock_snapshot = if removed_waiters > 0 || unconfirmed.released_count > 0 {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };

                    let epoch: i64 = tx
                        .query_row(
                            "SELECT conn_epoch FROM workers WHERE worker_id = ?1",
                            params![target_id],
                            |row| row.get(0),
                        )
                        .map_err(map_sqlite_err)?;

                    let pending_handoff: Option<PendingHandoffInfo> = tx
                        .query_row(
                            "SELECT handoff_id, from_generation, summary_rel_path
                             FROM handoffs
                             WHERE worker_id = ?1
                               AND status = 'pending'
                               AND from_generation = ?2
                             ORDER BY created_at DESC
                             LIMIT 1",
                            params![target_id, i64::try_from(active_generation).unwrap_or(1)],
                            |row| {
                                let from_gen_i: i64 = row.get(1)?;
                                Ok(PendingHandoffInfo {
                                    handoff_id: row.get(0)?,
                                    from_generation: u64::try_from(from_gen_i).unwrap_or(1).max(1),
                                    summary_rel_path: row.get(2)?,
                                    summary_md: None,
                                })
                            },
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;

                    // Clear any orphaned pre-Phase-1 `handoff_requested = 1` flag when no
                    // durable pending handoff or rebound active run survived across reconnect.
                    if pending_handoff.is_none() && rebound_runs.is_empty() {
                        tx.execute(
                            "UPDATE workers
                             SET handoff_requested = 0,
                                 handoff_requested_id = NULL,
                                 handoff_requested_kind = NULL,
                                 handoff_requested_room_id = NULL,
                                 handoff_requested_note = NULL,
                                 updated_at = ?1
                             WHERE worker_id = ?2 AND handoff_requested != 0",
                            params![now_str, target_id],
                        )
                        .map_err(map_sqlite_err)?;
                    } else if pending_handoff.is_some() {
                        tx.execute(
                            "UPDATE workers
                             SET handoff_requested = 1,
                                 updated_at = ?1
                             WHERE worker_id = ?2 AND handoff_requested = 0",
                            params![now_str, target_id],
                        )
                        .map_err(map_sqlite_err)?;
                    }

                    let assigned_skills =
                        load_verified_worker_skills_in_tx(tx, &data_dir, &target_id)?;
                    let worker_summary = query_worker_by_id(tx, &target_id)?;

                    Ok(RegisteredTx {
                        conn_epoch: u64::try_from(epoch).unwrap_or(1),
                        active_generation,
                        active_session_handle,
                        assigned_skills,
                        pending_handoff,
                        rebound_runs,
                        acknowledged_run_ids,
                        acknowledged_runs,
                        cancelled_run_ids,
                        unknown_run_ids,
                        kill_switch,
                        consumed_ticket_key,
                        reconciled_cleanup_ids,
                        lock_snapshot,
                        affected_lock_resources,
                        promoted_locks: unconfirmed.promoted,
                        worker_summary,
                        updated_runs,
                    })
                },
                move |res| {
                    {
                        let mut rt = runtime_post
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        for stale_cid in &res.reconciled_cleanup_ids {
                            rt.pending_worker_cleanups.remove(stale_cid);
                        }
                        if let Some(ticket_key) = res.consumed_ticket_key {
                            rt.takeover_tickets.remove(&ticket_key);
                        }
                        rt.revoke_worker_connections(&target_post);
                        rt.worker_committed_sessions
                            .insert(target_post.clone(), (conn_id_post.clone(), res.conn_epoch));
                        rt.active_worker_conns.insert(
                            conn_token_hash,
                            ActiveWorkerConn {
                                worker_id: target_post,
                                connection_id: conn_id_post,
                                conn_epoch: res.conn_epoch,
                                cancel_token: cancel_post,
                            },
                        );
                    }
                    if let Some(worker) = &res.worker_summary {
                        events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                    }
                    for run in &res.updated_runs {
                        events_post.publish(DomainEvent::WorkerRunUpdated(Box::new(run.clone())));
                    }
                    if let Some(snap) = &res.lock_snapshot {
                        events_post.publish(DomainEvent::LockStateChanged {
                            locks: snap.locks.clone(),
                            waiters: snap.waiters.clone(),
                            revision: snap.revision,
                        });
                    }
                    for (wid, cid, lock) in &res.promoted_locks {
                        events_post.publish(DomainEvent::LockPromoted {
                            worker_id: wid.clone(),
                            connection_id: cid.clone(),
                            resource_name: lock.resource_name.clone(),
                            lock: lock.clone(),
                        });
                    }
                    if !res.affected_lock_resources.is_empty() {
                        lock_notifiers_post.notify_resources(
                            res.affected_lock_resources.iter().map(String::as_str),
                        );
                    }
                },
                move |conn, _undelivered| {
                    {
                        let mut rt = runtime_cleanup
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        rt.disconnect_worker_connection(&conn_id_cleanup);
                        rt.pending_worker_cleanups.insert(
                            conn_id_cleanup.clone(),
                            (target_cleanup.clone(), now_str_cleanup.clone()),
                        );
                    }
                    match execute_worker_cleanup_tx(
                        &store_cleanup,
                        conn,
                        &runtime_cleanup,
                        &target_cleanup,
                        &conn_id_cleanup,
                        &now_str_cleanup,
                    ) {
                        Ok(()) => {
                            let mut rt = runtime_cleanup
                                .write()
                                .unwrap_or_else(|poisoned| poisoned.into_inner());
                            rt.pending_worker_cleanups.remove(&conn_id_cleanup);
                        }
                        Err(err) => {
                            tracing::error!(
                                worker_id = %target_cleanup,
                                connection_id = %conn_id_cleanup,
                                error = %err,
                                "failed to revert undelivered worker registration in SQLite; queued for retry and reconciliation"
                            );
                            if let Some(handle) = tokio_handle_cleanup {
                                spawn_pending_worker_cleanup_retry(
                                    handle,
                                    store_cleanup,
                                    runtime_cleanup,
                                );
                            }
                        }
                    }
                },
            )
            .await?;

        let mut pending_handoff = established.pending_handoff;
        if let Some(ref mut pending) = pending_handoff {
            let fs_dir = NexusDataDir::new(self.config.data_dir.clone());
            let wid_fs = payload_worker_id_for_handoff;
            let hid_fs = pending.handoff_id.clone();
            if let Ok(Ok(summary_md)) = tokio::task::spawn_blocking(move || {
                fs_dir.read_handoff_summary_no_link(
                    &wid_fs,
                    &hid_fs,
                    crate::domain::model::MAX_MESSAGE_BYTES,
                )
            })
            .await
            {
                pending.summary_md = summary_md;
            }
        }

        Ok(WorkerRegistrationOutcome {
            registered: WorkerRegisteredPayload {
                connection_id,
                conn_epoch: established.conn_epoch,
                conn_token: raw_conn_token,
                active_generation: established.active_generation,
                active_session_handle: established.active_session_handle,
                assigned_skills: established.assigned_skills,
                pending_handoff,
                rebound_runs: established.rebound_runs,
                acknowledged_run_ids: established.acknowledged_run_ids,
                acknowledged_runs: established.acknowledged_runs,
                cancelled_run_ids: established.cancelled_run_ids,
                unknown_run_ids: established.unknown_run_ids,
                kill_switch: established.kill_switch,
            },
            cancel_token,
        })
    }

    /// Verifies a worker's `WS /ws/worker` handshake token (`dnx_w_` cluster or `dnx_w_<id>_`
    /// worker-specific token). Skipped only under `--no-auth`.
    pub async fn verify_worker_handshake_token(
        &self,
        worker_id: &str,
        provided: Option<&SecretToken>,
    ) -> Result<(), DomainError> {
        validate_worker_id(worker_id)?;
        if !self.config.auth_enabled {
            return Ok(());
        }

        let target_id = worker_id.to_owned();
        let dedicated_hash: Option<String> = self
            .store
            .read(move |conn| {
                conn.query_row(
                    "SELECT worker_token_hash FROM workers WHERE worker_id = ?1",
                    params![target_id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()
                .map_err(map_sqlite_err)
                .map(|opt| opt.flatten())
            })
            .await?;

        verify_worker_token_against_hash(&self.runtime, dedicated_hash.as_deref(), provided)
    }

    /// Atomically verifies the worker's latest registration credential, enforces duplicate
    /// `@worker-id` conflict protection & single-use `dnx_t_` takeover tickets, increments
    /// `workers.conn_epoch += 1`, and installs the memory-only `dnx_c_` (revoking any superseded
    /// connection) in `post_commit` on the dedicated SQLite writer thread (`REQ-022 R1`).
    ///
    /// **Undelivered registration & takeover semantics (`REQ-024 R1`):**
    /// - If the caller drops after SQLite commits but before receiving `WorkerSessionGrant`,
    ///   `on_undelivered` immediately disconnects the undelivered `connection_id` in memory and
    ///   reverts SQLite (`status='offline', connection_id=NULL WHERE worker_id=? AND connection_id=?`).
    /// - If that compensating SQLite write fails transiently, the error is logged and
    ///   `(worker_id, connection_id)` is retained in `pending_worker_cleanups` for both background
    ///   retry and pre-conflict draining at the start of subsequent `establish_worker_session`
    ///   transactions (strictly scoped to the stale `connection_id` so newer generations are never
    ///   affected).
    /// - For a committed takeover (`takeover_ticket`), revoking the superseded socket and consuming
    ///   the one-time `dnx_t_` ticket are intentionally final to prevent split-brain; if delivery
    ///   to the taking-over socket fails, the worker converges to `offline` and recovers cleanly
    ///   on the next registration (or fresh ticket if needed).
    pub async fn establish_worker_session(
        &self,
        worker_id: &str,
        instance_id: &str,
        handshake_token: Option<&SecretToken>,
        takeover_ticket: Option<&SecretToken>,
    ) -> Result<WorkerSessionGrant, DomainError> {
        validate_worker_id(worker_id)?;
        if instance_id.trim().is_empty() {
            return Err(DomainError::validation("instance_id must not be empty."));
        }

        let target_id = worker_id.to_owned();
        let target_post = target_id.clone();
        let target_cleanup = target_id.clone();
        let inst_owned = instance_id.to_owned();
        let connection_id = new_uuid_v7();
        let conn_id_tx = connection_id.clone();
        let conn_id_post = connection_id.clone();
        let conn_id_cleanup = connection_id.clone();
        let now = self.clock.now_utc();
        let now_str = format_utc_ts(now);
        let now_str_cleanup = now_str.clone();
        let auth_enabled = self.config.auth_enabled;
        let handshake_owned = handshake_token.cloned();
        let ticket_owned = takeover_ticket.cloned();

        let raw_conn_token = generate_connection_token();
        let conn_token_hash = sha256_bytes(raw_conn_token.expose().as_bytes());
        let cancel_token = CancellationToken::new();
        let cancel_post = cancel_token.clone();

        let runtime_tx = Arc::clone(&self.runtime);
        let runtime_post = Arc::clone(&self.runtime);
        let runtime_cleanup = Arc::clone(&self.runtime);
        let events_post = Arc::clone(&self.events);
        let lock_notifiers_post = self.lock_notifiers.clone();
        let publishing_grace_sec = self.config.lock_publishing_grace_sec;
        let store_cleanup = Arc::clone(&self.store);
        let tokio_handle_cleanup = tokio::runtime::Handle::try_current().ok();

        struct EstablishedTx {
            conn_epoch: u64,
            consumed_ticket_key: Option<[u8; 32]>,
            reconciled_cleanup_ids: Vec<String>,
            lock_snapshot: Option<nexus_protocol::LockListResponse>,
            affected_lock_resources: Vec<String>,
            promoted_locks: Vec<(String, String, nexus_protocol::ResourceLockDto)>,
        }

        let established = self
            .store
            .write_cancellable_delivery(
                move |tx| -> Result<EstablishedTx, DomainError> {
                    // Drain any pending undelivered cleanup for this worker inside the same
                    // `BEGIN IMMEDIATE` transaction BEFORE conflict checks (`REQ-024 R1`).
                    // Scoped strictly to each stale `connection_id` so newer live generations
                    // are never touched.
                    let pending_for_worker: Vec<(String, String)> = {
                        let rt = runtime_tx
                            .read()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        rt.pending_worker_cleanups
                            .iter()
                            .filter(|(_, (wid, _))| wid == &target_id)
                            .map(|(cid, (_, ts))| (cid.clone(), ts.clone()))
                            .collect()
                    };
                    let mut reconciled_cleanup_ids = Vec::with_capacity(pending_for_worker.len());
                    for (stale_conn_id, stale_ts) in pending_for_worker {
                        tx.execute(
                            "UPDATE workers
                             SET status = 'offline',
                                 connection_id = NULL,
                                 updated_at = ?1
                             WHERE worker_id = ?2 AND connection_id = ?3",
                            params![stale_ts, target_id, stale_conn_id],
                        )
                        .map_err(map_sqlite_err)?;
                        reconciled_cleanup_ids.push(stale_conn_id);
                    }

                    let existing_state: Option<(String, Option<String>, Option<String>)> = tx
                        .query_row(
                            "SELECT status, instance_id, worker_token_hash FROM workers WHERE worker_id = ?1",
                            params![target_id],
                            |row| {
                                Ok((
                                    row.get::<_, String>(0)?,
                                    row.get::<_, Option<String>>(1)?,
                                    row.get::<_, Option<String>>(2)?,
                                ))
                            },
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;

                    let Some((status, active_instance, dedicated_token_hash)) = existing_state else {
                        return Err(DomainError::not_found(format!(
                            "Worker '{target_id}' must exist before establishing a connection session."
                        )));
                    };

                    // Verify latest committed worker registration token inside the same `BEGIN IMMEDIATE`
                    // transaction (`REQ-022 R1`) so concurrent `issue_worker_token` cannot interleave.
                    if auth_enabled {
                        verify_worker_token_against_hash(
                            &runtime_tx,
                            dedicated_token_hash.as_deref(),
                            handshake_owned.as_ref(),
                        )?;
                    }

                    let is_conflict = status != "offline"
                        && active_instance.as_deref() != Some(inst_owned.as_str());

                    let consumed_ticket_key = if is_conflict {
                        let Some(ticket) = ticket_owned.as_ref() else {
                            return Err(DomainError::new(
                                ErrorCode::ErrWorkerIdConflict,
                                format!(
                                    "Worker '@{target_id}' is already active under another instance; \
                                     use Admin `worker kick` or a one-time takeover ticket."
                                ),
                            ));
                        };
                        // Validate ticket without burning it until `post_commit` succeeds.
                        Some(validate_takeover_ticket_in_runtime(
                            &runtime_tx,
                            &target_id,
                            ticket,
                            now,
                        )?)
                    } else {
                        None
                    };

                    tx.execute(
                        "UPDATE workers
                         SET status = 'idle',
                             instance_id = ?1,
                             connection_id = ?2,
                             conn_epoch = conn_epoch + 1,
                             last_heartbeat_at = ?3,
                             updated_at = ?3
                         WHERE worker_id = ?4",
                        params![inst_owned, conn_id_tx, now_str, target_id],
                    )
                    .map_err(map_sqlite_err)?;

                    // Any FIFO lock wait entries AND unconfirmed locks from a superseded connection of
                    // this worker are orphaned by the socket replacement and removed atomically
                    // (`US-003 AC-2`, `REQ-058 R3`).
                    let mut affected_lock_resources =
                        collect_waiter_resources_by_worker_in_tx(tx, &target_id)?;
                    let removed_waiters = tx
                        .execute(
                            "DELETE FROM lock_waiters
                             WHERE worker_id = ?1 AND connection_id != ?2",
                            params![target_id, conn_id_tx],
                        )
                        .map_err(map_sqlite_err)?;
                    let unconfirmed = release_unconfirmed_locks_in_tx(
                        tx,
                        UnconfirmedLockSelector::WorkerExceptConnection {
                            worker_id: &target_id,
                            active_connection_id: &conn_id_tx,
                        },
                        now,
                        &now_str,
                        publishing_grace_sec,
                    )?;
                    affected_lock_resources.extend(unconfirmed.affected_resources);
                    let lock_snapshot = if removed_waiters > 0 || unconfirmed.released_count > 0 {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };

                    let epoch: i64 = tx
                        .query_row(
                            "SELECT conn_epoch FROM workers WHERE worker_id = ?1",
                            params![target_id],
                            |row| row.get(0),
                        )
                        .map_err(map_sqlite_err)?;

                    Ok(EstablishedTx {
                        conn_epoch: u64::try_from(epoch).unwrap_or(1),
                        consumed_ticket_key,
                        reconciled_cleanup_ids,
                        lock_snapshot,
                        affected_lock_resources,
                        promoted_locks: unconfirmed.promoted,
                    })
                },
                move |res| {
                    {
                        let mut rt = runtime_post
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        for stale_cid in &res.reconciled_cleanup_ids {
                            rt.pending_worker_cleanups.remove(stale_cid);
                        }
                        if let Some(ticket_key) = res.consumed_ticket_key {
                            rt.takeover_tickets.remove(&ticket_key);
                        }
                        rt.revoke_worker_connections(&target_post);
                        rt.worker_committed_sessions
                            .insert(target_post.clone(), (conn_id_post.clone(), res.conn_epoch));
                        rt.active_worker_conns.insert(
                            conn_token_hash,
                            ActiveWorkerConn {
                                worker_id: target_post,
                                connection_id: conn_id_post,
                                conn_epoch: res.conn_epoch,
                                cancel_token: cancel_post,
                            },
                        );
                    }
                    if let Some(snap) = &res.lock_snapshot {
                        events_post.publish(DomainEvent::LockStateChanged {
                            locks: snap.locks.clone(),
                            waiters: snap.waiters.clone(),
                            revision: snap.revision,
                        });
                    }
                    for (wid, cid, lock) in &res.promoted_locks {
                        events_post.publish(DomainEvent::LockPromoted {
                            worker_id: wid.clone(),
                            connection_id: cid.clone(),
                            resource_name: lock.resource_name.clone(),
                            lock: lock.clone(),
                        });
                    }
                    if !res.affected_lock_resources.is_empty() {
                        lock_notifiers_post.notify_resources(
                            res.affected_lock_resources.iter().map(String::as_str),
                        );
                    }
                },
                move |conn, _undelivered| {
                    // Caller dropped before receiving `WorkerSessionGrant`:
                    // 1. Immediately revoke the undelivered in-memory connection and record it in
                    //    `pending_worker_cleanups` BEFORE attempting the SQLite rollback (`REQ-024 R1`).
                    {
                        let mut rt = runtime_cleanup
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        rt.disconnect_worker_connection(&conn_id_cleanup);
                        rt.pending_worker_cleanups.insert(
                            conn_id_cleanup.clone(),
                            (target_cleanup.clone(), now_str_cleanup.clone()),
                        );
                    }

                    // 2. Attempt immediate SQLite rollback strictly scoped to `conn_id_cleanup`.
                    //    If a transient SQLite error occurs, observe it, keep the entry queued for
                    //    subsequent in-transaction draining, and trigger background retry.
                    match execute_worker_cleanup_tx(
                        &store_cleanup,
                        conn,
                        &runtime_cleanup,
                        &target_cleanup,
                        &conn_id_cleanup,
                        &now_str_cleanup,
                    ) {
                        Ok(()) => {
                            let mut rt = runtime_cleanup
                                .write()
                                .unwrap_or_else(|poisoned| poisoned.into_inner());
                            rt.pending_worker_cleanups.remove(&conn_id_cleanup);
                        }
                        Err(err) => {
                            tracing::error!(
                                worker_id = %target_cleanup,
                                connection_id = %conn_id_cleanup,
                                error = %err,
                                "failed to revert undelivered worker registration in SQLite; queued for retry and reconciliation"
                            );
                            if let Some(handle) = tokio_handle_cleanup {
                                spawn_pending_worker_cleanup_retry(
                                    handle,
                                    store_cleanup,
                                    runtime_cleanup,
                                );
                            }
                        }
                    }
                },
            )
            .await?;

        Ok(WorkerSessionGrant {
            connection_id,
            conn_epoch: established.conn_epoch,
            conn_token: raw_conn_token,
            cancel_token,
        })
    }

    /// Reconciles any queued undelivered worker registration cleanups whose initial SQLite
    /// compensating write failed transiently (`REQ-024 R1`). Returns the number of drained entries.
    pub async fn reconcile_pending_worker_cleanups(&self) -> Result<usize, DomainError> {
        reconcile_pending_worker_cleanups_once(&self.store, &self.runtime).await
    }

    /// Marks a specific worker connection disconnected in both SQLite (`status='offline'`,
    /// `connection_id=NULL` if still the active connection), atomically removes any FIFO
    /// `lock_waiters` bound to `connection_id` (while preserving active locks until TTL expiry or
    /// release per `data_model.md` §1.12, `US-003 AC-2`), and revokes its in-memory `dnx_c_`
    /// synchronously in `post_commit` (`REQ-022 R1`).
    pub async fn disconnect_worker_session(&self, connection_id: &str) -> Result<(), DomainError> {
        let conn_tx = connection_id.to_owned();
        let conn_post = conn_tx.clone();
        let now = self.clock.now_utc();
        let now_str = format_utc_ts(now);
        let runtime_post = Arc::clone(&self.runtime);
        let events_post = Arc::clone(&self.events);
        let lock_notifiers_post = self.lock_notifiers.clone();
        let publishing_grace_sec = self.config.lock_publishing_grace_sec;

        self.store
            .write_with_post_commit(
                move |tx| {
                    let affected_worker_id: Option<String> = tx
                        .query_row(
                            "SELECT worker_id FROM workers WHERE connection_id = ?1",
                            params![conn_tx],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;

                    let updated = tx
                        .execute(
                            "UPDATE workers
                             SET status = 'offline',
                                 connection_id = NULL,
                                 updated_at = ?1
                             WHERE connection_id = ?2",
                            params![now_str, conn_tx],
                        )
                        .map_err(map_sqlite_err)?;

                    let worker_summary = if updated > 0 {
                        match affected_worker_id.as_deref() {
                            Some(wid) => query_worker_by_id(tx, wid)?,
                            None => None,
                        }
                    } else {
                        None
                    };

                    let mut affected_resources =
                        collect_waiter_resources_by_conn_in_tx(tx, &conn_tx)?;
                    let removed_waiters = tx
                        .execute(
                            "DELETE FROM lock_waiters WHERE connection_id = ?1",
                            params![conn_tx],
                        )
                        .map_err(map_sqlite_err)?;
                    // Release any unconfirmed (`delivery_confirmed = 0`) locks held by this closing
                    // connection and atomically promote the next eligible FIFO waiter (`REQ-058 R3`).
                    // Confirmed locks (`delivery_confirmed = 1`) are preserved until TTL/release (`ADR-004`).
                    let unconfirmed = release_unconfirmed_locks_in_tx(
                        tx,
                        UnconfirmedLockSelector::Connection(&conn_tx),
                        now,
                        &now_str,
                        publishing_grace_sec,
                    )?;
                    affected_resources.extend(unconfirmed.affected_resources);
                    let lock_snapshot = if removed_waiters > 0 || unconfirmed.released_count > 0 {
                        Some(bump_and_query_lock_snapshot_in_tx(tx, &now_str)?)
                    } else {
                        None
                    };
                    Ok((
                        lock_snapshot,
                        affected_resources,
                        unconfirmed.promoted,
                        worker_summary,
                    ))
                },
                move |(lock_snapshot, affected_resources, promoted, worker_summary)| {
                    {
                        let mut rt = runtime_post
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        rt.disconnect_worker_connection(&conn_post);
                    }
                    if let Some(worker) = worker_summary {
                        events_post.publish(DomainEvent::WorkerPresenceChanged(worker.clone()));
                    }
                    if let Some(snap) = lock_snapshot {
                        events_post.publish(DomainEvent::LockStateChanged {
                            locks: snap.locks.clone(),
                            waiters: snap.waiters.clone(),
                            revision: snap.revision,
                        });
                    }
                    for (wid, cid, lock) in promoted {
                        events_post.publish(DomainEvent::LockPromoted {
                            worker_id: wid.clone(),
                            connection_id: cid.clone(),
                            resource_name: lock.resource_name.clone(),
                            lock: lock.clone(),
                        });
                    }
                    if !affected_resources.is_empty() {
                        lock_notifiers_post
                            .notify_resources(affected_resources.iter().map(String::as_str));
                    }
                },
            )
            .await
            .map(|_| ())
    }

    /// Admin-only remote re-export of the built-in local CA PEM (`GET /api/v1/admin/tls/ca.pem`).
    pub fn export_ca_for_admin(&self, actor: &ActorContext) -> Result<ExportedCaInfo, DomainError> {
        actor.require_admin()?;
        let data_dir = NexusDataDir::new(&self.config.data_dir);
        export_ca_pem(&data_dir, None)
    }

    fn verify_strict_same_origin(&self, headers: &AuthHeaders) -> Result<(), DomainError> {
        let same_origin_fetch = headers
            .sec_fetch_site
            .as_deref()
            .is_some_and(is_same_origin_fetch_site);
        if !same_origin_fetch {
            return Err(DomainError::new(
                ErrorCode::ErrHumanPrivilegeRequired,
                "This --no-auth operation requires Sec-Fetch-Site: same-origin.",
            ));
        }

        if let Some(origin) = headers.origin.as_deref() {
            let Some(host) = headers.host.as_deref() else {
                return Err(DomainError::new(
                    ErrorCode::ErrHumanPrivilegeRequired,
                    "Origin header present without verifiable Host header.",
                ));
            };
            if !is_origin_matching_host(origin, host, self.config.tls_enabled) {
                return Err(DomainError::new(
                    ErrorCode::ErrHumanPrivilegeRequired,
                    "Cross-origin Origin header rejected in --no-auth mode.",
                ));
            }
        }
        Ok(())
    }

    fn verify_no_auth_browser_origin(
        &self,
        headers: &AuthHeaders,
        tier: RouteAuthTier,
    ) -> Result<(), DomainError> {
        if self.has_explicit_cross_origin_header(headers) {
            return Err(DomainError::new(
                ErrorCode::ErrHumanPrivilegeRequired,
                "Cross-origin browser request rejected in --no-auth mode.",
            ));
        }
        // Admin endpoints and all mutating endpoints strictly require verifiable `Sec-Fetch-Site: same-origin`
        // so browser requests with missing/unverifiable origin can never mutate or administer the hub (`REQ-022 R3`).
        if tier == RouteAuthTier::Admin || headers.is_mutating {
            self.verify_strict_same_origin(headers)?;
        }
        Ok(())
    }

    fn has_explicit_cross_origin_header(&self, headers: &AuthHeaders) -> bool {
        if let Some(sfs) = headers.sec_fetch_site.as_deref() {
            if !is_same_origin_fetch_site(sfs) {
                return true;
            }
        }
        if let Some(origin) = headers.origin.as_deref() {
            match headers.host.as_deref() {
                Some(host) if is_origin_matching_host(origin, host, self.config.tls_enabled) => {}
                _ => return true,
            }
        }
        false
    }

    /// Authenticates a `dnx_c_` connection token and cross-checks it against both the latest
    /// writer-committed `(connection_id, conn_epoch)` and SQLite `workers` (`REQ-022 R1`).
    async fn authenticate_connection_token(
        &self,
        raw_token: &str,
    ) -> Result<ActorContext, DomainError> {
        let digest = sha256_bytes(raw_token.as_bytes());
        let candidate = {
            let rt = self
                .runtime
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());

            if let Some((stored_hash, conn)) = rt.active_worker_conns.get_key_value(&digest) {
                if constant_time_eq_digest(stored_hash, &digest) {
                    let committed_matches = rt
                        .worker_committed_sessions
                        .get(&conn.worker_id)
                        .is_some_and(|(cid, epoch)| {
                            cid == &conn.connection_id && *epoch == conn.conn_epoch
                        });
                    if !committed_matches {
                        return Err(DomainError::new(
                            ErrorCode::ErrStaleConnection,
                            "Worker connection token does not match the latest committed epoch.",
                        ));
                    }
                    Some(conn.clone())
                } else {
                    None
                }
            } else if rt.stale_worker_conn_set.contains(&digest) {
                return Err(DomainError::new(
                    ErrorCode::ErrStaleConnection,
                    "Worker connection token has been superseded, kicked, or disconnected.",
                ));
            } else {
                None
            }
        };

        let Some(conn) = candidate else {
            return Err(DomainError::unauthorized(
                "Invalid or unknown worker connection token.",
            ));
        };

        // Cross-check SQLite authoritative `workers(status, connection_id, conn_epoch)` (`REQ-022 R1`).
        let worker_id = conn.worker_id.clone();
        let db_row: Option<(String, Option<String>, i64)> = self
            .store
            .read(move |db| {
                db.query_row(
                    "SELECT status, connection_id, conn_epoch FROM workers WHERE worker_id = ?1",
                    params![worker_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, Option<String>>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    },
                )
                .optional()
                .map_err(map_sqlite_err)
            })
            .await?;

        let db_matches = matches!(
            db_row,
            Some((status, Some(db_cid), db_epoch))
                if status != "offline"
                    && db_cid == conn.connection_id
                    && u64::try_from(db_epoch).ok() == Some(conn.conn_epoch)
        );

        if !db_matches {
            let mut rt = self
                .runtime
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(removed) = rt.active_worker_conns.remove(&digest) {
                removed.cancel_token.cancel();
            }
            rt.mark_stale_conn_hash(digest);
            return Err(DomainError::new(
                ErrorCode::ErrStaleConnection,
                "Worker connection token has been superseded, kicked, or disconnected.",
            ));
        }

        Ok(ActorContext::Worker {
            worker_id: conn.worker_id,
            connection_id: conn.connection_id,
            conn_epoch: conn.conn_epoch,
        })
    }

    async fn is_valid_any_worker_registration_token(
        &self,
        raw_token: &str,
    ) -> Result<bool, DomainError> {
        let digest = sha256_bytes(raw_token.as_bytes());
        let hex = encode_hex_lower(&digest);

        let cluster_match = {
            let rt = self
                .runtime
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            rt.cluster_worker_token_hash
                .is_some_and(|expected| constant_time_eq_digest(&digest, &expected))
        };
        if cluster_match {
            return Ok(true);
        }

        self.store
            .read(move |conn| {
                let found: Option<String> = conn
                    .query_row(
                        "SELECT worker_token_hash FROM workers WHERE worker_token_hash = ?1 LIMIT 1",
                        params![hex],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()
                    .map_err(map_sqlite_err)?;
                Ok(found.is_some_and(|stored| constant_time_eq_str(&hex, &stored)))
            })
            .await
    }

    async fn verify_human_token(&self, raw_token: &str) -> Result<HumanIdentity, DomainError> {
        let digest = sha256_bytes(raw_token.as_bytes());
        let hex = encode_hex_lower(&digest);
        let runtime_arc = Arc::clone(&self.runtime);

        self.store
            .read(move |conn| verify_human_token_on_conn(conn, &runtime_arc, &digest, &hex))
            .await
    }

    /// Resolves a `dnx_session` cookie hash, returning `Some((identity, slid))` where `slid` is
    /// `true` whenever the server extended `expires_at` forward (`REQ-022 R6`).
    async fn resolve_session_cookie(
        &self,
        session_id_hash: &str,
    ) -> Result<Option<(HumanIdentity, bool)>, DomainError> {
        let now = self.clock.now_utc();
        let now_str = format_utc_ts(now);
        let auth_enabled = self.config.auth_enabled;
        let has_ephemeral_admin = self
            .runtime
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .ephemeral_admin_token_hash
            .is_some();
        let hash_owned = session_id_hash.to_owned();

        let record = self
            .store
            .read(move |conn| lookup_session_row_on_conn(conn, &hash_owned))
            .await?;

        let Some(row) = record else {
            return Ok(None);
        };

        let Some((identity, _expires_at)) = validate_session_row(
            &row,
            session_id_hash,
            &now_str,
            auth_enabled,
            has_ephemeral_admin,
        )?
        else {
            return Ok(None);
        };

        // Slide expiration window if `last_seen_at` is at least `SESSION_SLIDE_MIN_INTERVAL_SEC` old,
        // and extend any live WS bound to this session in `post_commit` (`REQ-022 R2/R6`).
        let mut slid = false;
        if let Ok(last_seen) = DateTime::parse_from_rfc3339(&row.last_seen_at) {
            let elapsed = now.signed_duration_since(last_seen.with_timezone(&Utc));
            if elapsed >= Duration::seconds(SESSION_SLIDE_MIN_INTERVAL_SEC) {
                let new_expires_dt = now + Duration::days(SESSION_TTL_DAYS);
                let new_expires_str = format_utc_ts(new_expires_dt);
                let sid_tx = row.session_id.clone();
                let sid_post = row.session_id.clone();
                let runtime_post = Arc::clone(&self.runtime);

                let updated_rows = self
                    .store
                    .write_with_post_commit(
                        move |tx| {
                            let updated = tx
                                .execute(
                                    "UPDATE human_sessions
                                     SET last_seen_at = ?1, expires_at = ?2
                                     WHERE session_id = ?3 AND expires_at > ?1",
                                    params![now_str, new_expires_str, sid_tx],
                                )
                                .map_err(map_sqlite_err)?;
                            Ok(updated)
                        },
                        move |&updated| {
                            if updated == 1 {
                                let mut rt = runtime_post
                                    .write()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                                rt.extend_session_ws_expiry(&sid_post, new_expires_dt);
                            }
                        },
                    )
                    .await?;
                slid = updated_rows == 1;
            }
        }

        Ok(Some((identity, slid)))
    }
}

/// Active background watcher terminating an idle session-backed `WS /ws/ui` connection as soon
/// as its `expires_at` deadline passes without requiring any other request to poll (`REQ-023 R2`).
async fn run_human_ws_expiry_watcher(
    ws_conn_id: String,
    cancel_token: CancellationToken,
    mut expiry_rx: tokio::sync::watch::Receiver<Option<DateTime<Utc>>>,
    clock: Arc<dyn Clock>,
    runtime: Arc<RwLock<AuthRuntimeInner>>,
    events: Arc<dyn EventPublisher>,
) {
    loop {
        let deadline = *expiry_rx.borrow_and_update();
        let Some(exp) = deadline else {
            tokio::select! {
                () = cancel_token.cancelled() => return,
                changed = expiry_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    continue;
                }
            }
        };

        let remaining = exp.signed_duration_since(clock.now_utc());
        if remaining <= Duration::zero() {
            let maybe_snapshot = {
                let mut rt = runtime
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                // Re-verify against the latest stored deadline under write lock in case a sliding
                // refresh committed right as the timer fired.
                if let Some(ws) = rt.human_ws_conns.get(&ws_conn_id) {
                    if let Some(latest_exp) = ws.expires_at {
                        if latest_exp > clock.now_utc() {
                            continue;
                        }
                    }
                }
                if let Some(ws) = rt.human_ws_conns.remove(&ws_conn_id) {
                    ws.cancel_token.cancel();
                    Some(rt.snapshot_online_humans())
                } else {
                    cancel_token.cancel();
                    None
                }
            };
            if let Some(snapshot) = maybe_snapshot {
                events.publish(DomainEvent::HumanPresenceUpdated(snapshot));
            }
            return;
        }

        let sleep_std = remaining
            .to_std()
            .unwrap_or(std::time::Duration::from_secs(60));
        tokio::select! {
            () = cancel_token.cancelled() => return,
            changed = expiry_rx.changed() => {
                if changed.is_err() {
                    return;
                }
            }
            () = tokio::time::sleep(sleep_std) => {}
        }
    }
}

struct SessionLookupRow {
    session_id: String,
    human_id: String,
    display_name_override: Option<String>,
    is_no_auth: bool,
    expires_at: String,
    last_seen_at: String,
    display_name: String,
    role_str: String,
    is_active: bool,
    has_persistent_token: bool,
}

fn lookup_session_row_on_conn(
    conn: &rusqlite::Connection,
    session_hash: &str,
) -> Result<Option<SessionLookupRow>, DomainError> {
    conn.query_row(
        "SELECT s.session_id, s.human_id, s.display_name_override, s.is_no_auth,
                s.expires_at, s.last_seen_at,
                h.display_name, h.role, h.is_active, h.token_hash IS NOT NULL
         FROM human_sessions s
         JOIN humans h ON h.human_id = s.human_id
         WHERE s.session_id = ?1",
        params![session_hash],
        map_session_lookup_row,
    )
    .optional()
    .map_err(map_sqlite_err)
}

fn lookup_session_row_in_tx(
    tx: &Transaction<'_>,
    session_hash: &str,
) -> Result<Option<SessionLookupRow>, DomainError> {
    tx.query_row(
        "SELECT s.session_id, s.human_id, s.display_name_override, s.is_no_auth,
                s.expires_at, s.last_seen_at,
                h.display_name, h.role, h.is_active, h.token_hash IS NOT NULL
         FROM human_sessions s
         JOIN humans h ON h.human_id = s.human_id
         WHERE s.session_id = ?1",
        params![session_hash],
        map_session_lookup_row,
    )
    .optional()
    .map_err(map_sqlite_err)
}

fn map_session_lookup_row(row: &rusqlite::Row<'_>) -> Result<SessionLookupRow, rusqlite::Error> {
    Ok(SessionLookupRow {
        session_id: row.get(0)?,
        human_id: row.get(1)?,
        display_name_override: row.get(2)?,
        is_no_auth: row.get::<_, i64>(3)? != 0,
        expires_at: row.get(4)?,
        last_seen_at: row.get(5)?,
        display_name: row.get(6)?,
        role_str: row.get(7)?,
        is_active: row.get::<_, i64>(8)? != 0,
        has_persistent_token: row.get::<_, i64>(9)? != 0,
    })
}

fn validate_session_row(
    row: &SessionLookupRow,
    session_id_hash: &str,
    now_str: &str,
    auth_enabled: bool,
    has_ephemeral_admin: bool,
) -> Result<Option<(HumanIdentity, DateTime<Utc>)>, DomainError> {
    if !constant_time_eq_str(session_id_hash, &row.session_id) {
        return Ok(None);
    }
    if !row.is_active || row.expires_at.as_str() <= now_str {
        return Ok(None);
    }
    if auth_enabled {
        if row.is_no_auth {
            return Ok(None);
        }
        if !row.has_persistent_token
            && !(row.human_id == DEFAULT_ADMIN_HUMAN_ID && has_ephemeral_admin)
        {
            return Ok(None);
        }
    }
    let expires_dt = parse_utc_ts(&row.expires_at).map_err(map_sqlite_err)?;
    let role = parse_role(&row.role_str).map_err(map_sqlite_err)?;
    let effective_display = row
        .display_name_override
        .clone()
        .unwrap_or_else(|| row.display_name.clone());
    Ok(Some((
        HumanIdentity {
            human_id: row.human_id.clone(),
            display_name: effective_display,
            role,
        },
        expires_dt,
    )))
}

fn verify_human_token_in_tx(
    tx: &Transaction<'_>,
    runtime: &Arc<RwLock<AuthRuntimeInner>>,
    token_digest: &[u8; 32],
    token_hex: &str,
) -> Result<HumanIdentity, DomainError> {
    verify_human_token_on_conn(tx, runtime, token_digest, token_hex)
}

fn verify_human_token_on_conn(
    conn: &rusqlite::Connection,
    runtime: &Arc<RwLock<AuthRuntimeInner>>,
    token_digest: &[u8; 32],
    token_hex: &str,
) -> Result<HumanIdentity, DomainError> {
    let ephemeral_match = {
        let rt = runtime
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        rt.ephemeral_admin_token_hash
            .is_some_and(|expected| constant_time_eq_digest(token_digest, &expected))
    };

    if ephemeral_match {
        let maybe_admin = conn
            .query_row(
                "SELECT human_id, display_name, role
                 FROM humans
                 WHERE human_id = ?1
                   AND role = 'admin'
                   AND is_active = 1
                   AND token_hash IS NULL",
                params![DEFAULT_ADMIN_HUMAN_ID],
                |row| {
                    Ok(HumanIdentity {
                        human_id: row.get(0)?,
                        display_name: row.get(1)?,
                        role: parse_role(&row.get::<_, String>(2)?)?,
                    })
                },
            )
            .optional()
            .map_err(map_sqlite_err)?;

        if let Some(identity) = maybe_admin {
            return Ok(identity);
        }
    }

    let row: Option<(String, String, String, String)> = conn
        .query_row(
            "SELECT human_id, display_name, role, token_hash
             FROM humans
             WHERE token_hash = ?1 AND is_active = 1",
            params![token_hex],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(map_sqlite_err)?;

    match row {
        Some((human_id, display_name, role_str, stored_hash))
            if constant_time_eq_str(token_hex, &stored_hash) =>
        {
            Ok(HumanIdentity {
                human_id,
                display_name,
                role: parse_role(&role_str).map_err(map_sqlite_err)?,
            })
        }
        _ => Err(DomainError::unauthorized("Invalid or revoked Human token.")),
    }
}

fn execute_worker_cleanup_tx(
    store: &HubStore,
    conn: &mut rusqlite::Connection,
    runtime: &Arc<RwLock<AuthRuntimeInner>>,
    worker_id: &str,
    connection_id: &str,
    updated_at: &str,
) -> Result<(), DomainError> {
    #[cfg(test)]
    {
        let mut rt = runtime
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if rt.fail_next_worker_cleanup_attempts > 0 {
            rt.fail_next_worker_cleanup_attempts -= 1;
            return Err(map_sqlite_err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                Some("injected transient worker cleanup failure".to_owned()),
            )));
        }
    }
    let _ = runtime;
    store.compensate_write(conn, |tx| {
        tx.execute(
            "UPDATE workers
             SET status = 'offline',
                 connection_id = NULL,
                 updated_at = ?1
             WHERE worker_id = ?2 AND connection_id = ?3",
            params![updated_at, worker_id, connection_id],
        )
        .map_err(map_sqlite_err)?;
        Ok(())
    })
}

async fn reconcile_pending_worker_cleanups_once(
    store: &Arc<HubStore>,
    runtime: &Arc<RwLock<AuthRuntimeInner>>,
) -> Result<usize, DomainError> {
    let snapshot: Vec<(String, String, String)> = {
        let rt = runtime
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        rt.pending_worker_cleanups
            .iter()
            .map(|(cid, (wid, ts))| (cid.clone(), wid.clone(), ts.clone()))
            .collect()
    };
    if snapshot.is_empty() {
        return Ok(0);
    }

    let drained_ids: Vec<String> = snapshot.iter().map(|(cid, _, _)| cid.clone()).collect();
    let count = drained_ids.len();
    let runtime_tx = Arc::clone(runtime);
    let runtime_post = Arc::clone(runtime);

    store
        .write_with_post_commit(
            move |tx| -> Result<(), DomainError> {
                #[cfg(test)]
                {
                    let mut rt = runtime_tx
                        .write()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    if rt.fail_next_worker_cleanup_attempts > 0 {
                        rt.fail_next_worker_cleanup_attempts -= 1;
                        return Err(DomainError::new(
                            ErrorCode::ErrInternal,
                            "injected transient worker cleanup reconciliation failure",
                        ));
                    }
                }
                let _ = &runtime_tx;
                for (cid, wid, ts) in &snapshot {
                    tx.execute(
                        "UPDATE workers
                         SET status = 'offline',
                             connection_id = NULL,
                             updated_at = ?1
                         WHERE worker_id = ?2 AND connection_id = ?3",
                        params![ts, wid, cid],
                    )
                    .map_err(map_sqlite_err)?;
                }
                Ok(())
            },
            move |()| {
                let mut rt = runtime_post
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                for cid in &drained_ids {
                    rt.pending_worker_cleanups.remove(cid);
                }
            },
        )
        .await?;

    Ok(count)
}

fn spawn_pending_worker_cleanup_retry(
    handle: tokio::runtime::Handle,
    store: Arc<HubStore>,
    runtime: Arc<RwLock<AuthRuntimeInner>>,
) {
    {
        let mut rt = runtime
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        #[cfg(test)]
        if rt.disable_background_worker_cleanup_retry {
            return;
        }
        if rt.worker_cleanup_retry_running {
            return;
        }
        rt.worker_cleanup_retry_running = true;
    }

    struct RetryRunningGuard {
        runtime: Arc<RwLock<AuthRuntimeInner>>,
        armed: bool,
    }
    impl Drop for RetryRunningGuard {
        fn drop(&mut self) {
            if self.armed {
                let mut rt = self
                    .runtime
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                rt.worker_cleanup_retry_running = false;
            }
        }
    }

    handle.spawn(async move {
        let mut guard = RetryRunningGuard {
            runtime: Arc::clone(&runtime),
            armed: true,
        };
        let mut backoff_ms: u64 = 25;
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
            match reconcile_pending_worker_cleanups_once(&store, &runtime).await {
                Ok(_) => {
                    let mut rt = runtime
                        .write()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    if rt.pending_worker_cleanups.is_empty() {
                        rt.worker_cleanup_retry_running = false;
                        guard.armed = false;
                        return;
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        backoff_ms,
                        "retrying undelivered worker registration SQLite reconciliation"
                    );
                }
            }
            backoff_ms = (backoff_ms.saturating_mul(2)).min(500);
        }
    });
}

fn verify_worker_token_against_hash(
    runtime: &Arc<RwLock<AuthRuntimeInner>>,
    dedicated_hash: Option<&str>,
    provided: Option<&SecretToken>,
) -> Result<(), DomainError> {
    let Some(token) = provided else {
        return Err(DomainError::unauthorized(
            "Worker registration requires a dnx_w_ bearer token.",
        ));
    };
    let raw = token.expose();
    if classify_token(raw) != TokenKind::Worker {
        return Err(DomainError::unauthorized(
            "WS /ws/worker handshake requires a long-lived dnx_w_ token.",
        ));
    }

    let provided_digest = sha256_bytes(raw.as_bytes());
    let provided_hex = encode_hex_lower(&provided_digest);

    if let Some(expected_hex) = dedicated_hash {
        if constant_time_eq_str(&provided_hex, expected_hex) {
            return Ok(());
        }
        return Err(DomainError::unauthorized(
            "Invalid worker-specific registration token.",
        ));
    }

    let cluster_match = {
        let rt = runtime
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        rt.cluster_worker_token_hash
            .is_some_and(|expected| constant_time_eq_digest(&provided_digest, &expected))
    };

    if cluster_match {
        Ok(())
    } else {
        Err(DomainError::unauthorized(
            "Invalid cluster worker registration token.",
        ))
    }
}

fn validate_takeover_ticket_in_runtime(
    runtime: &Arc<RwLock<AuthRuntimeInner>>,
    worker_id: &str,
    ticket: &SecretToken,
    now: DateTime<Utc>,
) -> Result<[u8; 32], DomainError> {
    let raw = ticket.expose();
    if classify_token(raw) != TokenKind::Takeover {
        return Err(DomainError::unauthorized("Invalid takeover ticket format."));
    }
    let digest = sha256_bytes(raw.as_bytes());

    let mut rt = runtime
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    rt.takeover_tickets
        .retain(|_, record| record.expires_at > now);

    let matched = rt.takeover_tickets.iter().find_map(|(&k, record)| {
        (constant_time_eq_digest(&k, &digest)
            && record.worker_id == worker_id
            && record.expires_at > now)
            .then_some(k)
    });

    matched.ok_or_else(|| {
        DomainError::new(
            ErrorCode::ErrWorkerIdConflict,
            "Takeover ticket is invalid, expired, already used, or bound to a different worker.",
        )
    })
}

fn enforce_route_tier(
    actor: ActorContext,
    session_id_hash: Option<String>,
    refreshed_session_cookie: Option<SecretToken>,
    tier: RouteAuthTier,
) -> Result<AuthenticatedRequest, DomainError> {
    match tier {
        RouteAuthTier::Shared => Ok(AuthenticatedRequest {
            actor,
            session_id_hash,
            refreshed_session_cookie,
        }),
        RouteAuthTier::Human => {
            actor.require_human()?;
            Ok(AuthenticatedRequest {
                actor,
                session_id_hash,
                refreshed_session_cookie,
            })
        }
        RouteAuthTier::Admin => {
            actor.require_admin()?;
            Ok(AuthenticatedRequest {
                actor,
                session_id_hash,
                refreshed_session_cookie,
            })
        }
    }
}

fn count_usable_active_admins_tx(
    tx: &Transaction<'_>,
    has_ephemeral_admin: bool,
) -> Result<i64, DomainError> {
    let ephem_flag: i64 = i64::from(has_ephemeral_admin);
    tx.query_row(
        "SELECT COUNT(*) FROM humans
         WHERE role = 'admin'
           AND is_active = 1
           AND (token_hash IS NOT NULL OR (?1 = 1 AND human_id = ?2))",
        params![ephem_flag, DEFAULT_ADMIN_HUMAN_ID],
        |row| row.get(0),
    )
    .map_err(map_sqlite_err)
}

fn query_human_account_tx(
    tx: &Transaction<'_>,
    human_id: &str,
) -> Result<Option<HumanAccountDto>, DomainError> {
    tx.query_row(
        "SELECT human_id, display_name, role, token_hash IS NOT NULL, is_active,
                created_by_human_id, created_at, revoked_at, updated_at
         FROM humans
         WHERE human_id = ?1",
        params![human_id],
        map_human_account_row,
    )
    .optional()
    .map_err(map_sqlite_err)
}

fn map_human_account_row(row: &rusqlite::Row<'_>) -> Result<HumanAccountDto, rusqlite::Error> {
    let role_str: String = row.get(2)?;
    let created_str: String = row.get(6)?;
    let revoked_str: Option<String> = row.get(7)?;
    let updated_str: String = row.get(8)?;

    Ok(HumanAccountDto {
        human_id: row.get(0)?,
        display_name: row.get(1)?,
        role: parse_role(&role_str)?,
        has_persistent_token: row.get::<_, i64>(3)? != 0,
        is_active: row.get::<_, i64>(4)? != 0,
        created_by_human_id: row.get(5)?,
        created_at: parse_utc_ts(&created_str)?,
        revoked_at: match revoked_str {
            Some(ts) => Some(parse_utc_ts(&ts)?),
            None => None,
        },
        updated_at: parse_utc_ts(&updated_str)?,
    })
}

fn role_to_str(role: HumanRole) -> &'static str {
    match role {
        HumanRole::Admin => "admin",
        HumanRole::Member => "member",
    }
}

fn parse_role(raw: &str) -> Result<HumanRole, rusqlite::Error> {
    match raw {
        "admin" => Ok(HumanRole::Admin),
        "member" => Ok(HumanRole::Member),
        _ => Err(rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Text,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid human role",
            )),
        )),
    }
}

fn parse_utc_ts(raw: &str) -> Result<DateTime<Utc>, rusqlite::Error> {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|err| {
            rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(err))
        })
}

fn generate_random_b64url_32() -> String {
    let mut bytes = [0u8; 32];
    OsRng.fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

fn generate_human_token(human_id: &str) -> SecretToken {
    SecretToken::new(format!(
        "{TOKEN_PREFIX_HUMAN}{human_id}_{}",
        generate_random_b64url_32()
    ))
}

fn generate_cluster_worker_token() -> SecretToken {
    SecretToken::new(format!(
        "{TOKEN_PREFIX_WORKER}{}",
        generate_random_b64url_32()
    ))
}

fn generate_worker_specific_token(worker_id: &str) -> SecretToken {
    SecretToken::new(format!(
        "{TOKEN_PREFIX_WORKER}{worker_id}_{}",
        generate_random_b64url_32()
    ))
}

/// Creates a registration token and its digest for an internally provisioned local worker.
#[must_use]
pub fn new_local_worker_credential(worker_id: &str) -> (SecretToken, String) {
    let token = generate_worker_specific_token(worker_id);
    let digest = sha256_hex(token.expose().as_bytes());
    (token, digest)
}

fn generate_connection_token() -> SecretToken {
    SecretToken::new(format!(
        "{TOKEN_PREFIX_CONNECTION}{}",
        generate_random_b64url_32()
    ))
}

fn generate_takeover_ticket() -> SecretToken {
    SecretToken::new(format!(
        "{TOKEN_PREFIX_TAKEOVER}{}",
        generate_random_b64url_32()
    ))
}

fn sha256_bytes(input: &[u8]) -> [u8; 32] {
    let digest = Sha256::digest(input);
    let mut out = [0u8; 32];
    out.copy_from_slice(digest.as_slice());
    out
}

fn sha256_hex(input: &[u8]) -> String {
    encode_hex_lower(&sha256_bytes(input))
}

fn decode_hex_32(hex: &str) -> Result<[u8; 32], DomainError> {
    if hex.len() != 64 {
        return Err(DomainError::new(
            ErrorCode::ErrInternal,
            "Expected 64-char SHA-256 hex digest.",
        ));
    }
    let mut out = [0u8; 32];
    let bytes = hex.as_bytes();
    for i in 0..32 {
        let hi = hex_nibble(bytes[i * 2])?;
        let lo = hex_nibble(bytes[i * 2 + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8, DomainError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        _ => Err(DomainError::new(
            ErrorCode::ErrInternal,
            "Invalid lowercase hex digit in SHA-256 digest.",
        )),
    }
}

fn validate_worker_field(
    raw: &str,
    field_name: &str,
    max_len: usize,
) -> Result<String, DomainError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > max_len {
        return Err(DomainError::validation(format!(
            "{field_name} must be 1..={max_len} bytes."
        )));
    }
    if trimmed.chars().any(char::is_control) {
        return Err(DomainError::validation(format!(
            "{field_name} must not contain control characters."
        )));
    }
    Ok(trimmed.to_owned())
}

/// Loads assigned skills for `worker_id` in priority order, verifying each skill file's SHA-256
/// against SQLite `skills.sha256` and enforcing `MAX_SKILL_BYTES` / `MAX_WORKER_SKILLS_BYTES` (`R1`).
pub(crate) fn load_verified_worker_skills_in_tx(
    conn: &rusqlite::Connection,
    data_dir: &NexusDataDir,
    worker_id: &str,
) -> Result<Vec<SyncedSkillPayload>, DomainError> {
    let mut stmt = conn
        .prepare(
            "SELECT s.slug, s.name, s.sha256
             FROM worker_skills ws
             JOIN skills s ON s.slug = ws.skill_slug
             WHERE ws.worker_id = ?1
             ORDER BY ws.priority ASC, ws.skill_slug ASC",
        )
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map(params![worker_id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .map_err(map_sqlite_err)?;

    let mut out = Vec::new();
    let mut total_bytes = 0usize;
    for row in rows {
        let (slug, name, expected_sha) = row.map_err(map_sqlite_err)?;
        if NexusDataDir::validate_single_segment(&slug, "skill_slug").is_err() {
            tracing::warn!(worker_id = %worker_id, slug = %slug, "skipping skill with invalid slug");
            continue;
        }
        let path = data_dir.skills_dir().join(&slug).join("SKILL.md");
        let bytes = match crate::infra::fs::read_file_non_link_optional(&path) {
            Ok(Some(b)) => b,
            Ok(None) => {
                tracing::warn!(worker_id = %worker_id, slug = %slug, "assigned skill file missing on disk; skipping");
                continue;
            }
            Err(err) => {
                tracing::warn!(worker_id = %worker_id, slug = %slug, error = %err, "failed to safely read assigned skill; skipping");
                continue;
            }
        };
        if bytes.len() > crate::domain::model::MAX_SKILL_BYTES
            || total_bytes.saturating_add(bytes.len())
                > crate::domain::model::MAX_WORKER_SKILLS_BYTES
        {
            tracing::warn!(worker_id = %worker_id, slug = %slug, "assigned skill exceeds size cap; skipping");
            continue;
        }
        let actual_sha = sha256_hex(&bytes);
        if !constant_time_eq_str(&actual_sha, &expected_sha) {
            tracing::warn!(
                worker_id = %worker_id,
                slug = %slug,
                "ERR_SKILL_INTEGRITY_MISMATCH: assigned skill SHA-256 differs from SQLite pin; refusing load"
            );
            continue;
        }
        let Ok(content_md) = String::from_utf8(bytes) else {
            tracing::warn!(worker_id = %worker_id, slug = %slug, "assigned skill is not valid UTF-8; skipping");
            continue;
        };
        total_bytes = total_bytes.saturating_add(content_md.len());
        out.push(SyncedSkillPayload {
            slug,
            name,
            content_md,
            sha256: expected_sha,
        });
    }
    Ok(out)
}

fn map_sqlite_err(err: rusqlite::Error) -> DomainError {
    DomainError::new(
        ErrorCode::ErrInternal,
        format!("SQLite auth operation failed: {err}"),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::{Duration, TimeZone, Utc};
    use nexus_protocol::{
        CreateHumanRequest, ErrorCode, HumanRole, SecretToken, UpdateHumanRequest, new_uuid_v7,
    };
    use rusqlite::params;

    use crate::domain::auth::DEFAULT_ADMIN_HUMAN_ID;
    use crate::domain::model::{ActorContext, HubConfig};
    use crate::infra::fs::{AuthJsonFile, NexusDataDir};
    use crate::infra::store::{HubStore, format_utc_ts};
    use crate::ports::{Clock, FixedClock, RecordingEventPublisher};

    use super::{AuthHeaders, AuthService, RouteAuthTier};

    fn make_service(
        config: HubConfig,
        store: Arc<HubStore>,
        clock: Arc<FixedClock>,
    ) -> AuthService {
        AuthService::new(
            config,
            store,
            clock,
            Arc::new(RecordingEventPublisher::new()),
        )
    }

    async fn seed_test_worker(store: &HubStore, worker_id: &str, now_str: &str) {
        let wid = worker_id.to_owned();
        let ts = now_str.to_owned();
        store
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO workers
                        (worker_id, display_name, mode, adapter_kind, model_id, supports_readonly_plan,
                         host_name, os_arch, worktree_path, status, instance_id, connection_id,
                         conn_epoch, worker_token_hash, active_generation, active_session_handle,
                         context_pct, context_metric_kind, turn_count_in_gen, handoff_requested,
                         last_heartbeat_at, updated_at)
                     VALUES (?1, ?1, 'daemon', 'claude_code', 'claude-sonnet-4-6', 1,
                             'host-a', 'windows/x86_64', '.', 'offline', NULL, NULL,
                             0, NULL, 1, NULL, 0, 'exact', 0, 0, ?2, ?2)",
                    params![wid, ts],
                )
                .map_err(super::map_sqlite_err)?;
                Ok(())
            })
            .await
            .expect("seed worker");
    }

    #[tokio::test]
    async fn up_memory_admin_restart_and_never_restores_rotated_or_revoked_admin() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-auth-up-test-{}", new_uuid_v7()));
        let data_dir = base_tmp.join("nexus");
        let db_path = NexusDataDir::new(&data_dir).db_path();
        let clock = Arc::new(FixedClock::new(
            Utc.with_ymd_and_hms(2026, 11, 28, 10, 0, 0).unwrap(),
        ));

        let up_cfg = HubConfig {
            data_dir: data_dir.clone(),
            auth_enabled: true,
            is_up_mode: true,
            save_tokens: false,
            ..HubConfig::default()
        };

        let store1 = Arc::new(HubStore::open_file(&db_path).expect("open store1"));
        let svc1 = make_service(up_cfg.clone(), Arc::clone(&store1), Arc::clone(&clock));
        let boot1 = svc1.bootstrap().await.expect("boot1");
        let ephem1 = boot1
            .initial_admin_token
            .clone()
            .expect("ephemeral admin token");
        assert!(boot1.admin_token_ephemeral);
        assert!(boot1.initial_worker_token.is_some());

        let auth_json_raw = std::fs::read_to_string(NexusDataDir::new(&data_dir).auth_json_path())
            .expect("read auth.json");
        assert!(auth_json_raw.contains("worker_token_hash"));
        assert!(!auth_json_raw.contains("human"));
        assert!(
            AuthJsonFile::load(&NexusDataDir::new(&data_dir))
                .expect("parse auth.json")
                .is_some()
        );

        let (id1, cookie1) = svc1.login(&ephem1).await.expect("login ephem1");
        assert_eq!(id1.human_id, DEFAULT_ADMIN_HUMAN_ID);
        drop(svc1);
        drop(store1);

        let store2 = Arc::new(HubStore::open_file(&db_path).expect("open store2"));
        let svc2 = make_service(up_cfg.clone(), Arc::clone(&store2), Arc::clone(&clock));
        let boot2 = svc2.bootstrap().await.expect("boot2");
        let ephem2 = boot2
            .initial_admin_token
            .clone()
            .expect("fresh ephemeral admin token");
        assert!(boot2.admin_token_ephemeral);
        assert_ne!(ephem1.expose(), ephem2.expose());
        assert!(boot2.initial_worker_token.is_none());

        assert_eq!(
            svc2.login(&ephem1)
                .await
                .expect_err("old ephemeral rejected")
                .code,
            ErrorCode::ErrUnauthorized
        );
        assert_eq!(
            svc2.authenticate_request(
                &AuthHeaders {
                    session_cookie: Some(SecretToken::new(cookie1)),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Human,
            )
            .await
            .expect_err("old up session invalidated across restart")
            .code,
            ErrorCode::ErrUnauthorized
        );

        let admin_actor = svc2
            .authenticate_request(
                &AuthHeaders {
                    bearer_token: Some(ephem2.clone()),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Admin,
            )
            .await
            .expect("ephem2 admin")
            .actor;
        let alice = svc2
            .create_human(
                &admin_actor,
                CreateHumanRequest {
                    human_id: "alice".to_owned(),
                    display_name: "Alice".to_owned(),
                    role: HumanRole::Admin,
                },
            )
            .await
            .expect("create alice");
        svc2.revoke_human(&admin_actor, DEFAULT_ADMIN_HUMAN_ID)
            .await
            .expect("revoke default admin");
        drop(svc2);
        drop(store2);

        let store3 = Arc::new(HubStore::open_file(&db_path).expect("open store3"));
        let svc3 = make_service(up_cfg, Arc::clone(&store3), Arc::clone(&clock));
        let boot3 = svc3.bootstrap().await.expect("boot3");
        assert!(boot3.initial_admin_token.is_none());
        assert!(!boot3.admin_token_ephemeral);

        let alice_auth = svc3
            .authenticate_request(
                &AuthHeaders {
                    bearer_token: Some(alice.token),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Admin,
            )
            .await
            .expect("alice persistent admin works");
        assert_eq!(
            alice_auth.actor.human_identity().expect("human").human_id,
            "alice"
        );

        drop(svc3);
        drop(store3);
        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[tokio::test]
    async fn up_to_persistent_transition_and_local_reset_admin_token_recovery_flow() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-auth-recover-{}", new_uuid_v7()));
        let data_dir = base_tmp.join("nexus");
        let db_path = NexusDataDir::new(&data_dir).db_path();
        let clock = Arc::new(FixedClock::new(
            Utc.with_ymd_and_hms(2026, 11, 28, 11, 0, 0).unwrap(),
        ));

        let up_cfg = HubConfig {
            data_dir: data_dir.clone(),
            auth_enabled: true,
            is_up_mode: true,
            save_tokens: false,
            ..HubConfig::default()
        };
        let store1 = Arc::new(HubStore::open_file(&db_path).expect("open store1"));
        let svc1 = make_service(up_cfg, Arc::clone(&store1), Arc::clone(&clock));
        let boot1 = svc1.bootstrap().await.expect("boot1");
        let ephem_admin = boot1.initial_admin_token.expect("ephemeral admin");
        let admin_actor = svc1
            .authenticate_request(
                &AuthHeaders {
                    bearer_token: Some(ephem_admin),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Admin,
            )
            .await
            .expect("admin actor")
            .actor;
        let bob = svc1
            .create_human(
                &admin_actor,
                CreateHumanRequest {
                    human_id: "bob".to_owned(),
                    display_name: "Bob".to_owned(),
                    role: HumanRole::Member,
                },
            )
            .await
            .expect("create bob");
        drop(svc1);
        drop(store1);

        let hub_cfg = HubConfig {
            data_dir: data_dir.clone(),
            auth_enabled: true,
            is_up_mode: false,
            save_tokens: true,
            ..HubConfig::default()
        };
        let store2 = Arc::new(HubStore::open_file(&db_path).expect("open store2"));
        let svc2 = make_service(hub_cfg.clone(), Arc::clone(&store2), Arc::clone(&clock));
        let boot2 = svc2.bootstrap().await.expect("boot2 auto-persist");
        assert!(boot2.admin_auto_persisted_from_up);
        assert!(!boot2.admin_token_ephemeral);
        let lost_token = boot2
            .initial_admin_token
            .expect("auto-persisted token returned once");
        drop(svc2);
        drop(store2);

        let store3 = Arc::new(HubStore::open_file(&db_path).expect("open store3"));
        let svc3 = make_service(hub_cfg.clone(), Arc::clone(&store3), Arc::clone(&clock));
        let boot3 = svc3.bootstrap().await.expect("boot3 case C.1");
        assert!(boot3.initial_admin_token.is_none());
        assert!(
            svc3.authenticate_request(
                &AuthHeaders {
                    bearer_token: Some(bob.token.clone()),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Human,
            )
            .await
            .is_ok()
        );
        drop(svc3);
        drop(store3);

        let store4 = Arc::new(HubStore::open_file(&db_path).expect("open store4"));
        let recovered =
            AuthService::reset_admin_token_local(&store4, clock.as_ref(), DEFAULT_ADMIN_HUMAN_ID)
                .await
                .expect("local reset-admin-token");
        assert_ne!(recovered.token.expose(), lost_token.expose());

        assert_eq!(
            AuthService::reset_admin_token_local(&store4, clock.as_ref(), "bob")
                .await
                .expect_err("non-admin reset refused")
                .code,
            ErrorCode::ErrValidation
        );

        let svc4 = make_service(hub_cfg.clone(), Arc::clone(&store4), Arc::clone(&clock));
        svc4.bootstrap().await.expect("boot4");
        assert_eq!(
            svc4.login(&lost_token)
                .await
                .expect_err("lost token invalidated")
                .code,
            ErrorCode::ErrUnauthorized
        );
        assert!(svc4.login(&recovered.token).await.is_ok());

        let now_str = format_utc_ts(clock.now_utc());
        store4
            .write(move |tx| {
                tx.execute(
                    "UPDATE humans SET is_active = 0, token_hash = NULL, revoked_at = ?1 WHERE human_id = 'admin'",
                    params![now_str],
                )
                .map_err(super::map_sqlite_err)?;
                Ok(())
            })
            .await
            .expect("revoke admin in db");

        let boot_fail = svc4
            .bootstrap()
            .await
            .expect_err("zero active admins must refuse persistent startup");
        assert_eq!(
            boot_fail.details.get("reason").and_then(|v| v.as_str()),
            Some("ERR_NO_ACTIVE_ADMIN_CREDENTIAL")
        );

        let revoked_err =
            AuthService::reset_admin_token_local(&store4, clock.as_ref(), DEFAULT_ADMIN_HUMAN_ID)
                .await
                .expect_err("revoked admin must NEVER be reactivated");
        assert_eq!(
            revoked_err.details.get("reason").and_then(|v| v.as_str()),
            Some("ERR_ACCOUNT_REVOKED")
        );

        let emergency = AuthService::create_emergency_admin_local(
            &store4,
            clock.as_ref(),
            "recovery-admin",
            Some("Recovery Admin"),
        )
        .await
        .expect("create emergency admin");
        assert_eq!(emergency.human.human_id, "recovery-admin");
        assert_eq!(emergency.human.role, HumanRole::Admin);

        svc4.bootstrap()
            .await
            .expect("boot succeeds after emergency admin");
        let emergency_actor = svc4
            .authenticate_request(
                &AuthHeaders {
                    bearer_token: Some(emergency.token),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Admin,
            )
            .await
            .expect("emergency admin auth")
            .actor;
        let all_humans = svc4
            .list_humans(&emergency_actor)
            .await
            .expect("list humans");
        let orig_admin = all_humans
            .iter()
            .find(|h| h.human_id == DEFAULT_ADMIN_HUMAN_ID)
            .expect("original admin row preserved");
        assert!(!orig_admin.is_active);

        drop(svc4);
        drop(store4);
        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[tokio::test]
    async fn revoke_rotate_expiry_and_concurrent_login_ws_registration_remain_atomic() {
        let clock = Arc::new(FixedClock::new(
            Utc.with_ymd_and_hms(2026, 11, 28, 12, 0, 0).unwrap(),
        ));
        let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
        let svc = make_service(
            HubConfig {
                is_up_mode: false,
                save_tokens: true,
                ..HubConfig::default()
            },
            Arc::clone(&store),
            Arc::clone(&clock),
        );
        let boot = svc.bootstrap().await.expect("bootstrap");
        let admin_token = boot.initial_admin_token.expect("admin token");
        let admin_actor = svc
            .authenticate_request(
                &AuthHeaders {
                    bearer_token: Some(admin_token),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Admin,
            )
            .await
            .expect("admin auth")
            .actor;

        assert_eq!(
            svc.update_human(
                &admin_actor,
                DEFAULT_ADMIN_HUMAN_ID,
                UpdateHumanRequest {
                    display_name: None,
                    role: Some(HumanRole::Member),
                },
            )
            .await
            .expect_err("cannot demote last admin")
            .code,
            ErrorCode::ErrLastAdminProtected
        );
        assert_eq!(
            svc.revoke_human(&admin_actor, DEFAULT_ADMIN_HUMAN_ID)
                .await
                .expect_err("cannot revoke last admin")
                .code,
            ErrorCode::ErrLastAdminProtected
        );

        let alice = svc
            .create_human(
                &admin_actor,
                CreateHumanRequest {
                    human_id: "alice".to_owned(),
                    display_name: "Alice".to_owned(),
                    role: HumanRole::Member,
                },
            )
            .await
            .expect("create alice");
        let (_alice_id, alice_cookie) = svc.login(&alice.token).await.expect("alice login");

        // 1. Validated WS registration succeeds for active cookie, rejects forged/expired cookie.
        let alice_ws = svc
            .register_human_ws(
                &AuthHeaders {
                    session_cookie: Some(SecretToken::new(alice_cookie.clone())),
                    ..AuthHeaders::default()
                },
                Some("general".to_owned()),
            )
            .await
            .expect("register alice ws");
        assert!(!alice_ws.cancel_token.is_cancelled());
        assert_eq!(svc.online_humans().len(), 1);

        // 2. Concurrent login + rotate-token (`REQ-022 R2`): whichever commits second wins;
        //    the old token NEVER leaves behind a valid session after rotation!
        let (login_res, rotate_res) = tokio::join!(
            svc.login(&alice.token),
            svc.rotate_human_token(&admin_actor, "alice")
        );
        let rotated = rotate_res.expect("rotate alice");
        assert!(alice_ws.cancel_token.is_cancelled());
        if let Ok((_, raced_cookie)) = login_res {
            assert_eq!(
                svc.authenticate_request(
                    &AuthHeaders {
                        session_cookie: Some(SecretToken::new(raced_cookie)),
                        ..AuthHeaders::default()
                    },
                    RouteAuthTier::Human,
                )
                .await
                .expect_err("session from pre-rotation login must be deleted by rotation")
                .code,
                ErrorCode::ErrUnauthorized
            );
        }
        // Registering WS with pre-rotation cookie MUST fail (`REQ-022 R2`).
        assert_eq!(
            svc.register_human_ws(
                &AuthHeaders {
                    session_cookie: Some(SecretToken::new(alice_cookie)),
                    ..AuthHeaders::default()
                },
                None,
            )
            .await
            .expect_err("stale cookie cannot register WS")
            .code,
            ErrorCode::ErrUnauthorized
        );

        // 3. Session expiry terminates active WS (`REQ-022 R2`).
        let (_alice_id2, alice_cookie2) = svc
            .login(&rotated.token)
            .await
            .expect("login with rotated token");
        let alice_ws2 = svc
            .register_human_ws(
                &AuthHeaders {
                    session_cookie: Some(SecretToken::new(alice_cookie2)),
                    ..AuthHeaders::default()
                },
                None,
            )
            .await
            .expect("register alice ws2");
        assert!(!alice_ws2.cancel_token.is_cancelled());
        clock.advance(Duration::days(8));
        assert!(svc.online_humans().is_empty());
        assert!(
            alice_ws2.cancel_token.is_cancelled(),
            "expired session WS must be cancelled"
        );

        // 4. Caller-cancelled revoke still finishes post-commit WS disconnection (`REQ-022 R2`).
        let (_alice_id3, alice_cookie3) =
            svc.login(&rotated.token).await.expect("login after expiry");
        let alice_ws3 = svc
            .register_human_ws(
                &AuthHeaders {
                    session_cookie: Some(SecretToken::new(alice_cookie3)),
                    ..AuthHeaders::default()
                },
                None,
            )
            .await
            .expect("register alice ws3");
        let revoke_handle = tokio::spawn({
            let svc_clone = svc.clone();
            let admin_clone = admin_actor.clone();
            async move { svc_clone.revoke_human(&admin_clone, "alice").await }
        });
        tokio::task::yield_now().await;
        revoke_handle.abort();
        // Flush writer queue by performing a subsequent read/write and verify either revoke
        // did not run yet OR both DB and WS were revoked together.
        let _ = svc.list_humans(&admin_actor).await;
        let humans = svc.list_humans(&admin_actor).await.expect("list");
        let alice_row = humans
            .iter()
            .find(|h| h.human_id == "alice")
            .expect("alice");
        if !alice_row.is_active {
            assert!(
                alice_ws3.cancel_token.is_cancelled(),
                "if revoke committed despite caller abort, post_commit MUST have cancelled WS"
            );
        } else {
            svc.revoke_human(&admin_actor, "alice")
                .await
                .expect("revoke alice");
            assert!(alice_ws3.cancel_token.is_cancelled());
        }
    }

    #[tokio::test]
    async fn managed_worker_token_is_bound_to_one_id_and_retired_on_stop() {
        let clock = Arc::new(FixedClock::new(Utc::now()));
        let store = Arc::new(HubStore::in_memory().expect("store"));
        let svc = make_service(
            HubConfig {
                save_tokens: true,
                ..HubConfig::default()
            },
            Arc::clone(&store),
            Arc::clone(&clock),
        );
        let boot = svc.bootstrap().await.expect("bootstrap");
        let cluster = boot.initial_worker_token.expect("cluster credential");
        let admin = svc
            .authenticate_request(
                &AuthHeaders {
                    bearer_token: boot.initial_admin_token,
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Admin,
            )
            .await
            .expect("admin")
            .actor;
        seed_test_worker(&store, "managed", &format_utc_ts(clock.now_utc())).await;
        let (token, digest) = super::new_local_worker_credential("managed");
        let stored = digest.clone();
        store.write(move |tx| {
            tx.execute("UPDATE workers SET worker_token_hash = ?1 WHERE worker_id = 'managed'", [stored]).map_err(super::map_sqlite_err)?;
            tx.execute("INSERT INTO llm_profiles (worker_id, display_name, base_url, model_id, context_window_tokens, requires_api_key, verified_at, created_by, updated_by)
                VALUES ('managed', 'Managed', 'http://localhost/v1', 'model', 8192, 0, 'now', 'admin', 'admin')", []).map_err(super::map_sqlite_err)?;
            Ok(())
        }).await.expect("reserve");
        svc.verify_worker_handshake_token("managed", Some(&token))
            .await
            .expect("dedicated token");
        assert!(
            svc.verify_worker_handshake_token("other", Some(&token))
                .await
                .is_err()
        );
        assert!(
            svc.verify_worker_handshake_token("managed", Some(&cluster))
                .await
                .is_err()
        );
        svc.revoke_local_worker_credential(&admin, "managed", digest)
            .await
            .expect("retire");
        for rejected in [&token, &cluster] {
            assert!(
                svc.verify_worker_handshake_token("managed", Some(rejected))
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn worker_dnx_w_vs_dnx_c_conflict_takeover_kick_and_concurrent_epoch_consistency() {
        let clock = Arc::new(FixedClock::new(
            Utc.with_ymd_and_hms(2026, 11, 28, 13, 0, 0).unwrap(),
        ));
        let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
        let svc = make_service(
            HubConfig {
                is_up_mode: false,
                save_tokens: true,
                ..HubConfig::default()
            },
            Arc::clone(&store),
            Arc::clone(&clock),
        );
        let boot = svc.bootstrap().await.expect("bootstrap");
        let admin_token = boot.initial_admin_token.expect("admin token");
        let cluster_worker_token = boot.initial_worker_token.expect("cluster worker token");
        let admin_actor = svc
            .authenticate_request(
                &AuthHeaders {
                    bearer_token: Some(admin_token),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Admin,
            )
            .await
            .expect("admin actor")
            .actor;

        seed_test_worker(&store, "claude-desk", &format_utc_ts(clock.now_utc())).await;

        assert_eq!(
            svc.authenticate_request(
                &AuthHeaders {
                    bearer_token: Some(cluster_worker_token.clone()),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Shared,
            )
            .await
            .expect_err("dnx_w_ rejected on shared REST")
            .code,
            ErrorCode::ErrConnectionTokenRequired
        );
        assert_eq!(
            svc.authenticate_request(
                &AuthHeaders {
                    bearer_token: Some(cluster_worker_token.clone()),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Admin,
            )
            .await
            .expect_err("dnx_w_ rejected on admin REST")
            .code,
            ErrorCode::ErrHumanPrivilegeRequired
        );

        let grant1 = svc
            .establish_worker_session("claude-desk", "inst-1", Some(&cluster_worker_token), None)
            .await
            .expect("worker session 1");
        assert_eq!(grant1.conn_epoch, 1);

        let worker_auth = svc
            .authenticate_request(
                &AuthHeaders {
                    bearer_token: Some(grant1.conn_token.clone()),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Shared,
            )
            .await
            .expect("dnx_c_ allowed on shared REST");
        assert_eq!(
            worker_auth.actor,
            ActorContext::Worker {
                worker_id: "claude-desk".to_owned(),
                connection_id: grant1.connection_id.clone(),
                conn_epoch: 1,
            }
        );

        // Concurrent same-instance reconnect + kick (`REQ-022 R1`): final DB committed epoch MUST
        // strictly match whichever connection token is accepted!
        let (reconn_res, kick_res) = tokio::join!(
            svc.establish_worker_session(
                "claude-desk",
                "inst-1",
                Some(&cluster_worker_token),
                None
            ),
            svc.kick_worker(&admin_actor, "claude-desk")
        );
        let grant_reconn = reconn_res.expect("reconnect succeeds");
        let kicked = kick_res.expect("kick succeeds");
        assert!(grant1.cancel_token.is_cancelled());

        let (db_status, db_cid, db_epoch): (String, Option<String>, i64) = store
            .read(|conn| {
                conn.query_row(
                    "SELECT status, connection_id, conn_epoch FROM workers WHERE worker_id = 'claude-desk'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(super::map_sqlite_err)
            })
            .await
            .expect("query committed worker");

        if u64::try_from(db_epoch).unwrap_or(0) == kicked.conn_epoch {
            // Kick committed AFTER reconnect -> reconnect token MUST be stale and cancelled!
            assert_eq!(db_status, "offline");
            assert!(db_cid.is_none());
            assert!(grant_reconn.cancel_token.is_cancelled());
            assert_eq!(
                svc.authenticate_request(
                    &AuthHeaders {
                        bearer_token: Some(grant_reconn.conn_token.clone()),
                        ..AuthHeaders::default()
                    },
                    RouteAuthTier::Shared,
                )
                .await
                .expect_err("kicked token must be stale")
                .code,
                ErrorCode::ErrStaleConnection
            );
        } else {
            // Reconnect committed AFTER kick -> reconnect token MUST authenticate with exact DB epoch!
            assert_eq!(db_status, "idle");
            assert_eq!(db_cid.as_deref(), Some(grant_reconn.connection_id.as_str()));
            assert!(!grant_reconn.cancel_token.is_cancelled());
            let verified = svc
                .authenticate_request(
                    &AuthHeaders {
                        bearer_token: Some(grant_reconn.conn_token.clone()),
                        ..AuthHeaders::default()
                    },
                    RouteAuthTier::Shared,
                )
                .await
                .expect("post-kick reconnect token must be valid");
            assert_eq!(
                verified.actor,
                ActorContext::Worker {
                    worker_id: "claude-desk".to_owned(),
                    connection_id: grant_reconn.connection_id.clone(),
                    conn_epoch: grant_reconn.conn_epoch,
                }
            );
        }

        // Re-establish clean session and test conflict + takeover + worker-specific token rotation.
        let _ = svc.kick_worker(&admin_actor, "claude-desk").await;
        let active_grant = svc
            .establish_worker_session("claude-desk", "inst-A", Some(&cluster_worker_token), None)
            .await
            .expect("active session");
        assert_eq!(
            svc.establish_worker_session(
                "claude-desk",
                "inst-B",
                Some(&cluster_worker_token),
                None
            )
            .await
            .expect_err("duplicate active worker rejected")
            .code,
            ErrorCode::ErrWorkerIdConflict
        );

        let expired_ticket = svc
            .issue_takeover_ticket(&admin_actor, "claude-desk")
            .await
            .expect("ticket 1");
        clock.advance(Duration::seconds(61));
        assert_eq!(
            svc.establish_worker_session(
                "claude-desk",
                "inst-B",
                Some(&cluster_worker_token),
                Some(&expired_ticket.ticket),
            )
            .await
            .expect_err("expired takeover ticket rejected")
            .code,
            ErrorCode::ErrWorkerIdConflict
        );

        let ticket2 = svc
            .issue_takeover_ticket(&admin_actor, "claude-desk")
            .await
            .expect("ticket 2");
        let taken_over = svc
            .establish_worker_session(
                "claude-desk",
                "inst-B",
                Some(&cluster_worker_token),
                Some(&ticket2.ticket),
            )
            .await
            .expect("takeover succeeds");
        assert!(active_grant.cancel_token.is_cancelled());

        assert_eq!(
            svc.establish_worker_session(
                "claude-desk",
                "inst-C",
                Some(&cluster_worker_token),
                Some(&ticket2.ticket),
            )
            .await
            .expect_err("single-use ticket cannot be reused")
            .code,
            ErrorCode::ErrWorkerIdConflict
        );

        // Rotate dedicated worker token -> immediately kicks `taken_over` and blocks cluster token.
        let dedicated = svc
            .issue_worker_token(&admin_actor, "claude-desk")
            .await
            .expect("issue dedicated worker token");
        assert!(taken_over.cancel_token.is_cancelled());
        assert_eq!(
            svc.authenticate_request(
                &AuthHeaders {
                    bearer_token: Some(taken_over.conn_token),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Shared,
            )
            .await
            .expect_err("kicked dnx_c_ is stale")
            .code,
            ErrorCode::ErrStaleConnection
        );
        assert_eq!(
            svc.establish_worker_session(
                "claude-desk",
                "inst-D",
                Some(&cluster_worker_token),
                None
            )
            .await
            .expect_err("cluster token cannot bypass dedicated worker token")
            .code,
            ErrorCode::ErrUnauthorized
        );
        let dedicated_grant = svc
            .establish_worker_session("claude-desk", "inst-D", Some(&dedicated.token), None)
            .await
            .expect("dedicated worker token establishes session");
        svc.disconnect_worker_session(&dedicated_grant.connection_id)
            .await
            .expect("disconnect worker session");
        assert_eq!(
            svc.authenticate_request(
                &AuthHeaders {
                    bearer_token: Some(dedicated_grant.conn_token),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Shared,
            )
            .await
            .expect_err("disconnected dnx_c_ is stale")
            .code,
            ErrorCode::ErrStaleConnection
        );
    }

    #[tokio::test]
    async fn sliding_session_expiry_and_no_auth_to_auth_transition_are_enforced() {
        let clock = Arc::new(FixedClock::new(
            Utc.with_ymd_and_hms(2026, 11, 28, 17, 0, 0).unwrap(),
        ));
        let store = Arc::new(HubStore::in_memory().expect("in-memory store"));

        let no_auth_svc = make_service(
            HubConfig {
                auth_enabled: false,
                ..HubConfig::default()
            },
            Arc::clone(&store),
            Arc::clone(&clock),
        );
        no_auth_svc.bootstrap().await.expect("bootstrap no-auth");
        let (_local_id, no_auth_cookie) = no_auth_svc
            .create_no_auth_session(
                &nexus_protocol::NoAuthSessionRequest {
                    display_name: Some("Dev".to_owned()),
                },
                &AuthHeaders {
                    sec_fetch_site: Some("same-origin".to_owned()),
                    ..AuthHeaders::default()
                },
            )
            .await
            .expect("create no-auth session");

        let auth_svc = make_service(
            HubConfig {
                auth_enabled: true,
                is_up_mode: false,
                save_tokens: true,
                ..HubConfig::default()
            },
            Arc::clone(&store),
            Arc::clone(&clock),
        );
        let boot = auth_svc
            .bootstrap()
            .await
            .expect("bootstrap auth mode after no-auth");
        let admin_token = boot
            .initial_admin_token
            .expect("real admin seeded even when local-admin row existed");
        assert_eq!(
            auth_svc
                .authenticate_request(
                    &AuthHeaders {
                        session_cookie: Some(SecretToken::new(no_auth_cookie)),
                        ..AuthHeaders::default()
                    },
                    RouteAuthTier::Human,
                )
                .await
                .expect_err("no-auth session invalidated after auth enabled")
                .code,
            ErrorCode::ErrUnauthorized
        );

        let (_id, cookie) = auth_svc.login(&admin_token).await.expect("admin login");
        let ws_reg = auth_svc
            .register_human_ws(
                &AuthHeaders {
                    session_cookie: Some(SecretToken::new(cookie.clone())),
                    ..AuthHeaders::default()
                },
                None,
            )
            .await
            .expect("register ws");
        clock.advance(Duration::days(6));
        let slid_auth = auth_svc
            .authenticate_request(
                &AuthHeaders {
                    session_cookie: Some(SecretToken::new(cookie.clone())),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Human,
            )
            .await
            .expect("session valid at day 6 and slides expiration");
        assert!(
            slid_auth.refreshed_session_cookie.is_some(),
            "sliding session must signal HTTP cookie refresh (REQ-022 R6)"
        );

        clock.advance(Duration::days(2));
        // WS expiry was also extended by the sliding refresh!
        assert!(!ws_reg.cancel_token.is_cancelled());
        assert_eq!(auth_svc.online_humans().len(), 1);
        auth_svc
            .authenticate_request(
                &AuthHeaders {
                    session_cookie: Some(SecretToken::new(cookie.clone())),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Human,
            )
            .await
            .expect("slid session still valid 8 days after initial login");

        clock.advance(Duration::days(8));
        assert_eq!(
            auth_svc
                .authenticate_request(
                    &AuthHeaders {
                        session_cookie: Some(SecretToken::new(cookie)),
                        ..AuthHeaders::default()
                    },
                    RouteAuthTier::Human,
                )
                .await
                .expect_err("idle session must expire after 7 days")
                .code,
            ErrorCode::ErrUnauthorized
        );
        assert!(auth_svc.online_humans().is_empty());
        assert!(ws_reg.cancel_token.is_cancelled());
    }

    #[tokio::test]
    async fn cancelled_worker_and_human_ws_registrations_clean_up_undelivered_state() {
        let clock = Arc::new(FixedClock::new(
            Utc.with_ymd_and_hms(2026, 11, 28, 18, 0, 0).unwrap(),
        ));
        let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
        let svc = make_service(
            HubConfig {
                auth_enabled: true,
                is_up_mode: false,
                save_tokens: true,
                ..HubConfig::default()
            },
            Arc::clone(&store),
            Arc::clone(&clock),
        );
        let boot = svc.bootstrap().await.expect("bootstrap");
        let admin_token = boot.initial_admin_token.expect("admin token");
        let worker_token = boot.initial_worker_token.expect("worker token");

        // Seed a worker row.
        seed_test_worker(&store, "w-cancel", &format_utc_ts(clock.now_utc())).await;

        // 1. Pre-transaction cancellation while writer thread is busy: ZERO DB mutation & ZERO
        //    disturbance to existing state (`REQ-023 R1`).
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let store_block = Arc::clone(&store);
        let blocker = tokio::spawn(async move {
            store_block
                .write(move |_tx| {
                    let _ = entered_tx.send(());
                    let _ = release_rx.recv();
                    Ok(())
                })
                .await
                .expect("blocker write");
        });
        entered_rx.await.expect("writer entered blocker tx");

        let svc_pre = svc.clone();
        let wt_pre = worker_token.clone();
        let pre_cancel_task = tokio::spawn(async move {
            let _ = svc_pre
                .establish_worker_session("w-cancel", "inst-pre", Some(&wt_pre), None)
                .await;
        });
        // Give the spawned task time to enqueue its writer job behind the blocker.
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        pre_cancel_task.abort();
        let _ = pre_cancel_task.await;

        let _ = release_tx.send(());
        blocker.await.expect("blocker finished");

        // Drain the writer queue with a barrier write to ensure the skipped job has been processed.
        store.write(|_| Ok(())).await.expect("drain writer");
        let (status_after_pre, cid_after_pre, epoch_after_pre): (String, Option<String>, i64) =
            store
                .read(|conn| {
                    conn.query_row(
                        "SELECT status, connection_id, conn_epoch FROM workers WHERE worker_id = 'w-cancel'",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .map_err(super::map_sqlite_err)
                })
                .await
                .expect("query worker after pre-cancel");
        assert_eq!(status_after_pre, "offline");
        assert!(cid_after_pre.is_none());
        assert_eq!(
            epoch_after_pre, 0,
            "pre-tx cancelled job must not mutate DB"
        );

        // 2. Post-commit, pre-delivery cancellation for `establish_worker_session`:
        //    SQLite commits & post_commit runs, then caller drops before receiving ownership ->
        //    `on_undelivered` immediately clears DB `status='offline'`, `connection_id=NULL` and
        //    revokes the undelivered `dnx_c_` so another instance can connect cleanly (`REQ-023 R1`).
        let (committed_tx, committed_rx) = tokio::sync::oneshot::channel::<()>();
        let (dropped_tx, dropped_rx) = std::sync::mpsc::channel::<()>();
        store.set_before_cancellable_send_hook(move || {
            let _ = committed_tx.send(());
            let _ = dropped_rx.recv();
        });

        let svc_post = svc.clone();
        let wt_post = worker_token.clone();
        let post_cancel_task = tokio::spawn(async move {
            let _ = svc_post
                .establish_worker_session("w-cancel", "inst-aborted", Some(&wt_post), None)
                .await;
        });
        committed_rx
            .await
            .expect("worker registration committed before send hook");
        post_cancel_task.abort();
        let _ = post_cancel_task.await;
        let _ = dropped_tx.send(());

        // Drain writer queue so `on_undelivered` has completed synchronously.
        store.write(|_| Ok(())).await.expect("drain writer");

        let (status_after_post, cid_after_post, epoch_after_post): (String, Option<String>, i64) =
            store
                .read(|conn| {
                    conn.query_row(
                        "SELECT status, connection_id, conn_epoch FROM workers WHERE worker_id = 'w-cancel'",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .map_err(super::map_sqlite_err)
                })
                .await
                .expect("query worker after post-commit cancel");
        assert_eq!(status_after_post, "offline");
        assert!(
            cid_after_post.is_none(),
            "undelivered worker registration must clear connection_id"
        );
        assert_eq!(epoch_after_post, 1);
        {
            let rt = svc.runtime.read().expect("runtime read");
            assert!(
                rt.active_worker_conns.is_empty(),
                "undelivered dnx_c_ must not remain active in memory"
            );
            assert!(rt.worker_committed_sessions.is_empty());
        }
        // A different worker instance can now connect immediately without `ERR_WORKER_ID_CONFLICT`!
        let live_grant = svc
            .establish_worker_session("w-cancel", "inst-live", Some(&worker_token), None)
            .await
            .expect("subsequent live worker session succeeds without conflict");
        assert_eq!(live_grant.conn_epoch, 2);

        // 3. Post-commit, pre-delivery cancellation for `register_human_ws`:
        //    no phantom Human presence entry remains after caller cancellation (`REQ-023 R1`).
        let (_id, cookie) = svc.login(&admin_token).await.expect("admin login");
        let (ws_committed_tx, ws_committed_rx) = tokio::sync::oneshot::channel::<()>();
        let (ws_dropped_tx, ws_dropped_rx) = std::sync::mpsc::channel::<()>();
        store.set_before_cancellable_send_hook(move || {
            let _ = ws_committed_tx.send(());
            let _ = ws_dropped_rx.recv();
        });

        let svc_ws = svc.clone();
        let cookie_ws = cookie.clone();
        let ws_cancel_task = tokio::spawn(async move {
            let _ = svc_ws
                .register_human_ws(
                    &AuthHeaders {
                        session_cookie: Some(SecretToken::new(cookie_ws)),
                        ..AuthHeaders::default()
                    },
                    None,
                )
                .await;
        });
        ws_committed_rx
            .await
            .expect("human ws committed before send hook");
        ws_cancel_task.abort();
        let _ = ws_cancel_task.await;
        let _ = ws_dropped_tx.send(());

        store.write(|_| Ok(())).await.expect("drain writer");
        assert!(
            svc.online_humans().is_empty(),
            "cancelled register_human_ws must not leave phantom presence entry"
        );
    }

    #[tokio::test]
    async fn idle_human_ws_expires_automatically_without_polling_and_tracks_sliding_extension() {
        let clock: Arc<dyn Clock> = Arc::new(crate::ports::SystemClock);
        let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
        let svc = AuthService::new(
            HubConfig {
                auth_enabled: true,
                is_up_mode: false,
                save_tokens: true,
                ..HubConfig::default()
            },
            Arc::clone(&store),
            Arc::clone(&clock),
            Arc::new(RecordingEventPublisher::default()),
        );
        let boot = svc.bootstrap().await.expect("bootstrap");
        let admin_token = boot.initial_admin_token.expect("admin token");

        // 1. Idle session WS expires automatically at `expires_at` with ZERO calls to
        //    `online_humans()`, `sweep_expired_human_ws()`, or any HTTP/WS request (`REQ-023 R2`).
        let (_id, idle_cookie) = svc.login(&admin_token).await.expect("login 1");
        let idle_sid_hash = super::sha256_hex(idle_cookie.as_bytes());
        let short_exp = format_utc_ts(clock.now_utc() + Duration::milliseconds(200));
        store
            .write(move |tx| {
                tx.execute(
                    "UPDATE human_sessions SET expires_at = ?1 WHERE session_id = ?2",
                    params![short_exp, idle_sid_hash],
                )
                .map_err(super::map_sqlite_err)?;
                Ok(())
            })
            .await
            .expect("shorten idle session expiry");

        let idle_ws = svc
            .register_human_ws(
                &AuthHeaders {
                    session_cookie: Some(SecretToken::new(idle_cookie)),
                    ..AuthHeaders::default()
                },
                None,
            )
            .await
            .expect("register idle ws");

        // Wait for watcher to cancel automatically with ZERO polling calls.
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            idle_ws.cancel_token.cancelled(),
        )
        .await
        .expect("idle WS cancel_token must fire automatically on expiry without polling");
        {
            let rt = svc.runtime.read().expect("runtime read");
            assert!(
                !rt.human_ws_conns.contains_key(&idle_ws.ws_conn_id),
                "watcher must remove expired WS from runtime map automatically"
            );
        }

        // 2. Sliding session refresh reschedules the watcher past the original deadline,
        //    then automatically disconnects at the NEW deadline (`REQ-023 R2`).
        let (_id2, sliding_cookie) = svc.login(&admin_token).await.expect("login 2");
        let sliding_sid_hash = super::sha256_hex(sliding_cookie.as_bytes());
        let sliding_sid_for_update = sliding_sid_hash.clone();
        let now = clock.now_utc();
        let old_last_seen = format_utc_ts(now - Duration::hours(2));
        let soon_exp = format_utc_ts(now + Duration::milliseconds(400));
        store
            .write(move |tx| {
                tx.execute(
                    "UPDATE human_sessions
                     SET last_seen_at = ?1, expires_at = ?2
                     WHERE session_id = ?3",
                    params![old_last_seen, soon_exp, sliding_sid_for_update],
                )
                .map_err(super::map_sqlite_err)?;
                Ok(())
            })
            .await
            .expect("stage near-expiry slidable session");

        let sliding_ws = svc
            .register_human_ws(
                &AuthHeaders {
                    session_cookie: Some(SecretToken::new(sliding_cookie.clone())),
                    ..AuthHeaders::default()
                },
                None,
            )
            .await
            .expect("register sliding ws");

        // Trigger a sliding refresh BEFORE the original 400ms deadline elapses -> extends to +7d.
        let auth_res = svc
            .authenticate_request(
                &AuthHeaders {
                    session_cookie: Some(SecretToken::new(sliding_cookie)),
                    ..AuthHeaders::default()
                },
                RouteAuthTier::Human,
            )
            .await
            .expect("sliding refresh succeeds");
        assert!(auth_res.refreshed_session_cookie.is_some());

        // Sleep past the original 400ms deadline -> watcher MUST NOT fire!
        tokio::time::sleep(std::time::Duration::from_millis(550)).await;
        assert!(
            !sliding_ws.cancel_token.is_cancelled(),
            "slid session WS must survive past original deadline"
        );

        // Push a new near-term deadline through the same `extend_session_ws_expiry` watch path
        // and confirm the watcher fires automatically at the rescheduled deadline with ZERO polling.
        {
            let mut rt = svc.runtime.write().expect("runtime write");
            rt.extend_session_ws_expiry(
                &sliding_sid_hash,
                clock.now_utc() + Duration::milliseconds(150),
            );
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            sliding_ws.cancel_token.cancelled(),
        )
        .await
        .expect("rescheduled WS must expire automatically at extended deadline without polling");
    }

    #[tokio::test]
    async fn worker_cleanup_recovers_from_transient_sqlite_error_without_touching_new_generation_and_enforces_takeover_semantics()
     {
        let clock: Arc<dyn Clock> = Arc::new(crate::ports::SystemClock);
        let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
        let svc = AuthService::new(
            HubConfig {
                auth_enabled: true,
                is_up_mode: false,
                save_tokens: true,
                ..HubConfig::default()
            },
            Arc::clone(&store),
            Arc::clone(&clock),
            Arc::new(RecordingEventPublisher::default()),
        );
        let boot = svc.bootstrap().await.expect("bootstrap");
        let admin_token = boot.initial_admin_token.expect("admin token");
        let worker_token = boot.initial_worker_token.expect("worker token");
        let admin_actor = ActorContext::Human {
            human_id: "admin".to_owned(),
            display_name: "Admin".to_owned(),
            role: HumanRole::Admin,
        };

        seed_test_worker(&store, "w-recover", &format_utc_ts(clock.now_utc())).await;

        // 1. Transient SQLite failure during `on_undelivered` with background retry paused:
        //    cleanup error is retained in `pending_worker_cleanups`, and the very next
        //    `establish_worker_session` from a different instance drains the stale `connection_id`
        //    inside its `BEGIN IMMEDIATE` transaction BEFORE conflict checks (`REQ-024 R1`).
        {
            let mut rt = svc.runtime.write().expect("runtime write");
            rt.disable_background_worker_cleanup_retry = true;
            rt.fail_next_worker_cleanup_attempts = 1;
        }
        let (committed_tx, committed_rx) = tokio::sync::oneshot::channel::<()>();
        let (dropped_tx, dropped_rx) = std::sync::mpsc::channel::<()>();
        store.set_before_cancellable_send_hook(move || {
            let _ = committed_tx.send(());
            let _ = dropped_rx.recv();
        });
        let svc_c1 = svc.clone();
        let wt_c1 = worker_token.clone();
        let cancel_task_1 = tokio::spawn(async move {
            let _ = svc_c1
                .establish_worker_session("w-recover", "inst-aborted-1", Some(&wt_c1), None)
                .await;
        });
        committed_rx.await.expect("c1 committed");
        cancel_task_1.abort();
        let _ = cancel_task_1.await;
        let _ = dropped_tx.send(());
        store.write(|_| Ok(())).await.expect("drain writer");

        // Verify transient cleanup failure left DB temporarily 'idle' AND queued the stale cid.
        let (stale_status, stale_cid): (String, Option<String>) = store
            .read(|conn| {
                conn.query_row(
                    "SELECT status, connection_id FROM workers WHERE worker_id = 'w-recover'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(super::map_sqlite_err)
            })
            .await
            .expect("query stale db row");
        assert_eq!(stale_status, "idle");
        let stale_cid = stale_cid.expect("stale connection_id present before reconciliation");
        {
            let rt = svc.runtime.read().expect("runtime read");
            assert!(
                rt.pending_worker_cleanups.contains_key(&stale_cid),
                "failed cleanup must be retained in pending_worker_cleanups"
            );
            assert!(
                rt.active_worker_conns.is_empty(),
                "undelivered dnx_c_ must still be disconnected in memory"
            );
        }

        // Another instance immediately connects without `ERR_WORKER_ID_CONFLICT` because
        // `establish_worker_session` drains the stale `connection_id` in the same transaction.
        let live_grant = svc
            .establish_worker_session("w-recover", "inst-live-2", Some(&worker_token), None)
            .await
            .expect("different instance must not be blocked by stale undelivered cleanup");
        assert_eq!(live_grant.conn_epoch, 2);
        {
            let rt = svc.runtime.read().expect("runtime read");
            assert!(
                rt.pending_worker_cleanups.is_empty(),
                "reconciled stale cleanup must be removed after commit"
            );
        }

        // 2. New-generation immunity: a delayed cleanup entry targeting an OLD `connection_id`
        //    must NEVER disturb the currently active `live_grant` in DB or memory (`REQ-024 R1`).
        {
            let mut rt = svc.runtime.write().expect("runtime write");
            rt.pending_worker_cleanups.insert(
                stale_cid.clone(),
                ("w-recover".to_owned(), format_utc_ts(clock.now_utc())),
            );
        }
        let drained = svc
            .reconcile_pending_worker_cleanups()
            .await
            .expect("reconcile stale cid");
        assert_eq!(drained, 1);
        let (status_after_old, cid_after_old): (String, Option<String>) = store
            .read(|conn| {
                conn.query_row(
                    "SELECT status, connection_id FROM workers WHERE worker_id = 'w-recover'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(super::map_sqlite_err)
            })
            .await
            .expect("query live worker after stale reconciliation");
        assert_eq!(status_after_old, "idle");
        assert_eq!(
            cid_after_old.as_deref(),
            Some(live_grant.connection_id.as_str())
        );
        assert!(!live_grant.cancel_token.is_cancelled());

        // 3. Undelivered takeover semantics + automatic background retry convergence (`REQ-024 R1`):
        //    `inst-live-2` is currently active; issue a one-time takeover ticket for `inst-takeover`,
        //    inject 1 transient cleanup failure with background retry ENABLED, and cancel `inst-takeover`
        //    before delivery. Verify:
        //    - old socket (`live_grant.cancel_token`) is revoked (no split-brain),
        //    - one-time takeover ticket is consumed (cannot be replayed),
        //    - background retry automatically converges SQLite to `offline` / `connection_id = NULL`
        //      without any new registration call, and
        //    - a subsequent `inst-after-takeover` connects cleanly without a takeover ticket!
        let ticket = svc
            .issue_takeover_ticket(&admin_actor, "w-recover")
            .await
            .expect("issue takeover ticket");
        let ticket_secret = ticket.ticket;
        {
            let mut rt = svc.runtime.write().expect("runtime write");
            rt.disable_background_worker_cleanup_retry = false;
            rt.fail_next_worker_cleanup_attempts = 1;
        }
        let (tk_committed_tx, tk_committed_rx) = tokio::sync::oneshot::channel::<()>();
        let (tk_dropped_tx, tk_dropped_rx) = std::sync::mpsc::channel::<()>();
        store.set_before_cancellable_send_hook(move || {
            let _ = tk_committed_tx.send(());
            let _ = tk_dropped_rx.recv();
        });
        let svc_tk = svc.clone();
        let wt_tk = worker_token.clone();
        let tk_secret_cloned = ticket_secret.clone();
        let tk_task = tokio::spawn(async move {
            let _ = svc_tk
                .establish_worker_session(
                    "w-recover",
                    "inst-takeover-aborted",
                    Some(&wt_tk),
                    Some(&tk_secret_cloned),
                )
                .await;
        });
        tk_committed_rx.await.expect("takeover committed");
        tk_task.abort();
        let _ = tk_task.await;
        let _ = tk_dropped_tx.send(());

        // Wait for background retry task to automatically converge SQLite and clear pending queue.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let empty = {
                    let rt = svc.runtime.read().expect("runtime read");
                    rt.pending_worker_cleanups.is_empty() && !rt.worker_cleanup_retry_running
                };
                if empty {
                    let (st, cid): (String, Option<String>) = store
                        .read(|conn| {
                            conn.query_row(
                                "SELECT status, connection_id FROM workers WHERE worker_id = 'w-recover'",
                                [],
                                |row| Ok((row.get(0)?, row.get(1)?)),
                            )
                            .map_err(super::map_sqlite_err)
                        })
                        .await
                        .expect("poll converged worker row");
                    if st == "offline" && cid.is_none() {
                        break;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("background retry must automatically converge DB to offline after transient failure");

        assert!(
            live_grant.cancel_token.is_cancelled(),
            "committed takeover must keep superseded socket revoked to prevent split-brain"
        );
        {
            let rt = svc.runtime.read().expect("runtime read");
            assert!(
                rt.takeover_tickets.is_empty(),
                "committed takeover must keep one-time takeover ticket consumed"
            );
            assert!(rt.active_worker_conns.is_empty());
        }
        // Admin token still valid and a fresh instance connects cleanly without needing a ticket.
        let _ = svc.login(&admin_token).await.expect("admin login works");
        let after_takeover = svc
            .establish_worker_session(
                "w-recover",
                "inst-after-takeover",
                Some(&worker_token),
                None,
            )
            .await
            .expect("fresh instance connects cleanly after converged undelivered takeover");
        assert_eq!(after_takeover.conn_epoch, 4);
    }
}
