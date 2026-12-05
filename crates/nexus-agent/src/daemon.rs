//! Always-on worker daemon (`dot-nexus agent`, `TASK-009`, `interface_contract.md` §3.2 & §6).
//!
//! Responsibilities:
//! - Maintains a persistent WS/WSS connection to `WS /ws/worker` with TLS CA / SHA-256 pinning
//!   and non-loopback plaintext protection (`ADR-002` §3, `R11`).
//! - Performs `worker.register` handshake with process-scoped `instance_id` and `active_run_ids`
//!   reconnection reconciliation (`rebound_runs`, `cancelled_run_ids`, `unknown_run_ids`, `REQ-003 R6`).
//! - Enforces a local `disconnect_grace` (`30s` default) deadman timer that cancels active child
//!   executions when disconnected beyond grace (`REQ-002 R7`).
//! - Maintains a bounded `cancelled_run_ids` tombstone cache (`1024` / `10m` TTL) so late
//!   `dispatch.request` frames for cancelled runs are discarded without invoking the adapter
//!   (`REQ-009 R2`).
//! - Isolates adapter failures so the daemon stays alive and reports `run.failed` (`US-005 AC-3`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use nexus_protocol::ws::{
    DispatchCancelPayload, DispatchRequestPayload, RunCompletedPayload, SyncedSkillPayload,
    WorkerClientFrame, WorkerHeartbeatPayload, WorkerRegisterPayload, WorkerRegisteredPayload,
    WorkerServerFrame,
};
use nexus_protocol::{
    AdapterKind, ContextMetric, ContextMetricKind, DomainError, ErrorCode, ResourceLockDto,
    SecretToken, WorkerMode, WorkerRunStatus, WorkerStatus, new_uuid_v7,
};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{Error as WsError, Message as WsMessage};
use tokio_util::sync::CancellationToken;

use crate::adapter::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
};
use crate::adapters::build_adapter;
use crate::tls::{build_worker_ws_url, build_ws_tls_connector};
use crate::tombstone::{CancelledRunTombstones, DEFAULT_TOMBSTONE_CAPACITY, DEFAULT_TOMBSTONE_TTL};

/// Minimum allowed worker disconnect deadman grace period (`5s`, `ADR-006`, `REQ-047 R4`).
pub const MIN_DISCONNECT_GRACE_SEC: u64 = 5;

/// Maximum allowed worker disconnect deadman grace period (`120s`, `ADR-006`, `REQ-047 R4`).
pub const MAX_DISCONNECT_GRACE_SEC: u64 = 120;

/// Minimum allowed worker disconnect deadman grace duration (`5s`).
pub const MIN_DISCONNECT_GRACE: Duration = Duration::from_secs(MIN_DISCONNECT_GRACE_SEC);

/// Maximum allowed worker disconnect deadman grace duration (`120s`).
pub const MAX_DISCONNECT_GRACE: Duration = Duration::from_secs(MAX_DISCONNECT_GRACE_SEC);

/// Default worker disconnect deadman grace period (`30s`, `REQ-002 R7`).
pub const DEFAULT_DISCONNECT_GRACE: Duration = Duration::from_secs(30);

/// Default worker heartbeat interval (`5s`, `interface_contract.md` §7).
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);

/// Default WebSocket Ping interval (`5s`, `interface_contract.md` §7).
pub const DEFAULT_WS_PING_INTERVAL: Duration = Duration::from_secs(5);

/// Default WebSocket inactivity disconnect timeout (`15s`, `interface_contract.md` §7).
pub const DEFAULT_WS_PONG_TIMEOUT: Duration = Duration::from_secs(15);

/// Default initial exponential reconnect backoff.
pub const DEFAULT_RECONNECT_INITIAL_BACKOFF: Duration = Duration::from_millis(250);

/// Default maximum exponential reconnect backoff.
pub const DEFAULT_RECONNECT_MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Default per-run execution timeout passed into `AgentAdapter::invoke`.
pub const DEFAULT_RUN_TIMEOUT: Duration = Duration::from_secs(300);

/// Default time to wait for a hub `run.acked` frame before re-submitting an unacknowledged
/// `run.completed` / `run.failed` frame on the live connection (`REQ-048 R2`).
pub const DEFAULT_OUTCOME_ACK_TIMEOUT: Duration = Duration::from_secs(2);

/// Default initial retry backoff after receiving a retryable hub storage error (`ErrInternal`)
/// while the WebSocket connection stays open (`REQ-048 R2`).
pub const DEFAULT_OUTCOME_RETRY_BACKOFF: Duration = Duration::from_millis(200);

/// Maximum in-session send attempts (initial + retries) for a single unacknowledged run outcome
/// before forcing a reconnect + `worker.register` reconciliation (`REQ-048 R2`).
const MAX_IN_SESSION_OUTCOME_ATTEMPTS: u32 = 4;

/// Default bounded capacity for ephemeral streaming output deltas (`REQ-049 R2`, `REQ-050 R3`).
pub const DEFAULT_DELTA_QUEUE_CAPACITY: usize = 128;

/// Maximum UTF-8 byte length permitted for an adapter's final reply text (`256 KiB`, matching
/// hub `MAX_MESSAGE_BYTES`, `REQ-050 R1`).
const MAX_FINAL_TEXT_BYTES: usize = 256 * 1024;

/// Maximum UTF-8 byte length permitted for an adapter's separated reasoning trace (`256 KiB`,
/// `REQ-052 R4`).
const MAX_REASONING_TEXT_BYTES: usize = 256 * 1024;

/// Maximum aggregate compiled skill prompt size (`64 KiB`, `FR-017`).
const MAX_WORKER_SKILLS_BYTES: usize = 64 * 1024;

/// Maximum time to wait for `worker.registered` after sending `worker.register`.
const REGISTER_RESPONSE_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum time to wait for a single WebSocket write before declaring the connection broken.
const WS_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// Configuration for `dot-nexus agent` (`interface_contract.md` §6, `TASK-009`).
#[derive(Debug, Clone)]
pub struct AgentDaemonConfig {
    /// Target hub base URL (e.g., `http://127.0.0.1:7700` or `https://192.168.1.10:7700`).
    pub hub_url: String,
    /// Fixed worker identifier (`@worker-id` without leading `@`).
    pub worker_id: String,
    /// Optional human-readable display name (defaults to `worker_id`).
    pub display_name: Option<String>,
    /// Worker registration token (`dnx_w_...`), redacted in logs.
    pub worker_token: Option<SecretToken>,
    /// Optional one-time Admin takeover ticket (`dnx_t_...`), redacted in logs.
    pub takeover_ticket: Option<SecretToken>,
    /// Selected adapter kind.
    pub adapter_kind: AdapterKind,
    /// Optional model identifier override.
    pub model_id: Option<String>,
    /// Optional base URL for `openai_compatible` adapter (`TASK-010`).
    pub base_url: Option<String>,
    /// Optional executable path override for CLI adapters or required program for `generic_command`.
    pub adapter_binary: Option<PathBuf>,
    /// Optional fixed argument list forwarded to CLI / `generic_command` adapters.
    pub adapter_args: Vec<String>,
    /// Optional OS-enforced read-only sandbox wrapper for `generic_command` (`REQ-003 R1`).
    pub readonly_sandbox_command: Vec<String>,
    /// When `true`, `generic_command` receives structured JSON over stdin instead of plain text.
    pub generic_json_stdin: bool,
    /// Optional API key for `openai_compatible` backends (redacted in `Debug`).
    pub openai_api_key: Option<SecretToken>,
    /// Optional context window size override (tokens) for exact context % calculation.
    pub context_window_tokens: Option<u64>,
    /// Optional directory for persisting `openai_compatible` multi-turn session history files.
    pub session_store_dir: Option<PathBuf>,
    /// Isolated worktree directory outside `.nexus/`.
    pub worktree_path: PathBuf,
    /// Local deadman cancellation grace period upon WS disconnect (`default 30s`, `REQ-002 R7`).
    pub disconnect_grace: Duration,
    /// Optional custom CA PEM path for WSS verification (`--tls-ca`).
    pub tls_ca: Option<PathBuf>,
    /// Optional SHA-256 certificate pin (`--tls-pin`).
    pub tls_pin: Option<String>,
    /// Explicitly allow plaintext WS to non-loopback hub (`--allow-insecure-http`).
    pub allow_insecure_http: bool,
    /// Optional explicit process `instance_id` (generated once per daemon run when `None`).
    pub instance_id: Option<String>,
    /// Periodic `worker.heartbeat` frame interval (`default 5s`).
    pub heartbeat_interval: Duration,
    /// WebSocket Ping interval (`default 5s`).
    pub ws_ping_interval: Duration,
    /// WebSocket unresponsive timeout (`default 15s`).
    pub ws_pong_timeout: Duration,
    /// Initial reconnect backoff (`default 250ms`).
    pub reconnect_initial_backoff: Duration,
    /// Maximum reconnect backoff (`default 5s`).
    pub reconnect_max_backoff: Duration,
    /// Hard execution timeout per adapter invocation (`default 300s`).
    pub run_timeout: Duration,
    /// Time to wait for `run.acked` before retrying an unacknowledged terminal report (`default 2s`, `REQ-048 R2`).
    pub outcome_ack_timeout: Duration,
    /// Initial backoff before retrying a retryable hub commit error on the live socket (`default 200ms`, `REQ-048 R2`).
    pub outcome_retry_backoff: Duration,
    /// Bounded capacity for ephemeral streaming delta frames (`default 128`, clamped to `>= 1`).
    pub delta_queue_capacity: usize,
    /// Tombstone cache TTL (`default 10m`, `interface_contract.md` §3.2).
    pub tombstone_ttl: Duration,
    /// Tombstone cache capacity (`default 1024`, `interface_contract.md` §3.2).
    pub tombstone_capacity: usize,
}

impl AgentDaemonConfig {
    /// Creates a minimal configuration with canonical production defaults for all optional fields.
    #[must_use]
    pub fn with_defaults(
        hub_url: impl Into<String>,
        worker_id: impl Into<String>,
        adapter_kind: AdapterKind,
        worktree_path: impl Into<PathBuf>,
    ) -> Self {
        Self {
            hub_url: hub_url.into(),
            worker_id: worker_id.into(),
            display_name: None,
            worker_token: None,
            takeover_ticket: None,
            adapter_kind,
            model_id: None,
            base_url: None,
            adapter_binary: None,
            adapter_args: Vec::new(),
            readonly_sandbox_command: Vec::new(),
            generic_json_stdin: false,
            openai_api_key: None,
            context_window_tokens: None,
            session_store_dir: None,
            worktree_path: worktree_path.into(),
            disconnect_grace: DEFAULT_DISCONNECT_GRACE,
            tls_ca: None,
            tls_pin: None,
            allow_insecure_http: false,
            instance_id: None,
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
            ws_ping_interval: DEFAULT_WS_PING_INTERVAL,
            ws_pong_timeout: DEFAULT_WS_PONG_TIMEOUT,
            reconnect_initial_backoff: DEFAULT_RECONNECT_INITIAL_BACKOFF,
            reconnect_max_backoff: DEFAULT_RECONNECT_MAX_BACKOFF,
            run_timeout: DEFAULT_RUN_TIMEOUT,
            outcome_ack_timeout: DEFAULT_OUTCOME_ACK_TIMEOUT,
            outcome_retry_backoff: DEFAULT_OUTCOME_RETRY_BACKOFF,
            delta_queue_capacity: DEFAULT_DELTA_QUEUE_CAPACITY,
            tombstone_ttl: DEFAULT_TOMBSTONE_TTL,
            tombstone_capacity: DEFAULT_TOMBSTONE_CAPACITY,
        }
    }
}

/// Live observable state snapshot published by [`AgentDaemon`] for monitoring and tests.
#[derive(Debug, Clone, Default)]
pub struct DaemonStateSnapshot {
    /// `true` while registered and actively connected to `WS /ws/worker`.
    pub connected: bool,
    /// Active monotonic connection epoch issued by the hub.
    pub conn_epoch: u64,
    /// Active connection UUID issued by the hub.
    pub connection_id: Option<String>,
    /// Active ephemeral connection-bound REST token (`dnx_c_...`), redacted in `Debug`.
    pub conn_token: Option<SecretToken>,
    /// Authoritative active LLM session generation.
    pub active_generation: u64,
    /// Locally tracked active run IDs.
    pub active_run_ids: Vec<String>,
    /// Slugs of currently synced skills.
    pub assigned_skill_slugs: Vec<String>,
    /// Most recently received `lock.promoted` notification, if any.
    pub last_promoted_lock: Option<ResourceLockDto>,
    /// Cumulative number of ephemeral streaming deltas dropped due to bounded delta queue
    /// saturation (`REQ-049 R2`, `REQ-050 R3`).
    pub dropped_delta_count: u64,
}

/// Fallback adapter used only when `AgentDaemon::new` received an incomplete adapter config;
/// `run_until` surfaces the stored `DomainError` immediately before connecting.
struct MisconfiguredAdapter {
    kind: AdapterKind,
    model_id: String,
    reason: String,
}

#[async_trait]
impl AgentAdapter for MisconfiguredAdapter {
    fn kind(&self) -> AdapterKind {
        self.kind
    }

    fn model_id(&self) -> &str {
        &self.model_id
    }

    fn supports_enforced_readonly_plan(&self) -> bool {
        false
    }

    async fn invoke(
        &self,
        _req: AdapterInvokeRequest,
        _cancel: CancellationToken,
        _events: mpsc::Sender<AdapterEvent>,
    ) -> Result<AdapterInvokeResult, AdapterError> {
        Err(AdapterError::BackendFailure(self.reason.clone()))
    }
}

/// Always-on worker daemon connecting to a hub over `WS /ws/worker` (`TASK-009`, `TASK-010`).
#[derive(Clone)]
pub struct AgentDaemon {
    config: AgentDaemonConfig,
    adapter: Arc<dyn AgentAdapter>,
    adapter_init_error: Option<DomainError>,
    state_tx: Arc<watch::Sender<DaemonStateSnapshot>>,
    dropped_deltas: Arc<AtomicU64>,
}

impl std::fmt::Debug for AgentDaemon {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentDaemon")
            .field("config", &self.config)
            .field("adapter_kind", &self.adapter.kind())
            .field("model_id", &self.adapter.model_id())
            .finish()
    }
}

impl AgentDaemon {
    /// Validates adapter configuration and creates a new `AgentDaemon` backed by one of the
    /// 5 concrete `AgentAdapter` implementations (`ADR-003`, `TASK-010`).
    pub fn try_new(config: AgentDaemonConfig) -> Result<Self, DomainError> {
        let adapter = build_adapter(&config)?;
        Ok(Self::with_adapter(config, adapter))
    }

    /// Creates a new `AgentDaemon` backed by the concrete adapter configured in `config`.
    /// If adapter configuration is incomplete (e.g., missing `--base-url` or `--adapter-bin`),
    /// the validation error is surfaced cleanly when [`Self::run_until`] starts.
    #[must_use]
    pub fn new(config: AgentDaemonConfig) -> Self {
        match build_adapter(&config) {
            Ok(adapter) => Self::with_adapter(config, adapter),
            Err(err) => {
                let fallback = Arc::new(MisconfiguredAdapter {
                    kind: config.adapter_kind,
                    model_id: config
                        .model_id
                        .clone()
                        .unwrap_or_else(|| "unconfigured".to_owned()),
                    reason: err.message.clone(),
                });
                let (state_tx, _) = watch::channel(DaemonStateSnapshot::default());
                Self {
                    config,
                    adapter: fallback,
                    adapter_init_error: Some(err),
                    state_tx: Arc::new(state_tx),
                    dropped_deltas: Arc::new(AtomicU64::new(0)),
                }
            }
        }
    }

    /// Creates a new `AgentDaemon` backed by an explicit [`AgentAdapter`] implementation.
    #[must_use]
    pub fn with_adapter(config: AgentDaemonConfig, adapter: Arc<dyn AgentAdapter>) -> Self {
        let (state_tx, _) = watch::channel(DaemonStateSnapshot::default());
        Self {
            config,
            adapter,
            adapter_init_error: None,
            state_tx: Arc::new(state_tx),
            dropped_deltas: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Returns the cumulative number of ephemeral streaming deltas dropped due to bounded delta
    /// queue saturation (`REQ-049 R2`, `REQ-050 R3`).
    #[must_use]
    pub fn dropped_delta_count(&self) -> u64 {
        self.dropped_deltas.load(Ordering::SeqCst)
    }

    /// Returns the daemon configuration.
    #[must_use]
    pub const fn config(&self) -> &AgentDaemonConfig {
        &self.config
    }

    /// Subscribes to live [`DaemonStateSnapshot`] updates.
    #[must_use]
    pub fn subscribe_state(&self) -> watch::Receiver<DaemonStateSnapshot> {
        self.state_tx.subscribe()
    }

    /// Starts the daemon loop until a fatal rejection or process termination.
    pub async fn run(&self) -> Result<(), DomainError> {
        self.run_until(CancellationToken::new()).await
    }

    /// Starts the daemon loop until `shutdown` is cancelled or a fatal hub rejection occurs.
    pub async fn run_until(&self, shutdown: CancellationToken) -> Result<(), DomainError> {
        if let Some(err) = self.adapter_init_error.as_ref() {
            return Err(err.clone());
        }
        validate_worker_id(&self.config.worker_id)?;
        let canonical_worktree = validate_and_canonicalize_worktree(&self.config.worktree_path)?;
        validate_disconnect_grace(self.config.disconnect_grace)?;
        // Verify runtime adapter capabilities (e.g., worktree read-only sandbox enforcement)
        // BEFORE registering and advertising capabilities to the hub (`REQ-053 R2/R3`).
        self.adapter
            .verify_runtime_capabilities(&canonical_worktree)
            .await?;

        let (ws_url, is_tls) =
            build_worker_ws_url(&self.config.hub_url, self.config.allow_insecure_http)?;
        let tls_connector = if is_tls {
            build_ws_tls_connector(
                self.config.tls_ca.as_deref(),
                self.config.tls_pin.as_deref(),
            )?
        } else {
            None
        };

        let instance_id = self
            .config
            .instance_id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(new_uuid_v7);
        let display_name = self
            .config
            .display_name
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| self.config.worker_id.clone());
        let model_id = self
            .config
            .model_id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| self.adapter.model_id().to_owned());
        let host_name = detect_host_name();
        let os_arch = format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH);

        let (delta_tx, mut delta_rx) =
            mpsc::channel::<LocalRunDelta>(self.config.delta_queue_capacity.max(1));
        let (finished_tx, mut finished_rx) = mpsc::unbounded_channel::<LocalRunFinished>();
        let mut runtime = DaemonRuntime {
            worker_id: self.config.worker_id.clone(),
            adapter: Arc::clone(&self.adapter),
            display_name,
            adapter_kind: self.adapter.kind(),
            model_id,
            supports_readonly_plan: self.adapter.supports_enforced_readonly_plan(),
            host_name,
            os_arch,
            worktree_path: canonical_worktree,
            instance_id,
            pending_takeover_ticket: self.config.takeover_ticket.clone(),
            tombstones: CancelledRunTombstones::new(
                self.config.tombstone_capacity,
                self.config.tombstone_ttl,
            ),
            active_runs: HashMap::new(),
            in_flight_adapter_runs: HashSet::new(),
            pending_dispatches: VecDeque::new(),
            pending_session_commits: VecDeque::new(),
            active_generation: 1,
            active_session_handle: None,
            assigned_skills: Vec::new(),
            last_context_pct: None,
            last_context_metric_kind: None,
            turn_count_in_gen: 0,
            last_promoted_lock: None,
            deadman_deadline: None,
            delta_tx,
            finished_tx,
            dropped_deltas: Arc::clone(&self.dropped_deltas),
        };

        let mut backoff = self.config.reconnect_initial_backoff;

        loop {
            if shutdown.is_cancelled() {
                runtime.cancel_all_active_runs("daemon_shutdown").await;
                self.publish_disconnected(&runtime);
                return Ok(());
            }

            // Attempt WS connect + `worker.register` handshake while still honoring shutdown,
            // deadman timer expiry, and background adapter completion buffering (`REQ-003 R6`).
            let connect_res = connect_and_register(
                &ws_url,
                self.config.worker_token.as_ref(),
                tls_connector.clone(),
                &mut runtime,
                &mut delta_rx,
                &mut finished_rx,
                &shutdown,
                &self.state_tx,
            )
            .await;

            match connect_res {
                ConnectAttempt::Shutdown => {
                    runtime.cancel_all_active_runs("daemon_shutdown").await;
                    self.publish_disconnected(&runtime);
                    return Ok(());
                }
                ConnectAttempt::Fatal(err) => {
                    runtime.cancel_all_active_runs("fatal_hub_rejection").await;
                    self.publish_disconnected(&runtime);
                    return Err(err);
                }
                ConnectAttempt::DeadmanTriggered => {
                    // Deadman fired mid-connect; retry immediately with empty `active_run_ids`.
                    continue;
                }
                ConnectAttempt::Transient(reason) => {
                    tracing::warn!(
                        worker_id = %runtime.worker_id,
                        reason = %reason,
                        backoff_ms = backoff.as_millis(),
                        "WS /ws/worker connect/register failed; scheduling reconnect"
                    );
                    if !runtime.active_runs.is_empty() && runtime.deadman_deadline.is_none() {
                        runtime.deadman_deadline =
                            Some(tokio::time::Instant::now() + self.config.disconnect_grace);
                    }
                    self.publish_disconnected(&runtime);

                    if !sleep_backoff_watching_deadman(
                        backoff,
                        &mut runtime,
                        &mut delta_rx,
                        &mut finished_rx,
                        &shutdown,
                        &self.state_tx,
                    )
                    .await
                    {
                        runtime.cancel_all_active_runs("daemon_shutdown").await;
                        self.publish_disconnected(&runtime);
                        return Ok(());
                    }
                    backoff = backoff
                        .saturating_mul(2)
                        .min(self.config.reconnect_max_backoff);
                    continue;
                }
                ConnectAttempt::Connected {
                    ws_stream,
                    registered,
                } => {
                    let mut ws_stream = *ws_stream;
                    let registered = *registered;
                    backoff = self.config.reconnect_initial_backoff;
                    runtime.deadman_deadline = None;
                    runtime.pending_takeover_ticket = None;

                    let session_outcome = run_connected_session(
                        &mut ws_stream,
                        registered,
                        &self.config,
                        &self.adapter,
                        &mut runtime,
                        &mut delta_rx,
                        &mut finished_rx,
                        &shutdown,
                        &self.state_tx,
                    )
                    .await;

                    match session_outcome {
                        SessionOutcome::Shutdown => {
                            let _ = tokio::time::timeout(
                                Duration::from_millis(250),
                                ws_stream.send(WsMessage::Close(Some(CloseFrame {
                                    code: CloseCode::Normal,
                                    reason: "daemon shutting down".into(),
                                }))),
                            )
                            .await;
                            runtime.cancel_all_active_runs("daemon_shutdown").await;
                            self.publish_disconnected(&runtime);
                            return Ok(());
                        }
                        SessionOutcome::Fatal(err) => {
                            runtime
                                .cancel_all_active_runs("fatal_session_termination")
                                .await;
                            self.publish_disconnected(&runtime);
                            return Err(err);
                        }
                        SessionOutcome::Disconnected(reason) => {
                            tracing::warn!(
                                worker_id = %runtime.worker_id,
                                reason = %reason,
                                active_runs = runtime.active_runs.len(),
                                "WS /ws/worker disconnected; starting grace timer and reconnect loop"
                            );
                            if !runtime.active_runs.is_empty() {
                                runtime.deadman_deadline = Some(
                                    tokio::time::Instant::now() + self.config.disconnect_grace,
                                );
                            }
                            self.publish_disconnected(&runtime);

                            if !sleep_backoff_watching_deadman(
                                backoff,
                                &mut runtime,
                                &mut delta_rx,
                                &mut finished_rx,
                                &shutdown,
                                &self.state_tx,
                            )
                            .await
                            {
                                runtime.cancel_all_active_runs("daemon_shutdown").await;
                                self.publish_disconnected(&runtime);
                                return Ok(());
                            }
                        }
                    }
                }
            }
        }
    }

    fn publish_disconnected(&self, runtime: &DaemonRuntime) {
        let mut active_ids: Vec<String> = runtime.active_runs.keys().cloned().collect();
        active_ids.sort();
        let skill_slugs: Vec<String> = runtime
            .assigned_skills
            .iter()
            .map(|s| s.slug.clone())
            .collect();
        let _ = self.state_tx.send(DaemonStateSnapshot {
            connected: false,
            conn_epoch: 0,
            connection_id: None,
            conn_token: None,
            active_generation: runtime.active_generation,
            active_run_ids: active_ids,
            assigned_skill_slugs: skill_slugs,
            last_promoted_lock: runtime.last_promoted_lock.clone(),
            dropped_delta_count: runtime.dropped_deltas.load(Ordering::SeqCst),
        });
    }
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

enum LocalRunOutcome {
    Completed(AdapterInvokeResult),
    Failed(String),
}

struct LocalRunDelta {
    run_id: String,
    generation: u64,
    delta: String,
}

struct LocalRunFinished {
    run_id: String,
    outcome: LocalRunOutcome,
}

struct LocalActiveRun {
    generation: u64,
    cancel: CancellationToken,
    cancelled_by_control: Arc<AtomicBool>,
    pending_outcome: Option<LocalRunOutcome>,
    /// Connection epoch on which `pending_outcome` was last written to the socket; cleared on
    /// retry or reconnect so unacknowledged outcomes are re-submitted (`REQ-047 R2`, `REQ-048 R2`).
    outcome_sent_epoch: Option<u64>,
    /// Number of send attempts made for `pending_outcome` within the current connection epoch.
    outcome_attempts_in_epoch: u32,
    /// Next deadline to retry sending `pending_outcome` (or reconnect once attempts exhaust).
    outcome_next_retry_at: Option<tokio::time::Instant>,
}

/// Staged local adapter session commit awaiting durable persistence after hub `Succeeded` ack
/// (`REQ-053 R4`). Retained across transient disk errors so subsequent acks or the next dispatch
/// retry persistence instead of silently continuing with missing turn history.
#[derive(Debug, Clone)]
struct PendingSessionCommit {
    run_id: String,
    generation: u64,
    session_handle: Option<String>,
    context_metric: ContextMetric,
}

struct DaemonRuntime {
    worker_id: String,
    adapter: Arc<dyn AgentAdapter>,
    display_name: String,
    adapter_kind: AdapterKind,
    model_id: String,
    supports_readonly_plan: bool,
    host_name: String,
    os_arch: String,
    worktree_path: PathBuf,
    instance_id: String,
    pending_takeover_ticket: Option<SecretToken>,
    tombstones: CancelledRunTombstones,
    /// Server-reportable runs (`active_run_ids` in `worker.register` and outcome submission).
    active_runs: HashMap<String, LocalActiveRun>,
    /// Local adapter execution slots currently alive on background tasks. Entries are inserted
    /// immediately before spawning the adapter and removed ONLY when `LocalRunEvent::Finished`
    /// arrives after the adapter actually returns, preventing cancelled/deadman-expired runs from
    /// overlapping with the next dispatched run (`REQ-048 R1`).
    in_flight_adapter_runs: HashSet<String>,
    /// Defensive per-daemon FIFO queue preventing concurrent adapter invocations if multiple
    /// `dispatch.request` frames arrive back-to-back or while a cancelled adapter is still exiting
    /// (`REQ-047 R1`, `REQ-048 R1`).
    pending_dispatches: VecDeque<DispatchRequestPayload>,
    /// Hub-confirmed `Succeeded` turns whose local adapter session history has not yet been
    /// durably committed (`REQ-053 R4`).
    pending_session_commits: VecDeque<PendingSessionCommit>,
    active_generation: u64,
    active_session_handle: Option<String>,
    assigned_skills: Vec<SyncedSkillPayload>,
    last_context_pct: Option<f32>,
    last_context_metric_kind: Option<ContextMetricKind>,
    turn_count_in_gen: u32,
    last_promoted_lock: Option<ResourceLockDto>,
    deadman_deadline: Option<tokio::time::Instant>,
    /// Bounded ephemeral streaming delta channel (separated from terminal notifications so delta
    /// bursts can never drop adapter exit signals, `REQ-049 R2`).
    delta_tx: mpsc::Sender<LocalRunDelta>,
    /// Unbounded terminal completion/panic channel guaranteeing every spawned adapter releases its
    /// local execution slot (`REQ-049 R2`).
    finished_tx: mpsc::UnboundedSender<LocalRunFinished>,
    /// Counter of ephemeral deltas dropped when `delta_tx` was full (`REQ-050 R3`).
    dropped_deltas: Arc<AtomicU64>,
}

impl DaemonRuntime {
    fn build_register_payload(&self) -> WorkerRegisterPayload {
        let mut active_run_ids: Vec<String> = self.active_runs.keys().cloned().collect();
        active_run_ids.sort();
        WorkerRegisterPayload {
            worker_id: self.worker_id.clone(),
            display_name: self.display_name.clone(),
            mode: WorkerMode::Daemon,
            adapter_kind: self.adapter_kind,
            model_id: self.model_id.clone(),
            supports_readonly_plan: self.supports_readonly_plan,
            host_name: self.host_name.clone(),
            os_arch: self.os_arch.clone(),
            worktree_path: Some(self.worktree_path.to_string_lossy().into_owned()),
            instance_id: self.instance_id.clone(),
            takeover_ticket: self.pending_takeover_ticket.clone(),
            active_run_ids,
        }
    }

    fn has_in_flight_adapter(&self) -> bool {
        !self.in_flight_adapter_runs.is_empty()
    }

    fn has_pending_commit_in_active_generation(&self) -> bool {
        self.pending_session_commits
            .iter()
            .any(|p| p.generation == self.active_generation)
    }

    /// Attempts to durably commit every hub-confirmed `Succeeded` turn in FIFO order
    /// (`REQ-053 R4`). Stops on the first failure without dropping the pending entry so the next
    /// ack or dispatch retries persistence and never resumes with a missing turn.
    async fn flush_pending_session_commits(&mut self) -> Result<(), String> {
        while let Some(front) = self.pending_session_commits.front().cloned() {
            match self.adapter.commit_run_session(&front.run_id).await {
                Ok(()) => {
                    self.pending_session_commits.pop_front();
                    if front.generation == self.active_generation {
                        if front.session_handle.is_some() {
                            self.active_session_handle = front.session_handle;
                        }
                        self.turn_count_in_gen = self.turn_count_in_gen.saturating_add(1);
                        self.apply_context_metric(front.context_metric);
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        worker_id = %self.worker_id,
                        run_id = %front.run_id,
                        error = %err,
                        "local adapter session history commit failed; keeping turn pending for retry"
                    );
                    return Err(err.to_string());
                }
            }
        }
        Ok(())
    }

    fn next_outcome_retry(&self) -> Option<(String, tokio::time::Instant)> {
        self.active_runs
            .iter()
            .filter_map(|(rid, entry)| {
                if entry.pending_outcome.is_some() {
                    entry.outcome_next_retry_at.map(|at| (rid.clone(), at))
                } else {
                    None
                }
            })
            .min_by_key(|(_, at)| *at)
    }

    async fn cancel_all_active_runs(&mut self, reason: &str) {
        self.pending_dispatches.clear();
        if self.active_runs.is_empty() {
            return;
        }
        tracing::info!(
            worker_id = %self.worker_id,
            count = self.active_runs.len(),
            reason,
            "cancelling all locally active runs"
        );
        // NOTE: Do NOT clear `in_flight_adapter_runs` here (`REQ-048 R1`); each local adapter
        // slot stays occupied until its background task actually exits and emits `Finished`.
        let drained: Vec<(String, LocalActiveRun)> = self.active_runs.drain().collect();
        for (rid, entry) in drained {
            entry.cancelled_by_control.store(true, Ordering::SeqCst);
            entry.cancel.cancel();
            self.adapter.discard_run_session(&rid).await;
        }
        self.deadman_deadline = None;
    }

    async fn record_disconnected_run_finished(&mut self, finished: LocalRunFinished) {
        let LocalRunFinished { run_id, outcome } = finished;
        // Local adapter task has actually terminated; release its execution slot (`REQ-048 R1`, `REQ-049 R2`).
        self.in_flight_adapter_runs.remove(&run_id);
        let mut retained = false;
        if let Some(entry) = self.active_runs.get_mut(&run_id) {
            if !entry.cancelled_by_control.load(Ordering::SeqCst) {
                entry.pending_outcome = Some(outcome);
                retained = true;
            }
        }
        if !retained {
            self.adapter.discard_run_session(&run_id).await;
        }
    }

    fn apply_context_metric(&mut self, metric: ContextMetric) {
        match metric {
            ContextMetric::Exact { pct } => {
                self.last_context_pct = Some(pct.clamp(0.0, 100.0));
                self.last_context_metric_kind = Some(ContextMetricKind::Exact);
            }
            ContextMetric::Estimated { pct, turns } => {
                self.last_context_pct = Some(pct.clamp(0.0, 100.0));
                self.last_context_metric_kind = Some(ContextMetricKind::Estimated);
                if turns > self.turn_count_in_gen {
                    self.turn_count_in_gen = turns;
                }
            }
        }
    }
}

enum ConnectAttempt {
    Connected {
        ws_stream: Box<WsStream>,
        registered: Box<WorkerRegisteredPayload>,
    },
    Transient(String),
    DeadmanTriggered,
    Fatal(DomainError),
    Shutdown,
}

#[allow(clippy::too_many_arguments)]
async fn connect_and_register(
    ws_url: &str,
    worker_token: Option<&SecretToken>,
    tls_connector: Option<tokio_tungstenite::Connector>,
    runtime: &mut DaemonRuntime,
    delta_rx: &mut mpsc::Receiver<LocalRunDelta>,
    finished_rx: &mut mpsc::UnboundedReceiver<LocalRunFinished>,
    shutdown: &CancellationToken,
    state_tx: &watch::Sender<DaemonStateSnapshot>,
) -> ConnectAttempt {
    let mut request = match ws_url.into_client_request() {
        Ok(req) => req,
        Err(err) => {
            return ConnectAttempt::Fatal(DomainError::validation(format!(
                "Invalid WS /ws/worker request URL: {err}"
            )));
        }
    };
    if let Some(tok) = worker_token {
        let Ok(val) = HeaderValue::from_str(&format!("Bearer {}", tok.expose())) else {
            return ConnectAttempt::Fatal(DomainError::validation(
                "Worker token contains invalid HTTP header characters.",
            ));
        };
        request.headers_mut().insert("Authorization", val);
    }

    let connect_fut =
        tokio_tungstenite::connect_async_tls_with_config(request, None, false, tls_connector);
    tokio::pin!(connect_fut);

    let mut ws_stream = loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return ConnectAttempt::Shutdown,
            () = wait_for_deadman(runtime.deadman_deadline) => {
                runtime
                    .cancel_all_active_runs("disconnect_grace_deadman_expired")
                    .await;
                publish_disconnected_state(state_tx, runtime);
                return ConnectAttempt::DeadmanTriggered;
            }
            Some(fin) = finished_rx.recv() => {
                runtime.record_disconnected_run_finished(fin).await;
            }
            Some(_delta) = delta_rx.recv() => {
                // Drop ephemeral deltas while disconnected.
            }
            res = &mut connect_fut => {
                match res {
                    Ok((stream, _resp)) => break stream,
                    Err(WsError::Http(resp)) => {
                        let status = resp.status().as_u16();
                        if status == 401 {
                            return ConnectAttempt::Fatal(DomainError::unauthorized(
                                "Hub rejected WS /ws/worker handshake (401 Unauthorized).",
                            ));
                        }
                        if status == 403 {
                            return ConnectAttempt::Fatal(DomainError::new(
                                ErrorCode::ErrHumanPrivilegeRequired,
                                "Hub rejected WS /ws/worker handshake (403 Forbidden).",
                            ));
                        }
                        if status == 400 {
                            return ConnectAttempt::Fatal(DomainError::validation(
                                "Hub rejected WS /ws/worker handshake (400 Bad Request).",
                            ));
                        }
                        return ConnectAttempt::Transient(format!(
                            "WS upgrade failed with HTTP {status}"
                        ));
                    }
                    Err(err) => {
                        return ConnectAttempt::Transient(format!("WS connect error: {err}"));
                    }
                }
            }
        }
    };

    // Send opening `worker.register` frame.
    let reg_frame = WorkerClientFrame::Register(runtime.build_register_payload());
    let Ok(encoded) = serde_json::to_string(&reg_frame) else {
        return ConnectAttempt::Fatal(DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to serialize worker.register payload.",
        ));
    };
    if !send_ws_text_with_timeout(&mut ws_stream, encoded, WS_WRITE_TIMEOUT).await {
        return ConnectAttempt::Transient("failed to send worker.register".to_owned());
    }

    // Await `worker.registered` (or `error`) while honoring deadman expiry and run buffering.
    let reg_deadline = tokio::time::Instant::now() + REGISTER_RESPONSE_TIMEOUT;
    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return ConnectAttempt::Shutdown,
            () = wait_for_deadman(runtime.deadman_deadline) => {
                runtime
                    .cancel_all_active_runs("disconnect_grace_deadman_expired")
                    .await;
                publish_disconnected_state(state_tx, runtime);
                return ConnectAttempt::DeadmanTriggered;
            }
            () = tokio::time::sleep_until(reg_deadline) => {
                return ConnectAttempt::Transient("timed out waiting for worker.registered".to_owned());
            }
            Some(fin) = finished_rx.recv() => {
                runtime.record_disconnected_run_finished(fin).await;
            }
            Some(_delta) = delta_rx.recv() => {
                // Drop ephemeral deltas while disconnected.
            }
            incoming = ws_stream.next() => {
                match incoming {
                    Some(Ok(WsMessage::Text(text))) => {
                        match serde_json::from_str::<WorkerServerFrame>(&text) {
                            Ok(WorkerServerFrame::Registered(payload)) => {
                                return ConnectAttempt::Connected {
                                    ws_stream: Box::new(ws_stream),
                                    registered: Box::new(payload),
                                };
                            }
                            Ok(WorkerServerFrame::Error(err_body)) => {
                                let domain_err = DomainError::new(err_body.code, err_body.message);
                                if is_fatal_registration_error(domain_err.code) {
                                    return ConnectAttempt::Fatal(domain_err);
                                }
                                return ConnectAttempt::Transient(format!(
                                    "hub returned registration error: {domain_err}"
                                ));
                            }
                            Ok(other) => {
                                return ConnectAttempt::Transient(format!(
                                    "unexpected server frame before worker.registered: {other:?}"
                                ));
                            }
                            Err(err) => {
                                return ConnectAttempt::Transient(format!(
                                    "invalid JSON frame during registration: {err}"
                                ));
                            }
                        }
                    }
                    Some(Ok(WsMessage::Ping(p))) => {
                        let _ = tokio::time::timeout(
                            WS_WRITE_TIMEOUT,
                            ws_stream.send(WsMessage::Pong(p)),
                        )
                        .await;
                    }
                    Some(Ok(WsMessage::Pong(_))) => {}
                    Some(Ok(WsMessage::Close(frame))) => {
                        let reason = frame
                            .as_ref()
                            .map(|f| format!("code={} reason={}", u16::from(f.code), f.reason))
                            .unwrap_or_else(|| "no close frame".to_owned());
                        return ConnectAttempt::Transient(format!(
                            "hub closed socket during registration ({reason})"
                        ));
                    }
                    Some(Ok(WsMessage::Binary(_))) | Some(Ok(WsMessage::Frame(_))) => {}
                    Some(Err(err)) => {
                        return ConnectAttempt::Transient(format!(
                            "WS read error during registration: {err}"
                        ));
                    }
                    None => {
                        return ConnectAttempt::Transient(
                            "WS closed before worker.registered".to_owned(),
                        );
                    }
                }
            }
        }
    }
}

enum SessionOutcome {
    Shutdown,
    Disconnected(String),
    Fatal(DomainError),
}

#[allow(clippy::too_many_arguments)]
async fn run_connected_session(
    ws_stream: &mut WsStream,
    registered: WorkerRegisteredPayload,
    config: &AgentDaemonConfig,
    adapter: &Arc<dyn AgentAdapter>,
    runtime: &mut DaemonRuntime,
    delta_rx: &mut mpsc::Receiver<LocalRunDelta>,
    finished_rx: &mut mpsc::UnboundedReceiver<LocalRunFinished>,
    shutdown: &CancellationToken,
    state_tx: &watch::Sender<DaemonStateSnapshot>,
) -> SessionOutcome {
    let conn_epoch = registered.conn_epoch;
    let connection_id = registered.connection_id.clone();
    let conn_token = registered.conn_token.clone();

    let next_generation = registered.active_generation.max(1);
    if next_generation != runtime.active_generation {
        runtime.active_generation = next_generation;
        runtime.turn_count_in_gen = 0;
        runtime.last_context_pct = None;
        runtime.last_context_metric_kind = None;
    }
    // Hub is authoritative for the committed active session handle; replace unconditionally so a
    // failed run's local handle can never leak across reconnects (`REQ-050 R2`).
    runtime.active_session_handle = registered.active_session_handle.clone();
    runtime.assigned_skills = registered.assigned_skills.clone();
    runtime.pending_dispatches.clear();

    // Reconcile `acknowledged_runs` (with hub-committed status), `acknowledged_run_ids`,
    // `cancelled_run_ids`, `unknown_run_ids`, and `rebound_runs` (`REQ-003 R6`, `REQ-009 R2`,
    // `REQ-047 R2`, `REQ-050 R2`, `REQ-051 R1`, `REQ-052 R5`).
    let mut acked_with_status = HashSet::with_capacity(registered.acknowledged_runs.len());
    for ack in &registered.acknowledged_runs {
        acked_with_status.insert(ack.run_id.as_str());
        apply_acknowledged_run(runtime, adapter, &ack.run_id, ack.status).await;
    }
    let mut cleared_legacy_statusless_completed = false;
    for ack_id in &registered.acknowledged_run_ids {
        if !acked_with_status.contains(ack_id.as_str()) {
            if let Some(entry) = runtime.active_runs.get(ack_id) {
                if entry.generation == runtime.active_generation
                    && matches!(entry.pending_outcome, Some(LocalRunOutcome::Completed(_)))
                {
                    cleared_legacy_statusless_completed = true;
                }
            }
            // Without an explicit `Succeeded` status from hub, drop without speculating success.
            apply_acknowledged_run(runtime, adapter, ack_id, WorkerRunStatus::Failed).await;
        }
    }
    if cleared_legacy_statusless_completed {
        // Legacy ID-only hub ack could have committed new context metrics; clear our older
        // cached context metric so the next heartbeat sends `None` and preserves the hub's
        // committed `context_pct` via `COALESCE` (`REQ-051 R1`).
        runtime.last_context_pct = None;
        runtime.last_context_metric_kind = None;
    }
    let now = Instant::now();
    for cancelled_id in &registered.cancelled_run_ids {
        runtime.tombstones.insert(cancelled_id.clone(), now);
        adapter.discard_run_session(cancelled_id).await;
        if let Some(entry) = runtime.active_runs.remove(cancelled_id) {
            entry.cancelled_by_control.store(true, Ordering::SeqCst);
            entry.cancel.cancel();
        }
    }
    for unknown_id in &registered.unknown_run_ids {
        adapter.discard_run_session(unknown_id).await;
        if let Some(entry) = runtime.active_runs.remove(unknown_id) {
            entry.cancelled_by_control.store(true, Ordering::SeqCst);
            entry.cancel.cancel();
        }
    }

    let rebound_set: HashSet<&str> = registered
        .rebound_runs
        .iter()
        .map(|r| r.run_id.as_str())
        .collect();
    let non_rebound_ids: Vec<String> = runtime
        .active_runs
        .keys()
        .filter(|rid| !rebound_set.contains(rid.as_str()))
        .cloned()
        .collect();
    for rid in non_rebound_ids {
        adapter.discard_run_session(&rid).await;
        if let Some(entry) = runtime.active_runs.remove(&rid) {
            entry.cancelled_by_control.store(true, Ordering::SeqCst);
            entry.cancel.cancel();
        }
    }

    // Re-submit any rebound runs whose outcome finished locally (either while disconnected or
    // before the hub committed / sent `run.acked`) using the NEW `conn_epoch` (`REQ-003 R6`,
    // `REQ-047 R2`). Entries stay in `runtime.active_runs` until `run.acked` arrives!
    let ready_ids: Vec<String> = {
        let mut ids: Vec<String> = runtime
            .active_runs
            .iter()
            .filter_map(|(rid, entry)| entry.pending_outcome.is_some().then_some(rid.clone()))
            .collect();
        ids.sort();
        ids
    };

    // Reset per-epoch retry state on every rebound run before re-submitting over the new epoch.
    for entry in runtime.active_runs.values_mut() {
        entry.outcome_sent_epoch = None;
        entry.outcome_attempts_in_epoch = 0;
        entry.outcome_next_retry_at = None;
    }

    for rid in ready_ids {
        if !flush_active_run_outcome(
            ws_stream,
            runtime,
            conn_epoch,
            &rid,
            config.outcome_ack_timeout,
        )
        .await
        {
            return SessionOutcome::Disconnected(
                "failed while flushing rebound run outcome".to_owned(),
            );
        }
    }

    publish_connected_state(state_tx, runtime, conn_epoch, &connection_id, &conn_token);

    let mut heartbeat_interval = tokio::time::interval(config.heartbeat_interval);
    heartbeat_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    heartbeat_interval.tick().await;

    let mut ping_interval = tokio::time::interval(config.ws_ping_interval);
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ping_interval.tick().await;

    let mut last_activity = Instant::now();

    loop {
        let next_outcome_retry = runtime.next_outcome_retry();
        tokio::select! {
            biased;

            () = shutdown.cancelled() => {
                return SessionOutcome::Shutdown;
            }

            retry_run_id = wait_for_outcome_retry(next_outcome_retry) => {
                let should_reconnect = runtime.active_runs.get(&retry_run_id).is_some_and(|e| {
                    e.pending_outcome.is_some()
                        && e.outcome_attempts_in_epoch >= MAX_IN_SESSION_OUTCOME_ATTEMPTS
                });
                if should_reconnect {
                    tracing::warn!(
                        worker_id = %runtime.worker_id,
                        run_id = %retry_run_id,
                        attempts = MAX_IN_SESSION_OUTCOME_ATTEMPTS,
                        "run outcome remained unacknowledged after max in-session retries; reconnecting to reconcile"
                    );
                    return SessionOutcome::Disconnected(format!(
                        "run '{retry_run_id}' outcome ack timed out; reconnecting to reconcile"
                    ));
                }
                if let Some(entry) = runtime.active_runs.get_mut(&retry_run_id) {
                    if entry.pending_outcome.is_some() {
                        entry.outcome_sent_epoch = None;
                        entry.outcome_next_retry_at = None;
                    }
                }
                if !flush_active_run_outcome(
                    ws_stream,
                    runtime,
                    conn_epoch,
                    &retry_run_id,
                    config.outcome_ack_timeout,
                )
                .await
                {
                    return SessionOutcome::Disconnected(
                        "run completion/failure retry send failed".to_owned(),
                    );
                }
            }

            _ = ping_interval.tick() => {
                if last_activity.elapsed() >= config.ws_pong_timeout {
                    return SessionOutcome::Disconnected("WS heartbeat/pong timeout".to_owned());
                }
                if tokio::time::timeout(
                    WS_WRITE_TIMEOUT,
                    ws_stream.send(WsMessage::Ping(Vec::new().into())),
                )
                .await
                .map_or(true, |r| r.is_err())
                {
                    return SessionOutcome::Disconnected("WS ping send failed".to_owned());
                }
            }

            _ = heartbeat_interval.tick() => {
                let status = if runtime.active_runs.is_empty() && !runtime.has_in_flight_adapter() {
                    WorkerStatus::Idle
                } else {
                    WorkerStatus::Busy
                };
                // While a hub-confirmed turn in the active generation is awaiting local history
                // persistence retry, omit the stale pre-turn context metric so the hub's
                // `COALESCE(?, context_pct)` preserves the newly committed hub metric (`REQ-054 R3`).
                let omit_stale_context = runtime.has_pending_commit_in_active_generation();
                let hb = WorkerClientFrame::Heartbeat(WorkerHeartbeatPayload {
                    conn_epoch,
                    generation: runtime.active_generation,
                    status,
                    context_pct: if omit_stale_context {
                        None
                    } else {
                        runtime.last_context_pct
                    },
                    context_metric_kind: if omit_stale_context {
                        None
                    } else {
                        runtime.last_context_metric_kind
                    },
                    turn_count_in_gen: runtime.turn_count_in_gen,
                });
                if !send_client_frame(ws_stream, &hb).await {
                    return SessionOutcome::Disconnected("worker.heartbeat send failed".to_owned());
                }
            }

            Some(LocalRunDelta {
                run_id,
                generation,
                delta,
            }) = delta_rx.recv() => {
                if runtime.active_runs.contains_key(&run_id) && !delta.is_empty() {
                    let frame = WorkerClientFrame::RunStreamDelta {
                        run_id,
                        conn_epoch,
                        generation,
                        delta,
                    };
                    if !send_client_frame(ws_stream, &frame).await {
                        return SessionOutcome::Disconnected("run.stream_delta send failed".to_owned());
                    }
                }
            }

            Some(LocalRunFinished { run_id, outcome }) = finished_rx.recv() => {
                // Release the local adapter execution slot ONLY now that the adapter task
                // has actually returned or panicked (`REQ-048 R1`, `REQ-049 R2`).
                runtime.in_flight_adapter_runs.remove(&run_id);

                if let Some(entry) = runtime.active_runs.get_mut(&run_id) {
                    if entry.cancelled_by_control.load(Ordering::SeqCst) {
                        runtime.active_runs.remove(&run_id);
                        adapter.discard_run_session(&run_id).await;
                    } else {
                        entry.pending_outcome = Some(outcome);
                        if !flush_active_run_outcome(
                            ws_stream,
                            runtime,
                            conn_epoch,
                            &run_id,
                            config.outcome_ack_timeout,
                        )
                        .await
                        {
                            // Entry stays in `runtime.active_runs` with `pending_outcome`
                            // preserved for rebind upon reconnect within `disconnect_grace`.
                            return SessionOutcome::Disconnected(
                                "run completion/failure send failed".to_owned(),
                            );
                        }
                    }
                } else {
                    // Run was already removed from `active_runs` (e.g., cancelled while in-flight);
                    // discard any late staged session turn unconditionally (`REQ-053 R4`).
                    adapter.discard_run_session(&run_id).await;
                }

                // Now that the local adapter slot is genuinely free, start any buffered
                // dispatch that waited for the previous (possibly cancelled/panicked) adapter.
                if !start_next_pending_dispatch(
                    ws_stream,
                    conn_epoch,
                    config.run_timeout,
                    adapter,
                    runtime,
                )
                .await
                {
                    return SessionOutcome::Disconnected(
                        "run.started send failed".to_owned(),
                    );
                }
                publish_connected_state(state_tx, runtime, conn_epoch, &connection_id, &conn_token);
            }

            incoming = ws_stream.next() => {
                match incoming {
                    Some(Ok(WsMessage::Text(text))) => {
                        last_activity = Instant::now();
                        match serde_json::from_str::<WorkerServerFrame>(&text) {
                            Ok(WorkerServerFrame::DispatchRequest(req)) => {
                                if !handle_dispatch_request(
                                    ws_stream,
                                    req,
                                    conn_epoch,
                                    config.run_timeout,
                                    adapter,
                                    runtime,
                                )
                                .await
                                {
                                    return SessionOutcome::Disconnected(
                                        "run.started send failed".to_owned(),
                                    );
                                }
                                publish_connected_state(state_tx, runtime, conn_epoch, &connection_id, &conn_token);
                            }
                            Ok(WorkerServerFrame::DispatchCancel(cancel_payload)) => {
                                let cancelled_id = cancel_payload.run_id.clone();
                                handle_dispatch_cancel(cancel_payload, runtime);
                                adapter.discard_run_session(&cancelled_id).await;
                                if !start_next_pending_dispatch(
                                    ws_stream,
                                    conn_epoch,
                                    config.run_timeout,
                                    adapter,
                                    runtime,
                                )
                                .await
                                {
                                    return SessionOutcome::Disconnected(
                                        "run.started send failed".to_owned(),
                                    );
                                }
                                publish_connected_state(state_tx, runtime, conn_epoch, &connection_id, &conn_token);
                            }
                            Ok(WorkerServerFrame::RunAcked(ack)) => {
                                apply_acknowledged_run(runtime, adapter, &ack.run_id, ack.status).await;
                                publish_connected_state(state_tx, runtime, conn_epoch, &connection_id, &conn_token);
                            }
                            Ok(WorkerServerFrame::SkillsSynced { skills }) => {
                                runtime.assigned_skills = skills;
                                publish_connected_state(state_tx, runtime, conn_epoch, &connection_id, &conn_token);
                            }
                            Ok(WorkerServerFrame::LockPromoted { lock, .. }) => {
                                runtime.last_promoted_lock = Some(lock);
                                publish_connected_state(state_tx, runtime, conn_epoch, &connection_id, &conn_token);
                            }
                            Ok(WorkerServerFrame::HandoffTrigger { handoff_id, .. }) => {
                                tracing::info!(
                                    worker_id = %runtime.worker_id,
                                    handoff_id = %handoff_id,
                                    "received handoff.trigger (full two-phase runner wired in TASK-012)"
                                );
                            }
                            Ok(WorkerServerFrame::HandoffCommitted { active_generation, .. }) => {
                                runtime.active_generation = active_generation.max(1);
                                runtime.turn_count_in_gen = 0;
                                publish_connected_state(state_tx, runtime, conn_epoch, &connection_id, &conn_token);
                            }
                            Ok(WorkerServerFrame::Registered(_)) => {
                                tracing::debug!(
                                    worker_id = %runtime.worker_id,
                                    "ignoring duplicate worker.registered frame"
                                );
                            }
                            Ok(WorkerServerFrame::Error(err_body)) => {
                                let err_code = err_body.code;
                                let err_details = err_body.details;
                                let domain_err = DomainError::with_details(
                                    err_code,
                                    err_body.message,
                                    err_details.clone(),
                                );
                                if err_code == ErrorCode::ErrStaleConnection {
                                    return SessionOutcome::Fatal(domain_err);
                                }
                                if let Some(run_id) = err_details
                                    .get("run_id")
                                    .and_then(serde_json::Value::as_str)
                                {
                                    let retryable = err_details
                                        .get("retryable")
                                        .and_then(serde_json::Value::as_bool)
                                        .unwrap_or(matches!(
                                            err_code,
                                            ErrorCode::ErrInternal
                                                | ErrorCode::ErrInsufficientStorage
                                        ));
                                    if retryable {
                                        let should_reconnect = runtime
                                            .active_runs
                                            .get_mut(run_id)
                                            .is_some_and(|entry| {
                                                if entry.pending_outcome.is_none() {
                                                    return false;
                                                }
                                                if entry.outcome_attempts_in_epoch
                                                    >= MAX_IN_SESSION_OUTCOME_ATTEMPTS
                                                {
                                                    return true;
                                                }
                                                let exp = entry
                                                    .outcome_attempts_in_epoch
                                                    .saturating_sub(1)
                                                    .min(4);
                                                let delay = config
                                                    .outcome_retry_backoff
                                                    .saturating_mul(1u32 << exp)
                                                    .min(config.outcome_ack_timeout);
                                                entry.outcome_next_retry_at =
                                                    Some(tokio::time::Instant::now() + delay);
                                                false
                                            });
                                        if should_reconnect {
                                            tracing::warn!(
                                                worker_id = %runtime.worker_id,
                                                run_id = %run_id,
                                                error = %domain_err,
                                                "retryable hub commit error persisted; reconnecting to reconcile"
                                            );
                                            return SessionOutcome::Disconnected(format!(
                                                "retryable commit error for run '{run_id}'; reconnecting"
                                            ));
                                        }
                                        tracing::warn!(
                                            worker_id = %runtime.worker_id,
                                            run_id = %run_id,
                                            error = %domain_err,
                                            "hub reported retryable commit error; scheduled outcome retry"
                                        );
                                    } else {
                                        // Definitive rejection (e.g. `ERR_RUN_CANCELLED`,
                                        // `ERR_NOT_FOUND`, `ERR_VALIDATION`): stop retrying
                                        // immediately (`REQ-048 R2`).
                                        if err_code == ErrorCode::ErrRunCancelled {
                                            runtime
                                                .tombstones
                                                .insert(run_id.to_owned(), Instant::now());
                                        }
                                        adapter.discard_run_session(run_id).await;
                                        if let Some(entry) = runtime.active_runs.remove(run_id) {
                                            entry
                                                .cancelled_by_control
                                                .store(true, Ordering::SeqCst);
                                            entry.cancel.cancel();
                                        }
                                        publish_connected_state(
                                            state_tx,
                                            runtime,
                                            conn_epoch,
                                            &connection_id,
                                            &conn_token,
                                        );
                                        tracing::warn!(
                                            worker_id = %runtime.worker_id,
                                            run_id = %run_id,
                                            error = %domain_err,
                                            "hub definitively rejected run outcome; dropped local entry"
                                        );
                                    }
                                } else {
                                    tracing::warn!(
                                        worker_id = %runtime.worker_id,
                                        error = %domain_err,
                                        "hub reported non-fatal worker WS error"
                                    );
                                }
                            }
                            Err(err) => {
                                tracing::warn!(
                                    worker_id = %runtime.worker_id,
                                    error = %err,
                                    "ignoring malformed WS /ws/worker server frame"
                                );
                            }
                        }
                    }
                    Some(Ok(WsMessage::Ping(payload))) => {
                        last_activity = Instant::now();
                        if tokio::time::timeout(
                            WS_WRITE_TIMEOUT,
                            ws_stream.send(WsMessage::Pong(payload)),
                        )
                        .await
                        .map_or(true, |r| r.is_err())
                        {
                            return SessionOutcome::Disconnected("WS pong send failed".to_owned());
                        }
                    }
                    Some(Ok(WsMessage::Pong(_)))
                    | Some(Ok(WsMessage::Binary(_)))
                    | Some(Ok(WsMessage::Frame(_))) => {
                        last_activity = Instant::now();
                    }
                    Some(Ok(WsMessage::Close(maybe_frame))) => {
                        if let Some(frame) = maybe_frame {
                            let code_u16 = u16::from(frame.code);
                            if code_u16 == 4001 {
                                return SessionOutcome::Fatal(DomainError::new(
                                    ErrorCode::ErrStaleConnection,
                                    format!(
                                        "Hub terminated worker session (4001): {}",
                                        frame.reason
                                    ),
                                ));
                            }
                            return SessionOutcome::Disconnected(format!(
                                "hub closed WS (code={code_u16}, reason={})",
                                frame.reason
                            ));
                        }
                        return SessionOutcome::Disconnected("hub closed WS".to_owned());
                    }
                    Some(Err(err)) => {
                        return SessionOutcome::Disconnected(format!("WS read error: {err}"));
                    }
                    None => {
                        return SessionOutcome::Disconnected("WS stream ended (EOF)".to_owned());
                    }
                }
            }
        }
    }
}

async fn handle_dispatch_request(
    ws_stream: &mut WsStream,
    req: DispatchRequestPayload,
    conn_epoch: u64,
    run_timeout: Duration,
    adapter: &Arc<dyn AgentAdapter>,
    runtime: &mut DaemonRuntime,
) -> bool {
    let now = Instant::now();
    // Tombstone guard (`REQ-009 R2`): discard late `dispatch.request` for a previously cancelled
    // `run_id` WITHOUT spawning the adapter and WITHOUT sending `run.started`.
    if runtime.tombstones.contains(&req.run_id, now) {
        tracing::info!(
            worker_id = %runtime.worker_id,
            run_id = %req.run_id,
            "discarding tombstoned dispatch.request without invoking adapter"
        );
        return true;
    }
    if runtime.active_runs.contains_key(&req.run_id)
        || runtime.in_flight_adapter_runs.contains(&req.run_id)
        || runtime
            .pending_dispatches
            .iter()
            .any(|queued| queued.run_id == req.run_id)
    {
        tracing::debug!(
            worker_id = %runtime.worker_id,
            run_id = %req.run_id,
            "ignoring duplicate dispatch.request for already active or queued run"
        );
        return true;
    }

    // Defensive single-slot serialization (`REQ-047 R1`): never invoke two adapters concurrently
    // on the same daemon even if multiple `dispatch.request` frames arrive back-to-back.
    if runtime.has_in_flight_adapter() {
        tracing::debug!(
            worker_id = %runtime.worker_id,
            run_id = %req.run_id,
            "adapter busy; buffering dispatch.request until current execution finishes"
        );
        runtime.pending_dispatches.push_back(req);
        return true;
    }

    start_dispatch_request(ws_stream, req, conn_epoch, run_timeout, adapter, runtime).await
}

async fn start_next_pending_dispatch(
    ws_stream: &mut WsStream,
    conn_epoch: u64,
    run_timeout: Duration,
    adapter: &Arc<dyn AgentAdapter>,
    runtime: &mut DaemonRuntime,
) -> bool {
    let now = Instant::now();
    while !runtime.has_in_flight_adapter() {
        let Some(next_req) = runtime.pending_dispatches.pop_front() else {
            return true;
        };
        if runtime.tombstones.contains(&next_req.run_id, now) {
            tracing::info!(
                worker_id = %runtime.worker_id,
                run_id = %next_req.run_id,
                "discarding tombstoned buffered dispatch.request without invoking adapter"
            );
            continue;
        }
        if runtime.active_runs.contains_key(&next_req.run_id) {
            continue;
        }
        return start_dispatch_request(
            ws_stream,
            next_req,
            conn_epoch,
            run_timeout,
            adapter,
            runtime,
        )
        .await;
    }
    true
}

async fn start_dispatch_request(
    ws_stream: &mut WsStream,
    req: DispatchRequestPayload,
    conn_epoch: u64,
    run_timeout: Duration,
    adapter: &Arc<dyn AgentAdapter>,
    runtime: &mut DaemonRuntime,
) -> bool {
    let run_id = req.run_id.clone();
    let generation = req.generation.max(1);
    let run_cancel = CancellationToken::new();
    let cancelled_by_control = Arc::new(AtomicBool::new(false));

    runtime.active_runs.insert(
        run_id.clone(),
        LocalActiveRun {
            generation,
            cancel: run_cancel.clone(),
            cancelled_by_control: Arc::clone(&cancelled_by_control),
            pending_outcome: None,
            outcome_sent_epoch: None,
            outcome_attempts_in_epoch: 0,
            outcome_next_retry_at: None,
        },
    );

    let started_frame = WorkerClientFrame::RunStarted {
        run_id: run_id.clone(),
        conn_epoch,
        generation,
    };
    if !send_client_frame(ws_stream, &started_frame).await {
        // Keep `active_runs`? No: we haven't spawned the adapter yet, so remove cleanly.
        runtime.active_runs.remove(&run_id);
        return false;
    }

    // Reserve the local execution slot BEFORE spawning the adapter task; released ONLY when the
    // spawned task finishes and emits `LocalRunEvent::Finished` (`REQ-048 R1`).
    runtime.in_flight_adapter_runs.insert(run_id.clone());

    // Retry any pending hub-confirmed local session commits BEFORE starting the next run so a
    // resumed session NEVER executes with a missing committed turn (`REQ-053 R4`).
    if let Err(commit_err) = runtime.flush_pending_session_commits().await {
        let _ = runtime.finished_tx.send(LocalRunFinished {
            run_id: run_id.clone(),
            outcome: LocalRunOutcome::Failed(format!(
                "ERR_INTERNAL: previous committed session turn failed to persist locally; refusing to continue with incomplete history: {commit_err}"
            )),
        });
        return true;
    }

    let skills_slice = if !req.assigned_skills.is_empty() {
        req.assigned_skills.as_slice()
    } else {
        runtime.assigned_skills.as_slice()
    };
    let system_skills_block = compile_verified_skills(skills_slice);
    let session_handle = req
        .session_handle
        .clone()
        .or_else(|| runtime.active_session_handle.clone());
    let prompt = compose_dispatch_prompt(&req);
    let invoke_req = AdapterInvokeRequest {
        run_id: run_id.clone(),
        generation,
        execution_mode: req.execution_mode,
        prompt,
        system_skills_block,
        session_handle,
        worktree_path: runtime.worktree_path.clone(),
        timeout: run_timeout,
    };

    let adapter_clone = Arc::clone(adapter);
    let delta_tx = runtime.delta_tx.clone();
    let finished_tx = runtime.finished_tx.clone();
    let dropped_deltas = Arc::clone(&runtime.dropped_deltas);

    tokio::spawn(async move {
        struct AdapterSlotGuard {
            run_id: String,
            finished_tx: mpsc::UnboundedSender<LocalRunFinished>,
            completed: bool,
        }
        impl Drop for AdapterSlotGuard {
            fn drop(&mut self) {
                if !self.completed {
                    let _ = self.finished_tx.send(LocalRunFinished {
                        run_id: self.run_id.clone(),
                        outcome: LocalRunOutcome::Failed(
                            "adapter supervisor task terminated unexpectedly".to_owned(),
                        ),
                    });
                }
            }
        }
        let mut slot_guard = AdapterSlotGuard {
            run_id: run_id.clone(),
            finished_tx: finished_tx.clone(),
            completed: false,
        };

        let (adapter_tx, mut adapter_rx) = mpsc::channel::<AdapterEvent>(32);
        let delta_tx_fwd = delta_tx.clone();
        let delta_run_id = run_id.clone();
        let dropped_deltas_fwd = Arc::clone(&dropped_deltas);
        let forwarder = tokio::spawn(async move {
            while let Some(ev) = adapter_rx.recv().await {
                if let AdapterEvent::OutputDelta(delta) = ev {
                    // Ephemeral deltas use a separate bounded channel and never block or drop
                    // terminal completion/panic notifications (`REQ-049 R2`).
                    if let Err(tokio::sync::mpsc::error::TrySendError::Full(_)) = delta_tx_fwd
                        .try_send(LocalRunDelta {
                            run_id: delta_run_id.clone(),
                            generation,
                            delta,
                        })
                    {
                        dropped_deltas_fwd.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
        });

        // Supervise the inner adapter `JoinHandle` so normal completion, timeouts, AND panics
        // deterministically deliver exactly one `LocalRunFinished` over the unbounded channel
        // (`REQ-049 R2`). On timeout, signal `run_cancel` FIRST and await adapter cleanup so the
        // entire OS process tree terminates BEFORE the local execution slot is released
        // (`REQ-052 R1`). An atomic finish-race latch ensures a late `Ok` returned after timeout
        // or cancellation can NEVER be promoted to `run.completed` (`REQ-053 R1`).
        const RACE_RUNNING: u8 = 0;
        const RACE_COMPLETED: u8 = 1;
        const RACE_TIMED_OUT: u8 = 2;

        // Compute a single absolute deadline BEFORE spawning the adapter/timer tasks so timer task
        // scheduling delay can NEVER let an execution that already crossed the wall-clock deadline
        // win completion (`REQ-054 R2`).
        let deadline = tokio::time::Instant::now() + run_timeout;
        let adapter_for_discard = Arc::clone(&adapter_clone);
        let invoke_handle = tokio::spawn(async move {
            let race = Arc::new(AtomicU8::new(RACE_RUNNING));
            let timer_cancel = run_cancel.clone();
            let timer_race = Arc::clone(&race);
            let timer = tokio::spawn(async move {
                tokio::time::sleep_until(deadline).await;
                if timer_race
                    .compare_exchange(
                        RACE_RUNNING,
                        RACE_TIMED_OUT,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    )
                    .is_ok()
                {
                    timer_cancel.cancel();
                }
            });

            let res = adapter_clone
                .invoke(invoke_req, run_cancel.clone(), adapter_tx)
                .await;
            timer.abort();

            let deadline_exceeded = tokio::time::Instant::now() >= deadline;
            if deadline_exceeded {
                let _ = race.compare_exchange(
                    RACE_RUNNING,
                    RACE_TIMED_OUT,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                );
                return Err(AdapterError::TimedOut(run_timeout));
            }

            match race.compare_exchange(
                RACE_RUNNING,
                RACE_COMPLETED,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    // Returned strictly before the absolute deadline; still reject late `Ok` if
                    // externally cancelled (Kill Switch / deadman / shutdown, `REQ-053 R1`).
                    if run_cancel.is_cancelled() {
                        Err(AdapterError::Cancelled(
                            "run cancelled prior to adapter completion".to_owned(),
                        ))
                    } else {
                        res
                    }
                }
                Err(_) => {
                    // Timeout won the race FIRST: ALWAYS surface `TimedOut` regardless of whether
                    // the adapter returned `Ok` or `Err(Cancelled)` during cleanup (`REQ-053 R1`).
                    Err(AdapterError::TimedOut(run_timeout))
                }
            }
        });

        let outcome = match invoke_handle.await {
            Ok(Ok(result)) => {
                let _ = forwarder.await;
                // Pre-validate adapter output before buffering as `Completed` so non-finite
                // `context_pct` (`NaN`/`±Inf`) and oversized `final_text` / `reasoning_text`
                // (> 256 KiB) route through `run.failed` and discard staged session history
                // (`REQ-050 R1`, `REQ-052 R4/R5`).
                match validate_adapter_result(&result) {
                    Ok(()) => LocalRunOutcome::Completed(result),
                    Err(reason) => {
                        adapter_for_discard.discard_run_session(&run_id).await;
                        LocalRunOutcome::Failed(reason)
                    }
                }
            }
            Ok(Err(err)) => {
                let _ = forwarder.await;
                adapter_for_discard.discard_run_session(&run_id).await;
                LocalRunOutcome::Failed(err.to_string())
            }
            Err(join_err) => {
                forwarder.abort();
                let _ = forwarder.await;
                adapter_for_discard.discard_run_session(&run_id).await;
                LocalRunOutcome::Failed(format!("adapter task panicked: {join_err}"))
            }
        };

        slot_guard.completed = true;
        let _ = finished_tx.send(LocalRunFinished { run_id, outcome });
    });

    true
}

fn handle_dispatch_cancel(cancel: DispatchCancelPayload, runtime: &mut DaemonRuntime) {
    let now = Instant::now();
    // Always record tombstone even if `run_id` has not started yet (`REQ-009 R2`).
    runtime.tombstones.insert(cancel.run_id.clone(), now);
    runtime
        .pending_dispatches
        .retain(|queued| queued.run_id != cancel.run_id);
    if let Some(entry) = runtime.active_runs.remove(&cancel.run_id) {
        tracing::info!(
            worker_id = %runtime.worker_id,
            run_id = %cancel.run_id,
            reason = ?cancel.reason,
            "cancelling active local run upon dispatch.cancel"
        );
        entry.cancelled_by_control.store(true, Ordering::SeqCst);
        entry.cancel.cancel();
    }
}

/// Validates adapter result constraints before buffering as `Completed` (`REQ-050 R1`, `REQ-052 R4`).
fn validate_adapter_result(res: &AdapterInvokeResult) -> Result<(), String> {
    let pct = match res.context_metric {
        ContextMetric::Exact { pct } | ContextMetric::Estimated { pct, .. } => pct,
    };
    if !pct.is_finite() {
        return Err(
            "ERR_VALIDATION: context_pct must be a finite number between 0 and 100.".to_owned(),
        );
    }
    if res.final_text.len() > MAX_FINAL_TEXT_BYTES {
        return Err(format!(
            "ERR_VALIDATION: final_text exceeds maximum size of {MAX_FINAL_TEXT_BYTES} bytes (got {} bytes).",
            res.final_text.len()
        ));
    }
    if let Some(reasoning) = res.reasoning_text.as_deref() {
        if reasoning.len() > MAX_REASONING_TEXT_BYTES {
            return Err(format!(
                "ERR_VALIDATION: reasoning_text exceeds maximum size of {MAX_REASONING_TEXT_BYTES} bytes (got {} bytes).",
                reasoning.len()
            ));
        }
    }
    Ok(())
}

/// Drops a locally buffered run ONLY AFTER the hub durably acknowledges commit via `run.acked`
/// or `worker.registered.acknowledged_runs` (`REQ-047 R2`, `REQ-050 R2`, `REQ-052 R5`, `REQ-053 R4`).
///
/// Enqueues hub-confirmed `Succeeded` turns into `pending_session_commits` and flushes them in
/// order; if local persistence fails transiently, the pending commit stays queued (and local
/// handle/metrics are NOT advanced prematurely) so duplicate acks or the next dispatch retry
/// persistence cleanly.
async fn apply_acknowledged_run(
    runtime: &mut DaemonRuntime,
    adapter: &Arc<dyn AgentAdapter>,
    run_id: &str,
    committed_status: WorkerRunStatus,
) {
    if let Some(mut completed_entry) = runtime.active_runs.remove(run_id) {
        completed_entry
            .cancelled_by_control
            .store(true, Ordering::SeqCst);
        completed_entry.cancel.cancel();
        if committed_status == WorkerRunStatus::Succeeded {
            if let Some(LocalRunOutcome::Completed(res)) = completed_entry.pending_outcome.take() {
                if !runtime
                    .pending_session_commits
                    .iter()
                    .any(|p| p.run_id == run_id)
                {
                    runtime
                        .pending_session_commits
                        .push_back(PendingSessionCommit {
                            run_id: run_id.to_owned(),
                            generation: completed_entry.generation,
                            session_handle: res.session_handle,
                            context_metric: res.context_metric,
                        });
                }
                let _ = runtime.flush_pending_session_commits().await;
            } else {
                adapter.discard_run_session(run_id).await;
            }
        } else {
            runtime
                .pending_session_commits
                .retain(|p| p.run_id != run_id);
            adapter.discard_run_session(run_id).await;
        }
    } else if committed_status == WorkerRunStatus::Succeeded {
        // Duplicate `run.acked(Succeeded)` or reconnect ack while a prior local persistence error
        // is still pending -> retry flushing queued commits (`REQ-053 R4`).
        let _ = runtime.flush_pending_session_commits().await;
    } else {
        runtime
            .pending_session_commits
            .retain(|p| p.run_id != run_id);
        adapter.discard_run_session(run_id).await;
    }
}

/// Sends `pending_outcome` for `run_id` over `ws_stream` while RETAINING the entry and outcome in
/// `runtime.active_runs` until the hub confirms durable SQLite commit via `run.acked` or
/// `worker.registered.acknowledged_run_ids` (`REQ-047 R2`, `REQ-048 R2`).
async fn flush_active_run_outcome(
    ws_stream: &mut WsStream,
    runtime: &mut DaemonRuntime,
    conn_epoch: u64,
    run_id: &str,
    outcome_ack_timeout: Duration,
) -> bool {
    let Some(entry) = runtime.active_runs.get(run_id) else {
        return true;
    };
    if entry.outcome_sent_epoch == Some(conn_epoch) {
        return true;
    }
    let generation = entry.generation;
    let Some(outcome) = entry.pending_outcome.as_ref() else {
        return true;
    };

    let frame = match outcome {
        LocalRunOutcome::Completed(res) => {
            let (context_pct, context_metric_kind) = match res.context_metric {
                ContextMetric::Exact { pct } => {
                    (Some(pct.clamp(0.0, 100.0)), Some(ContextMetricKind::Exact))
                }
                ContextMetric::Estimated { pct, .. } => (
                    Some(pct.clamp(0.0, 100.0)),
                    Some(ContextMetricKind::Estimated),
                ),
            };
            WorkerClientFrame::RunCompleted(RunCompletedPayload {
                run_id: run_id.to_owned(),
                conn_epoch,
                generation,
                final_text: res.final_text.clone(),
                reasoning_text: res.reasoning_text.clone(),
                session_handle: res.session_handle.clone(),
                usage: res.usage,
                context_pct,
                context_metric_kind,
            })
        }
        LocalRunOutcome::Failed(error_message) => WorkerClientFrame::RunFailed {
            run_id: run_id.to_owned(),
            conn_epoch,
            generation,
            error_message: error_message.clone(),
        },
    };

    if !send_client_frame(ws_stream, &frame).await {
        return false;
    }

    if let Some(entry) = runtime.active_runs.get_mut(run_id) {
        entry.outcome_sent_epoch = Some(conn_epoch);
        entry.outcome_attempts_in_epoch = entry.outcome_attempts_in_epoch.saturating_add(1);
        entry.outcome_next_retry_at = Some(tokio::time::Instant::now() + outcome_ack_timeout);
    }
    true
}

async fn wait_for_outcome_retry(next: Option<(String, tokio::time::Instant)>) -> String {
    match next {
        Some((run_id, at)) => {
            tokio::time::sleep_until(at).await;
            run_id
        }
        None => std::future::pending().await,
    }
}

async fn send_client_frame(ws_stream: &mut WsStream, frame: &WorkerClientFrame) -> bool {
    let Ok(json) = serde_json::to_string(frame) else {
        return false;
    };
    send_ws_text_with_timeout(ws_stream, json, WS_WRITE_TIMEOUT).await
}

async fn send_ws_text_with_timeout(
    ws_stream: &mut WsStream,
    text: String,
    timeout: Duration,
) -> bool {
    matches!(
        tokio::time::timeout(timeout, ws_stream.send(WsMessage::Text(text.into()))).await,
        Ok(Ok(()))
    )
}

async fn sleep_backoff_watching_deadman(
    backoff: Duration,
    runtime: &mut DaemonRuntime,
    delta_rx: &mut mpsc::Receiver<LocalRunDelta>,
    finished_rx: &mut mpsc::UnboundedReceiver<LocalRunFinished>,
    shutdown: &CancellationToken,
    state_tx: &watch::Sender<DaemonStateSnapshot>,
) -> bool {
    let wake_at = tokio::time::Instant::now() + backoff;
    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return false,
            () = wait_for_deadman(runtime.deadman_deadline) => {
                runtime
                    .cancel_all_active_runs("disconnect_grace_deadman_expired")
                    .await;
                publish_disconnected_state(state_tx, runtime);
            }
            Some(fin) = finished_rx.recv() => {
                runtime.record_disconnected_run_finished(fin).await;
            }
            Some(_delta) = delta_rx.recv() => {
                // Drop ephemeral deltas while disconnected.
            }
            () = tokio::time::sleep_until(wake_at) => {
                return true;
            }
        }
    }
}

async fn wait_for_deadman(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

const fn is_fatal_registration_error(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::ErrWorkerIdConflict
            | ErrorCode::ErrUnauthorized
            | ErrorCode::ErrValidation
            | ErrorCode::ErrHumanPrivilegeRequired
            | ErrorCode::ErrAdminPrivilegeRequired
    )
}

fn publish_connected_state(
    state_tx: &watch::Sender<DaemonStateSnapshot>,
    runtime: &DaemonRuntime,
    conn_epoch: u64,
    connection_id: &str,
    conn_token: &SecretToken,
) {
    let mut active_ids: Vec<String> = runtime.active_runs.keys().cloned().collect();
    active_ids.sort();
    let skill_slugs: Vec<String> = runtime
        .assigned_skills
        .iter()
        .map(|s| s.slug.clone())
        .collect();
    let _ = state_tx.send(DaemonStateSnapshot {
        connected: true,
        conn_epoch,
        connection_id: Some(connection_id.to_owned()),
        conn_token: Some(conn_token.clone()),
        active_generation: runtime.active_generation,
        active_run_ids: active_ids,
        assigned_skill_slugs: skill_slugs,
        last_promoted_lock: runtime.last_promoted_lock.clone(),
        dropped_delta_count: runtime.dropped_deltas.load(Ordering::SeqCst),
    });
}

fn publish_disconnected_state(
    state_tx: &watch::Sender<DaemonStateSnapshot>,
    runtime: &DaemonRuntime,
) {
    let mut active_ids: Vec<String> = runtime.active_runs.keys().cloned().collect();
    active_ids.sort();
    let skill_slugs: Vec<String> = runtime
        .assigned_skills
        .iter()
        .map(|s| s.slug.clone())
        .collect();
    let _ = state_tx.send(DaemonStateSnapshot {
        connected: false,
        conn_epoch: 0,
        connection_id: None,
        conn_token: None,
        active_generation: runtime.active_generation,
        active_run_ids: active_ids,
        assigned_skill_slugs: skill_slugs,
        last_promoted_lock: runtime.last_promoted_lock.clone(),
        dropped_delta_count: runtime.dropped_deltas.load(Ordering::SeqCst),
    });
}

/// Validates `disconnect_grace` against the ADR-006 contract bounds (`5..=120s`, `REQ-047 R4`).
pub fn validate_disconnect_grace(grace: Duration) -> Result<(), DomainError> {
    if grace < MIN_DISCONNECT_GRACE || grace > MAX_DISCONNECT_GRACE {
        return Err(DomainError::validation(format!(
            "--disconnect-grace-sec must be between {MIN_DISCONNECT_GRACE_SEC} and {MAX_DISCONNECT_GRACE_SEC} seconds (got {:.3}s).",
            grace.as_secs_f64()
        )));
    }
    Ok(())
}

/// Validates `worker_id` against `^[a-z0-9][a-z0-9_-]{0,63}$`.
pub fn validate_worker_id(id: &str) -> Result<(), DomainError> {
    if id.is_empty() || id.len() > 64 {
        return Err(DomainError::validation(
            "worker_id must be 1..=64 lowercase ASCII alphanumeric, '-' or '_' characters.",
        ));
    }
    let bytes = id.as_bytes();
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return Err(DomainError::validation(
            "worker_id must start with a lowercase ASCII letter or digit.",
        ));
    }
    if !bytes
        .iter()
        .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
    {
        return Err(DomainError::validation(
            "worker_id may contain only lowercase ASCII letters, digits, '-' and '_'.",
        ));
    }
    Ok(())
}

/// Validates that `--worktree` exists, is a directory, and that BOTH its input path and its
/// OS-canonicalized physical path (resolving symlinks and Windows junctions) plus EVERY ancestor
/// directory are isolated outside `.nexus/` and any directory containing `nexus.db`
/// (`R1`, `REQ-052 R3`, `REQ-053 R5`). Fails closed on any non-`NotFound` metadata error
/// (including `PermissionDenied`) so unverified ancestors are never skipped.
pub fn validate_and_canonicalize_worktree(path: &Path) -> Result<PathBuf, DomainError> {
    validate_worktree_with_probe(path, |candidate| std::fs::metadata(candidate).map(|_| ()))
}

fn validate_worktree_with_probe<F>(path: &Path, mut probe_hub_db: F) -> Result<PathBuf, DomainError>
where
    F: FnMut(&Path) -> std::io::Result<()>,
{
    if path.as_os_str().is_empty() {
        return Err(DomainError::validation(
            "--worktree path must not be empty.",
        ));
    }
    for comp in path.components() {
        if let Component::Normal(seg) = comp {
            if seg.to_string_lossy().eq_ignore_ascii_case(".nexus") {
                return Err(DomainError::validation(
                    "--worktree must be isolated outside any '.nexus' hub state directory.",
                ));
            }
        }
    }

    let canonical = std::fs::canonicalize(path).map_err(|err| match err.kind() {
        std::io::ErrorKind::NotFound => DomainError::validation(format!(
            "--worktree directory '{}' does not exist.",
            path.display()
        )),
        std::io::ErrorKind::PermissionDenied => DomainError::validation(format!(
            "--worktree directory '{}' permission denied: {err}",
            path.display()
        )),
        _ => DomainError::validation(format!(
            "--worktree directory '{}' could not be resolved: {err}",
            path.display()
        )),
    })?;

    let meta = std::fs::metadata(&canonical).map_err(|err| match err.kind() {
        std::io::ErrorKind::NotFound => DomainError::validation(format!(
            "--worktree directory '{}' disappeared during validation.",
            canonical.display()
        )),
        std::io::ErrorKind::PermissionDenied => DomainError::validation(format!(
            "--worktree directory '{}' permission denied: {err}",
            canonical.display()
        )),
        _ => DomainError::validation(format!(
            "--worktree directory '{}' metadata check failed: {err}",
            canonical.display()
        )),
    })?;
    if !meta.is_dir() {
        return Err(DomainError::validation(format!(
            "--worktree '{}' must be a directory.",
            canonical.display()
        )));
    }

    // Check EVERY component of the resolved physical path (catches symlinks / Windows junctions
    // aliasing into `.nexus`).
    for comp in canonical.components() {
        if let Component::Normal(seg) = comp {
            if seg.to_string_lossy().eq_ignore_ascii_case(".nexus") {
                return Err(DomainError::validation(
                    "--worktree resolved physical path lies inside a '.nexus' hub state directory.",
                ));
            }
        }
    }

    // Check the resolved directory AND ALL of its ancestors for `nexus.db`, failing closed on
    // any non-`NotFound` error (including `PermissionDenied`, `REQ-053 R5`).
    for ancestor in canonical.ancestors() {
        let candidate = ancestor.join("nexus.db");
        match probe_hub_db(&candidate) {
            Ok(()) => {
                return Err(DomainError::validation(
                    "--worktree must not point to or reside inside a hub data directory containing 'nexus.db'.",
                ));
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(DomainError::validation(format!(
                    "--worktree hub boundary check failed (fail-closed) at '{}': {err}",
                    candidate.display()
                )));
            }
        }
    }

    Ok(canonical)
}

/// Validates that `--worktree` exists, is a directory, and is isolated outside `.nexus/` (`R1`).
pub fn validate_worktree_path(path: &Path) -> Result<(), DomainError> {
    let _ = validate_and_canonicalize_worktree(path)?;
    Ok(())
}

/// Verifies each synced skill's SHA-256 digest and enforces the 64 KiB aggregate ceiling (`R1`).
pub fn compile_verified_skills(skills: &[SyncedSkillPayload]) -> Option<String> {
    if skills.is_empty() {
        return None;
    }
    let mut out = String::new();
    let mut total_bytes = 0usize;
    for skill in skills {
        let digest = Sha256::digest(skill.content_md.as_bytes());
        let actual_hex = encode_hex_lower(digest.as_slice());
        if !bool::from(
            actual_hex
                .as_bytes()
                .ct_eq(skill.sha256.trim().to_ascii_lowercase().as_bytes()),
        ) {
            tracing::warn!(
                slug = %skill.slug,
                "skipping synced skill whose content SHA-256 does not match pinned digest"
            );
            continue;
        }
        if total_bytes.saturating_add(skill.content_md.len()) > MAX_WORKER_SKILLS_BYTES {
            tracing::warn!(
                slug = %skill.slug,
                "skipping synced skill exceeding 64 KiB aggregate worker skill budget"
            );
            break;
        }
        total_bytes = total_bytes.saturating_add(skill.content_md.len());
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        out.push_str(&format!(
            "## Skill: {} ({})\n\n{}",
            skill.name, skill.slug, skill.content_md
        ));
    }
    (!out.is_empty()).then_some(out)
}

fn compose_dispatch_prompt(req: &DispatchRequestPayload) -> String {
    let mut sections = Vec::new();
    if let Some(policy) = req.ambient_policy_md.as_deref() {
        if !policy.trim().is_empty() {
            sections.push(format!(
                "### Ambient Interjection Policy\n{policy}\n\nIf you decide not to interject, respond with exactly `[[NO_REPLY]]`."
            ));
        }
    }
    if !req.recent_context.is_empty() {
        let mut ctx_lines = Vec::with_capacity(req.recent_context.len());
        for item in &req.recent_context {
            let sender = item
                .get("sender_id")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown");
            let body = item.get("body_md").and_then(|v| v.as_str()).unwrap_or("");
            if !body.is_empty() {
                ctx_lines.push(format!("[{sender}]: {body}"));
            }
        }
        if !ctx_lines.is_empty() {
            sections.push(format!("### Recent Context\n{}", ctx_lines.join("\n")));
        }
    }
    sections.push(format!("### Instruction\n{}", req.prompt_md));
    sections.join("\n\n")
}

fn detect_host_name() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
        .unwrap_or_else(|| "localhost".to_owned())
}

fn encode_hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use nexus_protocol::ws::SyncedSkillPayload;
    use sha2::{Digest, Sha256};

    use super::{
        compile_verified_skills, encode_hex_lower, validate_worker_id, validate_worktree_path,
    };

    #[test]
    fn worker_id_and_worktree_isolation_guards() {
        assert!(validate_worker_id("claude-desk").is_ok());
        assert!(validate_worker_id("BadUpper").is_err());
        assert!(validate_worker_id("../escape").is_err());

        let tmp = std::env::temp_dir().join(format!(
            "dot-nexus-wt-test-{}",
            nexus_protocol::new_uuid_v7()
        ));
        let nested_nexus = tmp.join(".nexus").join("sub");
        std::fs::create_dir_all(&nested_nexus).expect("mkdir");
        assert!(validate_worktree_path(&nested_nexus).is_err());
        assert!(validate_worktree_path(&tmp).is_ok());

        // Directory directly containing `nexus.db` is also rejected.
        std::fs::write(tmp.join("nexus.db"), b"").expect("touch nexus.db");
        assert!(validate_worktree_path(&tmp).is_err());
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn skill_compiler_rejects_tampered_sha256_and_enforces_64k_cap() {
        let valid_body = "Always run cargo test before reporting done.";
        let valid_sha = encode_hex_lower(Sha256::digest(valid_body.as_bytes()).as_slice());

        let tampered = SyncedSkillPayload {
            slug: "bad-skill".to_owned(),
            name: "Bad".to_owned(),
            content_md: "tampered body".to_owned(),
            sha256: valid_sha.clone(),
        };
        let good = SyncedSkillPayload {
            slug: "good-skill".to_owned(),
            name: "Good".to_owned(),
            content_md: valid_body.to_owned(),
            sha256: valid_sha,
        };

        let compiled = compile_verified_skills(&[tampered, good]).expect("compiled");
        assert!(compiled.contains("Good (good-skill)"));
        assert!(!compiled.contains("bad-skill"));
    }

    #[tokio::test]
    async fn disconnect_grace_enforces_adr006_5_to_120_second_bounds() {
        use std::time::Duration;

        use nexus_protocol::{AdapterKind, ErrorCode};

        use super::{AgentDaemon, AgentDaemonConfig, validate_disconnect_grace};

        assert!(validate_disconnect_grace(Duration::from_secs(5)).is_ok());
        assert!(validate_disconnect_grace(Duration::from_secs(30)).is_ok());
        assert!(validate_disconnect_grace(Duration::from_secs(120)).is_ok());

        for bad in [
            Duration::from_secs(0),
            Duration::from_secs(4),
            Duration::from_millis(4_999),
            Duration::from_millis(120_001),
            Duration::from_secs(121),
        ] {
            let err = validate_disconnect_grace(bad)
                .expect_err("out-of-range disconnect_grace must be rejected");
            assert_eq!(err.code, ErrorCode::ErrValidation);
        }

        // Direct `AgentDaemon::run_until` start path must also enforce bounds.
        let tmp = std::env::temp_dir().join(format!(
            "dot-nexus-grace-test-{}",
            nexus_protocol::new_uuid_v7()
        ));
        std::fs::create_dir_all(&tmp).expect("mkdir");
        for bad_sec in [4u64, 121u64] {
            let mut cfg = AgentDaemonConfig::with_defaults(
                "http://127.0.0.1:7700",
                "grace-worker",
                AdapterKind::ClaudeCode,
                &tmp,
            );
            cfg.disconnect_grace = Duration::from_secs(bad_sec);
            let daemon = AgentDaemon::new(cfg);
            let err = daemon
                .run_until(tokio_util::sync::CancellationToken::new())
                .await
                .expect_err("daemon startup must reject out-of-range disconnect_grace");
            assert_eq!(err.code, ErrorCode::ErrValidation);
        }
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn validate_adapter_result_rejects_oversized_reasoning_text() {
        use nexus_protocol::ContextMetric;

        use super::{MAX_REASONING_TEXT_BYTES, validate_adapter_result};
        use crate::adapter::AdapterInvokeResult;

        let ok_res = AdapterInvokeResult {
            final_text: "ok".to_owned(),
            reasoning_text: Some("r".repeat(MAX_REASONING_TEXT_BYTES)),
            session_handle: None,
            usage: None,
            context_metric: ContextMetric::Exact { pct: 10.0 },
        };
        assert!(validate_adapter_result(&ok_res).is_ok());

        let over_res = AdapterInvokeResult {
            reasoning_text: Some("r".repeat(MAX_REASONING_TEXT_BYTES + 1)),
            ..ok_res
        };
        let err = validate_adapter_result(&over_res)
            .expect_err("reasoning_text > 256 KiB must be rejected");
        assert!(err.contains("reasoning_text"));
    }

    #[test]
    fn worktree_validation_fails_closed_on_ancestor_permission_denied() {
        use nexus_protocol::ErrorCode;

        use super::validate_worktree_with_probe;

        let tmp = std::env::temp_dir().join(format!(
            "dot-nexus-r5-perm-test-{}",
            nexus_protocol::new_uuid_v7()
        ));
        let child = tmp.join("workspace");
        std::fs::create_dir_all(&child).expect("mkdir");
        let canonical_child = std::fs::canonicalize(&child).expect("canonicalize");
        let parent_db = canonical_child.parent().expect("parent").join("nexus.db");

        // Simulate `PermissionDenied` on an ancestor `nexus.db` probe -> MUST fail closed (`REQ-053 R5`).
        let err = validate_worktree_with_probe(&child, |candidate| {
            if candidate == parent_db {
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "simulated ancestor access denied",
                ))
            } else {
                Err(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "not found",
                ))
            }
        })
        .expect_err("PermissionDenied on ancestor must fail closed");
        assert_eq!(err.code, ErrorCode::ErrValidation);
        assert!(err.message.contains("fail-closed"));

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
