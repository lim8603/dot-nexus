//! Single binary entrypoint for `dot-nexus` (`interface_contract.md` §6).

mod local_llm;

use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};
use nexus_agent::{
    AgentDaemon, AgentDaemonConfig, DEFAULT_HANDOFF_CONTEXT_THRESHOLD_PCT,
    DEFAULT_HANDOFF_TURN_THRESHOLD, MAX_DISCONNECT_GRACE_SEC, MIN_DISCONNECT_GRACE_SEC,
};
use nexus_core::domain::auth::{DEFAULT_ADMIN_HUMAN_ID, is_loopback_host};
use nexus_core::domain::media::DEFAULT_MAX_UPLOAD_BYTES;
use nexus_core::domain::model::{DEFAULT_DISCONNECT_GRACE_SEC, HubConfig};
use nexus_core::infra::fs::NexusDataDir;
use nexus_core::infra::mdns::{MdnsAdvertiser, MdnsConfig};
use nexus_core::infra::store::HubStore;
use nexus_core::infra::tls::{
    ExportedCaInfo, TlsCertSource, TlsConfig, TlsRuntimeBundle, export_ca_pem, prepare_tls_runtime,
};
use nexus_core::ports::{Clock, SystemClock};
use nexus_core::service::auth::{AuthService, BootstrapOutcome};
use nexus_core::transport::http::build_router_with;
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_mcp::{McpServer, McpServerConfig};
use nexus_protocol::{
    AdapterKind, AmbientWorkersResponse, AuthModeResponse, DomainError, ErrorCode, ErrorEnvelope,
    HealthResponse, HumanWithTokenResponse, KillSwitchRequest, KillSwitchResponse, KillSwitchScope,
    KillSwitchStateDto, LeaderType, LockListResponse, ReleaseLockResponse, ResumeKillSwitchRequest,
    RoomListResponse, RoomSummary, SecretToken, SetAmbientWorkerRequest, SetRoomBudgetRequest,
    SetRoomLeaderRequest,
};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

/// Local-first, air-gapped multi-agent collaboration hub (`dot-nexus`).
#[derive(Debug, Parser)]
#[command(name = "dot-nexus", version, about, long_about = None)]
struct Cli {
    /// Subcommand to execute.
    #[command(subcommand)]
    command: Command,
}

/// CLI adapter selection flag values matching `ADR-003`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum CliAdapterKind {
    ClaudeCode,
    Codex,
    Gemini,
    OpenAiCompatible,
    GenericCommand,
}

/// Top-level `dot-nexus` subcommands (`interface_contract.md` §6).
#[derive(Debug, Subcommand)]
enum Command {
    /// Start all-in-one local hub + Web UI + optional local agent (default `127.0.0.1:7700`).
    Up {
        /// Bind host address (`127.0.0.1` loopback default; non-loopback enables HTTPS).
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        /// Listen port.
        #[arg(long, default_value_t = 7700)]
        port: u16,
        /// Hub data directory.
        #[arg(long, default_value = ".nexus")]
        data_dir: PathBuf,
        /// Persist initial human tokens to local SQLite `humans` instead of memory-only Tier 1 mode.
        #[arg(long)]
        save_tokens: bool,
        /// Disable token authentication (loopback/explicit opt-in only).
        #[arg(long)]
        no_auth: bool,
        /// Explicitly allow plaintext HTTP/WS on non-loopback interfaces.
        #[arg(long)]
        allow_insecure_http: bool,
        /// Disable LAN mDNS advertisement.
        #[arg(long)]
        no_mdns: bool,
        /// Reserved local worker configuration file path. Configure managed models in the Web UI.
        #[arg(long)]
        worker_config: Option<PathBuf>,
    },
    /// Start central hub server only (default `0.0.0.0:7700` with automatic TLS).
    Hub {
        /// Bind host address.
        #[arg(long, default_value = "0.0.0.0")]
        host: String,
        /// Listen port.
        #[arg(long, default_value_t = 7700)]
        port: u16,
        /// Hub data directory.
        #[arg(long, default_value = ".nexus")]
        data_dir: PathBuf,
        /// Custom TLS certificate PEM path.
        #[arg(long)]
        tls_cert: Option<PathBuf>,
        /// Custom TLS private key PEM path.
        #[arg(long)]
        tls_key: Option<PathBuf>,
        /// Explicitly allow plaintext HTTP/WS on non-loopback interfaces.
        #[arg(long)]
        allow_insecure_http: bool,
        /// Disable token authentication.
        #[arg(long)]
        no_auth: bool,
        /// Disable LAN mDNS advertisement.
        #[arg(long)]
        no_mdns: bool,
    },
    /// Start always-on worker daemon connecting to a hub over WebSocket.
    Agent(Box<AgentArgs>),
    /// Start MCP JSON-RPC 2.0 stdio server bridging IDE/CLI AI hosts to the hub.
    Mcp {
        /// Hub base URL.
        #[arg(long)]
        hub: String,
        /// Worker token (`dnx_w_...`), parsed directly into a redacted `SecretToken`.
        #[arg(long)]
        token: Option<SecretToken>,
        /// Custom CA PEM path.
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        /// SHA-256 certificate pin.
        #[arg(long)]
        tls_pin: Option<String>,
        /// Allow plaintext WS/HTTP to non-loopback hub.
        #[arg(long)]
        allow_insecure_http: bool,
        /// Fixed worker identifier.
        #[arg(long)]
        worker_id: String,
    },
    /// Human/Admin CLI control commands.
    Admin {
        /// Admin subcommand group.
        #[command(subcommand)]
        action: AdminCommand,
    },
    /// Print hub connectivity, TLS, rooms, workers, locks, and Kill Switch summary.
    Status {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Optional Human or Worker token, parsed directly into a redacted `SecretToken`.
        #[arg(long)]
        token: Option<SecretToken>,
        /// Custom CA PEM path.
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        /// SHA-256 certificate pin.
        #[arg(long)]
        tls_pin: Option<String>,
    },
}

/// Arguments for `dot-nexus agent` (`interface_contract.md` §6, `TASK-009`, `TASK-010`).
#[derive(Debug, Args)]
struct AgentArgs {
    /// Hub base URL.
    #[arg(long)]
    hub: String,
    /// Worker token (`dnx_w_...`), parsed directly into a redacted `SecretToken`.
    #[arg(long)]
    token: Option<SecretToken>,
    /// Custom CA PEM path for hub TLS verification.
    #[arg(long)]
    tls_ca: Option<PathBuf>,
    /// SHA-256 certificate pin for hub TLS verification.
    #[arg(long)]
    tls_pin: Option<String>,
    /// Allow plaintext WS/HTTP to non-loopback hub.
    #[arg(long)]
    allow_insecure_http: bool,
    /// Fixed worker identifier (`@worker-id` without leading `@`).
    #[arg(long)]
    worker_id: String,
    /// CLI/LLM adapter backend.
    #[arg(long, value_enum)]
    adapter: CliAdapterKind,
    /// Isolated worktree directory outside `.nexus/`.
    #[arg(long)]
    worktree: PathBuf,
    /// Optional one-time Admin takeover ticket (`dnx_t_...`), redacted in `Debug`.
    #[arg(long)]
    takeover_ticket: Option<SecretToken>,
    /// Local deadman cancellation grace period on WS disconnect (`5..=120` seconds, `ADR-006`).
    #[arg(
        long,
        default_value_t = DEFAULT_DISCONNECT_GRACE_SEC,
        value_parser = clap::value_parser!(u64).range(MIN_DISCONNECT_GRACE_SEC..=MAX_DISCONNECT_GRACE_SEC)
    )]
    disconnect_grace_sec: u64,
    /// Model identifier override.
    #[arg(long)]
    model: Option<String>,
    /// Base URL for `open-ai-compatible` adapter.
    #[arg(long)]
    base_url: Option<String>,
    /// Executable path override for CLI adapters or required program for `generic-command`.
    #[arg(long)]
    adapter_bin: Option<PathBuf>,
    /// Additional fixed argument passed to CLI / `generic-command` adapters (repeatable).
    #[arg(long = "adapter-arg", allow_hyphen_values = true)]
    adapter_args: Vec<String>,
    /// OS-enforced read-only sandbox wrapper tokens for `generic-command` (repeatable, `REQ-003 R1`).
    #[arg(long = "readonly-sandbox-cmd", allow_hyphen_values = true)]
    readonly_sandbox_cmd: Vec<String>,
    /// Pass structured JSON envelope over stdin to `generic-command` instead of plain text.
    #[arg(long)]
    generic_json_stdin: bool,
    /// Declare that a `generic-command` wrapper persists session history durably across restarts (`REQ-075 R2`).
    #[arg(long)]
    generic_durable_sessions: bool,
    /// Optional API key for `open-ai-compatible` servers (redacted in `Debug`).
    #[arg(long)]
    api_key: Option<SecretToken>,
    /// Context window token budget override for exact context % reporting.
    #[arg(long)]
    context_window: Option<u64>,
    /// Optional directory for persisting `open-ai-compatible` session history JSON files.
    #[arg(long)]
    session_store_dir: Option<PathBuf>,
    /// Automatic context handoff threshold percentage (`0` disables %-based auto-handoff, default `80`).
    #[arg(long, default_value_t = DEFAULT_HANDOFF_CONTEXT_THRESHOLD_PCT)]
    handoff_context_pct: f32,
    /// Automatic context handoff turn threshold when exact % is unavailable (`0` disables turn-based auto-handoff, default `20`).
    #[arg(long, default_value_t = DEFAULT_HANDOFF_TURN_THRESHOLD)]
    handoff_turns: u32,
}

/// Top-level `dot-nexus admin` subcommand groups (`interface_contract.md` §6).
#[derive(Debug, Subcommand)]
enum AdminCommand {
    /// Human account management and host-local `reset-admin-token` recovery (`ADR-002` §1).
    User {
        /// User action subcommand.
        #[command(subcommand)]
        action: AdminUserCommand,
    },
    /// TLS certificate inspection and host-local `export-ca` (`REQ-003 R9`, `REQ-004 R7`).
    Tls {
        /// TLS action subcommand.
        #[command(subcommand)]
        action: AdminTlsCommand,
    },
    /// Trigger room or global Kill Switch (`POST /api/v1/admin/kill-switch`).
    Kill {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Admin token (`dnx_h_<id>_...`), redacted in `Debug`.
        #[arg(long)]
        token: Option<SecretToken>,
        /// Custom CA PEM path for hub TLS verification.
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        /// Scope (`room` or `global`).
        #[arg(long, default_value = "global")]
        scope: String,
        /// Room identifier when `--scope room`.
        #[arg(long)]
        room_id: Option<String>,
        /// Optional reason note.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Explicitly resume from Kill Switch (`POST /api/v1/admin/resume`).
    Resume {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Admin token (`dnx_h_<id>_...`), redacted in `Debug`.
        #[arg(long)]
        token: Option<SecretToken>,
        /// Custom CA PEM path for hub TLS verification.
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        /// Scope (`room` or `global`).
        #[arg(long, default_value = "global")]
        scope: String,
        /// Room identifier when `--scope room`.
        #[arg(long)]
        room_id: Option<String>,
    },
    /// Dynamic room leader management (`PUT /api/v1/admin/rooms/{room_id}/leader`).
    Leader {
        /// Leader action subcommand.
        #[command(subcommand)]
        action: AdminLeaderCommand,
    },
    /// Room autonomous turn budget management (`PUT /api/v1/admin/rooms/{room_id}/budget`).
    Budget {
        /// Budget action subcommand.
        #[command(subcommand)]
        action: AdminBudgetCommand,
    },
    /// Room ambient listeners (`/api/v1/admin/rooms/{room_id}/ambient-workers`, `FR-020`).
    Ambient {
        /// Ambient action subcommand.
        #[command(subcommand)]
        action: AdminAmbientCommand,
    },
    /// Shared resource lock administrative overrides.
    Lock {
        /// Lock action subcommand.
        #[command(subcommand)]
        action: AdminLockCommand,
    },
}

/// `dot-nexus admin leader <subcommand>` actions (`interface_contract.md` §6).
#[derive(Debug, Subcommand)]
enum AdminLeaderCommand {
    /// Force-set or clear the dynamic leader of a room.
    Set {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Admin token (`dnx_h_<id>_...`), redacted in `Debug`.
        #[arg(long)]
        token: Option<SecretToken>,
        /// Custom CA PEM path for hub TLS verification.
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        /// Target room identifier.
        #[arg(long)]
        room_id: String,
        /// Target leader type (`none`, `human`, or `worker`).
        #[arg(long)]
        leader_type: String,
        /// Target `human_id` or `worker_id` (omit when `--leader-type none`).
        #[arg(long)]
        leader_id: Option<String>,
        /// Optional reason note.
        #[arg(long)]
        reason: Option<String>,
    },
}

/// `dot-nexus admin ambient <subcommand>` actions (`interface_contract.md` §6).
#[derive(Debug, Subcommand)]
enum AdminAmbientCommand {
    /// List the ambient listeners of a room.
    List {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Admin token (`dnx_h_<id>_...`), redacted in `Debug`.
        #[arg(long)]
        token: Option<SecretToken>,
        /// Custom CA PEM path for hub TLS verification.
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        /// Target room identifier.
        #[arg(long)]
        room_id: String,
    },
    /// Add a listener or change one. Omitted settings keep their current value.
    Set {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Admin token (`dnx_h_<id>_...`), redacted in `Debug`.
        #[arg(long)]
        token: Option<SecretToken>,
        /// Custom CA PEM path for hub TLS verification.
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        /// Target room identifier.
        #[arg(long)]
        room_id: String,
        /// Worker that listens.
        #[arg(long)]
        worker_id: String,
        /// Whether the worker listens (`true` or `false`).
        #[arg(long)]
        enabled: Option<bool>,
        /// Whether messages from other workers trigger it too (`true` or `false`).
        #[arg(long)]
        listen_worker_messages: Option<bool>,
        /// Quiet time in milliseconds before the worker is asked (`500..=10000`).
        #[arg(long)]
        debounce_ms: Option<u32>,
        /// Minimum seconds between two interjections (`5..=300`).
        #[arg(long)]
        cooldown_sec: Option<u32>,
        /// When to interject. Pass an empty string to return to the built-in policy.
        #[arg(long)]
        policy: Option<String>,
    },
    /// Remove a listener.
    Remove {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Admin token (`dnx_h_<id>_...`), redacted in `Debug`.
        #[arg(long)]
        token: Option<SecretToken>,
        /// Custom CA PEM path for hub TLS verification.
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        /// Target room identifier.
        #[arg(long)]
        room_id: String,
        /// Worker to remove.
        #[arg(long)]
        worker_id: String,
    },
}

/// `dot-nexus admin budget <subcommand>` actions (`interface_contract.md` §6).
#[derive(Debug, Subcommand)]
enum AdminBudgetCommand {
    /// Set a room's autonomous turn budget (`0..=50`).
    Set {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Admin token (`dnx_h_<id>_...`), redacted in `Debug`.
        #[arg(long)]
        token: Option<SecretToken>,
        /// Custom CA PEM path for hub TLS verification.
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        /// Target room identifier.
        #[arg(long)]
        room_id: String,
        /// Autonomous turn budget ceiling (`0..=50`).
        #[arg(long)]
        turn_budget: u32,
    },
}

/// `dot-nexus admin lock <subcommand>` actions (`interface_contract.md` §6).
#[derive(Debug, Subcommand)]
enum AdminLockCommand {
    /// Force-release an active shared resource lock and promote the head FIFO waiter.
    ForceRelease {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Admin token (`dnx_h_<id>_...`), redacted in `Debug`.
        #[arg(long)]
        token: Option<SecretToken>,
        /// Custom CA PEM path for hub TLS verification.
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        /// Target shared resource name.
        #[arg(long)]
        resource: String,
    },
}

/// `dot-nexus admin user <subcommand>` actions (`interface_contract.md` §6).
#[derive(Debug, Subcommand)]
enum AdminUserCommand {
    /// Host-local admin token recovery directly against `<data-dir>/nexus.db` (`REQ-008 R3`).
    ResetAdminToken {
        /// Hub data directory containing `nexus.db`.
        #[arg(long, default_value = ".nexus")]
        data_dir: PathBuf,
        /// Target active admin account ID to rotate (default: `admin`).
        #[arg(long, conflicts_with = "create_emergency_admin")]
        human_id: Option<String>,
        /// Create a brand-new emergency admin ONLY when zero active admin accounts exist.
        #[arg(long, conflicts_with = "human_id")]
        create_emergency_admin: Option<String>,
        /// Optional display name when creating an emergency admin.
        #[arg(long, requires = "create_emergency_admin")]
        display_name: Option<String>,
    },
    /// Create a new Human account over the hub Admin API (wired with HTTP client in TASK-004).
    Create {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Admin token (`dnx_h_<id>_...`).
        #[arg(long)]
        token: Option<SecretToken>,
        /// Target Human identifier slug.
        #[arg(long)]
        human_id: String,
        /// Display name.
        #[arg(long)]
        display_name: String,
        /// Role (`admin` or `member`).
        #[arg(long, default_value = "member")]
        role: String,
    },
    /// List Human accounts over the hub Admin API.
    List {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Admin token (`dnx_h_<id>_...`).
        #[arg(long)]
        token: Option<SecretToken>,
    },
    /// Update a Human account's role over the hub Admin API.
    Role {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Admin token (`dnx_h_<id>_...`).
        #[arg(long)]
        token: Option<SecretToken>,
        /// Target Human identifier.
        #[arg(long)]
        human_id: String,
        /// Target role (`admin` or `member`).
        #[arg(long)]
        role: String,
    },
    /// Rotate a Human account's token over the hub Admin API.
    Rotate {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Admin token (`dnx_h_<id>_...`).
        #[arg(long)]
        token: Option<SecretToken>,
        /// Target Human identifier.
        #[arg(long)]
        human_id: String,
    },
    /// Revoke a Human account over the hub Admin API.
    Revoke {
        /// Hub base URL.
        #[arg(long, default_value = "http://127.0.0.1:7700")]
        hub: String,
        /// Admin token (`dnx_h_<id>_...`).
        #[arg(long)]
        token: Option<SecretToken>,
        /// Target Human identifier.
        #[arg(long)]
        human_id: String,
    },
}

/// `dot-nexus admin tls <subcommand>` actions (`interface_contract.md` §6).
#[derive(Debug, Subcommand)]
enum AdminTlsCommand {
    /// Export the hub's local CA public PEM and SHA-256 fingerprint directly from `--data-dir` (`REQ-003 R9`).
    ExportCa {
        /// Hub data directory containing `tls/ca.pem`.
        #[arg(long, default_value = ".nexus")]
        data_dir: PathBuf,
        /// Optional destination path to write `ca.pem` (prints PEM to stdout when omitted).
        #[arg(long)]
        out: Option<PathBuf>,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let is_mcp = matches!(cli.command, Command::Mcp { .. });
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    if is_mcp {
        // MCP JSON-RPC 2.0 over stdio reserves stdout exclusively for protocol frames.
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .with_writer(std::io::stderr)
            .with_ansi(false)
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(env_filter).init();
    }

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("dot-nexus error: failed to initialize async runtime: {err}");
            return ExitCode::FAILURE;
        }
    };

    let outcome = rt.block_on(execute(cli.command));

    if is_mcp {
        // `McpServer::run_stdio` writes to stdout on a dedicated OS thread outside Tokio's
        // blocking pool (`REQ-065 R1`, `REQ-066 R1`) and completes teardown before returning; keep
        // runtime shutdown minimal so a stalled `\n` pipe exits well before hub lease expiry.
        rt.shutdown_timeout(Duration::from_millis(10));
    } else {
        drop(rt);
    }

    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("dot-nexus error: {err}");
            ExitCode::FAILURE
        }
    }
}

impl From<CliAdapterKind> for AdapterKind {
    fn from(value: CliAdapterKind) -> Self {
        match value {
            CliAdapterKind::ClaudeCode => Self::ClaudeCode,
            CliAdapterKind::Codex => Self::Codex,
            CliAdapterKind::Gemini => Self::Gemini,
            CliAdapterKind::OpenAiCompatible => Self::OpenAiCompatible,
            CliAdapterKind::GenericCommand => Self::GenericCommand,
        }
    }
}

async fn execute(command: Command) -> Result<(), DomainError> {
    match command {
        Command::Up {
            host,
            port,
            data_dir,
            save_tokens,
            no_auth,
            allow_insecure_http,
            no_mdns,
            worker_config: _,
        } => {
            let shutdown = spawn_ctrl_c_shutdown();
            run_hub_server(
                HubLaunchOptions {
                    host,
                    port,
                    data_dir,
                    is_up_mode: true,
                    save_tokens,
                    no_auth,
                    tls_cert: None,
                    tls_key: None,
                    allow_insecure_http,
                    no_mdns,
                },
                shutdown,
                None,
                &mut std::io::stdout(),
            )
            .await
        }
        Command::Hub {
            host,
            port,
            data_dir,
            tls_cert,
            tls_key,
            allow_insecure_http,
            no_auth,
            no_mdns,
        } => {
            let shutdown = spawn_ctrl_c_shutdown();
            run_hub_server(
                HubLaunchOptions {
                    host,
                    port,
                    data_dir,
                    is_up_mode: false,
                    save_tokens: true,
                    no_auth,
                    tls_cert,
                    tls_key,
                    allow_insecure_http,
                    no_mdns,
                },
                shutdown,
                None,
                &mut std::io::stdout(),
            )
            .await
        }
        Command::Agent(args) => {
            let AgentArgs {
                hub,
                token,
                tls_ca,
                tls_pin,
                allow_insecure_http,
                worker_id,
                adapter,
                worktree,
                takeover_ticket,
                disconnect_grace_sec,
                model,
                base_url,
                adapter_bin,
                adapter_args,
                readonly_sandbox_cmd,
                generic_json_stdin,
                generic_durable_sessions,
                api_key,
                context_window,
                session_store_dir,
                handoff_context_pct,
                handoff_turns,
            } = *args;
            let mut cfg =
                AgentDaemonConfig::with_defaults(hub, worker_id, adapter.into(), worktree);
            cfg.worker_token = token;
            cfg.takeover_ticket = takeover_ticket;
            cfg.disconnect_grace = Duration::from_secs(disconnect_grace_sec);
            cfg.tls_ca = tls_ca;
            cfg.tls_pin = tls_pin;
            cfg.allow_insecure_http = allow_insecure_http;
            cfg.model_id = model;
            cfg.base_url = base_url;
            cfg.adapter_binary = adapter_bin;
            cfg.adapter_args = adapter_args;
            cfg.readonly_sandbox_command = readonly_sandbox_cmd;
            cfg.generic_json_stdin = generic_json_stdin;
            cfg.generic_durable_sessions = generic_durable_sessions;
            cfg.openai_api_key = api_key;
            cfg.context_window_tokens = context_window;
            cfg.session_store_dir = session_store_dir;
            cfg.handoff_context_threshold_pct = handoff_context_pct;
            cfg.handoff_turn_threshold = handoff_turns;

            let daemon = AgentDaemon::try_new(cfg)?;
            let shutdown = spawn_ctrl_c_shutdown();
            daemon.run_until(shutdown).await
        }
        Command::Mcp {
            hub,
            token,
            tls_ca,
            tls_pin,
            allow_insecure_http,
            worker_id,
        } => {
            let mut cfg = McpServerConfig::with_defaults(hub, worker_id);
            cfg.worker_token = token;
            cfg.tls_ca = tls_ca;
            cfg.tls_pin = tls_pin;
            cfg.allow_insecure_http = allow_insecure_http;
            let server = McpServer::try_new(cfg)?;
            let shutdown = spawn_ctrl_c_shutdown();
            server.run_stdio(shutdown).await
        }
        Command::Admin { action } => execute_admin(action).await,
        Command::Status {
            hub,
            token,
            tls_ca,
            tls_pin,
        } => {
            if tls_pin.is_some() {
                return Err(DomainError::feature_not_enabled(
                    "Certificate pin verification (--tls-pin) for `dot-nexus status` is not yet wired; pass --tls-ca <ca.pem>.",
                ));
            }
            execute_status(&hub, token.as_ref(), tls_ca.as_deref()).await
        }
    }
}

struct HubLaunchOptions {
    host: String,
    port: u16,
    data_dir: PathBuf,
    is_up_mode: bool,
    save_tokens: bool,
    no_auth: bool,
    tls_cert: Option<PathBuf>,
    tls_key: Option<PathBuf>,
    allow_insecure_http: bool,
    no_mdns: bool,
}

fn spawn_ctrl_c_shutdown() -> CancellationToken {
    let token = CancellationToken::new();
    let cloned = token.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            tracing::info!("received Ctrl+C; shutting down dot-nexus hub cleanly");
            cloned.cancel();
        }
    });
    token
}

async fn run_hub_server<W: Write>(
    opts: HubLaunchOptions,
    shutdown: CancellationToken,
    ready_tx: Option<tokio::sync::oneshot::Sender<SocketAddr>>,
    banner_writer: &mut W,
) -> Result<(), DomainError> {
    let layout = NexusDataDir::new(&opts.data_dir);
    let tls_cfg = TlsConfig::resolve(
        &opts.host,
        opts.tls_cert,
        opts.tls_key,
        opts.allow_insecure_http,
    )?;

    // Acquire OS-level exclusive data-directory ownership (`.nexus.lock`) BEFORE initializing or
    // renewing auto-TLS keys/certificates so a rejected second hub cannot mutate `.nexus/tls/`
    // or interleave certificate/key publication (`REQ-086 R1`).
    let store = HubStore::open_file(layout.db_path())?;
    let tls_bundle = prepare_tls_runtime(&layout, &tls_cfg, &opts.host)?;
    let clock = SystemClock;
    let recovery = store.recover_on_boot(clock.now_utc()).await?;
    if recovery.offlined_workers > 0
        || recovery.cancelled_runs > 0
        || recovery.cleared_waiters > 0
        || recovery.expired_locks > 0
        || recovery.orphaned_upload_files_removed > 0
        || recovery.orphaned_upload_files_pending > 0
        || recovery.announced_handoffs > 0
    {
        tracing::info!(
            workers_offline = recovery.offlined_workers,
            runs_cancelled = recovery.cancelled_runs,
            cleared_waiters = recovery.cleared_waiters,
            expired_locks = recovery.expired_locks,
            orphaned_uploads_removed = recovery.orphaned_upload_files_removed,
            orphaned_uploads_pending_retry = recovery.orphaned_upload_files_pending,
            announced_handoffs = recovery.announced_handoffs,
            "completed SQLite boot recovery"
        );
    }
    if let Err(err) = store.sweep_pending_file_deletions(&layout).await {
        tracing::warn!(error = %err, "boot pending file deletion sweep reported an error");
    }

    let hub_config = HubConfig {
        data_dir: opts.data_dir.clone(),
        bind_host: opts.host.clone(),
        auth_enabled: !opts.no_auth,
        tls_enabled: tls_cfg.enabled,
        is_up_mode: opts.is_up_mode,
        save_tokens: opts.save_tokens,
        allow_insecure_http: opts.allow_insecure_http,
        max_upload_bytes: DEFAULT_MAX_UPLOAD_BYTES,
        ..HubConfig::default()
    };

    let (state, _bus) = AppState::with_defaults(hub_config.clone(), store);
    let boot = state.auth.bootstrap().await?;
    let lock_sweeper = state.lock.spawn_expiry_sweeper(shutdown.clone());
    let state = Arc::new(state);
    let local_llm =
        (opts.is_up_mode && !opts.no_auth && !tls_cfg.enabled && is_loopback_host(&opts.host))
            .then(|| {
                Arc::new(local_llm::LocalLlm::new(
                    Arc::clone(&state),
                    shutdown.clone(),
                ))
            });
    let router = match &local_llm {
        Some(models) => build_router_with(state, models.routes()),
        None => build_router(state),
    };

    let server = BoundHubServer::bind(
        &opts.host,
        opts.port,
        router,
        tls_bundle.as_ref().map(|b| Arc::clone(&b.server_config)),
    )
    .await?;
    let local_addr = server.local_addr();
    if let Some(models) = &local_llm {
        models.set_addr(local_addr);
    }

    let mdns = MdnsAdvertiser::start(
        &MdnsConfig {
            enabled: !opts.no_mdns,
            port: local_addr.port(),
            instance_name: None,
        },
        &opts.host,
        tls_cfg.enabled,
    );

    write_hub_startup_banner(
        banner_writer,
        &hub_config,
        local_addr,
        &boot,
        tls_bundle.as_ref(),
        mdns.is_some(),
    )?;

    if let Some(tx) = ready_tx {
        let _ = tx.send(local_addr);
    }

    let serve_res = server.serve_until(shutdown.clone()).await;
    shutdown.cancel();
    if let Some(models) = local_llm {
        models.finish().await;
    }
    let _ = lock_sweeper.await;
    drop(mdns);
    serve_res
}

fn write_hub_startup_banner<W: Write>(
    writer: &mut W,
    config: &HubConfig,
    local_addr: SocketAddr,
    boot: &BootstrapOutcome,
    tls_bundle: Option<&TlsRuntimeBundle>,
    mdns_active: bool,
) -> Result<(), DomainError> {
    let scheme = if config.tls_enabled { "https" } else { "http" };
    let mode_label = if config.is_up_mode {
        "up (Tier 1 local-user)"
    } else {
        "hub (Tier 2 server)"
    };
    let io_res = (|| -> std::io::Result<()> {
        writeln!(
            writer,
            "dot-nexus {mode_label} listening on {scheme}://{local_addr}"
        )?;
        if config.is_up_mode && !is_loopback_host(&config.bind_host) {
            writeln!(
                writer,
                "NOTICE: `up --host {}` encrypts LAN transport but remains Tier 1 (same-OS-user) isolation.",
                config.bind_host
            )?;
        }
        if config.allow_insecure_http && !config.tls_enabled && !is_loopback_host(&config.bind_host)
        {
            writeln!(
                writer,
                "WARNING: Plaintext HTTP/WS enabled on non-loopback bind (--allow-insecure-http)."
            )?;
        }
        if !config.auth_enabled {
            writeln!(
                writer,
                "WARNING: Authentication disabled (--no-auth); Worker channel isolation remains active."
            )?;
        }
        if let Some(bundle) = tls_bundle {
            writeln!(
                writer,
                "TLS SHA-256 (--tls-pin): {}",
                bundle.fingerprint_sha256
            )?;
            if matches!(bundle.source, TlsCertSource::AutoLocalCa { .. }) {
                writeln!(
                    writer,
                    "Export local CA for remote browsers/agents: dot-nexus admin tls export-ca --data-dir {} --out ca.pem",
                    config.data_dir.display()
                )?;
            }
        }
        if mdns_active {
            writeln!(
                writer,
                "mDNS LAN discovery: enabled (_dot-nexus._tcp.local.)"
            )?;
        }
        if let Some(admin_tok) = &boot.initial_admin_token {
            let scope_note = if boot.admin_token_ephemeral {
                "memory-only for this `up` session"
            } else {
                "persisted hash; shown once"
            };
            writeln!(writer, "Initial Admin token ({scope_note}):")?;
            writeln!(writer, "{}", admin_tok.expose())?;
        }
        if let Some(worker_tok) = &boot.initial_worker_token {
            writeln!(writer, "Cluster Worker registration token (shown once):")?;
            writeln!(writer, "{}", worker_tok.expose())?;
        }
        writer.flush()?;
        Ok(())
    })();

    io_res.map_err(|err| {
        DomainError::new(
            ErrorCode::ErrInternal,
            format!("Failed to write or flush hub startup banner/credentials to stdout: {err}"),
        )
    })
}

async fn execute_status(
    hub_url: &str,
    token: Option<&SecretToken>,
    tls_ca: Option<&Path>,
) -> Result<(), DomainError> {
    let mut builder = reqwest::Client::builder()
        .use_rustls_tls()
        .timeout(Duration::from_secs(10));
    if let Some(ca_path) = tls_ca {
        let ca_bytes = std::fs::read(ca_path).map_err(|err| {
            DomainError::validation(format!(
                "Failed to read --tls-ca file '{}': {err}",
                ca_path.display()
            ))
        })?;
        let cert = reqwest::Certificate::from_pem(&ca_bytes).map_err(|err| {
            DomainError::validation(format!(
                "Failed to parse PEM CA certificate '{}': {err}",
                ca_path.display()
            ))
        })?;
        builder = builder.add_root_certificate(cert);
    }
    let client = builder.build().map_err(|err| {
        DomainError::new(
            ErrorCode::ErrInternal,
            format!("Failed to construct HTTP status client: {err}"),
        )
    })?;

    let base = hub_url.trim_end_matches('/');
    let health: HealthResponse = client
        .get(format!("{base}/api/v1/health"))
        .send()
        .await
        .map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Failed to reach hub at '{base}': {err}"),
            )
        })?
        .error_for_status()
        .map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Hub health check returned error status: {err}"),
            )
        })?
        .json()
        .await
        .map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Failed to decode hub health response: {err}"),
            )
        })?;

    let mode: AuthModeResponse = client
        .get(format!("{base}/api/v1/auth/mode"))
        .send()
        .await
        .map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Failed to query hub auth mode: {err}"),
            )
        })?
        .error_for_status()
        .map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Hub auth mode returned error status: {err}"),
            )
        })?
        .json()
        .await
        .map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Failed to decode hub auth mode response: {err}"),
            )
        })?;

    let (rooms_count, locks_counts) = if let Some(tok) = token {
        let rooms: RoomListResponse = client
            .get(format!("{base}/api/v1/rooms"))
            .bearer_auth(tok.expose())
            .send()
            .await
            .map_err(|err| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    format!("Failed to query hub rooms: {err}"),
                )
            })?
            .error_for_status()
            .map_err(|err| {
                DomainError::unauthorized(format!(
                    "Hub rejected status credential when listing rooms: {err}"
                ))
            })?
            .json()
            .await
            .map_err(|err| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    format!("Failed to decode hub rooms response: {err}"),
                )
            })?;
        let locks: LockListResponse = client
            .get(format!("{base}/api/v1/locks"))
            .bearer_auth(tok.expose())
            .send()
            .await
            .map_err(|err| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    format!("Failed to query hub locks: {err}"),
                )
            })?
            .error_for_status()
            .map_err(|err| {
                DomainError::unauthorized(format!(
                    "Hub rejected status credential when listing locks: {err}"
                ))
            })?
            .json()
            .await
            .map_err(|err| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    format!("Failed to decode hub locks response: {err}"),
                )
            })?;
        (
            Some(rooms.rooms.len()),
            Some((locks.locks.len(), locks.waiters.len())),
        )
    } else {
        (None, None)
    };

    let mut stdout = std::io::stdout().lock();
    let io_res = (|| -> std::io::Result<()> {
        writeln!(stdout, "Hub: {base}")?;
        writeln!(
            stdout,
            "Status: {} (version {}, protocol v{})",
            health.status, health.version, health.protocol_version
        )?;
        writeln!(
            stdout,
            "Auth: {} | TLS: {}",
            if mode.auth_enabled {
                "enabled"
            } else {
                "disabled (--no-auth)"
            },
            if mode.tls_enabled {
                "enabled"
            } else {
                "disabled"
            }
        )?;
        if let Some(count) = rooms_count {
            writeln!(stdout, "Rooms: {count}")?;
        }
        if let Some((active_locks, waiting_count)) = locks_counts {
            writeln!(
                stdout,
                "Locks: {active_locks} active, {waiting_count} waiting"
            )?;
        }
        stdout.flush()?;
        Ok(())
    })();
    io_res.map_err(|err| {
        DomainError::new(
            ErrorCode::ErrInternal,
            format!("Failed to write status output: {err}"),
        )
    })
}

async fn execute_admin(action: AdminCommand) -> Result<(), DomainError> {
    match action {
        AdminCommand::User {
            action:
                AdminUserCommand::ResetAdminToken {
                    data_dir,
                    human_id,
                    create_emergency_admin,
                    display_name,
                },
        } => {
            let layout = NexusDataDir::new(&data_dir);
            let db_path = layout.db_path();
            if !db_path.exists() {
                return Err(DomainError::not_found(format!(
                    "Hub database not found at {}.",
                    db_path.display()
                )));
            }
            let store = HubStore::open_file(&db_path)?;
            let clock = SystemClock;

            let issued = if let Some(emergency_id) = create_emergency_admin {
                AuthService::create_emergency_admin_local(
                    &store,
                    &clock,
                    &emergency_id,
                    display_name.as_deref(),
                )
                .await?
            } else {
                let target = human_id.as_deref().unwrap_or(DEFAULT_ADMIN_HUMAN_ID);
                AuthService::reset_admin_token_local(&store, &clock, target).await?
            };

            let mut stdout = std::io::stdout().lock();
            write_reset_admin_token_output(&mut stdout, &issued, &data_dir)
        }
        AdminCommand::Tls {
            action: AdminTlsCommand::ExportCa { data_dir, out },
        } => {
            let layout = NexusDataDir::new(&data_dir);
            let info = export_ca_pem(&layout, out.as_deref())?;
            let mut stdout = std::io::stdout().lock();
            write_export_ca_output(&mut stdout, &info)
        }
        AdminCommand::User { .. } => Err(DomainError::feature_not_enabled(
            "Remote `dot-nexus admin user` HTTP client commands will be wired in a follow-up task.",
        )),
        AdminCommand::Kill {
            hub,
            token,
            tls_ca,
            scope,
            room_id,
            reason,
        } => {
            let parsed_scope = parse_cli_kill_scope(&scope)?;
            if let Some(rid) = room_id.as_deref() {
                nexus_core::domain::mention::validate_slug(rid, "room_id")?;
            }
            let client = build_cli_http_client(tls_ca.as_deref())?;
            let url = build_admin_endpoint_url(&hub, &["api", "v1", "admin", "kill-switch"])?;
            let resp: KillSwitchResponse = send_admin_json_request(
                &client,
                reqwest::Method::POST,
                url,
                token.as_ref(),
                &KillSwitchRequest {
                    scope: parsed_scope,
                    room_id,
                    reason,
                },
            )
            .await?;
            let mut stdout = std::io::stdout().lock();
            write_line_checked(
                &mut stdout,
                &format!(
                    "Kill Switch active (global={}, rooms=[{}]): cancelled {} run(s), {} thread(s).",
                    resp.state.global,
                    resp.state.rooms.join(", "),
                    resp.cancelled_runs,
                    resp.cancelled_threads
                ),
            )
        }
        AdminCommand::Resume {
            hub,
            token,
            tls_ca,
            scope,
            room_id,
        } => {
            let parsed_scope = parse_cli_kill_scope(&scope)?;
            if let Some(rid) = room_id.as_deref() {
                nexus_core::domain::mention::validate_slug(rid, "room_id")?;
            }
            let client = build_cli_http_client(tls_ca.as_deref())?;
            let url = build_admin_endpoint_url(&hub, &["api", "v1", "admin", "resume"])?;
            let state: KillSwitchStateDto = send_admin_json_request(
                &client,
                reqwest::Method::POST,
                url,
                token.as_ref(),
                &ResumeKillSwitchRequest {
                    scope: parsed_scope,
                    room_id,
                },
            )
            .await?;
            let mut stdout = std::io::stdout().lock();
            write_line_checked(
                &mut stdout,
                &format!(
                    "Kill Switch resumed (global={}, rooms=[{}]).",
                    state.global,
                    state.rooms.join(", ")
                ),
            )
        }
        AdminCommand::Leader {
            action:
                AdminLeaderCommand::Set {
                    hub,
                    token,
                    tls_ca,
                    room_id,
                    leader_type,
                    leader_id,
                    reason,
                },
        } => {
            nexus_core::domain::mention::validate_slug(&room_id, "room_id")?;
            if let Some(lid) = leader_id.as_deref() {
                nexus_core::domain::mention::validate_slug(lid, "leader_id")?;
            }
            let parsed_type = parse_cli_leader_type(&leader_type)?;
            let client = build_cli_http_client(tls_ca.as_deref())?;
            let url = build_admin_endpoint_url(
                &hub,
                &["api", "v1", "admin", "rooms", &room_id, "leader"],
            )?;
            let room: RoomSummary = send_admin_json_request(
                &client,
                reqwest::Method::PUT,
                url,
                token.as_ref(),
                &SetRoomLeaderRequest {
                    leader_type: parsed_type,
                    leader_id,
                    reason,
                },
            )
            .await?;
            let mut stdout = std::io::stdout().lock();
            write_line_checked(
                &mut stdout,
                &format!(
                    "Room '{}' leader updated: {:?} ({}).",
                    room.room_id,
                    room.leader_type,
                    room.leader_id.as_deref().unwrap_or("none")
                ),
            )
        }
        AdminCommand::Budget {
            action:
                AdminBudgetCommand::Set {
                    hub,
                    token,
                    tls_ca,
                    room_id,
                    turn_budget,
                },
        } => {
            nexus_core::domain::mention::validate_slug(&room_id, "room_id")?;
            let client = build_cli_http_client(tls_ca.as_deref())?;
            let url = build_admin_endpoint_url(
                &hub,
                &["api", "v1", "admin", "rooms", &room_id, "budget"],
            )?;
            let room: RoomSummary = send_admin_json_request(
                &client,
                reqwest::Method::PUT,
                url,
                token.as_ref(),
                &SetRoomBudgetRequest { turn_budget },
            )
            .await?;
            let mut stdout = std::io::stdout().lock();
            write_line_checked(
                &mut stdout,
                &format!(
                    "Room '{}' turn budget updated: {}/{}.",
                    room.room_id, room.auto_turn_count, room.turn_budget
                ),
            )
        }
        AdminCommand::Ambient { action } => run_admin_ambient(action).await,
        AdminCommand::Lock {
            action:
                AdminLockCommand::ForceRelease {
                    hub,
                    token,
                    tls_ca,
                    resource,
                },
        } => {
            nexus_core::domain::mention::validate_slug(&resource, "resource")?;
            let client = build_cli_http_client(tls_ca.as_deref())?;
            let url = build_admin_endpoint_url(
                &hub,
                &["api", "v1", "admin", "locks", &resource, "force-release"],
            )?;
            let resp: ReleaseLockResponse = send_admin_json_request(
                &client,
                reqwest::Method::POST,
                url,
                token.as_ref(),
                &EmptyJsonBody {},
            )
            .await?;
            let mut stdout = std::io::stdout().lock();
            write_line_checked(
                &mut stdout,
                &format!(
                    "Lock '{resource}' force-released (promoted={}).",
                    resp.promoted_worker_id.as_deref().unwrap_or("none")
                ),
            )
        }
    }
}

#[derive(serde::Serialize)]
struct EmptyJsonBody {}

fn build_cli_http_client(tls_ca: Option<&Path>) -> Result<reqwest::Client, DomainError> {
    let mut builder = reqwest::Client::builder()
        .use_rustls_tls()
        .timeout(Duration::from_secs(15));
    if let Some(ca_path) = tls_ca {
        let ca_bytes = std::fs::read(ca_path).map_err(|err| {
            DomainError::validation(format!(
                "Failed to read --tls-ca file '{}': {err}",
                ca_path.display()
            ))
        })?;
        let cert = reqwest::Certificate::from_pem(&ca_bytes).map_err(|err| {
            DomainError::validation(format!(
                "Failed to parse PEM CA certificate '{}': {err}",
                ca_path.display()
            ))
        })?;
        builder = builder.add_root_certificate(cert);
    }
    builder.build().map_err(|err| {
        DomainError::new(
            ErrorCode::ErrInternal,
            format!("Failed to construct HTTP CLI client: {err}"),
        )
    })
}

fn parse_cli_kill_scope(raw: &str) -> Result<KillSwitchScope, DomainError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "global" => Ok(KillSwitchScope::Global),
        "room" => Ok(KillSwitchScope::Room),
        other => Err(DomainError::validation(format!(
            "Invalid --scope '{other}'; expected 'global' or 'room'."
        ))),
    }
}

fn parse_cli_leader_type(raw: &str) -> Result<LeaderType, DomainError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "none" => Ok(LeaderType::None),
        "human" => Ok(LeaderType::Human),
        "worker" => Ok(LeaderType::Worker),
        other => Err(DomainError::validation(format!(
            "Invalid --leader-type '{other}'; expected 'none', 'human', or 'worker'."
        ))),
    }
}

fn build_admin_endpoint_url(hub: &str, segments: &[&str]) -> Result<reqwest::Url, DomainError> {
    let mut url = reqwest::Url::parse(hub)
        .map_err(|err| DomainError::validation(format!("Invalid --hub URL '{hub}': {err}")))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(DomainError::validation(format!(
            "Unsupported --hub URL scheme '{}'; expected 'http' or 'https'.",
            url.scheme()
        )));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(DomainError::validation(
            "--hub base URL must not contain query parameters or fragments.",
        ));
    }
    {
        let mut path_segments = url.path_segments_mut().map_err(|()| {
            DomainError::validation(format!("--hub URL '{hub}' cannot be a base URL."))
        })?;
        path_segments.pop_if_empty();
        for seg in segments {
            path_segments.push(seg);
        }
    }
    Ok(url)
}

async fn run_admin_ambient(action: AdminAmbientCommand) -> Result<(), DomainError> {
    let (hub, token, tls_ca, room_id, method, remove_id, body) = match action {
        AdminAmbientCommand::List {
            hub,
            token,
            tls_ca,
            room_id,
        } => (
            hub,
            token,
            tls_ca,
            room_id,
            reqwest::Method::GET,
            None,
            None,
        ),
        AdminAmbientCommand::Set {
            hub,
            token,
            tls_ca,
            room_id,
            worker_id,
            enabled,
            listen_worker_messages,
            debounce_ms,
            cooldown_sec,
            policy,
        } => {
            let body = SetAmbientWorkerRequest {
                worker_id,
                enabled,
                listen_worker_messages,
                debounce_ms,
                cooldown_sec,
                interjection_policy_md: policy,
            };
            (
                hub,
                token,
                tls_ca,
                room_id,
                reqwest::Method::PUT,
                None,
                Some(body),
            )
        }
        AdminAmbientCommand::Remove {
            hub,
            token,
            tls_ca,
            room_id,
            worker_id,
        } => {
            let method = reqwest::Method::DELETE;
            (hub, token, tls_ca, room_id, method, Some(worker_id), None)
        }
    };
    nexus_core::domain::mention::validate_slug(&room_id, "room_id")?;
    let client = build_cli_http_client(tls_ca.as_deref())?;
    let mut url = build_admin_endpoint_url(
        &hub,
        &["api", "v1", "admin", "rooms", &room_id, "ambient-workers"],
    )?;
    if let Some(worker_id) = remove_id {
        url.query_pairs_mut().append_pair("worker_id", &worker_id);
    }
    let settings: AmbientWorkersResponse =
        send_admin_json_request(&client, method, url, token.as_ref(), &body).await?;

    let mut stdout = std::io::stdout().lock();
    if settings.workers.is_empty() {
        return write_line_checked(
            &mut stdout,
            &format!("Room '{}' has no ambient listeners.", settings.room_id),
        );
    }
    for worker in &settings.workers {
        write_line_checked(
            &mut stdout,
            &format!(
                "@{}: {}, listens to {}, debounce {} ms, cooldown {} s, {} policy",
                worker.worker_id,
                if worker.enabled {
                    "enabled"
                } else {
                    "disabled"
                },
                if worker.listen_worker_messages {
                    "humans and workers"
                } else {
                    "humans"
                },
                worker.debounce_ms,
                worker.cooldown_sec,
                if worker.interjection_policy_md.trim().is_empty() {
                    "built-in"
                } else {
                    "custom"
                },
            ),
        )?;
    }
    Ok(())
}

async fn send_admin_json_request<B: serde::Serialize, R: serde::de::DeserializeOwned>(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: reqwest::Url,
    token: Option<&SecretToken>,
    body: &B,
) -> Result<R, DomainError> {
    let url_display = url.as_str().to_owned();
    let mut req = client.request(method, url).json(body);
    if let Some(tok) = token {
        req = req.bearer_auth(tok.expose());
    }
    let resp = req.send().await.map_err(|err| {
        DomainError::new(
            ErrorCode::ErrInternal,
            format!("Failed to contact hub endpoint '{url_display}': {err}"),
        )
    })?;
    let status = resp.status();
    if !status.is_success() {
        if let Ok(env) = resp.json::<ErrorEnvelope>().await {
            return Err(DomainError::new(env.error.code, env.error.message));
        }
        return Err(DomainError::new(
            if status == reqwest::StatusCode::UNAUTHORIZED {
                ErrorCode::ErrUnauthorized
            } else if status == reqwest::StatusCode::FORBIDDEN {
                ErrorCode::ErrAdminPrivilegeRequired
            } else if status == reqwest::StatusCode::NOT_FOUND {
                ErrorCode::ErrNotFound
            } else {
                ErrorCode::ErrInternal
            },
            format!("Hub returned HTTP {status} for '{url_display}'."),
        ));
    }
    resp.json::<R>().await.map_err(|err| {
        DomainError::new(
            ErrorCode::ErrInternal,
            format!("Failed to decode hub response from '{url_display}': {err}"),
        )
    })
}

fn write_line_checked<W: Write>(writer: &mut W, line: &str) -> Result<(), DomainError> {
    let res = (|| -> std::io::Result<()> {
        writeln!(writer, "{line}")?;
        writer.flush()?;
        Ok(())
    })();
    res.map_err(|err| {
        DomainError::new(
            ErrorCode::ErrInternal,
            format!("Failed to write CLI output to stdout: {err}"),
        )
    })
}

/// Writes and flushes the one-time rotated admin token to `writer`, returning a failure exit error
/// with host-local re-rotation instructions if stdout writing or flushing fails (`REQ-022 R7`).
fn write_reset_admin_token_output<W: Write>(
    writer: &mut W,
    issued: &HumanWithTokenResponse,
    data_dir: &Path,
) -> Result<(), DomainError> {
    let io_res = (|| -> std::io::Result<()> {
        writeln!(
            writer,
            "Admin token issued for '{}' (shown once; previous sessions revoked):",
            issued.human.human_id
        )?;
        writeln!(writer, "{}", issued.token.expose())?;
        writer.flush()?;
        Ok(())
    })();

    io_res.map_err(|err| {
        DomainError::new(
            ErrorCode::ErrInternal,
            format!(
                "Failed to write or flush rotated admin token to stdout ({err}). \
                 The new token hash was committed and previous sessions were revoked; \
                 the raw token cannot be reprinted — re-run `dot-nexus admin user reset-admin-token \
                 --data-dir {} --human-id {}` locally on the hub host to rotate and issue a fresh token.",
                data_dir.display(),
                issued.human.human_id
            ),
        )
    })
}

/// Writes and flushes `export-ca` output to `writer`, propagating any stdout write/flush failure (`REQ-022 R7`).
fn write_export_ca_output<W: Write>(
    writer: &mut W,
    info: &ExportedCaInfo,
) -> Result<(), DomainError> {
    let io_res = (|| -> std::io::Result<()> {
        if let Some(dest) = &info.written_to {
            writeln!(
                writer,
                "Exported local CA certificate to: {}",
                dest.display()
            )?;
        } else {
            write!(writer, "{}", info.ca_pem)?;
        }
        writeln!(writer, "SHA-256 (--tls-pin): {}", info.fingerprint_sha256)?;
        writeln!(writer, "SHA-256 (fingerprint): {}", info.fingerprint_colon)?;
        writer.flush()?;
        Ok(())
    })();

    io_res.map_err(|err| {
        DomainError::new(
            ErrorCode::ErrInternal,
            format!("Failed to write or flush exported CA certificate output ({err})."),
        )
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::{TimeZone, Utc};
    use clap::Parser;
    use nexus_core::domain::model::HubConfig;
    use nexus_core::infra::fs::NexusDataDir;
    use nexus_core::infra::store::HubStore;
    use nexus_core::infra::tls::{TlsConfig, prepare_tls_runtime};
    use nexus_core::ports::{Clock, FixedClock, RecordingEventPublisher};
    use nexus_core::service::auth::AuthService;
    use nexus_protocol::new_uuid_v7;

    use super::{AdminCommand, AdminTlsCommand, AdminUserCommand, Cli, Command, execute};

    #[test]
    fn cli_defaults_match_bind_address_contract() {
        let up = Cli::try_parse_from(["dot-nexus", "up"]).expect("parse up");
        match up.command {
            Command::Up {
                host,
                port,
                no_auth,
                ..
            } => {
                assert_eq!(host, "127.0.0.1");
                assert_eq!(port, 7700);
                assert!(!no_auth);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let hub = Cli::try_parse_from(["dot-nexus", "hub"]).expect("parse hub");
        match hub.command {
            Command::Hub { host, port, .. } => {
                assert_eq!(host, "0.0.0.0");
                assert_eq!(port, 7700);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn cli_debug_output_redacts_tokens_and_takeover_tickets() {
        let agent = Cli::try_parse_from([
            "dot-nexus",
            "agent",
            "--hub",
            "http://127.0.0.1:7700",
            "--token",
            "dnx_w_super_secret_worker",
            "--takeover-ticket",
            "dnx_t_super_secret_ticket",
            "--worker-id",
            "claude-desk",
            "--adapter",
            "claude-code",
            "--worktree",
            ".",
        ])
        .expect("parse agent");
        let agent_dbg = format!("{agent:?}");
        assert!(!agent_dbg.contains("dnx_w_super_secret_worker"));
        assert!(!agent_dbg.contains("dnx_t_super_secret_ticket"));
        assert!(agent_dbg.contains("[REDACTED]"));

        let mcp = Cli::try_parse_from([
            "dot-nexus",
            "mcp",
            "--hub",
            "http://127.0.0.1:7700",
            "--token",
            "dnx_w_super_secret_mcp",
            "--worker-id",
            "mcp-ide",
        ])
        .expect("parse mcp");
        let mcp_dbg = format!("{mcp:?}");
        assert!(!mcp_dbg.contains("dnx_w_super_secret_mcp"));
        assert!(mcp_dbg.contains("[REDACTED]"));

        let status =
            Cli::try_parse_from(["dot-nexus", "status", "--token", "dnx_h_admin_super_secret"])
                .expect("parse status");
        let status_dbg = format!("{status:?}");
        assert!(!status_dbg.contains("dnx_h_admin_super_secret"));
        assert!(status_dbg.contains("[REDACTED]"));

        let admin_list = Cli::try_parse_from([
            "dot-nexus",
            "admin",
            "user",
            "list",
            "--token",
            "dnx_h_admin_cli_secret",
        ])
        .expect("parse admin user list");
        let admin_dbg = format!("{admin_list:?}");
        assert!(!admin_dbg.contains("dnx_h_admin_cli_secret"));
        assert!(admin_dbg.contains("[REDACTED]"));
    }

    #[tokio::test]
    async fn host_local_admin_reset_and_tls_export_ca_cli_commands_succeed() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-cli-local-test-{}", new_uuid_v7()));
        let data_dir = base_tmp.join("nexus");
        let layout = NexusDataDir::new(&data_dir);

        // Prepare persistent DB + Auto-TLS materials.
        let store = Arc::new(HubStore::open_file(layout.db_path()).expect("open db"));
        let clock = Arc::new(FixedClock::new(
            Utc.with_ymd_and_hms(2026, 11, 28, 16, 0, 0).unwrap(),
        ));
        let svc = AuthService::new(
            HubConfig {
                data_dir: data_dir.clone(),
                is_up_mode: false,
                save_tokens: true,
                ..HubConfig::default()
            },
            Arc::clone(&store),
            clock,
            Arc::new(RecordingEventPublisher::new()),
        );
        let boot = svc.bootstrap().await.expect("bootstrap");
        let original_token = boot.initial_admin_token.expect("original admin token");
        drop(svc);
        drop(store);

        let tls_cfg = TlsConfig::resolve("0.0.0.0", None, None, false).expect("tls");
        let bundle = prepare_tls_runtime(&layout, &tls_cfg, "0.0.0.0")
            .expect("prepare tls")
            .expect("tls enabled");

        // 1. Run `dot-nexus admin user reset-admin-token --data-dir <dir>`
        let reset_cli = Cli::try_parse_from([
            "dot-nexus",
            "admin",
            "user",
            "reset-admin-token",
            "--data-dir",
            data_dir.to_str().expect("utf8 path"),
        ])
        .expect("parse reset-admin-token");
        assert!(matches!(
            reset_cli.command,
            Command::Admin {
                action: AdminCommand::User {
                    action: AdminUserCommand::ResetAdminToken { .. }
                }
            }
        ));
        execute(reset_cli.command)
            .await
            .expect("reset-admin-token executes locally");

        // Verify original token is now invalid after local reset!
        let store2 = Arc::new(HubStore::open_file(layout.db_path()).expect("reopen db"));
        let svc2 = AuthService::new(
            HubConfig {
                data_dir: data_dir.clone(),
                is_up_mode: false,
                save_tokens: true,
                ..HubConfig::default()
            },
            Arc::clone(&store2),
            Arc::new(FixedClock::new(
                Utc.with_ymd_and_hms(2026, 11, 28, 16, 1, 0).unwrap(),
            )),
            Arc::new(RecordingEventPublisher::new()),
        );
        svc2.bootstrap().await.expect("re-bootstrap");
        assert!(svc2.login(&original_token).await.is_err());
        drop(svc2);
        drop(store2);

        // 2. Run `dot-nexus admin tls export-ca --data-dir <dir> --out <out>`
        let out_ca = base_tmp.join("cli-ca.pem");
        let export_cli = Cli::try_parse_from([
            "dot-nexus",
            "admin",
            "tls",
            "export-ca",
            "--data-dir",
            data_dir.to_str().expect("utf8 path"),
            "--out",
            out_ca.to_str().expect("utf8 out path"),
        ])
        .expect("parse export-ca");
        assert!(matches!(
            export_cli.command,
            Command::Admin {
                action: AdminCommand::Tls {
                    action: AdminTlsCommand::ExportCa { .. }
                }
            }
        ));
        execute(export_cli.command)
            .await
            .expect("export-ca executes locally");
        assert_eq!(
            std::fs::read_to_string(&out_ca).expect("read exported ca"),
            bundle.ca_pem.expect("ca pem")
        );

        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[test]
    fn reset_admin_token_output_propagates_write_and_flush_failures_with_rerotation_hint() {
        use nexus_protocol::{HumanAccountDto, HumanRole, HumanWithTokenResponse, SecretToken};
        use std::io::{self, Write};

        struct FailWriter {
            fail_on_write: bool,
            fail_on_flush: bool,
        }

        impl Write for FailWriter {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                if self.fail_on_write {
                    Err(io::Error::new(io::ErrorKind::BrokenPipe, "broken pipe"))
                } else {
                    Ok(buf.len())
                }
            }

            fn flush(&mut self) -> io::Result<()> {
                if self.fail_on_flush {
                    Err(io::Error::new(io::ErrorKind::BrokenPipe, "flush failed"))
                } else {
                    Ok(())
                }
            }
        }

        let now = Utc.with_ymd_and_hms(2026, 11, 28, 18, 0, 0).unwrap();
        let issued = HumanWithTokenResponse {
            human: HumanAccountDto {
                human_id: "admin".to_owned(),
                display_name: "Admin".to_owned(),
                role: HumanRole::Admin,
                is_active: true,
                has_persistent_token: true,
                created_by_human_id: None,
                created_at: now,
                revoked_at: None,
                updated_at: now,
            },
            token: SecretToken::new("dnx_h_admin_secret_test_value"),
        };

        let mut fail_write = FailWriter {
            fail_on_write: true,
            fail_on_flush: false,
        };
        let err_write = super::write_reset_admin_token_output(
            &mut fail_write,
            &issued,
            std::path::Path::new(".nexus"),
        )
        .expect_err("write failure must return error");
        assert!(err_write.message.contains("reset-admin-token"));
        assert!(!err_write.message.contains("dnx_h_admin_secret_test_value"));

        let mut fail_flush = FailWriter {
            fail_on_write: false,
            fail_on_flush: true,
        };
        let err_flush = super::write_reset_admin_token_output(
            &mut fail_flush,
            &issued,
            std::path::Path::new(".nexus"),
        )
        .expect_err("flush failure must return error");
        assert!(err_flush.message.contains("reset-admin-token"));
        assert!(!err_flush.message.contains("dnx_h_admin_secret_test_value"));
    }

    #[tokio::test]
    async fn cli_up_server_starts_serves_status_and_shuts_down_cleanly() {
        let base_tmp = std::env::temp_dir().join(format!(
            "dot-nexus-cli-up-test-{}",
            nexus_protocol::new_uuid_v7()
        ));
        let data_dir = base_tmp.join("nexus");
        let shutdown = tokio_util::sync::CancellationToken::new();
        let shutdown_srv = shutdown.clone();
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let data_dir_srv = data_dir.clone();

        let srv_task = tokio::spawn(async move {
            let mut banner_buf = Vec::new();
            let res = super::run_hub_server(
                super::HubLaunchOptions {
                    host: "127.0.0.1".to_owned(),
                    port: 0,
                    data_dir: data_dir_srv,
                    is_up_mode: true,
                    save_tokens: false,
                    no_auth: false,
                    tls_cert: None,
                    tls_key: None,
                    allow_insecure_http: false,
                    no_mdns: true,
                },
                shutdown_srv,
                Some(ready_tx),
                &mut banner_buf,
            )
            .await;
            (res, String::from_utf8_lossy(&banner_buf).into_owned())
        });

        let bound_addr = tokio::time::timeout(std::time::Duration::from_secs(10), ready_rx)
            .await
            .expect("hub bound in time")
            .expect("ready addr");

        let base_url = format!("http://{bound_addr}");
        super::execute_status(&base_url, None, None)
            .await
            .expect("status succeeds against running up server");

        shutdown.cancel();
        let (srv_res, banner) = srv_task.await.expect("server task joined");
        srv_res.expect("server exited cleanly");
        assert!(banner.contains("dot-nexus up (Tier 1 local-user) listening on http://"));
        assert!(banner.contains("Initial Admin token (memory-only for this `up` session):"));
        assert!(banner.contains("dnx_h_admin_"));

        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[tokio::test]
    async fn cli_admin_leader_budget_kill_resume_and_force_release_end_to_end() {
        use nexus_core::domain::model::ActorContext;
        use nexus_core::{AppState, BoundHubServer, build_router};
        use nexus_protocol::{AcquireLockRequest, ErrorCode, HumanRole, LeaderType};

        let clock = Arc::new(FixedClock::new(
            Utc.with_ymd_and_hms(2026, 12, 3, 18, 0, 0).unwrap(),
        ));
        let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
        let state = Arc::new(AppState::new(
            HubConfig::default(),
            Arc::clone(&store),
            clock.clone(),
            Arc::new(RecordingEventPublisher::new()),
        ));
        let boot = state.auth.bootstrap().await.expect("bootstrap");
        let admin_tok = boot.initial_admin_token.expect("admin token");
        let worker_tok = boot.initial_worker_token.expect("worker token");

        // Seed worker `w-cli` and acquire a shared lock so `admin lock force-release` can clear it.
        let ts = nexus_core::infra::store::format_utc_ts(clock.now_utc());
        store
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO workers (
                        worker_id, display_name, mode, adapter_kind, model_id,
                        supports_readonly_plan, host_name, os_arch, worktree_path,
                        status, active_generation, context_pct, context_metric_kind,
                        turn_count_in_gen, handoff_requested, last_heartbeat_at, updated_at
                     ) VALUES (
                        'w-cli', 'CLI Worker', 'daemon', 'claude_code', 'claude',
                        1, 'host', 'windows/x86_64', '', 'offline', 1, 0, 'exact', 0, 0, ?1, ?1
                     )",
                    [ts],
                )
                .expect("seed worker");
                Ok(())
            })
            .await
            .expect("seed");
        let reg = state
            .auth
            .establish_worker_session("w-cli", "inst-cli", Some(&worker_tok), None)
            .await
            .expect("register worker");
        let worker_actor = ActorContext::Worker {
            worker_id: "w-cli".to_owned(),
            connection_id: reg.connection_id,
            conn_epoch: reg.conn_epoch,
        };
        state
            .lock
            .acquire_lock(
                &worker_actor,
                "cli-gpu",
                AcquireLockRequest {
                    ttl_sec: Some(120),
                    wait_timeout_sec: Some(0),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("worker acquires lock");

        let router = build_router(Arc::clone(&state));
        let server = BoundHubServer::bind("127.0.0.1", 0, router, None)
            .await
            .expect("bind");
        let addr = server.local_addr();
        let base_url = format!("http://{addr}");
        let shutdown = tokio_util::sync::CancellationToken::new();
        let shutdown_srv = shutdown.clone();
        let srv_task = tokio::spawn(async move { server.serve_until(shutdown_srv).await });

        // 1. `dot-nexus admin leader set`
        let leader_cmd = Cli::try_parse_from([
            "dot-nexus",
            "admin",
            "leader",
            "set",
            "--hub",
            &base_url,
            "--token",
            admin_tok.expose(),
            "--room-id",
            "general",
            "--leader-type",
            "worker",
            "--leader-id",
            "w-cli",
            "--reason",
            "cli test",
        ])
        .expect("parse leader set");
        assert!(!format!("{leader_cmd:?}").contains(admin_tok.expose()));
        execute(leader_cmd.command)
            .await
            .expect("admin leader set succeeds");

        // 2. `dot-nexus admin budget set`
        let budget_cmd = Cli::try_parse_from([
            "dot-nexus",
            "admin",
            "budget",
            "set",
            "--hub",
            &base_url,
            "--token",
            admin_tok.expose(),
            "--room-id",
            "general",
            "--turn-budget",
            "12",
        ])
        .expect("parse budget set");
        execute(budget_cmd.command)
            .await
            .expect("admin budget set succeeds");

        // 3. `dot-nexus admin kill --scope room` & `resume --scope room`
        let kill_cmd = Cli::try_parse_from([
            "dot-nexus",
            "admin",
            "kill",
            "--hub",
            &base_url,
            "--token",
            admin_tok.expose(),
            "--scope",
            "room",
            "--room-id",
            "general",
            "--reason",
            "emergency",
        ])
        .expect("parse admin kill");
        assert!(!format!("{kill_cmd:?}").contains(admin_tok.expose()));
        execute(kill_cmd.command)
            .await
            .expect("admin kill succeeds");
        let ks_after_kill = state.dispatch.kill_switch_state().await.expect("ks state");
        assert_eq!(ks_after_kill.rooms, vec!["general".to_owned()]);

        let resume_cmd = Cli::try_parse_from([
            "dot-nexus",
            "admin",
            "resume",
            "--hub",
            &base_url,
            "--token",
            admin_tok.expose(),
            "--scope",
            "room",
            "--room-id",
            "general",
        ])
        .expect("parse admin resume");
        execute(resume_cmd.command)
            .await
            .expect("admin resume succeeds");
        let ks_after_resume = state.dispatch.kill_switch_state().await.expect("ks state");
        assert!(!ks_after_resume.global);
        assert!(ks_after_resume.rooms.is_empty());

        // 4. `dot-nexus admin lock force-release`
        let force_cmd = Cli::try_parse_from([
            "dot-nexus",
            "admin",
            "lock",
            "force-release",
            "--hub",
            &base_url,
            "--token",
            admin_tok.expose(),
            "--resource",
            "cli-gpu",
        ])
        .expect("parse lock force-release");
        execute(force_cmd.command)
            .await
            .expect("admin lock force-release succeeds");

        // Verify persisted room state and lock state match CLI mutations.
        let admin_actor = ActorContext::Human {
            human_id: "admin".to_owned(),
            display_name: "Admin".to_owned(),
            role: HumanRole::Admin,
        };
        let room = state
            .room
            .get_room(&admin_actor, "general")
            .await
            .expect("get room");
        assert_eq!(room.leader_type, LeaderType::Worker);
        assert_eq!(room.leader_id.as_deref(), Some("w-cli"));
        assert_eq!(room.turn_budget, 12);
        let locks = state.lock.list_locks(&admin_actor).await.expect("locks");
        assert!(locks.locks.is_empty());

        // Path traversal on `--room-id` must be rejected client-side before sending HTTP.
        let bad_cmd = Cli::try_parse_from([
            "dot-nexus",
            "admin",
            "budget",
            "set",
            "--hub",
            &base_url,
            "--token",
            admin_tok.expose(),
            "--room-id",
            "../evil",
            "--turn-budget",
            "3",
        ])
        .expect("parse bad budget");
        let bad_err = execute(bad_cmd.command)
            .await
            .expect_err("traversal room_id must fail");
        assert_eq!(bad_err.code, ErrorCode::ErrPathTraversal);

        shutdown.cancel();
        srv_task
            .await
            .expect("join server")
            .expect("clean shutdown");
    }

    #[tokio::test]
    async fn admin_cli_rejects_url_smuggling_identifiers_and_builds_segment_safe_urls() {
        use nexus_protocol::ErrorCode;

        // 1. Segment-safe URL builder handles trailing slashes and encodes special segments cleanly.
        let url = super::build_admin_endpoint_url(
            "http://127.0.0.1:4200/",
            &[
                "api",
                "v1",
                "admin",
                "locks",
                "build-cache",
                "force-release",
            ],
        )
        .expect("valid admin URL");
        assert_eq!(
            url.as_str(),
            "http://127.0.0.1:4200/api/v1/admin/locks/build-cache/force-release"
        );
        // Even if a raw caller passes `?`/`#`/`%`, path_segments_mut percent-encodes them as a
        // single path segment rather than splitting into query/fragment.
        let encoded = super::build_admin_endpoint_url(
            "http://127.0.0.1:4200",
            &["api", "v1", "admin", "rooms", "general?x#y", "budget"],
        )
        .expect("segment encoding");
        assert_eq!(encoded.query(), None);
        assert_eq!(encoded.fragment(), None);
        assert_eq!(encoded.path(), "/api/v1/admin/rooms/general%3Fx%23y/budget");
        // Base `--hub` with query/fragment or non-http scheme is rejected.
        assert!(
            super::build_admin_endpoint_url("http://127.0.0.1:4200?foo=bar", &["api"]).is_err()
        );
        assert!(super::build_admin_endpoint_url("file:///etc/passwd", &["api"]).is_err());

        // 2. CLI identifier validation rejects percent-encoded, query, and fragment smuggling
        //    values BEFORE contacting any hub (`REQ-038 R4`).
        for bad_resource in [
            "build%2dcache",
            "build?x",
            "build#x",
            "../evil",
            "UpperCase",
        ] {
            let cmd = Cli::try_parse_from([
                "dot-nexus",
                "admin",
                "lock",
                "force-release",
                "--hub",
                "http://127.0.0.1:1",
                "--resource",
                bad_resource,
            ])
            .expect("parse lock force-release");
            let err = execute(cmd.command)
                .await
                .expect_err("smuggled resource must be rejected client-side");
            assert!(
                matches!(
                    err.code,
                    ErrorCode::ErrValidation | ErrorCode::ErrPathTraversal
                ),
                "unexpected error for resource '{bad_resource}': {err:?}"
            );
        }

        for bad_room in ["general%2d1", "general?x", "general#x", "../evil"] {
            let cmd = Cli::try_parse_from([
                "dot-nexus",
                "admin",
                "budget",
                "set",
                "--hub",
                "http://127.0.0.1:1",
                "--room-id",
                bad_room,
                "--turn-budget",
                "4",
            ])
            .expect("parse budget set");
            let err = execute(cmd.command)
                .await
                .expect_err("smuggled room_id must be rejected client-side");
            assert!(
                matches!(
                    err.code,
                    ErrorCode::ErrValidation | ErrorCode::ErrPathTraversal
                ),
                "unexpected error for room_id '{bad_room}': {err:?}"
            );
        }
    }

    #[test]
    fn agent_cli_enforces_disconnect_grace_sec_5_to_120_bounds() {
        for valid in ["5", "30", "120"] {
            let parsed = Cli::try_parse_from([
                "dot-nexus",
                "agent",
                "--hub",
                "http://127.0.0.1:7700",
                "--worker-id",
                "grace-cli",
                "--adapter",
                "claude-code",
                "--worktree",
                ".",
                "--disconnect-grace-sec",
                valid,
            ])
            .expect("valid disconnect-grace-sec must parse");
            match parsed.command {
                Command::Agent(args) => {
                    assert_eq!(args.disconnect_grace_sec, valid.parse::<u64>().unwrap())
                }
                other => panic!("expected Agent command, got {other:?}"),
            }
        }

        for invalid in ["0", "4", "121", "999"] {
            assert!(
                Cli::try_parse_from([
                    "dot-nexus",
                    "agent",
                    "--hub",
                    "http://127.0.0.1:7700",
                    "--worker-id",
                    "grace-cli",
                    "--adapter",
                    "claude-code",
                    "--worktree",
                    ".",
                    "--disconnect-grace-sec",
                    invalid,
                ])
                .is_err(),
                "--disconnect-grace-sec {invalid} must be rejected by CLI parser"
            );
        }
    }

    #[test]
    fn agent_cli_parses_five_adapter_options_and_redacts_api_key() {
        let parsed = Cli::try_parse_from([
            "dot-nexus",
            "agent",
            "--hub",
            "http://127.0.0.1:7700",
            "--worker-id",
            "local-llm",
            "--adapter",
            "open-ai-compatible",
            "--worktree",
            ".",
            "--base-url",
            "http://127.0.0.1:11434",
            "--model",
            "qwen3:32b",
            "--api-key",
            "sk-secret-local-key",
            "--context-window",
            "65536",
            "--adapter-bin",
            "/usr/local/bin/custom-agent",
            "--adapter-arg",
            "--mode=fast",
            "--readonly-sandbox-cmd",
            "bwrap",
            "--readonly-sandbox-cmd",
            "--ro-bind",
            "--generic-json-stdin",
        ])
        .expect("agent CLI options must parse");

        let debug_repr = format!("{parsed:?}");
        assert!(
            !debug_repr.contains("sk-secret-local-key"),
            "CLI Debug output must redact --api-key"
        );

        match parsed.command {
            Command::Agent(args) => {
                assert_eq!(args.base_url.as_deref(), Some("http://127.0.0.1:11434"));
                assert_eq!(args.model.as_deref(), Some("qwen3:32b"));
                assert_eq!(
                    args.api_key.as_ref().map(|k| k.expose()),
                    Some("sk-secret-local-key")
                );
                assert_eq!(args.context_window, Some(65536));
                assert_eq!(
                    args.adapter_bin,
                    Some(std::path::PathBuf::from("/usr/local/bin/custom-agent"))
                );
                assert_eq!(args.adapter_args, vec!["--mode=fast"]);
                assert_eq!(args.readonly_sandbox_cmd, vec!["bwrap", "--ro-bind"]);
                assert!(args.generic_json_stdin);
            }
            other => panic!("expected Agent command, got {other:?}"),
        }
    }

    #[test]
    fn mcp_cli_parses_options_and_redacts_worker_token() {
        let parsed = Cli::try_parse_from([
            "dot-nexus",
            "mcp",
            "--hub",
            "https://192.168.1.50:7700",
            "--token",
            "dnx_w_mcp_secret_token_999",
            "--tls-ca",
            "ca.pem",
            "--tls-pin",
            "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            "--worker-id",
            "ide-bridge",
        ])
        .expect("mcp CLI options must parse");

        let debug_repr = format!("{parsed:?}");
        assert!(
            !debug_repr.contains("dnx_w_mcp_secret_token_999"),
            "CLI Debug output must redact worker --token"
        );

        match parsed.command {
            Command::Mcp {
                hub,
                token,
                tls_ca,
                tls_pin,
                allow_insecure_http,
                worker_id,
            } => {
                assert_eq!(hub, "https://192.168.1.50:7700");
                assert_eq!(
                    token.as_ref().map(|t| t.expose()),
                    Some("dnx_w_mcp_secret_token_999")
                );
                assert_eq!(tls_ca, Some(std::path::PathBuf::from("ca.pem")));
                assert!(tls_pin.is_some());
                assert!(!allow_insecure_http);
                assert_eq!(worker_id, "ide-bridge");
            }
            other => panic!("expected Mcp command, got {other:?}"),
        }
    }
}
