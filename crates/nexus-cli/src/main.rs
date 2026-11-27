//! Single binary entrypoint for `dot-nexus` (`interface_contract.md` §6).

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};
use nexus_agent::{AgentDaemon, AgentDaemonConfig};
use nexus_core::domain::model::DEFAULT_DISCONNECT_GRACE_SEC;
use nexus_mcp::{McpServerConfig, McpToolRegistry};
use nexus_protocol::mcp::McpMilestoneGate;
use nexus_protocol::{AdapterKind, DomainError, SecretToken};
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
        /// Persist initial human tokens to local config instead of memory-only Tier 1 mode.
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
        /// Optional local worker configuration file path.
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
    Agent {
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
        /// Local deadman cancellation grace period on WS disconnect (seconds).
        #[arg(long, default_value_t = DEFAULT_DISCONNECT_GRACE_SEC)]
        disconnect_grace_sec: u64,
        /// Model identifier override.
        #[arg(long)]
        model: Option<String>,
        /// Base URL for `open-ai-compatible` adapter.
        #[arg(long)]
        base_url: Option<String>,
    },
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

/// Top-level `dot-nexus admin` subcommand groups (`interface_contract.md` §6).
#[derive(Debug, Subcommand)]
enum AdminCommand {
    /// Human account management and host-local `reset-admin-token` recovery.
    User {
        /// User action (`create`, `list`, `role`, `rotate`, `revoke`, `reset-admin-token`).
        action: String,
    },
    /// TLS certificate inspection and host-local `export-ca`.
    Tls {
        /// TLS action (`export-ca`).
        action: String,
        /// Hub data directory for host-local CA export.
        #[arg(long, default_value = ".nexus")]
        data_dir: PathBuf,
        /// Output PEM path.
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Trigger room or global Kill Switch.
    Kill {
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
    /// Explicitly resume from Kill Switch.
    Resume {
        /// Scope (`room` or `global`).
        #[arg(long, default_value = "global")]
        scope: String,
        /// Room identifier when `--scope room`.
        #[arg(long)]
        room_id: Option<String>,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    match execute(cli.command).await {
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
        Command::Up { host, port, .. } => Err(DomainError::feature_not_enabled(format!(
            "dot-nexus up ({host}:{port}) runtime listener will be wired in TASK-004 after SQLite (TASK-002) and Auth/TLS (TASK-003)."
        ))),
        Command::Hub { host, port, .. } => Err(DomainError::feature_not_enabled(format!(
            "dot-nexus hub ({host}:{port}) runtime listener will be wired in TASK-004 after SQLite (TASK-002) and Auth/TLS (TASK-003)."
        ))),
        Command::Agent {
            hub,
            token,
            worker_id,
            adapter,
            worktree,
            takeover_ticket,
            disconnect_grace_sec,
            ..
        } => {
            let daemon = AgentDaemon::new(AgentDaemonConfig {
                hub_url: hub,
                worker_id,
                worker_token: token,
                takeover_ticket,
                adapter_kind: adapter.into(),
                worktree_path: worktree,
                disconnect_grace: Duration::from_secs(disconnect_grace_sec),
            });
            daemon.run().await
        }
        Command::Mcp {
            hub,
            token,
            worker_id,
            ..
        } => {
            let cfg = McpServerConfig {
                hub_url: hub,
                worker_id,
                worker_token: token,
                active_gate: McpMilestoneGate::V0_1Base,
            };
            let registry = McpToolRegistry::new(cfg.active_gate);
            Err(DomainError::feature_not_enabled(format!(
                "dot-nexus mcp (@{}, {} active tools) stdio loop will be implemented in TASK-011.",
                cfg.worker_id,
                registry.list().len()
            )))
        }
        Command::Admin { .. } => Err(DomainError::feature_not_enabled(
            "dot-nexus admin commands will be wired across TASK-003, TASK-006, and TASK-007.",
        )),
        Command::Status { hub, .. } => Err(DomainError::feature_not_enabled(format!(
            "dot-nexus status ({hub}) client check will be wired in TASK-004."
        ))),
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::{Cli, Command};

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
    }
}
