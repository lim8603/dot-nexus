//! Single binary entrypoint for `dot-nexus` (`interface_contract.md` §6).

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};
use nexus_agent::{AgentDaemon, AgentDaemonConfig};
use nexus_core::domain::auth::DEFAULT_ADMIN_HUMAN_ID;
use nexus_core::domain::model::DEFAULT_DISCONNECT_GRACE_SEC;
use nexus_core::infra::fs::NexusDataDir;
use nexus_core::infra::store::HubStore;
use nexus_core::infra::tls::{ExportedCaInfo, export_ca_pem};
use nexus_core::ports::SystemClock;
use nexus_core::service::auth::AuthService;
use nexus_mcp::{McpServerConfig, McpToolRegistry};
use nexus_protocol::mcp::McpMilestoneGate;
use nexus_protocol::{AdapterKind, DomainError, ErrorCode, HumanWithTokenResponse, SecretToken};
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
            "dot-nexus up ({host}:{port}) runtime listener will be wired in TASK-004 (SQLite TASK-002 and Auth/TLS TASK-003 ready)."
        ))),
        Command::Hub { host, port, .. } => Err(DomainError::feature_not_enabled(format!(
            "dot-nexus hub ({host}:{port}) runtime listener will be wired in TASK-004 (SQLite TASK-002 and Auth/TLS TASK-003 ready)."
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
        Command::Admin { action } => execute_admin(action).await,
        Command::Status { hub, .. } => Err(DomainError::feature_not_enabled(format!(
            "dot-nexus status ({hub}) client check will be wired in TASK-004."
        ))),
    }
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
            "Remote `dot-nexus admin user` HTTP client commands will be wired in TASK-004.",
        )),
        AdminCommand::Kill { .. } | AdminCommand::Resume { .. } => {
            Err(DomainError::feature_not_enabled(
                "dot-nexus admin kill/resume commands will be wired in TASK-007.",
            ))
        }
    }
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
    use nexus_core::ports::{FixedClock, RecordingEventPublisher};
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
}
