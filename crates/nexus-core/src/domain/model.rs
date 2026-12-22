//! Core domain constants, configuration, actor context, and domain events.

use std::path::PathBuf;

use chrono::{DateTime, Utc};
use nexus_protocol::{
    ActorScope, DomainError, ErrorCode, HumanIdentity, HumanPresenceDto, HumanRole,
    KillSwitchStateDto, LockWaiterDto, MessageDto, ResourceLockDto, RoomSummary, ThreadSummary,
    WorkerRunDto, WorkerSummary,
};

use crate::domain::media::DEFAULT_MAX_UPLOAD_BYTES;

/// Default built-in room identifier (`#general`).
pub const DEFAULT_ROOM_ID: &str = "general";

/// Default room autonomous turn budget (`ADR-006`, `D6`).
pub const DEFAULT_ROOM_TURN_BUDGET: u32 = 6;

/// Maximum allowed room autonomous turn budget (`interface_contract.md` §2.6).
pub const MAX_ROOM_TURN_BUDGET: u32 = 50;

/// Shared autonomous fan-out limit per message (`BR-006`, `ADR-006`).
pub const MAX_AUTO_FANOUT: u32 = 4;

/// Maximum simultaneously enabled ambient listener workers per room (`FR-020`).
pub const MAX_AMBIENT_WORKERS_PER_ROOM: u32 = 3;

/// Minimum `max_turns` for any autonomous mission (`REQ-006 R7`).
pub const MIN_MISSION_MAX_TURNS: u32 = 3;

/// Maximum `max_turns` for threads (`ADR-006`).
pub const MAX_THREAD_TURNS: u32 = 100;

/// Maximum single skill markdown file size in bytes (`32 KiB`, `FR-017`).
pub const MAX_SKILL_BYTES: usize = 32 * 1024;

/// Maximum aggregate assigned skill size per worker in bytes (`64 KiB`, `FR-017`).
pub const MAX_WORKER_SKILLS_BYTES: usize = 64 * 1024;

/// Maximum markdown message payload size in bytes (`256 KiB`, `interface_contract.md` §7).
pub const MAX_MESSAGE_BYTES: usize = 256 * 1024;

/// Default lock TTL in seconds (`ADR-004`).
pub const DEFAULT_LOCK_TTL_SEC: u64 = 300;

/// Minimum allowed lock TTL in seconds.
pub const MIN_LOCK_TTL_SEC: u64 = 10;

/// Maximum allowed lock TTL in seconds.
pub const MAX_LOCK_TTL_SEC: u64 = 3600;

/// Default FIFO lock waiter queue expiration in seconds (`ADR-004`, `D5`).
pub const DEFAULT_LOCK_QUEUE_TIMEOUT_SEC: u64 = 600;

/// Minimum allowed FIFO lock waiter queue timeout in seconds (`ADR-004`).
pub const MIN_LOCK_QUEUE_TIMEOUT_SEC: u64 = 10;

/// Maximum allowed FIFO lock waiter queue timeout in seconds (`ADR-004`).
pub const MAX_LOCK_QUEUE_TIMEOUT_SEC: u64 = 3600;

/// Default bounded wait timeout in seconds for `acquire_lock` (`ADR-004`).
pub const DEFAULT_LOCK_WAIT_TIMEOUT_SEC: u64 = 30;

/// Maximum allowed bounded wait timeout in seconds for `acquire_lock` (`ADR-004`).
pub const MAX_LOCK_WAIT_TIMEOUT_SEC: u64 = 120;

/// Background lock/waiter expiry sweep interval in seconds (`ADR-004`).
pub const LOCK_SWEEP_INTERVAL_SEC: u64 = 1;

/// Default grace period in seconds before an unfinalized `Publishing` (`delivery_state = 1`)
/// lock is automatically reclaimed by the hub expiry sweeper or boot recovery (`REQ-061 R2`).
pub const DEFAULT_LOCK_PUBLISHING_GRACE_SEC: u64 = 5;

/// Maximum UTF-8 byte length for a lock acquisition reason string.
pub const MAX_LOCK_REASON_BYTES: usize = 512;

/// Default worker disconnect deadman grace period in seconds (`REQ-002 R7`).
pub const DEFAULT_DISCONNECT_GRACE_SEC: u64 = 30;

/// Credential bootstrap mode selected from CLI flags (`ADR-002` §1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootstrapMode {
    /// `dot-nexus up` (without `--save-tokens` / `--no-auth`): ephemeral in-memory `admin` token.
    UpMemoryOnly,
    /// `dot-nexus hub` or `dot-nexus up --save-tokens` (without `--no-auth`): persistent SQLite `humans.token_hash`.
    Persistent,
    /// Explicit `--no-auth`: token verification bypassed while keeping `dnx_c_` and Worker channel isolation.
    NoAuth,
}

/// Runtime configuration passed to the hub composition root (`AppState`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubConfig {
    /// Directory storing `.nexus/` state (`nexus.db`, `files/`, `handoffs/`, `skills/`, `tls/`).
    pub data_dir: PathBuf,
    /// Bind host address (`127.0.0.1` for `up`, `0.0.0.0` for `hub`).
    pub bind_host: String,
    /// Whether authentication is enabled (`false` only for explicit `--no-auth`).
    pub auth_enabled: bool,
    /// Whether HTTPS/WSS TLS is active on the listener.
    pub tls_enabled: bool,
    /// Whether running in Tier 1 all-in-one `up` mode (ephemeral in-memory admin token unless `save_tokens`).
    pub is_up_mode: bool,
    /// Whether `up --save-tokens` or `hub` persists the initial `admin` token hash in SQLite `humans`.
    pub save_tokens: bool,
    /// Whether plaintext HTTP/WS was explicitly permitted on non-loopback interfaces.
    pub allow_insecure_http: bool,
    /// Maximum allowed single attachment upload size in bytes (default `2 GiB`, `interface_contract.md` §7).
    pub max_upload_bytes: u64,
    /// Grace window in seconds before an unfinalized `Publishing` (`delivery_state = 1`) lock
    /// expires and promotes the next FIFO waiter (`REQ-061 R2`, default `5s`).
    pub lock_publishing_grace_sec: u64,
}

impl HubConfig {
    /// Resolves the active credential bootstrap mode according to `ADR-002` §1.
    #[must_use]
    pub const fn bootstrap_mode(&self) -> BootstrapMode {
        if !self.auth_enabled {
            BootstrapMode::NoAuth
        } else if self.is_up_mode && !self.save_tokens {
            BootstrapMode::UpMemoryOnly
        } else {
            BootstrapMode::Persistent
        }
    }
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from(".nexus"),
            bind_host: "127.0.0.1".to_owned(),
            auth_enabled: true,
            tls_enabled: false,
            is_up_mode: true,
            save_tokens: false,
            allow_insecure_http: false,
            max_upload_bytes: DEFAULT_MAX_UPLOAD_BYTES,
            lock_publishing_grace_sec: DEFAULT_LOCK_PUBLISHING_GRACE_SEC,
        }
    }
}

/// Server-derived authenticated actor identity attached to service calls (`BR-007`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActorContext {
    /// Authenticated Human (`Admin` or `Member`).
    Human {
        /// Stable human account identifier.
        human_id: String,
        /// Display name.
        display_name: String,
        /// Assigned Human role.
        role: HumanRole,
    },
    /// Authenticated Worker bound to an active WebSocket connection (`dnx_c_`).
    Worker {
        /// Fixed worker identifier.
        worker_id: String,
        /// Active WebSocket connection identifier.
        connection_id: String,
        /// Active connection epoch.
        conn_epoch: u64,
    },
}

impl ActorContext {
    /// Returns the 3-tier authorization scope for this actor.
    #[must_use]
    pub const fn scope(&self) -> ActorScope {
        match self {
            Self::Human {
                role: HumanRole::Admin,
                ..
            } => ActorScope::Admin,
            Self::Human {
                role: HumanRole::Member,
                ..
            } => ActorScope::Member,
            Self::Worker { .. } => ActorScope::Worker,
        }
    }

    /// Enforces that the actor is a Human (`Admin` or `Member`), rejecting Workers with `403`.
    pub fn require_human(&self) -> Result<(), DomainError> {
        match self {
            Self::Human { .. } => Ok(()),
            Self::Worker { .. } => Err(DomainError::new(
                ErrorCode::ErrHumanPrivilegeRequired,
                "This endpoint requires Human privileges.",
            )),
        }
    }

    /// Enforces that the actor is a Human `Admin`, rejecting `Member` and `Worker` with distinct `403` codes.
    pub fn require_admin(&self) -> Result<(), DomainError> {
        match self {
            Self::Human {
                role: HumanRole::Admin,
                ..
            } => Ok(()),
            Self::Human {
                role: HumanRole::Member,
                ..
            } => Err(DomainError::new(
                ErrorCode::ErrAdminPrivilegeRequired,
                "This endpoint requires Admin privileges.",
            )),
            Self::Worker { .. } => Err(DomainError::new(
                ErrorCode::ErrHumanPrivilegeRequired,
                "This endpoint requires Human Admin privileges.",
            )),
        }
    }

    /// Enforces `Owner | Admin` authorization (`FR-019`, `ADR-002` §4): allows `Admin` or a
    /// `Member` matching `owner_human_id`, rejecting non-owner `Member` with
    /// `403 ERR_FORBIDDEN_NOT_OWNER_OR_ADMIN` and `Worker` with `403 ERR_HUMAN_PRIVILEGE_REQUIRED`.
    pub fn require_owner_or_admin(&self, owner_human_id: &str) -> Result<(), DomainError> {
        match self {
            Self::Human {
                role: HumanRole::Admin,
                ..
            } => Ok(()),
            Self::Human {
                role: HumanRole::Member,
                human_id,
                ..
            } if human_id == owner_human_id => Ok(()),
            Self::Human {
                role: HumanRole::Member,
                ..
            } => Err(DomainError::new(
                ErrorCode::ErrForbiddenNotOwnerOrAdmin,
                "This operation is restricted to the resource owner or an Admin.",
            )),
            Self::Worker { .. } => Err(DomainError::new(
                ErrorCode::ErrHumanPrivilegeRequired,
                "This endpoint requires Human privileges.",
            )),
        }
    }

    /// Returns the authenticated `HumanIdentity` if this actor is a Human, rejecting Workers with `403`.
    pub fn human_identity(&self) -> Result<HumanIdentity, DomainError> {
        match self {
            Self::Human {
                human_id,
                display_name,
                role,
            } => Ok(HumanIdentity {
                human_id: human_id.clone(),
                display_name: display_name.clone(),
                role: *role,
            }),
            Self::Worker { .. } => Err(DomainError::new(
                ErrorCode::ErrHumanPrivilegeRequired,
                "This endpoint requires Human privileges.",
            )),
        }
    }
}

/// Domain events emitted by services through the `EventPublisher` port.
#[derive(Debug, Clone, PartialEq)]
pub enum DomainEvent {
    /// Online Human presence snapshot changed (`FR-019`).
    HumanPresenceUpdated(Vec<HumanPresenceDto>),
    /// Room created or updated.
    RoomUpdated(RoomSummary),
    /// Ambient listener settings of a room changed (`FR-020`).
    AmbientUpdated {
        /// Changed room.
        room_id: String,
        /// Enabled listeners after the change, in `worker_id` order.
        ambient_worker_ids: Vec<String>,
    },
    /// New message persisted to SQLite.
    MessagePosted(MessageDto),
    /// Ephemeral streaming delta from an active non-ambient worker run (`interface_contract.md` §3.1).
    MessageStreamDelta {
        /// Run identifier producing the delta.
        run_id: String,
        /// Owning room identifier.
        room_id: String,
        /// Optional thread identifier.
        thread_id: Option<String>,
        /// Worker identifier.
        worker_id: String,
        /// Incremental text chunk.
        delta: String,
    },
    /// Thread created with its initial state.
    ThreadCreated(ThreadSummary),
    /// Thread transitioned.
    ThreadStateChanged(ThreadSummary),
    /// The mission checklist changed in the committed plan.
    MissionTasksUpdated {
        /// Owning thread identifier.
        thread_id: String,
    },
    /// Worker connectivity or metrics updated.
    WorkerPresenceChanged(WorkerSummary),
    /// Worker run updated.
    WorkerRunUpdated(Box<WorkerRunDto>),
    /// Shared resource lock ownership or FIFO waiter queue changed (`ADR-004`, `TASK-006`).
    LockStateChanged {
        /// All active shared resource locks.
        locks: Vec<ResourceLockDto>,
        /// All active FIFO queue waiters.
        waiters: Vec<LockWaiterDto>,
        /// Monotonic SQLite commit revision (`hub_state.lock_revision`, `REQ-045 R2`).
        revision: u64,
    },
    /// A queued FIFO waiter was atomically promoted to lock owner (`ADR-004`, `interface_contract.md` §3.2).
    LockPromoted {
        /// Promoted worker identifier.
        worker_id: String,
        /// Active WS connection identifier of the promoted worker.
        connection_id: String,
        /// Shared resource name.
        resource_name: String,
        /// Newly granted lock including fresh Fencing Token (`lease_id`).
        lock: ResourceLockDto,
    },
    /// Global or room Kill Switch state changed.
    KillSwitchChanged {
        /// Updated state snapshot.
        state: KillSwitchStateDto,
        /// Timestamp of the transition.
        changed_at: DateTime<Utc>,
    },
    /// Two-phase context handoff progressed or completed (`ADR-005`, `TASK-012`).
    HandoffUpdated {
        /// Target worker identifier.
        worker_id: String,
        /// Handoff identifier.
        handoff_id: String,
        /// Current handoff status (`scheduled`, `pending`, `completed`, `failed`).
        status: String,
    },
}

#[cfg(test)]
mod tests {
    use nexus_protocol::{ActorScope, ErrorCode, HumanRole};

    use super::ActorContext;

    #[test]
    fn three_tier_actor_rbac_checks_match_contract() {
        let admin = ActorContext::Human {
            human_id: "admin".to_owned(),
            display_name: "Admin".to_owned(),
            role: HumanRole::Admin,
        };
        let member = ActorContext::Human {
            human_id: "alice".to_owned(),
            display_name: "Alice".to_owned(),
            role: HumanRole::Member,
        };
        let worker = ActorContext::Worker {
            worker_id: "claude-desk".to_owned(),
            connection_id: "conn-1".to_owned(),
            conn_epoch: 1,
        };

        assert_eq!(admin.scope(), ActorScope::Admin);
        assert_eq!(member.scope(), ActorScope::Member);
        assert_eq!(worker.scope(), ActorScope::Worker);

        assert!(admin.require_human().is_ok());
        assert!(admin.require_admin().is_ok());

        assert!(member.require_human().is_ok());
        assert_eq!(
            member
                .require_admin()
                .expect_err("member denied admin")
                .code,
            ErrorCode::ErrAdminPrivilegeRequired
        );

        assert_eq!(
            worker
                .require_human()
                .expect_err("worker denied human")
                .code,
            ErrorCode::ErrHumanPrivilegeRequired
        );
        assert_eq!(
            worker
                .require_admin()
                .expect_err("worker denied admin")
                .code,
            ErrorCode::ErrHumanPrivilegeRequired
        );

        assert!(admin.require_owner_or_admin("alice").is_ok());
        assert!(member.require_owner_or_admin("alice").is_ok());
        assert_eq!(
            member
                .require_owner_or_admin("bob")
                .expect_err("non-owner member denied")
                .code,
            ErrorCode::ErrForbiddenNotOwnerOrAdmin
        );
        assert_eq!(
            worker
                .require_owner_or_admin("alice")
                .expect_err("worker denied owner-or-admin")
                .code,
            ErrorCode::ErrHumanPrivilegeRequired
        );
    }
}
