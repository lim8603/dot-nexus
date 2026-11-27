//! Canonical error codes, JSON error envelopes, internal reason codes, and structured `DomainError`.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

/// Public HTTP machine-readable error codes matching `interface_contract.md` §1 1:1 (32 codes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    /// Input schema or range validation failure (`400`).
    ErrValidation,
    /// Path traversal attempt in file or skill identifier (`400`).
    ErrPathTraversal,
    /// Cross-room reference to thread, attachment, message, or run (`400`).
    ErrCrossRoomReference,
    /// Adapter does not enforce read-only plan isolation for gated mission planning (`400`).
    ErrReadonlyPlanUnsupported,
    /// Worker evaluated for a thread is not listed in `thread_participants` (`400`).
    ErrWorkerNotParticipant,
    /// Skill exceeds single-file (32 KiB) or per-worker aggregate (64 KiB) limit (`400`).
    ErrSkillSizeLimit,
    /// Missing, invalid, expired, or revoked credential (`401`).
    ErrUnauthorized,
    /// Long-lived `dnx_w_` token used on connection-bound REST path instead of `dnx_c_` (`401`).
    ErrConnectionTokenRequired,
    /// Worker credential/channel attempted a Human or Admin endpoint (`403`).
    ErrHumanPrivilegeRequired,
    /// Member role attempted an Admin-only endpoint (`403`).
    ErrAdminPrivilegeRequired,
    /// Non-owner Member attempted owner-or-admin restricted operation (`403`).
    ErrForbiddenNotOwnerOrAdmin,
    /// Non-leader attempted leader transfer or non-moderator attempted conclusion/task update (`403`).
    ErrNotLeader,
    /// Non-owner attempted lock renewal or release (`403`).
    ErrNotLockOwner,
    /// Requested entity does not exist (`404`).
    ErrNotFound,
    /// Active `@worker-id` registration conflict (`409`).
    ErrWorkerIdConflict,
    /// Attempt to revoke or demote the last active admin account (`409`).
    ErrLastAdminProtected,
    /// Frame or request originated from a superseded/closed connection epoch (`409`).
    ErrStaleConnection,
    /// Lock renew/release referenced an expired or superseded `lease_id` (`409`).
    ErrStaleLease,
    /// Plan mutation attempted while frozen in `AwaitingApproval` or by worker in `Paused` (`409`).
    ErrPlanLocked,
    /// CAS mismatch between `expected_plan_version` and persisted `plan_version` (`409`).
    ErrPlanVersionMismatch,
    /// Evaluation target run or thread has not reached a terminal state (`409`).
    ErrEvalTargetNotTerminal,
    /// Mission task `done` transition referenced a run whose status is not `succeeded` (`409`).
    ErrRunNotSucceeded,
    /// Mission task `done` transition referenced a run with `mission_task_outcome != 'done'` (`409`).
    ErrRunOutcomeNotDone,
    /// Mission task `done` transition referenced a run bound to a stale `task_revision` (`409`).
    ErrStaleTaskRevision,
    /// Late completion arrived for a cancelled run (`409`).
    ErrRunCancelled,
    /// Disk skill SHA-256 hash diverges from pinned SQLite hash (`409`).
    ErrSkillIntegrityMismatch,
    /// Concurrent handoff already active or unsupported on `mcp_only` worker (`409`).
    ErrHandoffConflict,
    /// Autonomous dispatch or thread start blocked by active Kill Switch (`409`).
    ErrKillSwitchActive,
    /// Room or thread autonomous turn budget exhausted (`429`).
    ErrTurnBudgetExhausted,
    /// Unexpected internal hub error (`500`).
    ErrInternal,
    /// Feature or MCP tool not enabled in the current milestone build (`501` / JSON-RPC `-32601`).
    ErrFeatureNotEnabled,
    /// Local disk space exhausted (`507`).
    ErrInsufficientStorage,
}

impl ErrorCode {
    /// Exhaustive slice of all 32 public HTTP error codes defined in `interface_contract.md` §1.
    pub const ALL: &'static [Self] = &[
        Self::ErrValidation,
        Self::ErrPathTraversal,
        Self::ErrCrossRoomReference,
        Self::ErrReadonlyPlanUnsupported,
        Self::ErrWorkerNotParticipant,
        Self::ErrSkillSizeLimit,
        Self::ErrUnauthorized,
        Self::ErrConnectionTokenRequired,
        Self::ErrHumanPrivilegeRequired,
        Self::ErrAdminPrivilegeRequired,
        Self::ErrForbiddenNotOwnerOrAdmin,
        Self::ErrNotLeader,
        Self::ErrNotLockOwner,
        Self::ErrNotFound,
        Self::ErrWorkerIdConflict,
        Self::ErrLastAdminProtected,
        Self::ErrStaleConnection,
        Self::ErrStaleLease,
        Self::ErrPlanLocked,
        Self::ErrPlanVersionMismatch,
        Self::ErrEvalTargetNotTerminal,
        Self::ErrRunNotSucceeded,
        Self::ErrRunOutcomeNotDone,
        Self::ErrStaleTaskRevision,
        Self::ErrRunCancelled,
        Self::ErrSkillIntegrityMismatch,
        Self::ErrHandoffConflict,
        Self::ErrKillSwitchActive,
        Self::ErrTurnBudgetExhausted,
        Self::ErrInternal,
        Self::ErrFeatureNotEnabled,
        Self::ErrInsufficientStorage,
    ];

    /// Returns the 1:1 HTTP status code for this public error code.
    #[must_use]
    pub const fn http_status_code(self) -> u16 {
        match self {
            Self::ErrValidation
            | Self::ErrPathTraversal
            | Self::ErrCrossRoomReference
            | Self::ErrReadonlyPlanUnsupported
            | Self::ErrWorkerNotParticipant
            | Self::ErrSkillSizeLimit => 400,
            Self::ErrUnauthorized | Self::ErrConnectionTokenRequired => 401,
            Self::ErrHumanPrivilegeRequired
            | Self::ErrAdminPrivilegeRequired
            | Self::ErrForbiddenNotOwnerOrAdmin
            | Self::ErrNotLeader
            | Self::ErrNotLockOwner => 403,
            Self::ErrNotFound => 404,
            Self::ErrWorkerIdConflict
            | Self::ErrLastAdminProtected
            | Self::ErrStaleConnection
            | Self::ErrStaleLease
            | Self::ErrPlanLocked
            | Self::ErrPlanVersionMismatch
            | Self::ErrEvalTargetNotTerminal
            | Self::ErrRunNotSucceeded
            | Self::ErrRunOutcomeNotDone
            | Self::ErrStaleTaskRevision
            | Self::ErrRunCancelled
            | Self::ErrSkillIntegrityMismatch
            | Self::ErrHandoffConflict
            | Self::ErrKillSwitchActive => 409,
            Self::ErrTurnBudgetExhausted => 429,
            Self::ErrInternal => 500,
            Self::ErrFeatureNotEnabled => 501,
            Self::ErrInsufficientStorage => 507,
        }
    }

    /// Returns the canonical `SCREAMING_SNAKE_CASE` wire code string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ErrValidation => "ERR_VALIDATION",
            Self::ErrPathTraversal => "ERR_PATH_TRAVERSAL",
            Self::ErrCrossRoomReference => "ERR_CROSS_ROOM_REFERENCE",
            Self::ErrReadonlyPlanUnsupported => "ERR_READONLY_PLAN_UNSUPPORTED",
            Self::ErrWorkerNotParticipant => "ERR_WORKER_NOT_PARTICIPANT",
            Self::ErrSkillSizeLimit => "ERR_SKILL_SIZE_LIMIT",
            Self::ErrUnauthorized => "ERR_UNAUTHORIZED",
            Self::ErrConnectionTokenRequired => "ERR_CONNECTION_TOKEN_REQUIRED",
            Self::ErrHumanPrivilegeRequired => "ERR_HUMAN_PRIVILEGE_REQUIRED",
            Self::ErrAdminPrivilegeRequired => "ERR_ADMIN_PRIVILEGE_REQUIRED",
            Self::ErrForbiddenNotOwnerOrAdmin => "ERR_FORBIDDEN_NOT_OWNER_OR_ADMIN",
            Self::ErrNotLeader => "ERR_NOT_LEADER",
            Self::ErrNotLockOwner => "ERR_NOT_LOCK_OWNER",
            Self::ErrNotFound => "ERR_NOT_FOUND",
            Self::ErrWorkerIdConflict => "ERR_WORKER_ID_CONFLICT",
            Self::ErrLastAdminProtected => "ERR_LAST_ADMIN_PROTECTED",
            Self::ErrStaleConnection => "ERR_STALE_CONNECTION",
            Self::ErrStaleLease => "ERR_STALE_LEASE",
            Self::ErrPlanLocked => "ERR_PLAN_LOCKED",
            Self::ErrPlanVersionMismatch => "ERR_PLAN_VERSION_MISMATCH",
            Self::ErrEvalTargetNotTerminal => "ERR_EVAL_TARGET_NOT_TERMINAL",
            Self::ErrRunNotSucceeded => "ERR_RUN_NOT_SUCCEEDED",
            Self::ErrRunOutcomeNotDone => "ERR_RUN_OUTCOME_NOT_DONE",
            Self::ErrStaleTaskRevision => "ERR_STALE_TASK_REVISION",
            Self::ErrRunCancelled => "ERR_RUN_CANCELLED",
            Self::ErrSkillIntegrityMismatch => "ERR_SKILL_INTEGRITY_MISMATCH",
            Self::ErrHandoffConflict => "ERR_HANDOFF_CONFLICT",
            Self::ErrKillSwitchActive => "ERR_KILL_SWITCH_ACTIVE",
            Self::ErrTurnBudgetExhausted => "ERR_TURN_BUDGET_EXHAUSTED",
            Self::ErrInternal => "ERR_INTERNAL",
            Self::ErrFeatureNotEnabled => "ERR_FEATURE_NOT_ENABLED",
            Self::ErrInsufficientStorage => "ERR_INSUFFICIENT_STORAGE",
        }
    }
}

/// Internal state-transition and run-failure reason codes that are persisted in DB/system events
/// and are intentionally excluded from public HTTP `ErrorCode` responses (`interface_contract.md` §2.3, §3.2, `ADR-006`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum InternalReasonCode {
    /// Structured `nexus-plan` block failed to parse during mission `Planning` (transitions to `Paused`).
    ErrPlanParseFailed,
    /// Worker outbound channel disconnected during `dispatch_start` (transitions run to `failed`).
    ErrDispatchSendFailed,
    /// Unfinished `queued`/`running` run cancelled during hub boot recovery (`ADR-006`, `functional_spec.md`).
    ErrHubRestarted,
}

impl InternalReasonCode {
    /// Returns the canonical `SCREAMING_SNAKE_CASE` internal reason code string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ErrPlanParseFailed => "ERR_PLAN_PARSE_FAILED",
            Self::ErrDispatchSendFailed => "ERR_DISPATCH_SEND_FAILED",
            Self::ErrHubRestarted => "ERR_HUB_RESTARTED",
        }
    }
}

/// Inner payload of the canonical HTTP error JSON envelope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ErrorBody {
    /// Machine-readable public HTTP error code.
    pub code: ErrorCode,
    /// Human-readable error explanation (never contains raw credentials).
    pub message: String,
    /// Optional structured diagnostic metadata.
    #[serde(default)]
    pub details: Value,
}

/// Canonical HTTP error response wrapper: `{ "error": { "code", "message", "details" } }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ErrorEnvelope {
    /// Error object.
    pub error: ErrorBody,
}

impl ErrorEnvelope {
    /// Constructs a new error envelope with an empty details object.
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            error: ErrorBody {
                code,
                message: message.into(),
                details: Value::Object(Map::new()),
            },
        }
    }

    /// Constructs a new error envelope with structured details.
    #[must_use]
    pub fn with_details(code: ErrorCode, message: impl Into<String>, details: Value) -> Self {
        Self {
            error: ErrorBody {
                code,
                message: message.into(),
                details,
            },
        }
    }
}

/// Structured domain error mapped 1:1 to HTTP status codes and `ErrorEnvelope`.
#[derive(Debug, Clone, Error)]
#[error("{code:?}: {message}")]
pub struct DomainError {
    /// Canonical public HTTP error code.
    pub code: ErrorCode,
    /// Safe human-readable error message.
    pub message: String,
    /// Optional structured error details.
    pub details: Value,
}

impl DomainError {
    /// Creates a new `DomainError` with an empty details object.
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: Value::Object(Map::new()),
        }
    }

    /// Creates a new `DomainError` with structured details.
    #[must_use]
    pub fn with_details(code: ErrorCode, message: impl Into<String>, details: Value) -> Self {
        Self {
            code,
            message: message.into(),
            details,
        }
    }

    /// Convenience constructor for `400 ERR_VALIDATION`.
    #[must_use]
    pub fn validation(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ErrValidation, message)
    }

    /// Convenience constructor for `401 ERR_UNAUTHORIZED`.
    #[must_use]
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ErrUnauthorized, message)
    }

    /// Convenience constructor for `404 ERR_NOT_FOUND`.
    #[must_use]
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ErrNotFound, message)
    }

    /// Convenience constructor for `501 ERR_FEATURE_NOT_ENABLED`.
    #[must_use]
    pub fn feature_not_enabled(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ErrFeatureNotEnabled, message)
    }

    /// Returns the HTTP status code associated with this error.
    #[must_use]
    pub const fn http_status_code(&self) -> u16 {
        self.code.http_status_code()
    }

    /// Converts this domain error into the canonical JSON `ErrorEnvelope`.
    #[must_use]
    pub fn to_envelope(&self) -> ErrorEnvelope {
        ErrorEnvelope::with_details(self.code, self.message.clone(), self.details.clone())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{DomainError, ErrorCode, ErrorEnvelope, InternalReasonCode};

    #[test]
    fn error_code_serializes_to_canonical_wire_format() {
        let env = DomainError::new(
            ErrorCode::ErrHumanPrivilegeRequired,
            "This endpoint requires Human privileges.",
        )
        .to_envelope();

        let serialized = serde_json::to_value(&env).expect("serialize envelope");
        assert_eq!(
            serialized,
            json!({
                "error": {
                    "code": "ERR_HUMAN_PRIVILEGE_REQUIRED",
                    "message": "This endpoint requires Human privileges.",
                    "details": {}
                }
            })
        );

        let round_trip: ErrorEnvelope =
            serde_json::from_value(serialized).expect("deserialize envelope");
        assert_eq!(round_trip, env);
    }

    #[test]
    fn all_public_http_error_codes_match_contract_table() {
        let expected: &[(ErrorCode, &str, u16)] = &[
            (ErrorCode::ErrValidation, "ERR_VALIDATION", 400),
            (ErrorCode::ErrPathTraversal, "ERR_PATH_TRAVERSAL", 400),
            (
                ErrorCode::ErrCrossRoomReference,
                "ERR_CROSS_ROOM_REFERENCE",
                400,
            ),
            (
                ErrorCode::ErrReadonlyPlanUnsupported,
                "ERR_READONLY_PLAN_UNSUPPORTED",
                400,
            ),
            (
                ErrorCode::ErrWorkerNotParticipant,
                "ERR_WORKER_NOT_PARTICIPANT",
                400,
            ),
            (ErrorCode::ErrSkillSizeLimit, "ERR_SKILL_SIZE_LIMIT", 400),
            (ErrorCode::ErrUnauthorized, "ERR_UNAUTHORIZED", 401),
            (
                ErrorCode::ErrConnectionTokenRequired,
                "ERR_CONNECTION_TOKEN_REQUIRED",
                401,
            ),
            (
                ErrorCode::ErrHumanPrivilegeRequired,
                "ERR_HUMAN_PRIVILEGE_REQUIRED",
                403,
            ),
            (
                ErrorCode::ErrAdminPrivilegeRequired,
                "ERR_ADMIN_PRIVILEGE_REQUIRED",
                403,
            ),
            (
                ErrorCode::ErrForbiddenNotOwnerOrAdmin,
                "ERR_FORBIDDEN_NOT_OWNER_OR_ADMIN",
                403,
            ),
            (ErrorCode::ErrNotLeader, "ERR_NOT_LEADER", 403),
            (ErrorCode::ErrNotLockOwner, "ERR_NOT_LOCK_OWNER", 403),
            (ErrorCode::ErrNotFound, "ERR_NOT_FOUND", 404),
            (
                ErrorCode::ErrWorkerIdConflict,
                "ERR_WORKER_ID_CONFLICT",
                409,
            ),
            (
                ErrorCode::ErrLastAdminProtected,
                "ERR_LAST_ADMIN_PROTECTED",
                409,
            ),
            (ErrorCode::ErrStaleConnection, "ERR_STALE_CONNECTION", 409),
            (ErrorCode::ErrStaleLease, "ERR_STALE_LEASE", 409),
            (ErrorCode::ErrPlanLocked, "ERR_PLAN_LOCKED", 409),
            (
                ErrorCode::ErrPlanVersionMismatch,
                "ERR_PLAN_VERSION_MISMATCH",
                409,
            ),
            (
                ErrorCode::ErrEvalTargetNotTerminal,
                "ERR_EVAL_TARGET_NOT_TERMINAL",
                409,
            ),
            (ErrorCode::ErrRunNotSucceeded, "ERR_RUN_NOT_SUCCEEDED", 409),
            (
                ErrorCode::ErrRunOutcomeNotDone,
                "ERR_RUN_OUTCOME_NOT_DONE",
                409,
            ),
            (
                ErrorCode::ErrStaleTaskRevision,
                "ERR_STALE_TASK_REVISION",
                409,
            ),
            (ErrorCode::ErrRunCancelled, "ERR_RUN_CANCELLED", 409),
            (
                ErrorCode::ErrSkillIntegrityMismatch,
                "ERR_SKILL_INTEGRITY_MISMATCH",
                409,
            ),
            (ErrorCode::ErrHandoffConflict, "ERR_HANDOFF_CONFLICT", 409),
            (
                ErrorCode::ErrKillSwitchActive,
                "ERR_KILL_SWITCH_ACTIVE",
                409,
            ),
            (
                ErrorCode::ErrTurnBudgetExhausted,
                "ERR_TURN_BUDGET_EXHAUSTED",
                429,
            ),
            (ErrorCode::ErrInternal, "ERR_INTERNAL", 500),
            (
                ErrorCode::ErrFeatureNotEnabled,
                "ERR_FEATURE_NOT_ENABLED",
                501,
            ),
            (
                ErrorCode::ErrInsufficientStorage,
                "ERR_INSUFFICIENT_STORAGE",
                507,
            ),
        ];

        assert_eq!(ErrorCode::ALL.len(), expected.len());
        for &(code, wire, status) in expected {
            assert_eq!(code.as_str(), wire);
            assert_eq!(code.http_status_code(), status);
            let encoded = serde_json::to_value(code).expect("serialize error code");
            assert_eq!(encoded, json!(wire));
            let decoded: ErrorCode = serde_json::from_value(encoded).expect("decode error code");
            assert_eq!(decoded, code);
        }
    }

    #[test]
    fn internal_reason_codes_serialize_separately_from_http_error_codes() {
        assert_eq!(
            serde_json::to_value(InternalReasonCode::ErrPlanParseFailed).expect("serialize"),
            json!("ERR_PLAN_PARSE_FAILED")
        );
        assert_eq!(
            serde_json::to_value(InternalReasonCode::ErrDispatchSendFailed).expect("serialize"),
            json!("ERR_DISPATCH_SEND_FAILED")
        );
        assert_eq!(
            serde_json::to_value(InternalReasonCode::ErrHubRestarted).expect("serialize"),
            json!("ERR_HUB_RESTARTED")
        );
        assert!(serde_json::from_value::<ErrorCode>(json!("ERR_PLAN_PARSE_FAILED")).is_err());
        assert!(serde_json::from_value::<ErrorCode>(json!("ERR_DISPATCH_SEND_FAILED")).is_err());
        assert!(serde_json::from_value::<ErrorCode>(json!("ERR_HUB_RESTARTED")).is_err());
    }
}
