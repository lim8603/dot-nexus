//! `AgentAdapter` port trait and invocation contract (`interface_contract.md` §5, `ADR-003`).

use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use nexus_protocol::{AdapterKind, ContextMetric, DomainError, ExecutionMode, TokenUsage};
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Incremental events streamed by an `AgentAdapter` during execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdapterEvent {
    /// Incremental markdown output chunk.
    OutputDelta(String),
    /// Incremental separated reasoning trace chunk (e.g., DeepSeek-R1 / Qwen3).
    ReasoningDelta(String),
}

/// Structured error returned by `AgentAdapter::invoke`.
#[derive(Debug, Error)]
pub enum AdapterError {
    /// Execution was cancelled via `CancellationToken` (Kill Switch, timeout, or deadman timer).
    #[error("adapter invocation cancelled: {0}")]
    Cancelled(String),
    /// Execution exceeded the configured timeout.
    #[error("adapter invocation timed out after {0:?}")]
    TimedOut(Duration),
    /// Adapter does not support enforced read-only planning (`REQ-003 R1`).
    #[error("adapter {0:?} does not enforce read-only plan isolation")]
    ReadOnlyPlanUnsupported(AdapterKind),
    /// Child process or HTTP backend exited with a non-zero status or transport failure.
    #[error("adapter backend failed: {0}")]
    BackendFailure(String),
    /// Failed to parse structured adapter output.
    #[error("adapter output parse error: {0}")]
    ParseError(String),
}

/// Request passed into `AgentAdapter::invoke` (`interface_contract.md` §5).
#[derive(Debug, Clone)]
pub struct AdapterInvokeRequest {
    /// Unique run identifier (UUID v7).
    pub run_id: String,
    /// Session generation bound to this invocation (`ADR-005`).
    pub generation: u64,
    /// Normal or enforced `ReadOnlyPlan` boundary.
    pub execution_mode: ExecutionMode,
    /// Full prompt text.
    pub prompt: String,
    /// Compiled, SHA-256-verified skill instructions (`<= 64 KiB`).
    pub system_skills_block: Option<String>,
    /// Existing backend session handle to resume (`None` for fresh session/bootstrap).
    pub session_handle: Option<String>,
    /// Isolated working directory outside `.nexus/`.
    pub worktree_path: PathBuf,
    /// Hard execution timeout.
    pub timeout: Duration,
}

/// Result returned by `AgentAdapter::invoke` (`interface_contract.md` §5).
#[derive(Debug, Clone)]
pub struct AdapterInvokeResult {
    /// Final markdown response text.
    pub final_text: String,
    /// Optional separated reasoning trace.
    pub reasoning_text: Option<String>,
    /// Updated backend session handle for subsequent resumption.
    pub session_handle: Option<String>,
    /// Optional token accounting.
    pub usage: Option<TokenUsage>,
    /// Exact or estimated context window consumption metric.
    pub context_metric: ContextMetric,
}

/// Core Port #3: backend-agnostic CLI / local LLM adapter contract (`ADR-001`, `ADR-003`).
#[async_trait]
pub trait AgentAdapter: Send + Sync {
    /// Returns the adapter implementation kind.
    fn kind(&self) -> AdapterKind;

    /// Returns the immutable model identifier reported by this adapter.
    fn model_id(&self) -> &str;

    /// Returns `true` only if the adapter enforces read-only plan isolation
    /// via CLI/API policy or an OS sandbox wrapper (`REQ-003 R1`).
    fn supports_enforced_readonly_plan(&self) -> bool;

    /// Returns `true` ONLY when committed session history survives daemon process restarts (e.g.,
    /// external CLI session store, disk-backed `OpenAiCompatibleAdapter` session store, or a
    /// `GenericCommandAdapter` explicitly configured with `durable_sessions = true`).
    ///
    /// Defaults to `false` (fail-closed) so custom/in-memory/stateless adapters cannot advance the
    /// hub's authoritative generation without durable bootstrap recovery (`REQ-074 R1`, `REQ-075 R2`).
    fn persists_sessions_durably(&self) -> bool {
        false
    }

    /// Actively verifies runtime capabilities (such as read-only sandbox enforcement on the
    /// canonicalized target worktree) BEFORE the daemon registers and advertises capabilities
    /// to the hub (`REQ-053 R2/R3`).
    async fn verify_runtime_capabilities(&self, _worktree_path: &Path) -> Result<(), DomainError> {
        Ok(())
    }

    /// Invokes the underlying CLI or HTTP LLM backend with cancellation and streaming events.
    async fn invoke(
        &self,
        req: AdapterInvokeRequest,
        cancel: CancellationToken,
        events: mpsc::Sender<AdapterEvent>,
    ) -> Result<AdapterInvokeResult, AdapterError>;

    /// Commits any staged adapter-local session history bound to `run_id` ONLY after the hub
    /// durably acknowledges `Succeeded` status (`REQ-052 R5`).
    async fn commit_run_session(&self, _run_id: &str) -> Result<(), AdapterError> {
        Ok(())
    }

    /// Discards any staged adapter-local session history bound to `run_id` when local validation
    /// fails, the run is cancelled, or the hub fails/rejects the run (`REQ-052 R5`).
    async fn discard_run_session(&self, _run_id: &str) {}
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::Duration;

    use async_trait::async_trait;
    use nexus_protocol::{AdapterKind, ContextMetric, ExecutionMode};
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    use super::{
        AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
    };

    struct StubAdapter;

    #[async_trait]
    impl AgentAdapter for StubAdapter {
        fn kind(&self) -> AdapterKind {
            AdapterKind::GenericCommand
        }

        fn model_id(&self) -> &str {
            "stub-model"
        }

        fn supports_enforced_readonly_plan(&self) -> bool {
            false
        }

        async fn invoke(
            &self,
            req: AdapterInvokeRequest,
            _cancel: CancellationToken,
            events: mpsc::Sender<AdapterEvent>,
        ) -> Result<AdapterInvokeResult, AdapterError> {
            if req.execution_mode == ExecutionMode::ReadOnlyPlan
                && !self.supports_enforced_readonly_plan()
            {
                return Err(AdapterError::ReadOnlyPlanUnsupported(self.kind()));
            }
            let _ = events
                .send(AdapterEvent::OutputDelta("hello".to_owned()))
                .await;
            Ok(AdapterInvokeResult {
                final_text: "hello".to_owned(),
                reasoning_text: None,
                session_handle: Some("sess-1".to_owned()),
                usage: None,
                context_metric: ContextMetric::Estimated { pct: 1.0, turns: 1 },
            })
        }
    }

    #[tokio::test]
    async fn stub_adapter_enforces_readonly_plan_rejection() {
        let adapter = StubAdapter;
        let (tx, mut rx) = mpsc::channel(4);
        let req = AdapterInvokeRequest {
            run_id: "run-1".to_owned(),
            generation: 1,
            execution_mode: ExecutionMode::ReadOnlyPlan,
            prompt: "draft plan".to_owned(),
            system_skills_block: None,
            session_handle: None,
            worktree_path: PathBuf::from("."),
            timeout: Duration::from_secs(30),
        };

        let err = adapter
            .invoke(req, CancellationToken::new(), tx)
            .await
            .expect_err("generic stub must reject readonly plan");
        assert!(matches!(
            err,
            AdapterError::ReadOnlyPlanUnsupported(AdapterKind::GenericCommand)
        ));
        assert!(rx.try_recv().is_err());
    }
}
