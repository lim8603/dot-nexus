//! `nexus-agent`: Worker daemon, `AgentAdapter` core port, and 5 concrete adapters (`ADR-001`, `ADR-003`).

pub mod adapter;
pub mod adapters;
pub mod daemon;
pub mod process;
pub mod tls;
pub mod tombstone;

pub use adapter::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
};
pub use adapters::{
    ClaudeCodeAdapter, ClaudeCodeConfig, CodexAdapter, CodexConfig, DEFAULT_CLAUDE_MODEL_ID,
    DEFAULT_CODEX_MODEL_ID, DEFAULT_ESTIMATED_CONTEXT_WINDOW_BYTES, DEFAULT_GEMINI_MODEL_ID,
    DEFAULT_GENERIC_MODEL_ID, DEFAULT_OPENAI_COMPAT_MODEL_ID, DEFAULT_OPENAI_CONTEXT_WINDOW_TOKENS,
    EstimatedContextTracker, GeminiAdapter, GeminiConfig, GenericCommandAdapter,
    GenericCommandConfig, GenericStdinMode, MAX_ADAPTER_FINAL_TEXT_BYTES,
    MAX_ADAPTER_REASONING_BYTES, OpenAiCompatibleAdapter, OpenAiCompatibleConfig, SseLineParser,
    ThinkChunk, ThinkTagSplitter, build_adapter, build_chat_completions_url,
};
pub use daemon::{
    AgentDaemon, AgentDaemonConfig, DEFAULT_DISCONNECT_GRACE, DaemonStateSnapshot,
    MAX_DISCONNECT_GRACE, MAX_DISCONNECT_GRACE_SEC, MIN_DISCONNECT_GRACE, MIN_DISCONNECT_GRACE_SEC,
    validate_and_canonicalize_worktree, validate_disconnect_grace, validate_worktree_path,
};
pub use tombstone::CancelledRunTombstones;
