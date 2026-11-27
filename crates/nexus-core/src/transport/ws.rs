//! WebSocket transport boundary scaffold (`WS /ws/ui` and `WS /ws/worker`, `TASK-004`/`TASK-009`).

/// Canonical WebSocket path for Human UI clients (`Admin` | `Member`).
pub const WS_UI_PATH: &str = "/ws/ui";

/// Canonical WebSocket path for Worker daemons and MCP bridges (`Worker`).
pub const WS_WORKER_PATH: &str = "/ws/worker";

/// WebSocket ping interval in seconds (`interface_contract.md` §7).
pub const WS_PING_INTERVAL_SEC: u64 = 5;

/// WebSocket unresponsive disconnect timeout in seconds (`interface_contract.md` §7).
pub const WS_DISCONNECT_TIMEOUT_SEC: u64 = 15;
