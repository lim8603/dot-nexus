//! JSON-RPC 2.0 and MCP tool schema types (`interface_contract.md` §4).

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// JSON-RPC 2.0 specification version string.
pub const JSONRPC_VERSION: &str = "2.0";

/// Standard JSON-RPC 2.0 error code: Parse error.
pub const JSONRPC_ERR_PARSE: i32 = -32700;
/// Standard JSON-RPC 2.0 error code: Invalid Request.
pub const JSONRPC_ERR_INVALID_REQUEST: i32 = -32600;
/// Standard JSON-RPC 2.0 error code: Method not found (used for `ERR_FEATURE_NOT_ENABLED`).
pub const JSONRPC_ERR_METHOD_NOT_FOUND: i32 = -32601;
/// Standard JSON-RPC 2.0 error code: Invalid params.
pub const JSONRPC_ERR_INVALID_PARAMS: i32 = -32602;
/// Standard JSON-RPC 2.0 error code: Internal error.
pub const JSONRPC_ERR_INTERNAL: i32 = -32603;

/// JSON-RPC request/response identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum JsonRpcId {
    /// Numeric request ID.
    Number(i64),
    /// String request ID.
    String(String),
}

/// JSON-RPC 2.0 request envelope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    /// Always `"2.0"`.
    pub jsonrpc: String,
    /// Optional request identifier (`None` for notifications).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<JsonRpcId>,
    /// RPC method name (e.g., `initialize`, `tools/list`, `tools/call`).
    pub method: String,
    /// Optional parameter object or array.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

/// JSON-RPC 2.0 error object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcError {
    /// Numeric JSON-RPC error code.
    pub code: i32,
    /// Human-readable error message.
    pub message: String,
    /// Optional structured error data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

/// JSON-RPC 2.0 response envelope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    /// Always `"2.0"`.
    pub jsonrpc: String,
    /// Matching request identifier.
    pub id: Option<JsonRpcId>,
    /// Result payload on success.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// Error object on failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

impl JsonRpcResponse {
    /// Constructs a successful JSON-RPC 2.0 response.
    #[must_use]
    pub fn ok(id: Option<JsonRpcId>, result: Value) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            result: Some(result),
            error: None,
        }
    }

    /// Constructs a JSON-RPC 2.0 error response.
    #[must_use]
    pub fn err(
        id: Option<JsonRpcId>,
        code: i32,
        message: impl Into<String>,
        data: Option<Value>,
    ) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
                data,
            }),
        }
    }
}

/// Milestone feature gate controlling staged MCP tool registration (`REQ-002 R10`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum McpMilestoneGate {
    /// `v0.1` `MS-3` (`TASK-011`): 10 base collaboration & lock tools.
    V0_1Base,
    /// `v0.1` `MS-4` (`TASK-013`): +2 thread read tools (12 total).
    V0_1Threads,
    /// `v0.2` `MS-5` (`TASK-017`): +2 moderator mission/conclude tools (14 total).
    V0_2Orchestration,
    /// `v0.3` `MS-6` (`TASK-019`): +1 read-only skill listing tool (15 total).
    V0_3Skills,
}

/// MCP tool descriptor exposed by `tools/list`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct McpToolDefinition {
    /// Canonical tool name.
    pub name: String,
    /// Concise tool description.
    pub description: String,
    /// JSON Schema for tool input arguments.
    #[serde(rename = "inputSchema")]
    pub input_schema: Value,
    /// Milestone gate at which this tool becomes active.
    #[serde(skip)]
    pub gate: Option<McpMilestoneGate>,
}
