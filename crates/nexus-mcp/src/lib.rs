//! `nexus-mcp`: JSON-RPC 2.0 over stdio MCP server scaffold (`ADR-004`, `TASK-011`).

use nexus_protocol::mcp::{
    JSONRPC_ERR_METHOD_NOT_FOUND, JsonRpcRequest, JsonRpcResponse, McpMilestoneGate,
    McpToolDefinition,
};
use nexus_protocol::{ErrorCode, MCP_PROTOCOL_VERSION, SecretToken};
use serde_json::json;

/// Security-forbidden Admin/Human-only names that MUST NEVER be registered on MCP (`BR-007`).
pub const FORBIDDEN_MCP_ADMIN_TOOLS: &[&str] = &[
    "force_release_lock",
    "kill_switch",
    "resume",
    "set_leader",
    "approve_mission",
    "manage_skills",
    "manage_humans",
    "manage_ambient",
    "rate_worker",
    "kick_worker",
];

/// Configuration for `dot-nexus mcp`.
#[derive(Debug, Clone)]
pub struct McpServerConfig {
    /// Target hub base URL.
    pub hub_url: String,
    /// Worker identifier (`@worker-id` without leading `@`).
    pub worker_id: String,
    /// Worker authentication token (`dnx_w_...`), redacted in logs.
    pub worker_token: Option<SecretToken>,
    /// Active milestone feature gate (`REQ-002 R10`).
    pub active_gate: McpMilestoneGate,
}

/// Staged MCP tool registry enforcing `R10` (milestone gating) and `BR-007` (no admin tools).
#[derive(Debug, Clone)]
pub struct McpToolRegistry {
    active_gate: McpMilestoneGate,
    tools: Vec<McpToolDefinition>,
}

impl McpToolRegistry {
    /// Creates an empty registry pinned to `active_gate`.
    #[must_use]
    pub const fn new(active_gate: McpMilestoneGate) -> Self {
        Self {
            active_gate,
            tools: Vec::new(),
        }
    }

    /// Registers a tool if it is permitted by `BR-007` and within the active milestone gate.
    ///
    /// Returns `false` if the tool is forbidden by `BR-007` or gated behind a future milestone.
    pub fn register(&mut self, tool: McpToolDefinition) -> bool {
        if FORBIDDEN_MCP_ADMIN_TOOLS.contains(&tool.name.as_str()) {
            return false;
        }
        if let Some(gate) = tool.gate
            && gate > self.active_gate
        {
            return false;
        }
        self.tools.push(tool);
        true
    }

    /// Lists all active tools exposed by `tools/list`.
    #[must_use]
    pub fn list(&self) -> &[McpToolDefinition] {
        &self.tools
    }

    /// Dispatches a JSON-RPC 2.0 request against the scaffolded MCP server.
    #[must_use]
    pub fn handle_request(&self, req: &JsonRpcRequest) -> JsonRpcResponse {
        match req.method.as_str() {
            "initialize" => JsonRpcResponse::ok(
                req.id.clone(),
                json!({
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "serverInfo": {
                        "name": "dot-nexus",
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                    "capabilities": {
                        "tools": {}
                    }
                }),
            ),
            "tools/list" => JsonRpcResponse::ok(
                req.id.clone(),
                json!({
                    "tools": self.tools
                }),
            ),
            _ => JsonRpcResponse::err(
                req.id.clone(),
                JSONRPC_ERR_METHOD_NOT_FOUND,
                ErrorCode::ErrFeatureNotEnabled.as_str(),
                Some(json!({ "method": req.method })),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use nexus_protocol::mcp::{
        JSONRPC_ERR_METHOD_NOT_FOUND, JSONRPC_VERSION, JsonRpcId, JsonRpcRequest, McpMilestoneGate,
        McpToolDefinition,
    };
    use serde_json::json;

    use super::McpToolRegistry;

    #[test]
    fn mcp_registry_blocks_admin_tools_and_future_milestone_tools() {
        let mut registry = McpToolRegistry::new(McpMilestoneGate::V0_1Base);

        let forbidden = McpToolDefinition {
            name: "kill_switch".to_owned(),
            description: "Must never be exposed on MCP".to_owned(),
            input_schema: json!({ "type": "object" }),
            gate: Some(McpMilestoneGate::V0_1Base),
        };
        assert!(!registry.register(forbidden));

        let future_tool = McpToolDefinition {
            name: "list_skills".to_owned(),
            description: "v0.3 skill listing".to_owned(),
            input_schema: json!({ "type": "object" }),
            gate: Some(McpMilestoneGate::V0_3Skills),
        };
        assert!(!registry.register(future_tool));

        let base_tool = McpToolDefinition {
            name: "post".to_owned(),
            description: "Post a room or thread message".to_owned(),
            input_schema: json!({ "type": "object" }),
            gate: Some(McpMilestoneGate::V0_1Base),
        };
        assert!(registry.register(base_tool));
        assert_eq!(registry.list().len(), 1);

        let unknown_req = JsonRpcRequest {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id: Some(JsonRpcId::Number(1)),
            method: "tools/call".to_owned(),
            params: Some(json!({ "name": "list_skills" })),
        };
        let resp = registry.handle_request(&unknown_req);
        let err = resp.error.expect("must return JSON-RPC error");
        assert_eq!(err.code, JSONRPC_ERR_METHOD_NOT_FOUND);
        assert_eq!(err.message, "ERR_FEATURE_NOT_ENABLED");
    }
}
