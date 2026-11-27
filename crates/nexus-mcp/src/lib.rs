//! `nexus-mcp`: JSON-RPC 2.0 over stdio MCP server scaffold (`ADR-004`, `TASK-011`).

use nexus_protocol::mcp::{
    APPROVED_MCP_TOOL_CATALOG, JSONRPC_ERR_METHOD_NOT_FOUND, JsonRpcRequest, JsonRpcResponse,
    McpMilestoneGate, McpToolDefinition, lookup_approved_mcp_tool,
};
use nexus_protocol::{DomainError, ErrorCode, MCP_PROTOCOL_VERSION, SecretToken};
use serde_json::json;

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

/// Staged MCP tool registry enforcing the authoritative server-owned allowlist
/// (`interface_contract.md` §4), `R10` milestone gating, and `BR-007` prohibition of
/// Human/Admin tools.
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

    /// Returns the active milestone feature gate for this registry.
    #[must_use]
    pub const fn active_gate(&self) -> McpMilestoneGate {
        self.active_gate
    }

    /// Returns the authoritative list of allowed tool names for the active milestone gate.
    #[must_use]
    pub fn allowed_tool_names(&self) -> Vec<&'static str> {
        APPROVED_MCP_TOOL_CATALOG
            .iter()
            .filter(|entry| entry.min_gate <= self.active_gate)
            .map(|entry| entry.name)
            .collect()
    }

    /// Registers an MCP tool if and only if it belongs to the authoritative server-owned
    /// `APPROVED_MCP_TOOL_CATALOG`, its minimum milestone gate is satisfied, and it has not
    /// already been registered.
    pub fn register(&mut self, tool: McpToolDefinition) -> Result<(), DomainError> {
        let entry = match lookup_approved_mcp_tool(&tool.name) {
            Some(entry) => entry,
            None => {
                return Err(DomainError::new(
                    ErrorCode::ErrHumanPrivilegeRequired,
                    format!(
                        "MCP tool '{}' is not in the approved worker tool catalog (BR-007).",
                        tool.name
                    ),
                ));
            }
        };

        if entry.min_gate > self.active_gate {
            return Err(DomainError::feature_not_enabled(format!(
                "MCP tool '{}' requires milestone gate {:?} (active: {:?}).",
                tool.name, entry.min_gate, self.active_gate
            )));
        }

        if self.tools.iter().any(|existing| existing.name == tool.name) {
            return Err(DomainError::validation(format!(
                "MCP tool '{}' is already registered.",
                tool.name
            )));
        }

        self.tools.push(tool);
        Ok(())
    }

    /// Lists all active tools exposed by `tools/list`.
    #[must_use]
    pub fn list(&self) -> &[McpToolDefinition] {
        &self.tools
    }

    /// Returns `true` if `tool_name` is both permitted by the authoritative catalog at
    /// `active_gate` and currently registered in this registry.
    #[must_use]
    pub fn is_tool_enabled(&self, tool_name: &str) -> bool {
        let catalog_ok = match lookup_approved_mcp_tool(tool_name) {
            Some(entry) => entry.min_gate <= self.active_gate,
            None => false,
        };
        catalog_ok && self.tools.iter().any(|tool| tool.name == tool_name)
    }

    /// Dispatches a JSON-RPC 2.0 request against the scaffolded MCP server.
    ///
    /// Returns `None` for JSON-RPC 2.0 notifications (`id: None`, e.g., `notifications/initialized`).
    #[must_use]
    pub fn handle_request(&self, req: &JsonRpcRequest) -> Option<JsonRpcResponse> {
        if req.is_notification() {
            return None;
        }

        let response = match req.method.as_str() {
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
            "tools/call" => {
                let tool_name = req
                    .params
                    .as_ref()
                    .and_then(|params| params.get("name"))
                    .and_then(|name| name.as_str())
                    .unwrap_or("");
                JsonRpcResponse::err(
                    req.id.clone(),
                    JSONRPC_ERR_METHOD_NOT_FOUND,
                    ErrorCode::ErrFeatureNotEnabled.as_str(),
                    Some(json!({
                        "method": req.method,
                        "tool": tool_name,
                        "enabled": self.is_tool_enabled(tool_name),
                    })),
                )
            }
            _ => JsonRpcResponse::err(
                req.id.clone(),
                JSONRPC_ERR_METHOD_NOT_FOUND,
                ErrorCode::ErrFeatureNotEnabled.as_str(),
                Some(json!({ "method": req.method })),
            ),
        };

        Some(response)
    }
}

#[cfg(test)]
mod tests {
    use nexus_protocol::ErrorCode;
    use nexus_protocol::mcp::{
        APPROVED_MCP_TOOL_CATALOG, JSONRPC_ERR_METHOD_NOT_FOUND, JSONRPC_VERSION, JsonRpcId,
        JsonRpcRequest, McpMilestoneGate, McpToolDefinition,
    };
    use serde_json::json;

    use super::McpToolRegistry;

    fn make_tool(name: &str) -> McpToolDefinition {
        McpToolDefinition {
            name: name.to_owned(),
            description: format!("Tool {name}"),
            input_schema: json!({ "type": "object" }),
        }
    }

    #[test]
    fn mcp_registry_enforces_authoritative_catalog_and_milestone_gates() {
        let gates_and_expected = [
            (McpMilestoneGate::V0_1Base, 10usize),
            (McpMilestoneGate::V0_1Threads, 12usize),
            (McpMilestoneGate::V0_2Orchestration, 14usize),
            (McpMilestoneGate::V0_3Skills, 15usize),
        ];

        for (gate, expected_count) in gates_and_expected {
            let mut registry = McpToolRegistry::new(gate);

            for entry in APPROVED_MCP_TOOL_CATALOG {
                let res = registry.register(make_tool(entry.name));
                if entry.min_gate <= gate {
                    assert!(
                        res.is_ok(),
                        "expected {} to register at {:?}",
                        entry.name,
                        gate
                    );
                } else {
                    let err = res.expect_err("future milestone tool must be rejected");
                    assert_eq!(err.code, ErrorCode::ErrFeatureNotEnabled);
                }
            }

            assert_eq!(registry.list().len(), expected_count);
            assert_eq!(registry.allowed_tool_names().len(), expected_count);

            // Admin tools and arbitrary unapproved names are always rejected at every gate.
            for forbidden in [
                "kill_switch",
                "force_release_lock",
                "approve_mission",
                "manage_humans",
                "arbitrary_unapproved_tool",
            ] {
                let err = registry
                    .register(make_tool(forbidden))
                    .expect_err("unapproved tool must be rejected");
                assert_eq!(err.code, ErrorCode::ErrHumanPrivilegeRequired);
                assert!(!registry.is_tool_enabled(forbidden));
            }
        }
    }

    #[test]
    fn mcp_registry_rejects_duplicate_registration_and_gates_tools_call() {
        let mut registry = McpToolRegistry::new(McpMilestoneGate::V0_1Base);
        assert!(registry.register(make_tool("post")).is_ok());
        assert_eq!(
            registry
                .register(make_tool("post"))
                .expect_err("duplicate tool must fail")
                .code,
            ErrorCode::ErrValidation
        );

        let future_call = JsonRpcRequest {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id: Some(JsonRpcId::Number(1)),
            method: "tools/call".to_owned(),
            params: Some(json!({ "name": "list_skills" })),
        };
        let resp = registry
            .handle_request(&future_call)
            .expect("request with id must produce response");
        let err = resp.error().expect("future tool call must return error");
        assert_eq!(err.code, JSONRPC_ERR_METHOD_NOT_FOUND);
        assert_eq!(err.message, "ERR_FEATURE_NOT_ENABLED");
    }

    #[test]
    fn mcp_handler_omits_response_for_notifications_and_matches_id_for_initialize() {
        let registry = McpToolRegistry::new(McpMilestoneGate::V0_1Base);

        let init_req = JsonRpcRequest {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id: Some(JsonRpcId::Number(42)),
            method: "initialize".to_owned(),
            params: Some(json!({})),
        };
        let init_resp = registry
            .handle_request(&init_req)
            .expect("initialize with id must produce a response");
        assert_eq!(init_resp.id, Some(JsonRpcId::Number(42)));
        assert!(init_resp.result().is_some());

        let notification = JsonRpcRequest {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id: None,
            method: "notifications/initialized".to_owned(),
            params: None,
        };
        assert!(notification.is_notification());
        assert!(registry.handle_request(&notification).is_none());
    }
}
