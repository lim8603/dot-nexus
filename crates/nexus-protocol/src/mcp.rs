//! JSON-RPC 2.0 and MCP tool schema types (`interface_contract.md` §4).

use serde::de::{self, MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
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

/// Deserializes a present JSON-RPC request `id`, rejecting explicit JSON `null` per MCP 2025-03-26.
fn deserialize_non_null_request_id<'de, D>(deserializer: D) -> Result<Option<JsonRpcId>, D::Error>
where
    D: Deserializer<'de>,
{
    JsonRpcId::deserialize(deserializer).map(Some)
}

/// JSON-RPC 2.0 request or notification envelope.
///
/// Per MCP 2025-03-26, notifications MUST omit `id` (`None`), while requests MUST supply a
/// non-null string or integer `id` (explicit `"id": null` is rejected during deserialization).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    /// Always `"2.0"`.
    pub jsonrpc: String,
    /// Optional request identifier (`None` indicates a JSON-RPC 2.0 notification with omitted `id`).
    #[serde(
        default,
        deserialize_with = "deserialize_non_null_request_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub id: Option<JsonRpcId>,
    /// RPC method name (e.g., `initialize`, `notifications/initialized`, `tools/list`, `tools/call`).
    pub method: String,
    /// Optional parameter object or array.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

impl JsonRpcRequest {
    /// Returns `true` when this message is a JSON-RPC 2.0 notification (`id` omitted)
    /// and therefore MUST NOT receive a response.
    #[must_use]
    pub const fn is_notification(&self) -> bool {
        self.id.is_none()
    }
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

/// Mutually exclusive JSON-RPC 2.0 response payload (`result` XOR `error`), preserving explicit `result: null`.
#[derive(Debug, Clone, PartialEq)]
pub enum JsonRpcResponseBody {
    /// Successful result value (including explicit JSON `null`).
    Result(Value),
    /// Error object.
    Error(JsonRpcError),
}

/// JSON-RPC 2.0 response envelope enforcing strict `result` XOR `error` exclusivity.
#[derive(Debug, Clone, PartialEq)]
pub struct JsonRpcResponse {
    /// Always `"2.0"`.
    pub jsonrpc: String,
    /// Matching request identifier (`None` serializes as JSON `null` per JSON-RPC 2.0 §5).
    pub id: Option<JsonRpcId>,
    /// Mutually exclusive response body.
    pub body: JsonRpcResponseBody,
}

impl JsonRpcResponse {
    /// Constructs a successful JSON-RPC 2.0 response.
    #[must_use]
    pub fn ok(id: Option<JsonRpcId>, result: Value) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            body: JsonRpcResponseBody::Result(result),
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
            body: JsonRpcResponseBody::Error(JsonRpcError {
                code,
                message: message.into(),
                data,
            }),
        }
    }

    /// Returns the result payload if this response succeeded.
    #[must_use]
    pub const fn result(&self) -> Option<&Value> {
        match &self.body {
            JsonRpcResponseBody::Result(value) => Some(value),
            JsonRpcResponseBody::Error(_) => None,
        }
    }

    /// Returns the error payload if this response failed.
    #[must_use]
    pub const fn error(&self) -> Option<&JsonRpcError> {
        match &self.body {
            JsonRpcResponseBody::Result(_) => None,
            JsonRpcResponseBody::Error(err) => Some(err),
        }
    }
}

impl Serialize for JsonRpcResponse {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serializer.serialize_map(Some(3))?;
        map.serialize_entry("jsonrpc", &self.jsonrpc)?;
        map.serialize_entry("id", &self.id)?;
        match &self.body {
            JsonRpcResponseBody::Result(value) => map.serialize_entry("result", value)?,
            JsonRpcResponseBody::Error(error) => map.serialize_entry("error", error)?,
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for JsonRpcResponse {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ResponseVisitor;

        impl<'de> Visitor<'de> for ResponseVisitor {
            type Value = JsonRpcResponse;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter
                    .write_str("a JSON-RPC 2.0 response with exactly one of `result` or `error`")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut jsonrpc: Option<String> = None;
                let mut id: Option<Option<JsonRpcId>> = None;
                let mut result: Option<Value> = None;
                let mut error: Option<JsonRpcError> = None;

                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "jsonrpc" => {
                            if jsonrpc.is_some() {
                                return Err(de::Error::duplicate_field("jsonrpc"));
                            }
                            jsonrpc = Some(map.next_value()?);
                        }
                        "id" => {
                            if id.is_some() {
                                return Err(de::Error::duplicate_field("id"));
                            }
                            id = Some(map.next_value()?);
                        }
                        "result" => {
                            if result.is_some() {
                                return Err(de::Error::duplicate_field("result"));
                            }
                            result = Some(map.next_value()?);
                        }
                        "error" => {
                            if error.is_some() {
                                return Err(de::Error::duplicate_field("error"));
                            }
                            error = Some(map.next_value()?);
                        }
                        _ => {
                            let _: de::IgnoredAny = map.next_value()?;
                        }
                    }
                }

                let jsonrpc = jsonrpc.ok_or_else(|| de::Error::missing_field("jsonrpc"))?;
                if jsonrpc != JSONRPC_VERSION {
                    return Err(de::Error::custom(format!(
                        "unsupported jsonrpc version: {jsonrpc}"
                    )));
                }
                let id = id.ok_or_else(|| de::Error::missing_field("id"))?;

                let body = match (result, error) {
                    (Some(val), None) => JsonRpcResponseBody::Result(val),
                    (None, Some(err)) => JsonRpcResponseBody::Error(err),
                    (Some(_), Some(_)) => {
                        return Err(de::Error::custom(
                            "JSON-RPC 2.0 response cannot contain both `result` and `error`",
                        ));
                    }
                    (None, None) => {
                        return Err(de::Error::custom(
                            "JSON-RPC 2.0 response must contain either `result` or `error`",
                        ));
                    }
                };

                Ok(JsonRpcResponse { jsonrpc, id, body })
            }
        }

        deserializer.deserialize_map(ResponseVisitor)
    }
}

/// Milestone feature gate controlling staged MCP tool registration (`REQ-002 R10`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum McpMilestoneGate {
    /// `v0.1` `MS-3` (`TASK-011`): 10 base collaboration & lock tools.
    V0_1Base,
    /// `v0.1` `MS-4` (`TASK-013`): +2 thread read tools (12 total).
    V0_1Threads,
    /// Mission checklist mutation is available before the conclusion workflow (13 tools).
    V0_2MissionTasks,
    /// `v0.2` `MS-5` (`TASK-017`): +2 moderator mission/conclude tools (14 total).
    V0_2Orchestration,
    /// `v0.3` `MS-6` (`TASK-019`): +1 read-only skill listing tool (15 total).
    V0_3Skills,
}

/// Authoritative server-owned MCP tool allowlist entry (`interface_contract.md` §4, `BR-007`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct McpCatalogEntry {
    /// Canonical MCP tool name.
    pub name: &'static str,
    /// Minimum milestone gate required before this tool may be registered or called.
    pub min_gate: McpMilestoneGate,
}

/// Authoritative 15-tool worker MCP allowlist defined in `interface_contract.md` §4.
///
/// Any tool absent from this catalog (including all Human/Admin control actions forbidden by
/// `BR-007`) MUST be rejected by `McpToolRegistry`.
pub const APPROVED_MCP_TOOL_CATALOG: &[McpCatalogEntry] = &[
    // v0.1 MS-3 (TASK-011): 10 base tools
    McpCatalogEntry {
        name: "post",
        min_gate: McpMilestoneGate::V0_1Base,
    },
    McpCatalogEntry {
        name: "read_inbox",
        min_gate: McpMilestoneGate::V0_1Base,
    },
    McpCatalogEntry {
        name: "list_rooms",
        min_gate: McpMilestoneGate::V0_1Base,
    },
    McpCatalogEntry {
        name: "acquire_lock",
        min_gate: McpMilestoneGate::V0_1Base,
    },
    McpCatalogEntry {
        name: "cancel_lock_wait",
        min_gate: McpMilestoneGate::V0_1Base,
    },
    McpCatalogEntry {
        name: "renew_lock",
        min_gate: McpMilestoneGate::V0_1Base,
    },
    McpCatalogEntry {
        name: "release_lock",
        min_gate: McpMilestoneGate::V0_1Base,
    },
    McpCatalogEntry {
        name: "list_locks",
        min_gate: McpMilestoneGate::V0_1Base,
    },
    McpCatalogEntry {
        name: "transfer_leader",
        min_gate: McpMilestoneGate::V0_1Base,
    },
    McpCatalogEntry {
        name: "list_workers",
        min_gate: McpMilestoneGate::V0_1Base,
    },
    // v0.1 MS-4 (TASK-013): +2 thread tools (12 total)
    McpCatalogEntry {
        name: "list_threads",
        min_gate: McpMilestoneGate::V0_1Threads,
    },
    McpCatalogEntry {
        name: "read_thread",
        min_gate: McpMilestoneGate::V0_1Threads,
    },
    // v0.2 MS-5 (TASK-017): +2 moderator tools (14 total)
    McpCatalogEntry {
        name: "upsert_mission_task",
        min_gate: McpMilestoneGate::V0_2MissionTasks,
    },
    McpCatalogEntry {
        name: "conclude_thread",
        min_gate: McpMilestoneGate::V0_2Orchestration,
    },
    // v0.3 MS-6 (TASK-019): +1 skill listing tool (15 total)
    McpCatalogEntry {
        name: "list_skills",
        min_gate: McpMilestoneGate::V0_3Skills,
    },
];

/// Looks up an approved MCP worker tool in the authoritative catalog.
#[must_use]
pub fn lookup_approved_mcp_tool(name: &str) -> Option<&'static McpCatalogEntry> {
    APPROVED_MCP_TOOL_CATALOG
        .iter()
        .find(|entry| entry.name == name)
}

/// MCP tool descriptor exposed by `tools/list`.
///
/// Milestone eligibility is enforced exclusively by `APPROVED_MCP_TOOL_CATALOG`,
/// never by caller-supplied metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct McpToolDefinition {
    /// Canonical tool name (must exist in `APPROVED_MCP_TOOL_CATALOG`).
    pub name: String,
    /// Concise tool description.
    pub description: String,
    /// JSON Schema for tool input arguments.
    #[serde(rename = "inputSchema")]
    pub input_schema: Value,
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{
        APPROVED_MCP_TOOL_CATALOG, JSONRPC_ERR_METHOD_NOT_FOUND, JSONRPC_ERR_PARSE, JsonRpcId,
        JsonRpcRequest, JsonRpcResponse, JsonRpcResponseBody, McpMilestoneGate,
    };

    #[test]
    fn jsonrpc_request_distinguishes_omitted_id_from_explicit_null_id() {
        let notification: JsonRpcRequest = serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }))
        .expect("notification without id must deserialize");
        assert!(notification.is_notification());
        assert_eq!(notification.id, None);

        let valid_req: JsonRpcRequest = serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 42,
            "method": "initialize"
        }))
        .expect("request with integer id must deserialize");
        assert!(!valid_req.is_notification());
        assert_eq!(valid_req.id, Some(JsonRpcId::Number(42)));

        // Explicit `id: null` is forbidden for MCP requests and must not be treated as a notification.
        let null_id = json!({
            "jsonrpc": "2.0",
            "id": null,
            "method": "initialize"
        });
        assert!(serde_json::from_value::<JsonRpcRequest>(null_id).is_err());
    }

    #[test]
    fn jsonrpc_response_preserves_explicit_result_null_and_rejects_invalid_shapes() {
        let null_resp = JsonRpcResponse::ok(Some(JsonRpcId::Number(7)), Value::Null);
        let encoded = serde_json::to_value(&null_resp).expect("serialize null result");
        assert_eq!(
            encoded,
            json!({
                "jsonrpc": "2.0",
                "id": 7,
                "result": null
            })
        );
        let decoded: JsonRpcResponse =
            serde_json::from_value(encoded).expect("deserialize null result");
        assert_eq!(decoded, null_resp);
        assert_eq!(decoded.result(), Some(&Value::Null));

        // Unidentifiable parse error response preserves explicit `id: null`.
        let parse_err_resp = JsonRpcResponse::err(None, JSONRPC_ERR_PARSE, "Parse error", None);
        let parse_err_encoded = serde_json::to_value(&parse_err_resp).expect("serialize parse err");
        assert_eq!(
            parse_err_encoded,
            json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": { "code": -32700, "message": "Parse error" }
            })
        );
        let parse_err_decoded: JsonRpcResponse =
            serde_json::from_value(parse_err_encoded).expect("deserialize parse err");
        assert_eq!(parse_err_decoded, parse_err_resp);
        assert_eq!(parse_err_decoded.id, None);

        // Missing `id` member entirely -> rejected per JSON-RPC 2.0 §5.
        let missing_id = json!({
            "jsonrpc": "2.0",
            "result": {}
        });
        assert!(serde_json::from_value::<JsonRpcResponse>(missing_id).is_err());

        let err_resp = JsonRpcResponse::err(
            Some(JsonRpcId::String("req-1".to_owned())),
            JSONRPC_ERR_METHOD_NOT_FOUND,
            "ERR_FEATURE_NOT_ENABLED",
            None,
        );
        let err_encoded = serde_json::to_value(&err_resp).expect("serialize error response");
        let err_decoded: JsonRpcResponse =
            serde_json::from_value(err_encoded).expect("deserialize error response");
        assert!(matches!(err_decoded.body, JsonRpcResponseBody::Error(_)));

        // Both `result` and `error` present -> rejected
        let both = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {},
            "error": { "code": -32601, "message": "conflict" }
        });
        assert!(serde_json::from_value::<JsonRpcResponse>(both).is_err());

        // Neither `result` nor `error` present -> rejected
        let neither = json!({
            "jsonrpc": "2.0",
            "id": 1
        });
        assert!(serde_json::from_value::<JsonRpcResponse>(neither).is_err());
    }

    #[test]
    fn approved_catalog_counts_match_interface_contract_section_4() {
        let count_at = |gate: McpMilestoneGate| {
            APPROVED_MCP_TOOL_CATALOG
                .iter()
                .filter(|entry| entry.min_gate <= gate)
                .count()
        };
        assert_eq!(count_at(McpMilestoneGate::V0_1Base), 10);
        assert_eq!(count_at(McpMilestoneGate::V0_1Threads), 12);
        assert_eq!(count_at(McpMilestoneGate::V0_2MissionTasks), 13);
        assert_eq!(count_at(McpMilestoneGate::V0_2Orchestration), 14);
        assert_eq!(count_at(McpMilestoneGate::V0_3Skills), 15);
    }
}
