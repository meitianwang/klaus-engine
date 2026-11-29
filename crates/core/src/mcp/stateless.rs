//! Stateless MCP (`2026-07-28`) wire helpers: per-call `_meta` context,
//! `server/discover` parsing, `input_required` continuation envelopes, and
//! HTTP `Mcp-Method` / `Mcp-Name` / `x-mcp-header` (`Mcp-Param-*`) projection.

use std::collections::{HashMap, HashSet};

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;

use crate::mcp::transports::McpError;
use crate::mcp::types::McpServerInfo;
use crate::runtime_values::{RuntimeJson, RuntimeObject, RuntimeString};

/// Protocol revision identifier for stateless MCP.
pub const STATELESS_PROTOCOL_VERSION: &str = "2026-07-28";

/// JSON-RPC error code returned when HTTP `Mcp-Param-*` headers do not match
/// the server's current `x-mcp-header` schema bindings.
pub const HEADER_MISMATCH_ERROR_CODE: i64 = -32020;

/// JSON-RPC error codes defined by the `2026-07-28` stateless revision for
/// header mismatch (`-32020`), unsupported protocol version (`-32021`), and
/// invalid stateless request context (`-32022`).
pub const STATELESS_ERROR_CODES: [i64; 3] = [-32020, -32021, -32022];

/// Whether `code` is one of the explicit `2026-07-28` stateless protocol codes.
pub fn is_stateless_handshake_error_code(code: Option<i64>) -> bool {
    matches!(code, Some(-32022..=-32020))
}

fn is_plain_ascii_header_value(value: &str) -> bool {
    if value != value.trim() {
        return false;
    }
    if value.starts_with("=?base64?") && value.ends_with("?=") {
        return false;
    }
    value.bytes().all(|b| (0x20..=0x7e).contains(&b))
}

/// Encode a UTF-8 string for `Mcp-Name` / `Mcp-Param-*` HTTP headers.
///
/// Printable ASCII values (`0x20..=0x7e`) without leading/trailing whitespace
/// and without a literal `=?base64?...?=` wrapper are sent verbatim; all other
/// values use `=?base64?<standard-base64-utf8>?=`.
pub fn encode_header_value(value: &str) -> String {
    if is_plain_ascii_header_value(value) {
        value.to_string()
    } else {
        format!("=?base64?{}?=", BASE64_STANDARD.encode(value.as_bytes()))
    }
}

/// RuntimeString counterpart of [`encode_header_value`].
pub fn encode_runtime_header_value(value: &RuntimeString) -> String {
    let bytes = value.to_node_utf8();
    if let Ok(text) = std::str::from_utf8(&bytes) {
        if is_plain_ascii_header_value(text) {
            return text.to_string();
        }
    }
    format!("=?base64?{}?=", BASE64_STANDARD.encode(&bytes))
}

/// Standard stateless HTTP routing headers (`Mcp-Method` and `Mcp-Name`).
pub fn standard_request_headers(
    method: &str,
    params: Option<&RuntimeObject>,
) -> HashMap<String, String> {
    let mut headers = HashMap::new();
    headers.insert("Mcp-Method".to_string(), method.to_string());
    let target = params.and_then(|obj| match method {
        "resources/read" => obj.get("uri").and_then(RuntimeJson::as_str),
        "tools/call" | "prompts/get" => obj.get("name").and_then(RuntimeJson::as_str),
        _ => None,
    });
    if let Some(target) = target {
        headers.insert("Mcp-Name".to_string(), encode_runtime_header_value(target));
    }
    headers
}

/// Validated `x-mcp-header` binding extracted from a tool's `inputSchema`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolHeaderBinding {
    pub path: Vec<String>,
    pub header: String,
}

const MAX_SCHEMA_HEADER_DEPTH: usize = 64;

fn is_rfc9110_tchar(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

fn is_allowed_header_primitive_type(type_field: Option<&RuntimeJson>) -> bool {
    let is_supported = |s: &RuntimeString| s == "string" || s == "integer" || s == "boolean";
    match type_field {
        Some(RuntimeJson::String(s)) => is_supported(s),
        Some(RuntimeJson::Array(items)) => {
            let mut non_null: Vec<&RuntimeString> = Vec::new();
            for item in items {
                let Some(name) = item.as_str() else {
                    return false;
                };
                if name == "null" {
                    continue;
                }
                non_null.push(name);
            }
            non_null.len() == 1 && is_supported(non_null[0])
        }
        _ => false,
    }
}

fn walk_schema_for_headers(
    node: &RuntimeJson,
    prop_path: Option<&[String]>,
    depth: usize,
    seen_lower: &mut HashSet<String>,
    out: &mut Vec<ToolHeaderBinding>,
) -> Result<(), String> {
    if depth > MAX_SCHEMA_HEADER_DEPTH {
        return Err("inputSchema exceeds maximum nesting depth for x-mcp-header".into());
    }
    match node {
        RuntimeJson::Array(items) => {
            for item in items {
                walk_schema_for_headers(item, None, depth + 1, seen_lower, out)?;
            }
            Ok(())
        }
        RuntimeJson::Object(obj) => {
            if let Some(annotation) = obj.get("x-mcp-header") {
                let Some(path) = prop_path.filter(|p| !p.is_empty()) else {
                    return Err(
                        "x-mcp-header is only allowed on properties reachable from the root object via properties"
                            .into(),
                    );
                };
                let Some(raw_header) = annotation.as_str() else {
                    return Err("x-mcp-header must be a string".into());
                };
                let header = raw_header
                    .try_to_utf8()
                    .map_err(|_| "x-mcp-header must be an ASCII token".to_string())?;
                if header.is_empty() || !header.bytes().all(is_rfc9110_tchar) {
                    return Err(format!(
                        "x-mcp-header '{header}' is not a valid RFC 9110 token"
                    ));
                }
                if !seen_lower.insert(header.to_ascii_lowercase()) {
                    return Err(format!("duplicate x-mcp-header '{header}'"));
                }
                if !is_allowed_header_primitive_type(obj.get("type")) {
                    return Err(format!(
                        "x-mcp-header '{header}' requires primitive type string, integer, or boolean"
                    ));
                }
                out.push(ToolHeaderBinding {
                    path: path.to_vec(),
                    header,
                });
            }

            for (key, child) in obj.entries() {
                let key_str = key.try_to_utf8().unwrap_or_default();
                if matches!(
                    key_str.as_str(),
                    "const" | "default" | "enum" | "examples" | "x-mcp-header"
                ) {
                    continue;
                }
                if key_str == "properties" {
                    if let Some(props) = child.as_object() {
                        for (prop_name, prop_schema) in props.entries() {
                            if let Some(prefix) = prop_path {
                                let mut next_path = Vec::with_capacity(prefix.len() + 1);
                                next_path.extend_from_slice(prefix);
                                next_path.push(
                                    String::from_utf8_lossy(&prop_name.to_node_utf8()).into_owned(),
                                );
                                walk_schema_for_headers(
                                    prop_schema,
                                    Some(&next_path),
                                    depth + 1,
                                    seen_lower,
                                    out,
                                )?;
                            } else {
                                walk_schema_for_headers(
                                    prop_schema,
                                    None,
                                    depth + 1,
                                    seen_lower,
                                    out,
                                )?;
                            }
                        }
                        continue;
                    }
                }
                walk_schema_for_headers(child, None, depth + 1, seen_lower, out)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Extract and validate `x-mcp-header` annotations from a tool's `inputSchema`.
pub fn tool_header_bindings(
    input_schema: &RuntimeObject,
) -> Result<Vec<ToolHeaderBinding>, String> {
    let mut seen_lower = HashSet::new();
    let mut out = Vec::new();
    walk_schema_for_headers(
        &RuntimeJson::Object(input_schema.clone()),
        Some(&[]),
        0,
        &mut seen_lower,
        &mut out,
    )?;
    Ok(out)
}

/// Project `tools/call` arguments into `Mcp-Param-<Header>` HTTP headers using
/// validated [`ToolHeaderBinding`] entries.
pub fn tool_param_headers(
    bindings: &[ToolHeaderBinding],
    args: Option<&RuntimeObject>,
) -> HashMap<String, String> {
    let mut headers = HashMap::new();
    let Some(root) = args else {
        return headers;
    };
    for binding in bindings {
        if binding.path.is_empty() {
            continue;
        }
        let mut cursor = root;
        let mut found: Option<&RuntimeJson> = None;
        for (idx, segment) in binding.path.iter().enumerate() {
            let Some(val) = cursor.get(segment.as_str()) else {
                break;
            };
            if idx + 1 == binding.path.len() {
                found = Some(val);
            } else if let Some(next_obj) = val.as_object() {
                cursor = next_obj;
            } else {
                break;
            }
        }
        let encoded = match found {
            Some(RuntimeJson::String(s)) => Some(encode_runtime_header_value(s)),
            Some(RuntimeJson::Bool(b)) => Some(if *b { "true" } else { "false" }.to_string()),
            Some(RuntimeJson::Number(n)) => {
                let v = n.as_f64();
                if v.is_finite()
                    && v.fract() == 0.0
                    && v >= (i64::MIN as f64)
                    && v <= (i64::MAX as f64)
                {
                    Some(format!("{}", v as i64))
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(value) = encoded {
            headers.insert(format!("Mcp-Param-{}", binding.header), value);
        }
    }
    headers
}

/// Inject per-request stateless MCP context into `params._meta`, preserving any
/// existing caller params and `_meta` keys.
pub fn with_stateless_meta(
    params: Option<RuntimeJson>,
    client_info: &RuntimeJson,
    capabilities: &RuntimeJson,
    log_level: Option<&str>,
) -> RuntimeJson {
    let mut obj = params
        .as_ref()
        .and_then(RuntimeJson::as_object)
        .cloned()
        .unwrap_or_default();
    if !obj.get("_meta").is_some_and(RuntimeJson::is_object) {
        obj.insert("_meta", RuntimeJson::Object(RuntimeObject::new()));
    }
    if let Some(meta) = obj.get_mut("_meta").and_then(RuntimeJson::as_object_mut) {
        meta.insert(
            "io.modelcontextprotocol/protocolVersion",
            RuntimeJson::from(STATELESS_PROTOCOL_VERSION),
        );
        meta.insert("io.modelcontextprotocol/clientInfo", client_info.clone());
        meta.insert(
            "io.modelcontextprotocol/clientCapabilities",
            capabilities.clone(),
        );
        if let Some(level) = log_level {
            meta.insert("io.modelcontextprotocol/logLevel", RuntimeJson::from(level));
        }
    }
    RuntimeJson::Object(obj)
}

/// Parsed `server/discover` result summary.
#[derive(Debug, Clone)]
pub struct DiscoverSummary {
    pub capabilities: RuntimeJson,
    pub instructions: Option<RuntimeString>,
    pub server_info: Option<McpServerInfo>,
}

/// Validate a `server/discover` response and extract server metadata.
pub fn parse_discover_result(value: &RuntimeJson) -> Result<DiscoverSummary, McpError> {
    let Some(obj) = value.as_object() else {
        return Err(McpError::new(
            "Invalid server/discover response: expected object",
        ));
    };
    let Some(versions) = obj.get("supportedVersions").and_then(RuntimeJson::as_array) else {
        return Err(McpError::new(
            "Invalid server/discover response: missing supportedVersions array",
        ));
    };
    let mut supports_stateless = false;
    for entry in versions {
        let Some(ver) = entry.as_str() else {
            return Err(McpError::new(
                "Invalid server/discover response: supportedVersions must contain strings",
            ));
        };
        if ver == STATELESS_PROTOCOL_VERSION {
            supports_stateless = true;
        }
    }
    if !supports_stateless {
        return Err(McpError::new(
            "MCP server/discover does not advertise protocol version 2026-07-28",
        ));
    }

    let Some(capabilities) = obj.get("capabilities").filter(|c| c.is_object()).cloned() else {
        return Err(McpError::new(
            "Invalid server/discover response: missing capabilities object",
        ));
    };

    let instructions = match obj.get("instructions") {
        None | Some(RuntimeJson::Null) => None,
        Some(RuntimeJson::String(s)) => Some(s.clone()),
        Some(_) => {
            return Err(McpError::new(
                "Invalid server/discover response: instructions must be a string",
            ))
        }
    };

    let raw_server_info = obj
        .get("_meta")
        .and_then(RuntimeJson::as_object)
        .and_then(|meta| meta.get("io.modelcontextprotocol/serverInfo"))
        .or_else(|| obj.get("serverInfo"));
    let server_info = match raw_server_info {
        None | Some(RuntimeJson::Null) => None,
        Some(RuntimeJson::Object(info)) => {
            let Some(name) = info.get("name").and_then(RuntimeJson::as_str).cloned() else {
                return Err(McpError::new(
                    "Invalid server/discover serverInfo: missing string name",
                ));
            };
            let Some(version) = info.get("version").and_then(RuntimeJson::as_str).cloned() else {
                return Err(McpError::new(
                    "Invalid server/discover serverInfo: missing string version",
                ));
            };
            let title = match info.get("title") {
                None | Some(RuntimeJson::Null) => None,
                Some(RuntimeJson::String(t)) => Some(t.clone()),
                Some(_) => {
                    return Err(McpError::new(
                        "Invalid server/discover serverInfo: title must be a string",
                    ))
                }
            };
            Some(McpServerInfo {
                name: Some(name),
                version: Some(version),
                title,
            })
        }
        Some(_) => {
            return Err(McpError::new(
                "Invalid server/discover response: serverInfo must be an object",
            ))
        }
    };

    Ok(DiscoverSummary {
        capabilities,
        instructions,
        server_info,
    })
}

/// One embedded server-to-client request inside an `input_required` result.
#[derive(Debug, Clone)]
pub struct StatelessSubRequest {
    pub id: RuntimeJson,
    pub method: RuntimeString,
    pub params: RuntimeJson,
}

/// Outcome of a stateless request (`Completed` or `InputRequired` continuation).
#[derive(Debug, Clone)]
pub enum StatelessOutcome {
    Completed(RuntimeJson),
    InputRequired {
        elicitation_id: RuntimeString,
        requests: Vec<StatelessSubRequest>,
    },
}

fn subrequest_id_key(id: &RuntimeJson) -> Option<String> {
    match id {
        RuntimeJson::Number(n) if n.as_f64().is_finite() => {
            Some(format!("n:{}", n.to_json_token()))
        }
        RuntimeJson::String(s) => Some(format!("s:{}", String::from_utf8_lossy(&s.to_node_utf8()))),
        _ => None,
    }
}

/// Interpret a `2026-07-28` response value, detecting `status: "input_required"`
/// continuation envelopes on `tools/call`, `resources/read`, and `prompts/get`.
pub fn parse_stateless_outcome(
    method: &str,
    value: RuntimeJson,
) -> Result<StatelessOutcome, McpError> {
    let Some(obj) = value.as_object() else {
        return Ok(StatelessOutcome::Completed(value));
    };
    let Some(status) = obj.get("status").and_then(RuntimeJson::as_str) else {
        return Ok(StatelessOutcome::Completed(value));
    };
    if status == "input_required" {
        if !matches!(method, "tools/call" | "resources/read" | "prompts/get") {
            return Err(McpError::new(format!(
                "MCP method {method} cannot return status input_required"
            )));
        }
        let Some(elicitation_id) = obj
            .get("elicitationId")
            .and_then(RuntimeJson::as_str)
            .filter(|s| !s.is_empty())
            .cloned()
        else {
            return Err(McpError::new(
                "Invalid MCP input_required result: missing non-empty elicitationId",
            ));
        };
        let Some(raw_requests) = obj
            .get("requests")
            .and_then(RuntimeJson::as_array)
            .filter(|arr| !arr.is_empty())
        else {
            return Err(McpError::new(
                "Invalid MCP input_required result: requests must be a non-empty array",
            ));
        };
        let mut seen_ids = HashSet::new();
        let mut requests = Vec::with_capacity(raw_requests.len());
        for entry in raw_requests {
            let Some(req_obj) = entry.as_object() else {
                return Err(McpError::new(
                    "Invalid MCP input_required sub-request: expected object",
                ));
            };
            let Some(id) = req_obj.get("id").cloned() else {
                return Err(McpError::new(
                    "Invalid MCP input_required sub-request: missing id",
                ));
            };
            let Some(id_key) = subrequest_id_key(&id) else {
                return Err(McpError::new(
                    "Invalid MCP input_required sub-request: id must be string or number",
                ));
            };
            if !seen_ids.insert(id_key) {
                return Err(McpError::new(
                    "Invalid MCP input_required result: duplicate sub-request id",
                ));
            }
            let Some(sub_method) = req_obj
                .get("method")
                .and_then(RuntimeJson::as_str)
                .filter(|m| !m.is_empty())
                .cloned()
            else {
                return Err(McpError::new(
                    "Invalid MCP input_required sub-request: missing method",
                ));
            };
            let params = req_obj.get("params").cloned().unwrap_or(RuntimeJson::Null);
            requests.push(StatelessSubRequest {
                id,
                method: sub_method,
                params,
            });
        }
        return Ok(StatelessOutcome::InputRequired {
            elicitation_id,
            requests,
        });
    }
    if status == "completed" {
        if let Some(inner) = obj.get("result").filter(|r| r.is_object()).cloned() {
            let has_top_payload = match method {
                "tools/call" => {
                    obj.get("content").is_some() || obj.get("structuredContent").is_some()
                }
                "resources/read" => obj.get("contents").is_some(),
                "prompts/get" => obj.get("messages").is_some(),
                _ => false,
            };
            if !has_top_payload {
                return Ok(StatelessOutcome::Completed(inner));
            }
        }
    }
    Ok(StatelessOutcome::Completed(value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_values::runtime_json;

    fn parse_json(text: &str) -> RuntimeJson {
        runtime_json::parse(&RuntimeString::from(text)).unwrap()
    }

    #[test]
    fn encode_header_value_keeps_plain_ascii_and_base64_wraps_edge_cases() {
        assert_eq!(encode_header_value("weather_lookup"), "weather_lookup");
        assert_eq!(encode_header_value("a b"), "a b");
        assert_eq!(encode_header_value(" leading"), "=?base64?IGxlYWRpbmc=?=");
        assert_eq!(encode_header_value("trailing "), "=?base64?dHJhaWxpbmcg?=");
        assert_eq!(
            encode_header_value("line\nbreak"),
            "=?base64?bGluZQpicmVhaw==?="
        );
        assert_eq!(encode_header_value("杭州"), "=?base64?5p2t5bee?=");
        assert_eq!(
            encode_header_value("=?base64?spoof?="),
            "=?base64?PT9iYXNlNjQ/c3Bvb2Y/PQ==?="
        );
    }

    #[test]
    fn standard_headers_include_method_and_encoded_target_name() {
        let call_params = parse_json(r#"{"name":"read_doc","arguments":{"id":1}}"#);
        let h = standard_request_headers("tools/call", call_params.as_object());
        assert_eq!(h.get("Mcp-Method").map(String::as_str), Some("tools/call"));
        assert_eq!(h.get("Mcp-Name").map(String::as_str), Some("read_doc"));

        let res_params = parse_json(r#"{"uri":"file:///知识库.md"}"#);
        let h_res = standard_request_headers("resources/read", res_params.as_object());
        assert_eq!(
            h_res.get("Mcp-Method").map(String::as_str),
            Some("resources/read")
        );
        assert!(h_res.get("Mcp-Name").unwrap().starts_with("=?base64?"));

        let list_h = standard_request_headers("tools/list", None);
        assert_eq!(list_h.len(), 1);
        assert_eq!(
            list_h.get("Mcp-Method").map(String::as_str),
            Some("tools/list")
        );
    }

    #[test]
    fn tool_header_bindings_accepts_nested_properties_and_rejects_invalid_locations_or_types() {
        let valid = parse_json(
            r#"{
                "type": "object",
                "properties": {
                    "tenant": { "type": "string", "x-mcp-header": "Tenant-Id" },
                    "nested": {
                        "type": "object",
                        "properties": {
                            "retry": { "type": ["integer", "null"], "x-mcp-header": "Max-Retry" },
                            "dryRun": { "type": "boolean", "x-mcp-header": "Dry-Run" }
                        }
                    },
                    "exampleOnly": {
                        "type": "object",
                        "examples": [{ "x-mcp-header": "Ignored-In-Examples" }]
                    }
                }
            }"#,
        );
        let bindings = tool_header_bindings(valid.as_object().unwrap()).unwrap();
        assert_eq!(
            bindings,
            vec![
                ToolHeaderBinding {
                    path: vec!["tenant".into()],
                    header: "Tenant-Id".into(),
                },
                ToolHeaderBinding {
                    path: vec!["nested".into(), "retry".into()],
                    header: "Max-Retry".into(),
                },
                ToolHeaderBinding {
                    path: vec!["nested".into(), "dryRun".into()],
                    header: "Dry-Run".into(),
                },
            ]
        );

        let args = parse_json(r#"{"tenant":"acme ","nested":{"retry":3,"dryRun":false}}"#);
        let projected = tool_param_headers(&bindings, args.as_object());
        assert_eq!(
            projected.get("Mcp-Param-Tenant-Id").map(String::as_str),
            Some("=?base64?YWNtZSA=?=")
        );
        assert_eq!(
            projected.get("Mcp-Param-Max-Retry").map(String::as_str),
            Some("3")
        );
        assert_eq!(
            projected.get("Mcp-Param-Dry-Run").map(String::as_str),
            Some("false")
        );

        // Reject `number` (only string, integer, boolean are valid).
        let bad_number = parse_json(
            r#"{"type":"object","properties":{"score":{"type":"number","x-mcp-header":"Score"}}}"#,
        );
        assert!(tool_header_bindings(bad_number.as_object().unwrap()).is_err());

        // Reject case-insensitive duplicate header names.
        let dup = parse_json(
            r#"{"type":"object","properties":{"a":{"type":"string","x-mcp-header":"X-Key"},"b":{"type":"string","x-mcp-header":"x-key"}}}"#,
        );
        assert!(tool_header_bindings(dup.as_object().unwrap()).is_err());

        // Reject `x-mcp-header` under `oneOf` or `items` or root.
        let bad_one_of = parse_json(
            r#"{"type":"object","oneOf":[{"properties":{"a":{"type":"string","x-mcp-header":"A"}}}]}"#,
        );
        assert!(tool_header_bindings(bad_one_of.as_object().unwrap()).is_err());

        let bad_root = parse_json(r#"{"type":"string","x-mcp-header":"Root"}"#);
        assert!(tool_header_bindings(bad_root.as_object().unwrap()).is_err());
    }
}
