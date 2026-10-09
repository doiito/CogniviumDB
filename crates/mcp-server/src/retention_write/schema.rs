use cognivium_client::RetentionBuildRequest;
use rmcp::model::{Tool, ToolAnnotations};
use serde_json::{Map, json};

use super::{RESOURCE_FIELDS, RETENTION_BUILD_TOOL, RETENTION_FAIL_TOOL, RETENTION_REGISTER_TOOL};
use crate::{
    capabilities::write_tool,
    retention_contract::{closed, decimal_schema},
};

pub(crate) fn definitions() -> Vec<Tool> {
    let output = closed(
        Map::from_iter([
            ("generation".into(), decimal_schema(false)),
            ("commit_seq".into(), decimal_schema(false)),
            (
                "state".into(),
                json!({"type": "string", "enum": ["building", "ready", "failed"]}),
            ),
            (
                "trace_id".into(),
                json!({"type": "string", "minLength": 1, "maxLength": 128}),
            ),
            ("idempotent_replay".into(), json!({"type": "boolean"})),
        ]),
        &[
            "generation",
            "commit_seq",
            "state",
            "trace_id",
            "idempotent_replay",
        ],
    );
    let defaults =
        serde_json::to_value(RetentionBuildRequest::default()).expect("fixed numeric DTO");
    let mut build = Map::new();
    for field in RESOURCE_FIELDS {
        let mut schema = decimal_schema(false);
        schema["default"] = json!(defaults[*field].as_u64().expect("u64").to_string());
        build.insert((*field).into(), schema);
    }
    build.insert(
        "deadline_ms".into(),
        json!({"type":"integer", "minimum":1, "maximum":604800000, "default":3600000}),
    );
    let register = json!({"type": "object", "additionalProperties": false,
    "required": ["provider", "options_json"], "properties": {
        "provider": {"type":"string", "minLength":1, "maxLength":128, "pattern":"^[A-Za-z0-9_.-]+$"},
        "options_json": {"type":"string", "minLength":1, "maxLength":65536, "description":"Original provider JSON object string. Preserves exact integers and duplicate fields for server validation. No source identity, paths or proof accepted."},
        "deadline_ms": {"type":"integer", "minimum":1, "maximum":30000, "default":1000}
    }});
    let fail = json!({"type":"object", "additionalProperties":false, "required":["failure_code"],
        "properties": {"failure_code":{"type":"string", "minLength":1, "maxLength":64, "pattern":"^[A-Z][A-Z0-9_]*$"},
        "deadline_ms":{"type":"integer", "minimum":1, "maximum":30000, "default":1000}}});
    let description = "Explicit opt-in database management; requires retention.manage and true system scope on the bound credential. Does not auto-activate or delete artifacts. Save the key and complete request. Transport/MCP timeout is an unknown result, not rollback; retry the identical key/request to recover the original receipt. No automatic retry or timeout enlargement.";
    [(RETENTION_REGISTER_TOOL, register, false),
     (RETENTION_BUILD_TOOL, serde_json::Value::Object((*closed(build, &[])).clone()), true),
     (RETENTION_FAIL_TOOL, fail, true)]
    .into_iter().map(|(name, request, has_generation)| {
        let mut properties = Map::from_iter([
            ("idempotency_key".into(), json!({"type":"string", "minLength":1, "maxLength":512, "description":"Caller-generated stable retry key; never replace it after uncertainty."})),
            ("request".into(), request),
        ]);
        let mut required = vec!["idempotency_key"];
        if name != RETENTION_BUILD_TOOL { required.push("request"); }
        if has_generation {
            let mut id = decimal_schema(false);
            id["pattern"] = json!("^[1-9][0-9]{0,19}$");
            properties.insert("generation".into(), id);
            required.push("generation");
        }
        let tool = write_tool(name, description, closed(properties, &required)).with_raw_output_schema(output.clone());
        if name == RETENTION_FAIL_TOOL {
            tool.with_annotations(ToolAnnotations::new().read_only(false).destructive(true).idempotent(true).open_world(false))
        } else { tool }
    }).collect()
}
