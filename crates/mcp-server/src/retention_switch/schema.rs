use cognivium_client::RetentionSwitchLimits;
use rmcp::model::{Tool, ToolAnnotations};
use serde_json::{Map, Value, json};

use super::{RESOURCE_FIELDS, RETENTION_ACTIVATE_TOOL, RETENTION_ROLLBACK_TOOL};
use crate::{
    capabilities::write_tool,
    retention_contract::{closed, decimal_schema, keyed_command_schema, receipt_schema},
};

pub(crate) fn definitions() -> Vec<Tool> {
    let defaults =
        serde_json::to_value(RetentionSwitchLimits::default()).expect("fixed numeric DTO");
    let mut limits = Map::new();
    for field in RESOURCE_FIELDS {
        let mut schema = decimal_schema(false);
        schema["pattern"] = json!("^[1-9][0-9]{0,19}$");
        schema["default"] = json!(defaults[*field].as_u64().expect("u64").to_string());
        limits.insert((*field).into(), schema);
    }
    limits.insert(
        "deadline_ms".into(),
        json!({"type":"integer","minimum":1,"maximum":604800000,"default":30000}),
    );
    limits.insert(
        "maximum_tail_commits".into(),
        json!({"type":"integer","minimum":1,"maximum":64,"default":64}),
    );
    [RETENTION_ACTIVATE_TOOL, RETENTION_ROLLBACK_TOOL].into_iter().map(|name| {
        let mut expected = decimal_schema(name == RETENTION_ACTIVATE_TOOL);
        expected["pattern"] = json!("^[1-9][0-9]{0,19}$");
        expected["description"] = json!("Explicit current active generation, different from target. Only first activation accepts null. Never infer or auto-refresh CAS after conflict.");
        let request = closed(Map::from_iter([
            ("expected_active".into(), expected),
            ("limits".into(), Value::Object((*closed(limits.clone(), &[])).clone())),
        ]), &["expected_active"]);
        write_tool(name, "Explicit opt-in system retention.manage switch. Save the complete CAS request and original key. Timeout/cancellation is unknown, not rollback; explicitly recover with the identical key/request/identity. No automatic retry. Active receipt is the original operation, not current health. Does not physically delete artifacts.",
            keyed_command_schema(Value::Object((*request).clone()), true, true))
            .with_raw_output_schema(receipt_schema(&["active"]))
            .with_annotations(ToolAnnotations::new().read_only(false).destructive(true).idempotent(true).open_world(false))
    }).collect()
}
