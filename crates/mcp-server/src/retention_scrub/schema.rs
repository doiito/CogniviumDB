use super::{RETENTION_SCRUB_TOOL, U64_FIELDS};
use crate::{
    capabilities::read_tool,
    retention_contract::{closed, decimal_schema, resource_limits_schema},
};
use cognivium_client::RetentionInspectionLimits;
use rmcp::model::Tool;
use serde_json::{Map, Value, json};

pub(crate) fn definitions() -> Vec<Tool> {
    let defaults =
        serde_json::to_value(RetentionInspectionLimits::default()).expect("fixed numeric DTO");
    let limits = closed(resource_limits_schema(&defaults), &[]);
    let request = closed(
        Map::from_iter([("limits".into(), Value::Object((*limits).clone()))]),
        &[],
    );
    let mut generation = decimal_schema(false);
    generation["pattern"] = json!("^[1-9][0-9]{0,19}$");
    let input = closed(
        Map::from_iter([
            ("generation".into(), generation),
            ("request".into(), Value::Object((*request).clone())),
        ]),
        &["generation"],
    );
    let mut output: Map<_, _> = U64_FIELDS
        .iter()
        .map(|field| ((*field).into(), decimal_schema(false)))
        .collect();
    output.get_mut("generation").expect("generation")["pattern"] = json!("^[1-9][0-9]{0,19}$");
    output.get_mut("device_write_bytes").expect("writes")["const"] = json!("0");
    output.insert(
        "state".into(),
        json!({"type":"string", "enum":["ready","active","retired"]}),
    );
    output.insert(
        "scope".into(),
        json!({"type":"string", "const":"base_artifact"}),
    );
    output.insert(
        "full_artifact".into(),
        json!({"type":"boolean", "const":true}),
    );
    let fields: Vec<_> = output.keys().cloned().collect();
    let required: Vec<_> = fields.iter().map(String::as_str).collect();
    vec![read_tool(RETENTION_SCRUB_TOOL,
        "Explicit opt-in system retention.manage inspection. Every call performs fresh physical FullArtifact verification of one immutable base, never current overlay or whole database health. Do not cache the proof or retry implicitly. No idempotency key, WAL/audit writes, activation, repair, reclaim or fence clearing. A client timeout does not prove background work has stopped. Omit request for bounded defaults; limits can only tighten server configuration.",
        input).with_raw_output_schema(closed(output, &required))]
}
