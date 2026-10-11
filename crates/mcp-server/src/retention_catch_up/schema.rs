use super::*;
use crate::{
    capabilities::write_tool,
    retention_contract::{closed, decimal_schema, receipt_schema, resource_limits_schema},
};
use cognivium_client::RetentionSwitchLimits;
use rmcp::model::{Tool, ToolAnnotations};
use serde_json::Map;

pub(crate) fn definitions() -> Vec<Tool> {
    let defaults = serde_json::to_value(RetentionSwitchLimits::default()).expect("fixed DTO");
    let mut limits = resource_limits_schema(&defaults);
    limits.insert(
        "maximum_tail_commits".into(),
        json!({"type":"integer","minimum":1,"maximum":64,"default":64}),
    );
    let mut nonzero = decimal_schema(false);
    nonzero["pattern"] = json!("^[1-9][0-9]{0,19}$");
    let locator = json!({"type":"string","minLength":32,"maxLength":32,"pattern":"^[0-9a-f]{32}$","description":"Opaque ephemeral locator, not authentication or a durable/native capability. Never put in URL or logs; expires at original server deadline."});
    let mut observation: Map<_, _> = U64_FIELDS
        .iter()
        .map(|field| ((*field).into(), decimal_schema(false)))
        .collect();
    observation.insert(
        "state".into(),
        json!({"type":"string","enum":["ready","active","retired"]}),
    );
    observation.insert(
        "full_artifact".into(),
        json!({"type":"boolean","const":true}),
    );
    observation
        .get_mut("device_write_bytes")
        .expect("fixed field")["const"] = json!("0");
    let required: Vec<_> = observation.keys().cloned().collect();
    let observed = closed(
        observation,
        &required.iter().map(String::as_str).collect::<Vec<_>>(),
    );
    [RETENTION_CATCH_UP_TOOL, RETENTION_CATCH_UP_STATUS_TOOL, RETENTION_CATCH_UP_ADVANCE_TOOL,
        RETENTION_CATCH_UP_ACTIVATE_TOOL, RETENTION_CATCH_UP_ROLLBACK_TOOL,
        RETENTION_CATCH_UP_REFRESH_TOOL, RETENTION_CATCH_UP_CANCEL_TOOL].into_iter().map(|name| {
        let switching = matches!(name, RETENTION_CATCH_UP_ACTIVATE_TOOL | RETENTION_CATCH_UP_ROLLBACK_TOOL);
        let request = if name == RETENTION_CATCH_UP_TOOL {
            closed(Map::from_iter([("generation".into(), nonzero.clone()),
                ("limits".into(), Value::Object((*closed(limits.clone(), &[])).clone()))]), &["generation"])
        } else {
            let mut fields = Map::from_iter([("session".into(), locator.clone())]);
            let mut required = vec!["session"];
            if switching {
                let mut expected = decimal_schema(name == RETENTION_CATCH_UP_ACTIVATE_TOOL);
                expected["pattern"] = nonzero["pattern"].clone();
                fields.insert("expected_active".into(), expected);
                required.push("expected_active");
            }
            closed(fields, &required)
        };
        let mut outer = Map::from_iter([("request".into(), Value::Object((*request).clone()))]);
        let mut required = vec!["request"];
        if switching {
            outer.insert("idempotency_key".into(), json!({"type":"string","minLength":1,"maxLength":512}));
            required.push("idempotency_key");
        }
        let output = if switching { receipt_schema(&["active"]) }
        else if name == RETENTION_CATCH_UP_CANCEL_TOOL {
            closed(Map::from_iter([("released".into(), json!({"type":"boolean","const":true}))]), &["released"])
        } else if name == RETENTION_CATCH_UP_REFRESH_TOOL {
            let mut result = (*observed).clone();
            result["properties"]["state"]["enum"] = json!(["active"]);
            std::sync::Arc::new(result)
        } else {
            closed(Map::from_iter([("session".into(), locator.clone()), ("observation".into(), Value::Object((*observed).clone()))]), &["session","observation"])
        };
        write_tool(name, "Explicit opt-in system retention.manage catch-up session. Server owns the actual candidate/lease/cumulative budget and original finite deadline (default 30 seconds); never renew, replenish, infer CAS, reprepare or retry automatically. Status is a fixed observation, not current health. Refresh consumes Active without WAL/audit. Cancel waits for release but never undoes an already dispatched durable switch. Before activate/rollback save original generation/CAS/full limits/key/scope; after uncertainty explicitly confirm via ordinary activate/rollback with that exact original request/key. Session is not a credential and cannot survive process restart.", closed(outer,&required))
            .with_raw_output_schema(output)
            .with_annotations(ToolAnnotations::new().read_only(name == RETENTION_CATCH_UP_STATUS_TOOL).destructive(switching).idempotent(name == RETENTION_CATCH_UP_STATUS_TOOL).open_world(false))
    }).collect()
}
