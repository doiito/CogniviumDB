use super::{
    RETENTION_DISCARD_FAILED_TOOL as DISCARD, RETENTION_RECLAIM_TOOL as RECLAIM,
    RETENTION_RECLAMATION_PLAN_TOOL as PLAN,
};
use crate::{
    capabilities::{read_tool, write_tool},
    retention_contract::{closed, decimal_schema, keyed_command_schema, resource_limits_schema},
};
use cognivium_client::RetentionInspectionLimits;
use rmcp::model::{Tool, ToolAnnotations};
use serde_json::{Map, Value, json};

fn object(fields: Map<String, Value>, required: &[&str]) -> Value {
    Value::Object((*closed(fields, required)).clone())
}
fn complete(fields: Map<String, Value>) -> Value {
    let names: Vec<_> = fields.keys().cloned().collect();
    object(
        fields,
        &names.iter().map(String::as_str).collect::<Vec<_>>(),
    )
}
fn positive() -> Value {
    let mut value = decimal_schema(false);
    value["pattern"] = json!("^[1-9][0-9]{0,19}$");
    value
}
fn grace() -> Value {
    let mut value = positive();
    value["default"] = json!("1");
    value
}
fn operation() -> Value {
    json!({"type":"string","enum":["reclaim_retired","discard_failed"]})
}
fn generations() -> Value {
    json!({"type":"array","items":positive(),"minItems":1,"maxItems":256,"uniqueItems":true,"description":"Complete strictly ascending set; never sort, deduplicate or silently submit only eligible members."})
}
fn continuation() -> Value {
    json!({"type":["string","null"],"minLength":1,"maxLength":512,"description":"Opaque complete continuation. Pass it unchanged with the original operation and grace; the server authenticates it."})
}
fn limits() -> Value {
    let defaults =
        serde_json::to_value(RetentionInspectionLimits::default()).expect("fixed limits");
    object(resource_limits_schema(&defaults), &[])
}

pub(crate) fn definitions() -> Vec<Tool> {
    let input = closed(
        Map::from_iter([(
            "request".into(),
            object(
                Map::from_iter([
                    ("operation".into(), operation()),
                    ("minimum_retired_commits".into(), grace()),
                    ("continuation".into(), continuation()),
                    (
                        "limit".into(),
                        json!({"type":"integer","minimum":1,"maximum":256,"default":64}),
                    ),
                    (
                        "maximum_examined".into(),
                        json!({"type":"integer","minimum":1,"maximum":4096,"default":256}),
                    ),
                    (
                        "maximum_output_bytes".into(),
                        json!({"type":"integer","minimum":4096,"maximum":131072,"default":32768}),
                    ),
                    ("limits".into(), limits()),
                ]),
                &["operation"],
            ),
        )]),
        &["request"],
    );
    let row = complete(Map::from_iter([
        ("generation".into(), positive()),
        (
            "state".into(),
            json!({"type":"string","enum":["building","ready","active","retired","failed","reclaimed"]}),
        ),
        ("retired_at".into(), decimal_schema(true)),
        ("artifact_bytes".into(), decimal_schema(true)),
        (
            "disposition".into(),
            json!({"type":"string","enum":["eligible","busy","grace_pending","incompatible_lifecycle"]}),
        ),
    ]));
    let output = complete(Map::from_iter([
        ("operation".into(), operation()),
        ("revision".into(), decimal_schema(false)),
        ("observed_head".into(), decimal_schema(false)),
        ("minimum_retired_commits".into(), positive()),
        (
            "examined".into(),
            json!({"type":"integer","minimum":0,"maximum":4096}),
        ),
        (
            "rows".into(),
            json!({"type":"array","maxItems":256,"items":row}),
        ),
        ("continuation".into(), continuation()),
    ]));
    let plan = read_tool(PLAN, "Explicit opt-in system retention.manage bounded advisory reclamation plan. Not a lease, payload-health proof or authorization to reclaim: execution revalidates CAS, grace and physical claims. No idempotency key, cache, implicit paging/retry, WAL/audit writes or purge. operation is required; discard_failed grace must remain 1. Limits can only tighten server configuration. Return the opaque continuation unchanged.", input)
        .with_raw_output_schema(std::sync::Arc::new(output.as_object().expect("schema").clone()));
    let mut tools = vec![plan];
    for (name, kind) in [(RECLAIM, "reclaim_retired"), (DISCARD, "discard_failed")] {
        let mut request = Map::from_iter([
            ("generations".into(), generations()),
            ("expected_catalog_revision".into(), positive()),
            ("limits".into(), limits()),
        ]);
        if name == RECLAIM {
            request.insert("minimum_retired_commits".into(), grace());
        }
        let input = keyed_command_schema(
            object(request, &["generations", "expected_catalog_revision"]),
            false,
            true,
        );
        let receipt = complete(Map::from_iter([
            ("operation".into(), json!({"type":"string","const":kind})),
            ("generations".into(), generations()),
            ("state".into(), json!({"type":"string","const":"reclaimed"})),
            ("commit_seq".into(), positive()),
            (
                "trace_id".into(),
                json!({"type":"string","minLength":1,"maxLength":128}),
            ),
            ("idempotent_replay".into(), json!({"type":"boolean"})),
        ]));
        let progress = complete(Map::from_iter([
            ("quarantined".into(), decimal_schema(false)),
            ("quarantined_bytes".into(), decimal_schema(false)),
            ("physical_pending".into(), decimal_schema(false)),
        ]));
        let output = closed(
            Map::from_iter([
                ("receipt".into(), receipt),
                (
                    "physical_progress".into(),
                    json!({"anyOf":[progress,{"type":"null"}]}),
                ),
            ]),
            &["receipt", "physical_progress"],
        );
        tools.push(write_tool(name, "Explicit opt-in system retention.manage atomic terminal command. Supply the complete strictly ascending generation set, exact catalog CAS and caller-generated stable idempotency_key. Never infer CAS, submit an eligible subset or retry automatically. A timeout/error can occur after durable commit: confirm using the identical request and original key. Fresh physical_progress is this attempt only; replay is null, pending is not deletion completed. No implicit purge or activation.", input).with_raw_output_schema(output).with_annotations(ToolAnnotations::new().read_only(false).destructive(true).idempotent(true).open_world(false)));
    }
    tools
}
