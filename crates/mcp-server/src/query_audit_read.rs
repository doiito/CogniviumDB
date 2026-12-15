//! Opt-in, exact-decimal MCP projection of tenant-bound Query audit pages.
use std::sync::Arc;

use cognivium_client::{ClientError, QueryAuditReadPage, QueryAuditReadRequest};
use rmcp::model::{JsonObject, Tool};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::adapter::CogniviumAdapter;
use crate::capabilities::read_tool;
use crate::retention_contract::{closed, decimal_schema};

pub const QUERY_AUDIT_HISTORY_TOOL: &str = "cognivium_query_audit_history";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    expected_tenant: String,
    #[serde(default)]
    through_seq: Option<String>,
    #[serde(default = "zero")]
    after_seq: String,
    #[serde(default = "default_rows")]
    max_rows: usize,
    #[serde(default = "default_bytes")]
    max_materialized_bytes: usize,
    #[serde(default = "default_deadline")]
    deadline_ms: u64,
}

fn zero() -> String {
    "0".to_owned()
}
const fn default_rows() -> usize {
    16
}
const fn default_bytes() -> usize {
    65_536
}
const fn default_deadline() -> u64 {
    30_000
}

fn invalid() -> ClientError {
    ClientError::InvalidRequest("invalid Query audit tool arguments".into())
}

fn sequence(value: &str) -> Result<u64, ClientError> {
    if value.is_empty()
        || value.len() > 20
        || value.len() > 1 && value.starts_with('0')
        || !value.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(invalid());
    }
    value.parse().map_err(|_| invalid())
}

pub(crate) async fn dispatch(
    adapter: &CogniviumAdapter,
    arguments: Value,
) -> Result<Value, ClientError> {
    let args: Arguments = serde_json::from_value(arguments).map_err(|_| invalid())?;
    if args.expected_tenant.is_empty() || args.expected_tenant.len() > 4096 {
        return Err(invalid());
    }
    let request = QueryAuditReadRequest {
        through_seq: args.through_seq.as_deref().map(sequence).transpose()?,
        after_seq: sequence(&args.after_seq)?,
        max_rows: args.max_rows,
        max_materialized_bytes: args.max_materialized_bytes,
        deadline_ms: args.deadline_ms,
    };
    // The SDK validates budgets and the response envelope before any MCP projection.
    let page = adapter
        .query_audit_history(&request, &args.expected_tenant)
        .await?;
    Ok(project(&page))
}

fn project(page: &QueryAuditReadPage) -> Value {
    let entries = page
        .entries
        .iter()
        .map(|entry| {
            json!({
                "audit": {
                    "id": entry.audit.id,
                    "tenant_id": entry.audit.tenant_id,
                    "action": entry.audit.action,
                    "subject": entry.audit.subject,
                    "object_ids": entry.audit.object_ids,
                    "outcome": entry.audit.outcome,
                    "timestamp": entry.audit.timestamp.to_string(),
                    "commit_seq": entry.audit.commit_seq.to_string(),
                },
                "page": {
                    "execution_id": entry.page.execution_id,
                    "page_ordinal": entry.page.page_ordinal,
                    "identity_digest": entry.page.identity_digest,
                    "rule_stamp": {
                        "generation": entry.page.rule_stamp.generation.to_string(),
                        "digest": entry.page.rule_stamp.digest,
                    },
                    "authorization_digest": entry.page.authorization_digest,
                    "plan_digest": entry.page.plan_digest,
                    "snapshot_seq": entry.page.snapshot_seq.to_string(),
                    "request_digest": entry.page.request_digest,
                    "publication": entry.page.publication,
                    "row_count": entry.page.row_count,
                    "result_digest": entry.page.result_digest,
                }
            })
        })
        .collect::<Vec<_>>();
    json!({
        "through_seq": page.through_seq.to_string(),
        "entries": entries,
        "next_after_seq": page.next_after_seq.map(|seq| seq.to_string()),
    })
}

pub(crate) fn definitions() -> Vec<Tool> {
    let fields = Map::from_iter([
        (
            "expected_tenant".into(),
            json!({"type":"string", "minLength":1, "maxLength":4096,
            "description":"Expected response tenant; authorization tenant comes only from the bound credential."}),
        ),
        ("through_seq".into(), decimal_schema(true)),
        ("after_seq".into(), decimal_schema(false)),
        (
            "max_rows".into(),
            json!({"type":"integer", "minimum":1, "maximum":256, "default":16}),
        ),
        (
            "max_materialized_bytes".into(),
            json!({"type":"integer", "minimum":1, "maximum":16777216, "default":65536}),
        ),
        (
            "deadline_ms".into(),
            json!({"type":"integer", "minimum":1, "maximum":30000, "default":30000}),
        ),
    ]);
    vec![read_tool(QUERY_AUDIT_HISTORY_TOOL,
        "Explicit opt-in audit.read fixed-head Query audit page. Tenant is bound to the API credential; expected_tenant only checks the response. U64 and signed timestamp are exact decimal strings. No implicit cursor advance or retry; preserve through_seq and follow next_after_seq until the empty terminal page. The complete MCP result has its own byte cap.",
        closed(fields, &["expected_tenant"]))
        .with_raw_output_schema(output_schema())]
}

fn object(fields: Map<String, Value>) -> Value {
    let required = fields.keys().cloned().collect::<Vec<_>>();
    json!({"type":"object", "properties":fields, "required":required, "additionalProperties":false})
}

fn digest_schema() -> Value {
    json!({"type":"array", "minItems":32, "maxItems":32,
        "items":{"type":"integer", "minimum":0, "maximum":255}})
}

fn output_schema() -> Arc<JsonObject> {
    let stamp = object(Map::from_iter([
        ("generation".into(), decimal_schema(false)),
        ("digest".into(), digest_schema()),
    ]));
    let audit = object(Map::from_iter([
        ("id".into(), json!({"type":"string"})),
        ("tenant_id".into(), json!({"type":"string"})),
        (
            "action".into(),
            json!({"type":"string", "const":"query_page_prepared"}),
        ),
        (
            "subject".into(),
            json!({"type":"string", "minLength":1, "maxLength":512}),
        ),
        ("object_ids".into(), json!({"type":"array", "maxItems":0})),
        (
            "outcome".into(),
            json!({"type":"string", "const":"committed"}),
        ),
        (
            "timestamp".into(),
            json!({"type":"string", "pattern":"^(0|-?[1-9][0-9]{0,18})$", "maxLength":20}),
        ),
        ("commit_seq".into(), decimal_schema(false)),
    ]));
    let page = object(Map::from_iter([
        (
            "execution_id".into(),
            json!({"type":"string", "pattern":"^[0-9a-f]{32}$"}),
        ),
        (
            "page_ordinal".into(),
            json!({"type":"integer", "minimum":0, "maximum":4294967295u64}),
        ),
        ("identity_digest".into(), digest_schema()),
        ("rule_stamp".into(), stamp),
        ("authorization_digest".into(), digest_schema()),
        ("plan_digest".into(), digest_schema()),
        ("snapshot_seq".into(), decimal_schema(false)),
        ("request_digest".into(), digest_schema()),
        (
            "publication".into(),
            json!({"type":"string", "enum":["atomic", "materialized_page", "streaming_page"]}),
        ),
        (
            "row_count".into(),
            json!({"type":"integer", "minimum":0, "maximum":10000}),
        ),
        ("result_digest".into(), digest_schema()),
    ]));
    let entry = object(Map::from_iter([
        ("audit".into(), audit),
        ("page".into(), page),
    ]));
    Arc::new(
        object(Map::from_iter([
            ("through_seq".into(), decimal_schema(false)),
            (
                "entries".into(),
                json!({"type":"array", "maxItems":256, "items":entry}),
            ),
            ("next_after_seq".into(), decimal_schema(true)),
        ]))
        .as_object()
        .expect("static object schema")
        .clone(),
    )
}
