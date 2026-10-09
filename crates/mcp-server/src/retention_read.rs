//! Opt-in database administration reads. MCP u64 values use decimal strings.
use std::sync::Arc;

use cognivium_client::{
    ClientError, RetentionGenerationsRequest, RetentionReadRequest, encode_retention_continuation,
};
use rmcp::model::{JsonObject, Tool};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::adapter::CogniviumAdapter;
use crate::capabilities::read_tool;

pub const RETENTION_GENERATIONS_TOOL: &str = "cognivium_retention_generations";
pub const RETENTION_GENERATION_TOOL: &str = "cognivium_retention_generation";
pub const RETENTION_HEALTH_TOOL: &str = "cognivium_retention_health";

const METADATA_U64_FIELDS: &[&str] = &[
    "generation",
    "target_seq",
    "base_seq",
    "delta_seq",
    "artifact_bytes",
    "activated_at",
    "retired_at",
    "reclaimed_at",
];
const HEALTH_U64_FIELDS: &[&str] = &[
    "catalog_revision",
    "total_generations",
    "building",
    "ready",
    "active",
    "retired",
    "reclaimed",
    "failed",
    "provider_config_bytes",
    "referenced_artifact_bytes",
    "catalog_active_generation",
    "runtime_generation",
    "runtime_durable_head",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GenerationArguments {
    generation: String,
    #[serde(default = "default_deadline")]
    deadline_ms: u64,
}

const fn default_deadline() -> u64 {
    1000
}

pub(crate) async fn dispatch(
    adapter: &CogniviumAdapter,
    name: &str,
    arguments: Value,
) -> Result<Value, ClientError> {
    match name {
        RETENTION_GENERATIONS_TOOL => {
            let request: RetentionGenerationsRequest = decode(arguments)?;
            let page = adapter.retention_generations(&request).await?;
            let rows = page
                .rows
                .iter()
                .map(|row| decimal_object(row, METADATA_U64_FIELDS))
                .collect::<Result<Vec<_>, _>>()?;
            let continuation = page
                .continuation
                .as_ref()
                .map(encode_retention_continuation)
                .transpose()?;
            Ok(
                json!({"rows": rows, "revision": page.revision.to_string(), "examined": page.examined, "continuation": continuation}),
            )
        }
        RETENTION_GENERATION_TOOL => {
            let request: GenerationArguments = decode(arguments)?;
            let generation = generation(&request.generation)?;
            let metadata = adapter
                .retention_generation(
                    generation,
                    RetentionReadRequest {
                        deadline_ms: request.deadline_ms,
                    },
                )
                .await?;
            decimal_object(&metadata, METADATA_U64_FIELDS)
        }
        RETENTION_HEALTH_TOOL => {
            let request: RetentionReadRequest = decode(arguments)?;
            decimal_object(&adapter.retention_health(request).await?, HEALTH_U64_FIELDS)
        }
        _ => Err(ClientError::InvalidRequest(
            "unknown retention tool".to_owned(),
        )),
    }
}

fn decode<T: serde::de::DeserializeOwned>(arguments: Value) -> Result<T, ClientError> {
    serde_json::from_value(arguments)
        .map_err(|_| ClientError::InvalidRequest("invalid retention tool arguments".to_owned()))
}

fn generation(value: &str) -> Result<u64, ClientError> {
    if value.is_empty()
        || value.len() > 20
        || value.starts_with('0')
        || !value.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(ClientError::InvalidRequest(
            "generation must be a canonical nonzero u64 decimal string".to_owned(),
        ));
    }
    value
        .parse()
        .map_err(|_| ClientError::InvalidRequest("generation exceeds u64".to_owned()))
}

fn decimal_object<T: Serialize>(value: &T, fields: &[&str]) -> Result<Value, ClientError> {
    let mut value = serde_json::to_value(value)?;
    let object = value.as_object_mut().ok_or_else(internal_contract)?;
    for field in fields {
        let value = object.get_mut(*field).ok_or_else(internal_contract)?;
        if !value.is_null() {
            *value = Value::String(value.as_u64().ok_or_else(internal_contract)?.to_string());
        }
    }
    Ok(value)
}

fn internal_contract() -> ClientError {
    ClientError::Protocol("invalid retention MCP output contract".to_owned())
}

pub(crate) fn definitions() -> Vec<Tool> {
    let description = "Explicit database administration read; requires system scope and retention.read on the bound credential. This observation is not a scrub certificate.";
    let mut list = request_properties();
    list.insert("state".to_owned(), json!({"type": ["string", "null"], "enum": ["building", "ready", "active", "retired", "reclaimed", "failed", null]}));
    list.insert("continuation".to_owned(), json!({"type": ["string", "null"], "minLength": 1, "maxLength": 512, "description": "Opaque string returned by the prior page; preserve verbatim. 409 is not automatically restarted."}));
    list.insert(
        "limit".to_owned(),
        json!({"type": "integer", "minimum": 1, "maximum": 256, "default": 64}),
    );
    list.insert(
        "maximum_examined".to_owned(),
        json!({"type": "integer", "minimum": 1, "maximum": 4096, "default": 256}),
    );
    list.insert(
        "maximum_output_bytes".to_owned(),
        json!({"type": "integer", "minimum": 2048, "maximum": 131072, "default": 32768}),
    );
    let mut get = request_properties();
    let mut id = decimal_schema(false);
    id["pattern"] = json!("^[1-9][0-9]{0,19}$");
    get.insert("generation".to_owned(), id);
    vec![
        read_tool(RETENTION_GENERATIONS_TOOL, description, closed(list, &[]))
            .with_raw_output_schema(closed(
                Map::from_iter([
                    (
                        "rows".to_owned(),
                        json!({"type": "array", "maxItems": 256, "items": metadata_schema()}),
                    ),
                    ("revision".to_owned(), decimal_schema(false)),
                    (
                        "examined".to_owned(),
                        json!({"type": "integer", "minimum": 0, "maximum": 4096}),
                    ),
                    (
                        "continuation".to_owned(),
                        json!({"type": ["string", "null"], "maxLength": 512}),
                    ),
                ]),
                &["rows", "revision", "examined", "continuation"],
            )),
        read_tool(
            RETENTION_GENERATION_TOOL,
            description,
            closed(get, &["generation"]),
        )
        .with_raw_output_schema(Arc::new(
            metadata_schema()
                .as_object()
                .expect("static object")
                .clone(),
        )),
        read_tool(
            RETENTION_HEALTH_TOOL,
            description,
            closed(request_properties(), &[]),
        )
        .with_raw_output_schema(health_schema()),
    ]
}

fn request_properties() -> Map<String, Value> {
    Map::from_iter([(
        "deadline_ms".to_owned(),
        json!({"type": "integer", "minimum": 1, "maximum": 30000, "default": 1000}),
    )])
}

fn decimal_schema(nullable: bool) -> Value {
    json!({"type": if nullable { json!(["string", "null"]) } else { json!("string") }, "pattern": "^(0|[1-9][0-9]{0,19})$", "maxLength": 20, "description": "Exact unsigned 64-bit decimal string; never coerce to a floating-point number."})
}

fn metadata_schema() -> Value {
    let mut fields = Map::new();
    for field in METADATA_U64_FIELDS {
        fields.insert(
            (*field).to_owned(),
            decimal_schema(matches!(
                *field,
                "artifact_bytes" | "activated_at" | "retired_at" | "reclaimed_at"
            )),
        );
    }
    fields.insert("state".to_owned(), json!({"type": "string", "enum": ["building", "ready", "active", "retired", "reclaimed", "failed"]}));
    fields.insert("has_failure".to_owned(), json!({"type": "boolean"}));
    object_all(fields)
}

fn health_schema() -> Arc<JsonObject> {
    let mut fields = Map::new();
    for field in HEALTH_U64_FIELDS {
        fields.insert(
            (*field).to_owned(),
            decimal_schema(matches!(
                *field,
                "catalog_active_generation" | "runtime_generation" | "runtime_durable_head"
            )),
        );
    }
    fields.insert(
        "runtime_phase".to_owned(),
        json!({"type": "string", "enum": ["unavailable", "opening", "active", "fenced"]}),
    );
    fields.insert("runtime_has_error".to_owned(), json!({"type": "boolean"}));
    Arc::new(
        object_all(fields)
            .as_object()
            .expect("static object")
            .clone(),
    )
}

fn object_all(fields: Map<String, Value>) -> Value {
    let required = fields.keys().cloned().collect::<Vec<_>>();
    json!({"type": "object", "properties": fields, "required": required, "additionalProperties": false})
}

fn closed(fields: Map<String, Value>, required: &[&str]) -> Arc<JsonObject> {
    Arc::new(json!({"type": "object", "properties": fields, "required": required, "additionalProperties": false}).as_object().expect("static object").clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::{CapabilityCatalog, DEFAULT_TOOLS};

    #[test]
    fn administrative_reads_are_not_enabled_by_default_and_have_closed_schemas() {
        let enabled = DEFAULT_TOOLS.iter().map(ToString::to_string).collect();
        let default = CapabilityCatalog::new(&enabled);
        for tool in definitions() {
            assert!(!default.contains_tool(tool.name.as_ref()));
            assert_eq!(tool.input_schema["additionalProperties"], false);
            assert_eq!(
                tool.output_schema.as_ref().unwrap()["additionalProperties"],
                false
            );
            assert_eq!(
                tool.annotations.as_ref().unwrap().read_only_hint,
                Some(true)
            );
        }
    }

    #[test]
    fn generation_is_canonical_full_u64_without_float_coercion() {
        assert_eq!(generation("18446744073709551615").unwrap(), u64::MAX);
        for value in [
            "",
            "0",
            "01",
            "-1",
            "+1",
            "1.0",
            "1e2",
            " 1",
            "1/2",
            "18446744073709551616",
        ] {
            assert!(generation(value).is_err(), "{value}");
        }
    }

    #[test]
    fn metadata_schema_matches_exact_decimal_wire_and_nullable_fields() {
        let metadata: cognivium_client::RetentionGenerationMetadata =
            serde_json::from_value(json!({
                "generation": u64::MAX, "state": "ready", "target_seq": u64::MAX,
                "base_seq": 0, "delta_seq": 1, "artifact_bytes": null, "activated_at": null,
                "retired_at": null, "reclaimed_at": null, "has_failure": false
            }))
            .unwrap();
        let wire = decimal_object(&metadata, METADATA_U64_FIELDS).unwrap();
        assert_eq!(wire["generation"], u64::MAX.to_string());
        assert_eq!(wire["target_seq"], u64::MAX.to_string());
        assert_eq!(wire["base_seq"], "0");
        assert_eq!(wire["artifact_bytes"], Value::Null);
        let schema = metadata_schema();
        assert_eq!(
            schema["required"].as_array().unwrap().len(),
            wire.as_object().unwrap().len()
        );
    }
}
