//! Shared exact administrative JSON and decimal contracts, without provider knowledge.
use cognivium_client::ClientError;
use rmcp::model::JsonObject;
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::sync::Arc;

pub(crate) const RESOURCE_LIMIT_FIELDS: &[&str] = &[
    "maximum_candidates",
    "maximum_logical_io_bytes",
    "maximum_device_io_bytes",
    "maximum_metadata_operations",
];

/// Normalize only known exact resource values. DTO decoding rejects extras.
pub(crate) fn normalize_resource_limits(request: &mut Value) -> Result<(), ClientError> {
    let fields = request.as_object_mut().ok_or_else(invalid_limits)?;
    if let Some(limits) = fields.get_mut("limits") {
        let limits = limits.as_object_mut().ok_or_else(invalid_limits)?;
        for field in RESOURCE_LIMIT_FIELDS {
            if let Some(value) = limits.get_mut(*field) {
                *value = Value::from(generation(value.as_str().ok_or_else(invalid_limits)?)?);
            }
        }
    }
    Ok(())
}

pub(crate) fn resource_limits_schema(defaults: &Value) -> Map<String, Value> {
    let mut limits = Map::new();
    for field in RESOURCE_LIMIT_FIELDS {
        let mut schema = decimal_schema(false);
        schema["pattern"] = json!("^[1-9][0-9]{0,19}$");
        schema["default"] = json!(
            defaults[*field]
                .as_u64()
                .expect("fixed u64 default")
                .to_string()
        );
        limits.insert((*field).into(), schema);
    }
    limits.insert("deadline_ms".into(), json!({"type":"integer", "minimum":1, "maximum":604800000, "default":defaults["deadline_ms"]}));
    limits
}

fn invalid_limits() -> ClientError {
    ClientError::InvalidRequest("invalid retention resource limits".into())
}

pub(crate) fn decode<T: serde::de::DeserializeOwned>(arguments: Value) -> Result<T, ClientError> {
    serde_json::from_value(arguments)
        .map_err(|_| ClientError::InvalidRequest("invalid retention tool arguments".to_owned()))
}

pub(crate) fn generation(value: &str) -> Result<u64, ClientError> {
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

pub(crate) fn decimal_object<T: Serialize>(
    value: &T,
    fields: &[&str],
) -> Result<Value, ClientError> {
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

pub(crate) fn internal_contract() -> ClientError {
    ClientError::Protocol("invalid retention MCP output contract".to_owned())
}

pub(crate) fn decimal_schema(nullable: bool) -> Value {
    json!({"type": if nullable { json!(["string", "null"]) } else { json!("string") }, "pattern": "^(0|[1-9][0-9]{0,19})$", "maxLength": 20, "description": "Exact unsigned 64-bit decimal string; never coerce to a floating-point number."})
}

pub(crate) fn closed(fields: Map<String, Value>, required: &[&str]) -> Arc<JsonObject> {
    Arc::new(json!({"type": "object", "properties": fields, "required": required, "additionalProperties": false}).as_object().expect("static object").clone())
}

pub(crate) fn unsigned(value: &str) -> Result<u64, ClientError> {
    if value == "0" {
        Ok(0)
    } else {
        generation(value)
    }
}

pub(crate) fn receipt_schema(states: &[&str]) -> Arc<JsonObject> {
    closed(
        Map::from_iter([
            ("generation".into(), decimal_schema(false)),
            ("commit_seq".into(), decimal_schema(false)),
            ("state".into(), json!({"type":"string", "enum":states})),
            (
                "trace_id".into(),
                json!({"type":"string", "minLength":1, "maxLength":128}),
            ),
            ("idempotent_replay".into(), json!({"type":"boolean"})),
        ]),
        &[
            "generation",
            "commit_seq",
            "state",
            "trace_id",
            "idempotent_replay",
        ],
    )
}

pub(crate) fn keyed_command_schema(
    request: Value,
    has_generation: bool,
    request_required: bool,
) -> Arc<JsonObject> {
    let mut properties = Map::from_iter([
        (
            "idempotency_key".into(),
            json!({"type":"string", "minLength":1, "maxLength":512, "description":"Caller-generated stable retry key; never replace it after uncertainty."}),
        ),
        ("request".into(), request),
    ]);
    let mut required = vec!["idempotency_key"];
    if request_required {
        required.push("request");
    }
    if has_generation {
        let mut id = decimal_schema(false);
        id["pattern"] = json!("^[1-9][0-9]{0,19}$");
        properties.insert("generation".into(), id);
        required.push("generation");
    }
    closed(properties, &required)
}
