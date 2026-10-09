//! Shared exact administrative JSON and decimal contracts, without provider knowledge.
use cognivium_client::ClientError;
use rmcp::model::JsonObject;
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::sync::Arc;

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
