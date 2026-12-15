use std::sync::Arc;

use cognivium_client::ClientError;
use rmcp::model::{JsonObject, Tool};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::adapter::CogniviumAdapter;
use crate::capabilities::{read_tool, write_tool};
use crate::validation::request_object;

pub const MEMORY_FEEDBACK_ADJUDICATE_TOOL: &str = "cognivium_memory_feedback_adjudicate";
pub const MEMORY_FEEDBACK_ADJUDICATION_GET_TOOL: &str =
    "cognivium_memory_feedback_adjudication_get";
pub const MEMORY_FEEDBACK_ADJUDICATIONS_SEARCH_TOOL: &str =
    "cognivium_memory_feedback_adjudications_search";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdjudicateArguments {
    feedback_id: String,
    idempotency_key: String,
    request: Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CurrentArguments {
    feedback_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryArguments {
    feedback_id: String,
    request: Value,
}

pub(crate) fn definitions() -> Vec<Tool> {
    vec![
        write_tool(
            MEMORY_FEEDBACK_ADJUDICATE_TOOL,
            "Append a reviewed, CAS-protected adjudication to immutable Memory feedback.",
            schema(true, true),
        ),
        read_tool(
            MEMORY_FEEDBACK_ADJUDICATION_GET_TOOL,
            "Read the current effective disposition and revision of one Memory feedback record.",
            schema(false, false),
        ),
        read_tool(
            MEMORY_FEEDBACK_ADJUDICATIONS_SEARCH_TOOL,
            "Read bounded append-only adjudication history for one Memory feedback record.",
            schema(true, false),
        ),
    ]
}

fn schema(request: bool, idempotency_key: bool) -> Arc<JsonObject> {
    let mut properties = json!({
        "feedback_id": {
            "type": "string",
            "minLength": 1,
            "maxLength": 4096
        }
    });
    let properties = properties
        .as_object_mut()
        .expect("static schema properties are an object");
    let mut required = vec![Value::String("feedback_id".to_owned())];
    if idempotency_key {
        properties.insert(
            "idempotency_key".to_owned(),
            json!({"type": "string", "minLength": 1, "maxLength": 512}),
        );
        required.push(Value::String("idempotency_key".to_owned()));
    }
    if request {
        properties.insert(
            "request".to_owned(),
            json!({"type": "object", "description": "Stable CogniviumDB API request object"}),
        );
        required.push(Value::String("request".to_owned()));
    }
    Arc::new(
        json!({
            "type": "object",
            "properties": properties,
            "required": required,
            "additionalProperties": false
        })
        .as_object()
        .expect("static schema is an object")
        .clone(),
    )
}

pub(crate) async fn dispatch(
    adapter: &CogniviumAdapter,
    tool: &str,
    arguments: Value,
) -> Result<Value, ClientError> {
    match tool {
        MEMORY_FEEDBACK_ADJUDICATE_TOOL => {
            let mut args: AdjudicateArguments = decode(arguments)?;
            args.request = request(args.request)?;
            adapter
                .adjudicate_memory_feedback(&args.feedback_id, args.idempotency_key, &args.request)
                .await
        }
        MEMORY_FEEDBACK_ADJUDICATION_GET_TOOL => {
            let args: CurrentArguments = decode(arguments)?;
            adapter
                .get_memory_feedback_adjudication(&args.feedback_id)
                .await
        }
        MEMORY_FEEDBACK_ADJUDICATIONS_SEARCH_TOOL => {
            let mut args: HistoryArguments = decode(arguments)?;
            args.request = request(args.request)?;
            adapter
                .search_memory_feedback_adjudications(&args.feedback_id, &args.request)
                .await
        }
        _ => Err(ClientError::InvalidRequest(
            "unknown Memory feedback adjudication tool".to_owned(),
        )),
    }
}

fn decode<T: for<'de> Deserialize<'de>>(value: Value) -> Result<T, ClientError> {
    serde_json::from_value(value)
        .map_err(|error| ClientError::InvalidRequest(format!("invalid tool arguments: {error}")))
}

fn request(value: Value) -> Result<Value, ClientError> {
    request_object(value).map_err(|error| ClientError::InvalidRequest(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schemas_are_closed_and_only_mutation_requires_a_key() {
        let tools = definitions();
        assert_eq!(tools.len(), 3);
        for tool in tools {
            assert_eq!(
                tool.input_schema["additionalProperties"],
                Value::Bool(false)
            );
            let required = tool.input_schema["required"].as_array().unwrap();
            assert!(required.contains(&Value::String("feedback_id".to_owned())));
            assert_eq!(
                required.contains(&Value::String("idempotency_key".to_owned())),
                tool.name == MEMORY_FEEDBACK_ADJUDICATE_TOOL
            );
        }
    }
}
