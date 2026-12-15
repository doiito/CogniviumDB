//! Opt-in explicit commands; no automatic key generation, retry or activation.
use cognivium_client::{
    ClientError, RetentionBuildRequest, RetentionFailRequest, RetentionRegisterRequest,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    adapter::CogniviumAdapter,
    retention_contract::{decimal_object, decode, generation, unsigned},
};

mod schema;
pub(crate) use schema::definitions;

pub const RETENTION_REGISTER_TOOL: &str = "cognivium_retention_register";
pub const RETENTION_BUILD_TOOL: &str = "cognivium_retention_build";
pub const RETENTION_FAIL_TOOL: &str = "cognivium_retention_fail";
pub(super) const RESOURCE_FIELDS: &[&str] = &[
    "maximum_workspace_bytes",
    "maximum_external_scratch_bytes",
    "maximum_combined_device_bytes",
    "maximum_operation_memory_bytes",
    "maximum_candidates",
    "maximum_logical_io_bytes",
    "maximum_device_io_bytes",
    "maximum_metadata_operations",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RegisterArguments {
    idempotency_key: String,
    request: Registration,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Registration {
    provider: String,
    options_json: String,
    #[serde(default = "default_deadline")]
    deadline_ms: u64,
}
fn default_deadline() -> u64 {
    1000
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BuildArguments {
    generation: String,
    idempotency_key: String,
    #[serde(default = "empty_request")]
    request: Value,
}
fn empty_request() -> Value {
    json!({})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FailArguments {
    generation: String,
    idempotency_key: String,
    request: RetentionFailRequest,
}

pub(crate) async fn dispatch(
    adapter: &CogniviumAdapter,
    name: &str,
    arguments: Value,
) -> Result<Value, ClientError> {
    let receipt = match name {
        RETENTION_REGISTER_TOOL => {
            let args: RegisterArguments = decode(arguments)?;
            if args.request.options_json.is_empty() || args.request.options_json.len() > 65536 {
                return Err(invalid());
            }
            let request = RetentionRegisterRequest {
                provider: args.request.provider,
                options: serde_json::from_str(&args.request.options_json).map_err(|_| invalid())?,
                deadline_ms: args.request.deadline_ms,
            };
            adapter
                .register_retention_generation(args.idempotency_key, &request)
                .await?
        }
        RETENTION_BUILD_TOOL => {
            let args: BuildArguments = decode(arguments)?;
            let mut request = args.request;
            let fields = request.as_object_mut().ok_or_else(invalid)?;
            for field in RESOURCE_FIELDS {
                if let Some(value) = fields.get_mut(*field) {
                    *value = Value::from(unsigned(value.as_str().ok_or_else(invalid)?)?);
                }
            }
            let request: RetentionBuildRequest = decode(request)?;
            adapter
                .build_retention_generation(
                    generation(&args.generation)?,
                    args.idempotency_key,
                    &request,
                )
                .await?
        }
        RETENTION_FAIL_TOOL => {
            let args: FailArguments = decode(arguments)?;
            adapter
                .fail_retention_generation(
                    generation(&args.generation)?,
                    args.idempotency_key,
                    &args.request,
                )
                .await?
        }
        _ => return Err(invalid()),
    };
    decimal_object(&receipt, &["generation", "commit_seq"])
}

fn invalid() -> ClientError {
    ClientError::InvalidRequest("invalid retention management arguments".into())
}

/// Only the build tool exposes the known physical DTO. Never forward arbitrary
/// error details or replace the original error with a progress parser error.
pub(crate) fn decorate_error(
    mut result: rmcp::model::CallToolResult,
    error: &ClientError,
) -> rmcp::model::CallToolResult {
    let (status, progress) = match error
        .server()
        .map(|server| server.retention_build_progress())
    {
        Some(Ok(Some(progress))) => {
            let wire = (|| {
                let mut wire = decimal_object(
                    &progress,
                    &[
                        "recovered_publication_bytes",
                        "remaining_candidates",
                        "remaining_logical_io_bytes",
                    ],
                )?;
                if let Some(io) = wire["io"].as_object_mut() {
                    for value in io.values_mut() {
                        let number = value.as_u64().ok_or_else(|| {
                            ClientError::Protocol("invalid retention progress counter".into())
                        })?;
                        *value = Value::String(number.to_string());
                    }
                }
                Ok::<_, ClientError>(wire)
            })();
            match wire {
                Ok(wire) => ("observed", wire),
                Err(_) => ("invalid", Value::Null),
            }
        }
        Some(Err(_)) => ("invalid", Value::Null),
        _ => ("unavailable", Value::Null),
    };
    let mut value = result
        .structured_content
        .take()
        .unwrap_or_else(|| json!({}));
    value["progress_status"] = json!(status);
    value["retention_build_progress"] = progress;
    rmcp::model::CallToolResult::structured_error(value)
}
