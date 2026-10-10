//! Opt-in, exact CAS commands. No inferred state, retry, key or progress.
use cognivium_client::{ClientError, RetentionSwitchBody};
use serde::Deserialize;
use serde_json::Value;

use crate::{
    adapter::CogniviumAdapter,
    retention_contract::{decimal_object, decode, generation},
};

mod schema;
pub(crate) use schema::definitions;
pub const RETENTION_ACTIVATE_TOOL: &str = "cognivium_retention_activate";
pub const RETENTION_ROLLBACK_TOOL: &str = "cognivium_retention_rollback";
const RESOURCE_FIELDS: &[&str] = &[
    "maximum_candidates",
    "maximum_logical_io_bytes",
    "maximum_device_io_bytes",
    "maximum_metadata_operations",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    generation: String,
    idempotency_key: String,
    request: Value,
}

pub(crate) async fn dispatch(
    adapter: &CogniviumAdapter,
    name: &str,
    arguments: Value,
) -> Result<Value, ClientError> {
    let args: Arguments = decode(arguments)?;
    let target = generation(&args.generation)?;
    let mut request = args.request;
    let fields = request.as_object_mut().ok_or_else(invalid)?;
    let expected = fields.get_mut("expected_active").ok_or_else(invalid)?;
    if !expected.is_null() {
        *expected = Value::from(generation(expected.as_str().ok_or_else(invalid)?)?);
    }
    if let Some(limits) = fields.get_mut("limits") {
        let limits = limits.as_object_mut().ok_or_else(invalid)?;
        for field in RESOURCE_FIELDS {
            if let Some(value) = limits.get_mut(*field) {
                *value = Value::from(generation(value.as_str().ok_or_else(invalid)?)?);
            }
        }
    }
    let request: RetentionSwitchBody = decode(request)?;
    let receipt = match name {
        RETENTION_ACTIVATE_TOOL => {
            adapter
                .activate_retention_generation(target, args.idempotency_key, &request)
                .await?
        }
        RETENTION_ROLLBACK_TOOL => {
            adapter
                .rollback_retention_generation(target, args.idempotency_key, &request)
                .await?
        }
        _ => return Err(invalid()),
    };
    decimal_object(&receipt, &["generation", "commit_seq"])
}

fn invalid() -> ClientError {
    ClientError::InvalidRequest("invalid retention switch arguments".into())
}
