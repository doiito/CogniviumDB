//! Opt-in, exact CAS commands. No inferred state, retry, key or progress.
use cognivium_client::{ClientError, RetentionSwitchBody};
use serde::Deserialize;
use serde_json::Value;

use crate::{
    adapter::CogniviumAdapter,
    retention_contract::{decimal_object, decode, generation, normalize_resource_limits},
};

mod schema;
pub(crate) use schema::definitions;
pub const RETENTION_ACTIVATE_TOOL: &str = "cognivium_retention_activate";
pub const RETENTION_ROLLBACK_TOOL: &str = "cognivium_retention_rollback";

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
    normalize_resource_limits(&mut request)?;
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
