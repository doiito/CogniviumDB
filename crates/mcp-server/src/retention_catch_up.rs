//! Stateless explicit locators. Only the authenticated daemon owns candidates.
use cognivium_client::{
    ClientError, RetentionCatchUpRequest, RetentionCatchUpSessionSwitchRequest,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    adapter::CogniviumAdapter,
    retention_contract::{decimal_object, decode, generation, normalize_resource_limits},
};

mod schema;
pub(crate) use schema::definitions;

pub const RETENTION_CATCH_UP_TOOL: &str = "cognivium_retention_catch_up";
pub const RETENTION_CATCH_UP_STATUS_TOOL: &str = "cognivium_retention_catch_up_status";
pub const RETENTION_CATCH_UP_ADVANCE_TOOL: &str = "cognivium_retention_catch_up_advance";
pub const RETENTION_CATCH_UP_ACTIVATE_TOOL: &str = "cognivium_retention_catch_up_activate";
pub const RETENTION_CATCH_UP_ROLLBACK_TOOL: &str = "cognivium_retention_catch_up_rollback";
pub const RETENTION_CATCH_UP_REFRESH_TOOL: &str = "cognivium_retention_catch_up_refresh";
pub const RETENTION_CATCH_UP_CANCEL_TOOL: &str = "cognivium_retention_catch_up_cancel";

const U64_FIELDS: &[&str] = &[
    "generation",
    "base_seq",
    "catalog_revision",
    "observed_head",
    "checked_artifacts",
    "checked_dependencies",
    "checked_pages",
    "checked_bytes",
    "examined_commits",
    "applied_commits",
    "applied_mutations",
    "examined_candidates",
    "logical_io_bytes",
    "device_read_bytes",
    "device_write_bytes",
    "device_metadata_operations",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    request: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyedArguments {
    request: Value,
    idempotency_key: String,
}

pub(crate) async fn dispatch(
    adapter: &CogniviumAdapter,
    name: &str,
    arguments: Value,
) -> Result<Value, ClientError> {
    if matches!(
        name,
        RETENTION_CATCH_UP_ACTIVATE_TOOL | RETENTION_CATCH_UP_ROLLBACK_TOOL
    ) {
        let args: KeyedArguments = decode(arguments)?;
        let mut body = args.request;
        let expected = body
            .as_object_mut()
            .and_then(|fields| fields.get_mut("expected_active"))
            .ok_or_else(invalid)?;
        if !expected.is_null() {
            *expected = Value::from(generation(expected.as_str().ok_or_else(invalid)?)?);
        }
        let request: RetentionCatchUpSessionSwitchRequest = decode(body)?;
        let receipt = if name == RETENTION_CATCH_UP_ACTIVATE_TOOL {
            adapter
                .activate_retention_catch_up_session(args.idempotency_key, &request)
                .await?
        } else {
            adapter
                .rollback_retention_catch_up_session(args.idempotency_key, &request)
                .await?
        };
        return decimal_object(&receipt, &["generation", "commit_seq"]);
    }
    let args: Arguments = decode(arguments)?;
    match name {
        RETENTION_CATCH_UP_TOOL => {
            let mut body = args.request;
            let target = body
                .as_object_mut()
                .and_then(|fields| fields.get_mut("generation"))
                .ok_or_else(invalid)?;
            *target = Value::from(generation(target.as_str().ok_or_else(invalid)?)?);
            normalize_resource_limits(&mut body)?;
            let request: RetentionCatchUpRequest = decode(body)?;
            let receipt = adapter.catch_up_retention_generation(&request).await?;
            Ok(
                json!({"session":receipt.session,"observation":decimal_object(&receipt.observation, U64_FIELDS)?}),
            )
        }
        RETENTION_CATCH_UP_STATUS_TOOL | RETENTION_CATCH_UP_ADVANCE_TOOL => {
            let request = decode(args.request)?;
            let receipt = if name == RETENTION_CATCH_UP_STATUS_TOOL {
                adapter.retention_catch_up_status(&request).await?
            } else {
                adapter.advance_retention_catch_up_session(&request).await?
            };
            Ok(
                json!({"session":receipt.session,"observation":decimal_object(&receipt.observation, U64_FIELDS)?}),
            )
        }
        RETENTION_CATCH_UP_REFRESH_TOOL => decimal_object(
            &adapter
                .refresh_retention_catch_up_session(&decode(args.request)?)
                .await?,
            U64_FIELDS,
        ),
        RETENTION_CATCH_UP_CANCEL_TOOL => Ok(serde_json::to_value(
            adapter
                .cancel_retention_catch_up_session(&decode(args.request)?)
                .await?,
        )?),
        _ => Err(invalid()),
    }
}

fn invalid() -> ClientError {
    ClientError::InvalidRequest("invalid retention catch-up arguments".into())
}
