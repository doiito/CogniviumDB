//! Opt-in advisory planning and explicit atomic terminal sets, via typed SDK.
use crate::{
    adapter::CogniviumAdapter,
    retention_contract::{
        decimal_object, decode, generation, internal_contract, normalize_resource_limits,
    },
};
use cognivium_client::{
    ClientError, RetentionDiscardFailedRequest, RetentionReclaimRequest,
    RetentionReclamationPlanRequest, RetentionTerminalHttpResponse,
    encode_retention_reclamation_continuation,
};
use serde::Deserialize;
use serde_json::Value;

mod schema;
pub(crate) use schema::definitions;
pub const RETENTION_RECLAMATION_PLAN_TOOL: &str = "cognivium_retention_reclamation_plan";
pub const RETENTION_RECLAIM_TOOL: &str = "cognivium_retention_reclaim";
pub const RETENTION_DISCARD_FAILED_TOOL: &str = "cognivium_retention_discard_failed";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PlanArguments {
    request: Value,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TerminalArguments {
    idempotency_key: String,
    request: Value,
}

fn normalize(request: &mut Value, terminal: bool) -> Result<(), ClientError> {
    normalize_resource_limits(request)?;
    let fields = request.as_object_mut().ok_or_else(invalid)?;
    for field in ["expected_catalog_revision", "minimum_retired_commits"] {
        if let Some(value) = fields.get_mut(field) {
            *value = Value::from(generation(value.as_str().ok_or_else(invalid)?)?);
        }
    }
    if terminal {
        let values = fields
            .get_mut("generations")
            .and_then(Value::as_array_mut)
            .ok_or_else(invalid)?;
        if values.is_empty() || values.len() > 256 {
            return Err(invalid());
        }
        for value in values {
            *value = Value::from(generation(value.as_str().ok_or_else(invalid)?)?);
        }
    }
    Ok(())
}
fn invalid() -> ClientError {
    ClientError::InvalidRequest("invalid retention reclamation arguments".into())
}

pub(crate) async fn dispatch(
    adapter: &CogniviumAdapter,
    name: &str,
    arguments: Value,
) -> Result<Value, ClientError> {
    if name == RETENTION_RECLAMATION_PLAN_TOOL {
        let mut args: PlanArguments = decode(arguments)?;
        normalize(&mut args.request, false)?;
        let request: RetentionReclamationPlanRequest = decode(args.request)?;
        let page = adapter.plan_retention_reclamation(&request).await?;
        let mut output = decimal_object(
            &page,
            &["revision", "observed_head", "minimum_retired_commits"],
        )?;
        output["rows"] = Value::Array(
            page.rows
                .iter()
                .map(|row| decimal_object(row, &["generation", "retired_at", "artifact_bytes"]))
                .collect::<Result<_, _>>()?,
        );
        output["continuation"] = page
            .continuation
            .as_ref()
            .map(encode_retention_reclamation_continuation)
            .transpose()?
            .map(Value::String)
            .unwrap_or(Value::Null);
        return Ok(output);
    }
    let mut args: TerminalArguments = decode(arguments)?;
    normalize(&mut args.request, true)?;
    let outcome = match name {
        RETENTION_RECLAIM_TOOL => {
            let request: RetentionReclaimRequest = decode(args.request)?;
            adapter
                .reclaim_retention_generations(args.idempotency_key, &request)
                .await?
        }
        RETENTION_DISCARD_FAILED_TOOL => {
            let request: RetentionDiscardFailedRequest = decode(args.request)?;
            adapter
                .discard_failed_retention_generations(args.idempotency_key, &request)
                .await?
        }
        _ => return Err(invalid()),
    };
    terminal_output(&outcome)
}

fn terminal_output(outcome: &RetentionTerminalHttpResponse) -> Result<Value, ClientError> {
    let mut output = serde_json::to_value(outcome)?;
    output["receipt"] = decimal_object(&outcome.receipt, &["commit_seq"])?;
    let generations = output["receipt"]["generations"]
        .as_array_mut()
        .ok_or_else(internal_contract)?;
    for generation in generations {
        *generation = Value::String(
            generation
                .as_u64()
                .ok_or_else(internal_contract)?
                .to_string(),
        );
    }
    output["physical_progress"] = outcome
        .physical_progress
        .as_ref()
        .map(|progress| {
            decimal_object(
                progress,
                &["quarantined", "quarantined_bytes", "physical_pending"],
            )
        })
        .transpose()?
        .unwrap_or(Value::Null);
    Ok(output)
}
