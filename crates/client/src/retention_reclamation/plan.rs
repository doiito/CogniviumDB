use super::*;
use crate::{Client, RequestOptions, RetentionLifecycleState};
use cognivium_retention_control_api::{
    MAX_RETENTION_CONTINUATION_JSON_BYTES, RETENTION_CONTINUATION_VERSION,
};

/// Preserve the complete token. This verifies shape, not the server MAC.
pub fn encode_retention_reclamation_continuation(
    token: &RetentionReclamationContinuation,
) -> Result<String, ClientError> {
    if token.cursor.version != RETENTION_CONTINUATION_VERSION
        || token.cursor.after_generation == 0
        || token.cursor.state.is_some()
    {
        return Err(invalid());
    }
    let encoded = serde_json::to_string(token)?;
    if encoded.len() > MAX_RETENTION_CONTINUATION_JSON_BYTES {
        return Err(invalid());
    }
    Ok(encoded)
}

fn decode(encoded: &str) -> Result<RetentionReclamationContinuation, ClientError> {
    if encoded.is_empty() || encoded.len() > MAX_RETENTION_CONTINUATION_JSON_BYTES {
        return Err(invalid());
    }
    let token = serde_json::from_str(encoded).map_err(|_| invalid())?;
    encode_retention_reclamation_continuation(&token)?;
    Ok(token)
}

impl Client {
    pub async fn plan_retention_reclamation(
        &self,
        request: &RetentionReclamationPlanRequest,
    ) -> Result<RetentionReclamationPlanResponse, ClientError> {
        self.plan_retention_reclamation_with_options(request, RequestOptions::default())
            .await
    }

    pub async fn plan_retention_reclamation_with_options(
        &self,
        request: &RetentionReclamationPlanRequest,
        options: RequestOptions,
    ) -> Result<RetentionReclamationPlanResponse, ClientError> {
        request.validate().map_err(|_| invalid())?;
        let input = request.continuation.as_deref().map(decode).transpose()?;
        let response = self
            .execute_bounded(
                &Endpoint::plan_retention_reclamation(),
                Some(request),
                options,
                request.maximum_output_bytes,
            )
            .await?;
        let page: RetentionReclamationPlanResponse = response.json().map_err(|_| protocol())?;
        validate(request, input, &page)?;
        Ok(page)
    }
}

fn validate(
    request: &RetentionReclamationPlanRequest,
    input: Option<RetentionReclamationContinuation>,
    page: &RetentionReclamationPlanResponse,
) -> Result<(), ClientError> {
    if page.operation != request.operation
        || page.minimum_retired_commits != request.minimum_retired_commits
        || page.rows.len() > request.limit
        || page.examined > request.maximum_examined
        || page.examined < page.rows.len()
        || input.is_some_and(|token| {
            token.cursor.revision != page.revision || token.observed_head != page.observed_head
        })
    {
        return Err(protocol());
    }
    let after = input.map_or(0, |token| token.cursor.after_generation);
    let mut previous = after;
    for row in &page.rows {
        if row.generation <= previous {
            return Err(protocol());
        }
        previous = row.generation;
        let expected = match page.operation {
            RetentionTerminalKind::ReclaimRetired => RetentionLifecycleState::Retired,
            RetentionTerminalKind::DiscardFailed => RetentionLifecycleState::Failed,
        };
        use RetentionReclamationDisposition as D;
        let valid = if row.state != expected {
            row.disposition == D::IncompatibleLifecycle
        } else if row.state == RetentionLifecycleState::Retired {
            let age = row
                .retired_at
                .and_then(|at| page.observed_head.checked_sub(at))
                .ok_or_else(protocol)?;
            if age < page.minimum_retired_commits {
                row.disposition == D::GracePending
            } else {
                matches!(row.disposition, D::Eligible | D::Busy)
            }
        } else {
            matches!(row.disposition, D::Eligible | D::Busy)
        };
        if !valid {
            return Err(protocol());
        }
    }
    if let Some(token) = page.continuation {
        encode_retention_reclamation_continuation(&token).map_err(|_| protocol())?;
        if token.cursor.after_generation <= after
            || token.cursor.after_generation < previous
            || token.cursor.revision != page.revision
            || token.observed_head != page.observed_head
            || page.examined == 0
            || input.is_some_and(|old| old.cursor.catalog_epoch != token.cursor.catalog_epoch)
        {
            return Err(protocol());
        }
    }
    Ok(())
}
