use super::*;
use crate::{
    Client, RequestOptions, RetentionLifecycleState,
    operations::keyed,
    retention_contract::{canonical, require_key},
};
use cognivium_retention_control_api::MAX_RETENTION_TERMINAL_HTTP_BYTES;
use serde::Serialize;

impl Client {
    pub async fn reclaim_retention_generations(
        &self,
        key: impl Into<String>,
        request: &RetentionReclaimRequest,
    ) -> Result<RetentionTerminalHttpResponse, ClientError> {
        self.reclaim_retention_generations_with_options(request, keyed(key))
            .await
    }
    pub async fn reclaim_retention_generations_with_options(
        &self,
        request: &RetentionReclaimRequest,
        options: RequestOptions,
    ) -> Result<RetentionTerminalHttpResponse, ClientError> {
        request.validate().map_err(|_| invalid())?;
        self.retention_terminal(
            Endpoint::reclaim_retention_generations(),
            request,
            &request.generations,
            RetentionTerminalKind::ReclaimRetired,
            options,
        )
        .await
    }
    pub async fn discard_failed_retention_generations(
        &self,
        key: impl Into<String>,
        request: &RetentionDiscardFailedRequest,
    ) -> Result<RetentionTerminalHttpResponse, ClientError> {
        self.discard_failed_retention_generations_with_options(request, keyed(key))
            .await
    }
    pub async fn discard_failed_retention_generations_with_options(
        &self,
        request: &RetentionDiscardFailedRequest,
        options: RequestOptions,
    ) -> Result<RetentionTerminalHttpResponse, ClientError> {
        request.validate().map_err(|_| invalid())?;
        self.retention_terminal(
            Endpoint::discard_failed_retention_generations(),
            request,
            &request.generations,
            RetentionTerminalKind::DiscardFailed,
            options,
        )
        .await
    }
    async fn retention_terminal(
        &self,
        endpoint: Endpoint,
        request: &impl Serialize,
        generations: &[u64],
        operation: RetentionTerminalKind,
        options: RequestOptions,
    ) -> Result<RetentionTerminalHttpResponse, ClientError> {
        require_key(&options)?;
        let response = self
            .execute_bounded(
                &endpoint,
                Some(request),
                options,
                MAX_RETENTION_TERMINAL_HTTP_BYTES,
            )
            .await?;
        let outcome: RetentionTerminalHttpResponse = response.json().map_err(|_| protocol())?;
        let receipt = &outcome.receipt;
        if receipt.operation != operation
            || receipt.generations != generations
            || receipt.state != RetentionLifecycleState::Reclaimed
            || receipt.commit_seq == 0
            || !canonical(&receipt.trace_id, 128)
            || receipt.idempotent_replay == outcome.physical_progress.is_some()
        {
            return Err(protocol());
        }
        if let Some(progress) = outcome.physical_progress {
            let handled = progress
                .quarantined
                .checked_add(progress.physical_pending)
                .ok_or_else(protocol)?;
            if handled > generations.len() as u64
                || (operation == RetentionTerminalKind::ReclaimRetired
                    && handled != generations.len() as u64)
                || (progress.quarantined == 0 && progress.quarantined_bytes != 0)
            {
                return Err(protocol());
            }
        }
        Ok(outcome)
    }
}
