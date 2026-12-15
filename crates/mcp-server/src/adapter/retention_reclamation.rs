use super::*;
use cognivium_client::{
    RetentionDiscardFailedRequest, RetentionReclaimRequest, RetentionReclamationPlanRequest,
    RetentionReclamationPlanResponse, RetentionTerminalHttpResponse,
};

impl CogniviumAdapter {
    pub async fn plan_retention_reclamation(
        &self,
        request: &RetentionReclamationPlanRequest,
    ) -> Result<RetentionReclamationPlanResponse, ClientError> {
        self.client.plan_retention_reclamation(request).await
    }
    pub async fn reclaim_retention_generations(
        &self,
        key: String,
        request: &RetentionReclaimRequest,
    ) -> Result<RetentionTerminalHttpResponse, ClientError> {
        self.client
            .reclaim_retention_generations(key, request)
            .await
    }
    pub async fn discard_failed_retention_generations(
        &self,
        key: String,
        request: &RetentionDiscardFailedRequest,
    ) -> Result<RetentionTerminalHttpResponse, ClientError> {
        self.client
            .discard_failed_retention_generations(key, request)
            .await
    }
}
