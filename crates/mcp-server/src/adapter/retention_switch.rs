use super::*;
use cognivium_client::{RetentionSwitchBody, RetentionWriteResponse};

impl CogniviumAdapter {
    pub async fn activate_retention_generation(
        &self,
        generation: u64,
        key: String,
        request: &RetentionSwitchBody,
    ) -> Result<RetentionWriteResponse, ClientError> {
        self.client
            .activate_retention_generation(generation, key, request)
            .await
    }

    pub async fn rollback_retention_generation(
        &self,
        generation: u64,
        key: String,
        request: &RetentionSwitchBody,
    ) -> Result<RetentionWriteResponse, ClientError> {
        self.client
            .rollback_retention_generation(generation, key, request)
            .await
    }
}
