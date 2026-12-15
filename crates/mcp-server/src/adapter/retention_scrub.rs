use super::*;
use cognivium_client::{RetentionScrubRequest, RetentionScrubResponse};

impl CogniviumAdapter {
    pub async fn scrub_retention_generation(
        &self,
        generation: u64,
        request: &RetentionScrubRequest,
    ) -> Result<RetentionScrubResponse, ClientError> {
        self.client
            .scrub_retention_generation(generation, request)
            .await
    }
}
