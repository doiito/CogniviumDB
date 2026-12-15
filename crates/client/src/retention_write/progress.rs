use crate::{ClientError, ServerError};
use cognivium_retention_control_api::RetentionBuildProgressResponse;

impl ServerError {
    /// Does not replace the original failure. None is unavailable, never zero.
    pub fn retention_build_progress(
        &self,
    ) -> Result<Option<RetentionBuildProgressResponse>, ClientError> {
        self.details
            .get("retention_build_progress_v1")
            .map(|encoded| {
                if encoded.is_empty() || encoded.len() > 2048 {
                    return Err(invalid());
                }
                serde_json::from_str(encoded).map_err(|_| invalid())
            })
            .transpose()
    }
}

fn invalid() -> ClientError {
    ClientError::Protocol("invalid retention build progress contract".into())
}
