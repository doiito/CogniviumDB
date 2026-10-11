use super::*;
use cognivium_client::{
    RetentionCatchUpCancelled, RetentionCatchUpRequest, RetentionCatchUpResponse,
    RetentionCatchUpSessionRequest, RetentionCatchUpSessionResponse,
    RetentionCatchUpSessionSwitchRequest, RetentionWriteResponse,
};

macro_rules! command {
    ($method:ident, $input:ty, $output:ty) => {
        impl CogniviumAdapter {
            pub async fn $method(&self, request: &$input) -> Result<$output, ClientError> {
                self.client.$method(request).await
            }
        }
    };
}
command!(
    catch_up_retention_generation,
    RetentionCatchUpRequest,
    RetentionCatchUpSessionResponse
);
command!(
    retention_catch_up_status,
    RetentionCatchUpSessionRequest,
    RetentionCatchUpSessionResponse
);
command!(
    advance_retention_catch_up_session,
    RetentionCatchUpSessionRequest,
    RetentionCatchUpSessionResponse
);
command!(
    refresh_retention_catch_up_session,
    RetentionCatchUpSessionRequest,
    RetentionCatchUpResponse
);
command!(
    cancel_retention_catch_up_session,
    RetentionCatchUpSessionRequest,
    RetentionCatchUpCancelled
);

macro_rules! switch {
    ($method:ident) => {
        impl CogniviumAdapter {
            pub async fn $method(
                &self,
                key: String,
                request: &RetentionCatchUpSessionSwitchRequest,
            ) -> Result<RetentionWriteResponse, ClientError> {
                self.client.$method(key, request).await
            }
        }
    };
}
switch!(activate_retention_catch_up_session);
switch!(rollback_retention_catch_up_session);
