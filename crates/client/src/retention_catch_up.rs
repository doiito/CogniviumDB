//! Explicit one-attempt remote locators, not local leases or native capabilities.
pub use cognivium_retention_control_api::{
    RetentionCatchUpCancelled, RetentionCatchUpRequest, RetentionCatchUpResponse,
    RetentionCatchUpSessionId, RetentionCatchUpSessionRequest, RetentionCatchUpSessionResponse,
    RetentionCatchUpSessionSwitchRequest,
};

use crate::{Client, ClientError, Endpoint, RequestOptions, RetentionLifecycleState};

mod endpoint;
mod response;

impl Client {
    pub async fn catch_up_retention_generation(
        &self,
        request: &RetentionCatchUpRequest,
    ) -> Result<RetentionCatchUpSessionResponse, ClientError> {
        self.catch_up_retention_generation_with_options(request, RequestOptions::default())
            .await
    }

    pub async fn catch_up_retention_generation_with_options(
        &self,
        request: &RetentionCatchUpRequest,
        options: RequestOptions,
    ) -> Result<RetentionCatchUpSessionResponse, ClientError> {
        request.validate().map_err(|_| invalid())?;
        let wire = self
            .execute_bounded(
                &Endpoint::catch_up_retention_generation(),
                Some(request),
                options,
                4096,
            )
            .await?;
        let receipt: RetentionCatchUpSessionResponse =
            wire.json().map_err(|_| response::invalid())?;
        response::observation(&receipt.observation)?;
        let observed = &receipt.observation;
        let limits = request.limits;
        if observed.generation != request.generation
            || observed.examined_candidates > limits.maximum_candidates
            || observed.logical_io_bytes > limits.maximum_logical_io_bytes
            || observed.device_read_bytes > limits.maximum_device_io_bytes
            || observed.device_metadata_operations > limits.maximum_metadata_operations
        {
            return Err(response::invalid());
        }
        Ok(receipt)
    }

    pub async fn refresh_retention_catch_up_session(
        &self,
        request: &RetentionCatchUpSessionRequest,
    ) -> Result<RetentionCatchUpResponse, ClientError> {
        self.refresh_retention_catch_up_session_with_options(request, RequestOptions::default())
            .await
    }

    pub async fn refresh_retention_catch_up_session_with_options(
        &self,
        request: &RetentionCatchUpSessionRequest,
        options: RequestOptions,
    ) -> Result<RetentionCatchUpResponse, ClientError> {
        let wire = self
            .execute_bounded(
                &Endpoint::refresh_retention_catch_up_session(),
                Some(request),
                options,
                4096,
            )
            .await?;
        let receipt: RetentionCatchUpResponse = wire.json().map_err(|_| response::invalid())?;
        response::observation(&receipt)?;
        if receipt.state != RetentionLifecycleState::Active {
            return Err(response::invalid());
        }
        Ok(receipt)
    }

    pub async fn cancel_retention_catch_up_session(
        &self,
        request: &RetentionCatchUpSessionRequest,
    ) -> Result<RetentionCatchUpCancelled, ClientError> {
        self.cancel_retention_catch_up_session_with_options(request, RequestOptions::default())
            .await
    }

    pub async fn cancel_retention_catch_up_session_with_options(
        &self,
        request: &RetentionCatchUpSessionRequest,
        options: RequestOptions,
    ) -> Result<RetentionCatchUpCancelled, ClientError> {
        let wire = self
            .execute_bounded(
                &Endpoint::cancel_retention_catch_up_session(),
                Some(request),
                options,
                4096,
            )
            .await?;
        let receipt: RetentionCatchUpCancelled = wire.json().map_err(|_| response::invalid())?;
        if !receipt.released {
            return Err(response::invalid());
        }
        Ok(receipt)
    }
}

macro_rules! observation_method {
    ($method:ident, $options:ident) => {
        impl Client {
            pub async fn $method(
                &self,
                request: &RetentionCatchUpSessionRequest,
            ) -> Result<RetentionCatchUpSessionResponse, ClientError> {
                self.$options(request, RequestOptions::default()).await
            }
            pub async fn $options(
                &self,
                request: &RetentionCatchUpSessionRequest,
                options: RequestOptions,
            ) -> Result<RetentionCatchUpSessionResponse, ClientError> {
                let wire = self
                    .execute_bounded(&Endpoint::$method(), Some(request), options, 4096)
                    .await?;
                let receipt: RetentionCatchUpSessionResponse =
                    wire.json().map_err(|_| response::invalid())?;
                response::observation(&receipt.observation)?;
                if receipt.session != request.session {
                    return Err(response::invalid());
                }
                Ok(receipt)
            }
        }
    };
}
observation_method!(
    retention_catch_up_status,
    retention_catch_up_status_with_options
);
observation_method!(
    advance_retention_catch_up_session,
    advance_retention_catch_up_session_with_options
);

macro_rules! switch_method {
    ($method:ident, $options:ident, $rollback:literal) => {
        impl Client {
            pub async fn $method(
                &self,
                key: impl Into<String>,
                request: &RetentionCatchUpSessionSwitchRequest,
            ) -> Result<crate::RetentionWriteResponse, ClientError> {
                self.$options(request, crate::operations::keyed(key)).await
            }
            pub async fn $options(
                &self,
                request: &RetentionCatchUpSessionSwitchRequest,
                options: RequestOptions,
            ) -> Result<crate::RetentionWriteResponse, ClientError> {
                if request.expected_active == Some(0)
                    || ($rollback && request.expected_active.is_none())
                {
                    return Err(invalid());
                }
                let receipt = self
                    .retention_write(
                        Endpoint::$method(),
                        request,
                        options,
                        None,
                        RetentionLifecycleState::Active,
                    )
                    .await?;
                if Some(receipt.generation) == request.expected_active {
                    return Err(response::invalid());
                }
                Ok(receipt)
            }
        }
    };
}
switch_method!(
    activate_retention_catch_up_session,
    activate_retention_catch_up_session_with_options,
    false
);
switch_method!(
    rollback_retention_catch_up_session,
    rollback_retention_catch_up_session_with_options,
    true
);

fn invalid() -> ClientError {
    ClientError::InvalidRequest("invalid retention catch-up request".into())
}
