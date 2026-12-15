//! The resource point route carries the original coarse authentication fence.
use super::*;
use cognivium_common::Deadline;
use std::time::{Duration, Instant};

pub(in crate::api) enum PointAuthorization {
    Legacy(AuthorizedPrincipal),
    Secured(crate::SecurityQueryPrincipal),
}
pub(crate) struct ResourcePointRead {
    authorization: PointAuthorization,
    deadline: Deadline,
}
impl ResourcePointRead {
    pub(in crate::api) fn into_authorization(self) -> (PointAuthorization, Deadline) {
        (self.authorization, self.deadline)
    }
}
impl fmt::Debug for ResourcePointRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ResourcePointRead([REDACTED])")
    }
}
impl FromRequestParts<AppState> for ResourcePointRead {
    type Rejection = ApiError;
    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, ApiError> {
        let (authorization, deadline) =
            extract_point(parts, state, Action::ResourceRead, true).await?;
        Ok(Self {
            authorization,
            deadline,
        })
    }
}

pub(crate) struct ObservationPointRead {
    pub(crate) principal: crate::SecurityQueryPrincipal,
    pub(crate) deadline: Deadline,
}
impl fmt::Debug for ObservationPointRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ObservationPointRead([REDACTED])")
    }
}
impl FromRequestParts<AppState> for ObservationPointRead {
    type Rejection = ApiError;
    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, ApiError> {
        let (authorization, deadline) =
            extract_point(parts, state, Action::KnowledgeRead, false).await?;
        let PointAuthorization::Secured(principal) = authorization else {
            return Err(ApiError::new(Error::Forbidden));
        };
        Ok(Self {
            principal,
            deadline,
        })
    }
}

async fn extract_point(
    parts: &mut Parts,
    state: &AppState,
    action: Action,
    allow_legacy: bool,
) -> Result<(PointAuthorization, Deadline), ApiError> {
    let deadline = Deadline::after(Duration::from_secs(30));
    let origin = Instant::now();
    let now_ms = current_time_millis();
    let epoch = state.authorizer.query_identity_epoch();
    let tls = state
        .transport
        .as_ref()
        .map(|tls| tls.data_identity_receipt());
    // Preserve uniform coarse errors and pre-body authorization metrics.
    let principal = extract_authorized(parts, state, action).await?;
    if state.object_security.is_none() {
        return if allow_legacy {
            Ok((PointAuthorization::Legacy(principal), deadline))
        } else {
            Err(ApiError::new(Error::Forbidden))
        };
    }
    let unavailable =
        || AuthorizationDenial::new(DenialReason::ProviderUnavailable).into_api_error();
    let epoch = epoch.ok_or_else(unavailable)?;
    let tls_receipt = match tls {
        None => None,
        Some(Some(receipt)) => Some(receipt),
        Some(None) => return Err(unavailable()),
    };
    let transport = state
        .transport
        .as_ref()
        .map(|controller| {
            let session = parts
                .extensions
                .get::<TransportSession>()
                .cloned()
                .ok_or_else(unavailable)?;
            Ok::<_, ApiError>(DataQueryTransport::new(controller.clone(), session))
        })
        .transpose()?;
    let context = RequestSecurityContext::from_headers(action, &parts.headers)
        .map_err(AuthorizationDenial::into_api_error)?;
    let credential =
        bearer(&parts.headers, "authorization").map_err(AuthorizationDenial::into_api_error)?;
    let expected = data_query::ExpectedAuthentication {
        principal,
        epoch,
        transport: tls_receipt,
        origin,
        now_ms,
    };
    let principal = data_query::authorize_expected_data_query(
        &state.db,
        state.authorizer.clone(),
        credential,
        context,
        deadline,
        transport,
        expected,
    )?;
    Ok((PointAuthorization::Secured(principal), deadline))
}
