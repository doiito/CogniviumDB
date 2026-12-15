//! Query Language HTTP routes share the same pre-body identity bridge.
use super::*;

pub(super) async fn query_language(
    State(state): State<AppState>,
    auth: QueryExecute,
    Json(request): Json<QueryRequest>,
) -> Result<Response, ApiError> {
    let (authorization, deadline, origin) = auth.into_authorization();
    match authorization {
        authorization::PointAuthorization::Legacy(principal) if state.object_security.is_none() => {
            let bytes = state.db.encode_query_response(
                state
                    .db
                    .query_with_receipt(principal.tenant(), &request)
                    .map_err(ApiError::from)?,
            )?;
            let length = HeaderValue::from_str(&bytes.len().to_string()).map_err(|error| {
                Error::Corruption {
                    offset: 0,
                    reason: format!("query wire content length is invalid: {error}"),
                }
            })?;
            let mut response = Response::new(Body::from(bytes));
            response
                .headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            response.headers_mut().insert(CONTENT_LENGTH, length);
            Ok(response)
        }
        authorization::PointAuthorization::Legacy(_) => Err(ApiError::new(Error::Forbidden)),
        authorization::PointAuthorization::Secured(principal) => {
            query_body::check_readiness(state.readiness.as_ref())?;
            let control = state.object_security.ok_or(Error::Forbidden)?;
            let requested_deadline = origin
                .checked_add(std::time::Duration::from_millis(request.deadline_ms))
                .ok_or_else(|| Error::InvalidInput("query deadline is invalid".into()))?;
            let mut context = state.db.security_query_context_with_control(
                principal,
                control,
                crate::SecurityQueryOptions::bounded_query(
                    deadline.min(cognivium_common::Deadline::at(requested_deadline)),
                    request.max_rows,
                ),
            )?;
            let result = state
                .db
                .query_with_security_context(&mut context, &request)?;
            let wire = state.db.encode_authorized_query(result)?;
            query_body::response(state.db, wire, state.readiness)
        }
    }
}

pub(super) async fn query_language_page(
    State(state): State<AppState>,
    auth: QueryPageExecute,
    Json(request): Json<QueryPageRequest>,
) -> Result<Response, ApiError> {
    let (authorization, deadline, _) = auth.into_authorization();
    match authorization {
        authorization::PointAuthorization::Legacy(principal) if state.object_security.is_none() => {
            let response = state
                .db
                .query_page_with_receipt(principal.tenant(), &request)
                .map_err(ApiError::from)?;
            let bytes = match state.db.encode_query_page_response(&response) {
                Ok(bytes) => bytes,
                Err(error) => {
                    state.db.rollback_query_page_response(&response);
                    return Err(error.into());
                }
            };
            let length = HeaderValue::from_str(&bytes.len().to_string()).map_err(|error| {
                Error::Corruption {
                    offset: 0,
                    reason: format!("query page wire content length is invalid: {error}"),
                }
            })?;
            let mut response = Response::new(Body::from(bytes));
            response
                .headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            response.headers_mut().insert(CONTENT_LENGTH, length);
            Ok(response)
        }
        authorization::PointAuthorization::Legacy(_) => Err(ApiError::new(Error::Forbidden)),
        authorization::PointAuthorization::Secured(principal) => {
            query_body::check_readiness(state.readiness.as_ref())?;
            let control = state.object_security.ok_or(Error::Forbidden)?;
            // QueryRequest.deadline_ms governs the initial execution. The
            // owned result witness must survive bounded page continuations.
            let context = state.db.security_query_context_with_control(
                principal,
                control,
                request.query.as_ref().map_or_else(
                    || crate::SecurityQueryOptions::bounded(deadline),
                    |query| crate::SecurityQueryOptions::bounded_query(deadline, query.max_rows),
                ),
            )?;
            let result = state
                .db
                .query_page_with_security_context(context, &request)?;
            let wire = state.db.encode_authorized_query_page(result)?;
            query_page_body::response(state.db, wire, state.readiness)
        }
    }
}
