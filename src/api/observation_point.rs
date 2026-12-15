//! Current Observation detail uses the same owned, checked egress as Resource points.
use super::*;
use authorization::ObservationPointRead;

pub(super) fn routes() -> Router<AppState> {
    Router::new().route("/v1/knowledge/observations/{id}", get(get_observation))
}

async fn get_observation(
    State(state): State<AppState>,
    auth: ObservationPointRead,
    Path(id): Path<String>,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
) -> Result<Response, ApiError> {
    if query.is_some() {
        return Err(ApiError::new(Error::InvalidInput(
            "Observation detail does not accept query parameters".into(),
        )));
    }
    authorized_point_body::check_readiness(state.readiness.as_ref())?;
    let control = state.object_security.ok_or(Error::Forbidden)?;
    let mut context = state.db.security_query_context_with_control(
        auth.principal,
        control,
        crate::SecurityQueryOptions::bounded(auth.deadline),
    )?;
    let result = state
        .db
        .observation_with_security_context(&mut context, &id)?;
    let wire = state.db.encode_authorized_observation(result)?;
    authorized_point_body::response(state.db, wire, state.readiness)
}
