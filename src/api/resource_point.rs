//! The existing HTTP resource point route consumes an owned security result.
use super::*;
use authorization::{PointAuthorization, ResourcePointRead};
use cognivium_policy::ObjectKind;
mod body;
#[cfg(test)]
mod tests;

pub(super) async fn get_resource(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: ResourcePointRead,
    Query(query): Query<ResourceQuery>,
) -> Result<Response, ApiError> {
    let (auth, deadline) = auth.into_authorization();
    match auth {
        // Temporary legacy migration path: removed after default-label/epoch
        // writes and all entrance consumers are ready. Never used on secure failure.
        PointAuthorization::Legacy(principal) if state.object_security.is_none() => Ok(Json(
            state
                .db
                .resource(principal.tenant(), &id, query.snapshot_seq)?,
        )
        .into_response()),
        PointAuthorization::Legacy(_) => Err(ApiError::new(Error::Forbidden)),
        PointAuthorization::Secured(principal) => {
            body::check_readiness(state.readiness.as_ref())?;
            let control = state.object_security.ok_or(Error::Forbidden)?;
            let mut options = crate::SecurityQueryOptions::bounded(deadline);
            options.snapshot_seq = query.snapshot_seq;
            let mut context = state
                .db
                .security_query_context_with_control(principal, control, options)?;
            let result = point(&state.db, &mut context, &id)?;
            let wire = state.db.encode_authorized_resource(result)?;
            body::response(state.db, wire, state.readiness)
        }
    }
}

fn point(
    db: &Database,
    context: &mut crate::SecurityQueryContext,
    id: &str,
) -> crate::Result<crate::AuthorizedResource> {
    if id.is_empty() || id.len() > 256 || id.trim() != id || id.chars().any(char::is_control) {
        return Err(Error::InvalidInput("resource id is invalid".into()));
    }
    let mut authorized_missing = false;
    for kind in [
        ObjectKind::Resource,
        ObjectKind::Entity,
        ObjectKind::Artifact,
        ObjectKind::Chunk,
    ] {
        let target = crate::model::ObjectLabelTarget {
            kind,
            id: id.to_owned(),
        };
        match db.resource_with_security_context(context, &target) {
            Ok(result) => return Ok(result),
            Err(Error::Forbidden) => {}
            Err(Error::NotFound) => authorized_missing = true,
            Err(error) => return Err(error),
        }
    }
    Err(if authorized_missing {
        Error::NotFound
    } else {
        Error::Forbidden
    })
}
