//! Authorized, tenant-bound HTTP access to the bounded Query audit directory.
use super::*;

pub(super) async fn history(
    State(state): State<AppState>,
    auth: AuditRead,
    Query(request): Query<QueryAuditHistoryRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let page = state.db.query_audit_history(auth.tenant(), &request)?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(page)))
}
