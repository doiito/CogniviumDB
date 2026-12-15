use super::*;

/// Independent runtime gates survive router generation replacement together.
#[derive(Debug, Clone, Default)]
pub struct RouterRuntimeSecurity {
    pub readiness: Option<Arc<AtomicBool>>,
    pub transport: Option<Arc<ReloadableTls>>,
    pub object_security: Option<Arc<crate::ObjectSecurityAnchorControl>>,
}

pub(super) async fn security_ready(State(state): State<AppState>, auth: MetricsRead) -> Response {
    let ready = state.db.is_ready()
        && state
            .readiness
            .as_ref()
            .is_none_or(|gate| gate.load(Ordering::Acquire))
        && state.authorizer.is_available()
        && state
            .transport
            .as_ref()
            .is_none_or(|gate| gate.is_available())
        && state.object_security.as_ref().is_some_and(|control| {
            control
                .check_data_tenant(
                    &state.db,
                    auth.tenant(),
                    cognivium_common::Deadline::after(std::time::Duration::from_millis(100)),
                )
                .is_ok()
        });
    (
        if ready {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(Health {
            status: if ready { "ready" } else { "not_ready" },
            commit_seq: None,
        }),
    )
        .into_response()
}
