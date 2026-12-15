//! Same cold-switch wire and owned worker as the original control surface.
use super::*;
use crate::api::retention::failure::{self, EmptyDetails, SWITCH_CONTRACT};
use cognivium_retention_control_api::RetentionSwitchBody;

pub(super) async fn activate_generation(
    State(state): State<EncryptedDatabaseState>,
    auth: RetentionManageWrite,
    uri: Uri,
    Path(generation): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    execute(state, auth, uri, generation, headers, body, false).await
}

pub(super) async fn rollback_generation(
    State(state): State<EncryptedDatabaseState>,
    auth: RetentionManageWrite,
    uri: Uri,
    Path(generation): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    execute(state, auth, uri, generation, headers, body, true).await
}

async fn execute(
    state: EncryptedDatabaseState,
    auth: RetentionManageWrite,
    uri: Uri,
    generation: String,
    headers: HeaderMap,
    body: Body,
    rollback: bool,
) -> Result<Response, ApiError> {
    write::reject_query(&uri)?;
    let key = write::key(&headers)?;
    let generation = generation
        .parse::<u64>()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| Error::InvalidInput("generation must be a nonzero u64".into()))?;
    let (body, input): (RetentionSwitchBody, _) =
        read_body(&state, &headers, body, &auth.0).await?;
    let request = body.into_request(generation);
    request
        .validate(rollback)
        .map_err(|e| Error::InvalidInput(e.message))?;
    let deadline = auth.0.deadline(request.limits.deadline_ms);
    let key = key.to_owned();
    run(
        state.db,
        input,
        auth.0,
        deadline,
        worker_error,
        move |db, auth, dispatch| {
            let result = catch_unwind(AssertUnwindSafe(|| {
                db.switch_retention_generation_verified(
                    "system",
                    &key,
                    &request,
                    auth.scope(),
                    deadline,
                    rollback,
                    Some(auth),
                )
            }));
            let error = match result {
                Ok(Ok(receipt)) => match db.encode_retention_http(&receipt, 2048, deadline) {
                    Ok(bytes) => return crate::api::response_body::private_json(bytes),
                    Err(error) => error,
                },
                Ok(Err(error)) => error,
                Err(_) => worker_error(),
            };
            failure::encode(&error, EmptyDetails {}, dispatch, &SWITCH_CONTRACT)
        },
    )
    .await
}

fn worker_error() -> Error {
    Error::RecoveryRequired {
        code: "RETENTION_SWITCH_WORKER_FAILED".into(),
        message: "retention switch worker failed; recover using the original key".into(),
    }
}
