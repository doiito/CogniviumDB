//! One bounded SQL response, under the same principal and deadline as HTTP.
//! Keep ownership until the final readiness and authority check at handoff.
use super::*;

#[derive(Message)]
struct SqlRequest {
    #[prost(bytes = "bytes", tag = "1")]
    request_json: Bytes,
}

pub(in crate::api) struct GrpcSqlExecute(QueryExecute);

impl FromRequestParts<AppState> for GrpcSqlExecute {
    type Rejection = Response;
    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        QueryExecute::from_request_parts(parts, state)
            .await
            .map(Self)
            .map_err(|error| reject_failure(Failure::from_error(error.source_error())))
    }
}

pub(in crate::api) async fn execute_sql_rpc(
    State(state): State<AppState>,
    auth: GrpcSqlExecute,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let timeout = match transport(&parts) {
        Ok(value) => value,
        Err(code) => return reject(code),
    };
    let (authorization, mut deadline, origin) = auth.0.into_authorization();
    if let Some(timeout) = timeout {
        let Some(until) = origin.checked_add(timeout) else {
            return reject(Code::InvalidArgument);
        };
        deadline = deadline.min(Deadline::at(until));
    }
    if deadline.remaining().is_zero() {
        return reject(Code::DeadlineExceeded);
    }
    let data = match tokio::time::timeout(
        deadline.remaining(),
        axum::body::to_bytes(body, state.max_body_bytes),
    )
    .await
    {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => return reject(Code::ResourceExhausted),
        Err(_) => return reject(Code::DeadlineExceeded),
    };
    if let Err(code) = validate_frame(&data) {
        return reject(code);
    }
    let Ok(message) = SqlRequest::decode(data.slice(5..)) else {
        return reject(Code::InvalidArgument);
    };
    let Ok(query) = serde_json::from_slice(&message.request_json) else {
        return reject(Code::InvalidArgument);
    };
    drop((data, message));
    let (wire, until) =
        match sql_route::prepare(&state, authorization, deadline, origin, parts, query).await {
            Ok(result) => result,
            Err(error) => return reject_failure(Failure::from_error(error.source_error())),
        };
    let frame = match build_frame(state.db, state.readiness, wire, until) {
        Ok(frame) => frame,
        Err(error) => return reject_failure(Failure::from_error(&error)),
    };
    // The receiver is private until both the data and terminal status fit.
    let (tx, rx) = mpsc::channel(2);
    if tx.try_send(Ok(frame)).is_err() || tx.try_send(Err(Failure::simple(Code::Ok))).is_err() {
        return reject(Code::Internal);
    }
    stream_response(rx)
}
