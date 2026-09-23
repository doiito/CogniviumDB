use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use axum::response::Response;
use cognivium_replication_http::{
    REPAIR_GENERATION_DIGEST_HEADER, REPAIR_MANIFEST_BODY_DIGEST_HEADER,
    REPAIR_MANIFEST_CONTENT_TYPE, REPAIR_RECEIVER_STATE_DIGEST_HEADER,
};

use super::super::authorization::ReplicationRead;
use super::super::{ApiError, AppState, PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER};
use super::{insert_header, insert_usize, no_store};
use crate::Error;

const BODY_DIGEST: HeaderName = HeaderName::from_static(REPAIR_MANIFEST_BODY_DIGEST_HEADER);
const GENERATION_DIGEST: HeaderName = HeaderName::from_static(REPAIR_GENERATION_DIGEST_HEADER);
const RECEIVER_DIGEST: HeaderName = HeaderName::from_static(REPAIR_RECEIVER_STATE_DIGEST_HEADER);

pub(super) async fn current_manifest(
    State(state): State<AppState>,
    auth: ReplicationRead,
) -> Result<Response, ApiError> {
    let _tenant = auth.tenant();
    let database = Arc::clone(&state.db);
    let transfer = tokio::task::spawn_blocking(move || database.current_repair_manifest_transfer())
        .await
        .map_err(|_| Error::Corruption {
            offset: 0,
            reason: "repair generation manifest worker failed".into(),
        })??;
    let bytes = transfer.bytes.len();
    let mut response = Response::new(Body::from(transfer.bytes));
    *response.headers_mut() = response_headers(
        bytes,
        &transfer.body_digest,
        &transfer.generation_digest,
        &transfer.receiver_state_digest,
    )?;
    Ok(response)
}

fn response_headers(
    bytes: usize,
    body_digest: &cognivium_common::Digest,
    generation_digest: &cognivium_common::Digest,
    receiver_digest: &cognivium_common::Digest,
) -> Result<HeaderMap, ApiError> {
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static(REPAIR_MANIFEST_CONTENT_TYPE),
    );
    insert_usize(&mut headers, CONTENT_LENGTH, bytes)?;
    for (name, digest) in [
        (BODY_DIGEST, body_digest),
        (GENERATION_DIGEST, generation_digest),
        (RECEIVER_DIGEST, receiver_digest),
    ] {
        insert_header(
            &mut headers,
            name,
            &format!("{}:{}", digest.algorithm, digest.value),
        )?;
    }
    headers.insert(
        HeaderName::from_static(PROTOCOL_VERSION_HEADER),
        HeaderValue::from_static(PROTOCOL_VERSION),
    );
    no_store(&mut headers);
    Ok(headers)
}
