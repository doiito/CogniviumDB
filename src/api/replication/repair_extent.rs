use std::{
    io::{self, Read},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use axum::Json;
use axum::body::Body;
use axum::extract::State;
use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use axum::response::Response;
use bytes::Bytes;
use cognivium_replication_http::{
    REPAIR_BODY_DIGEST_HEADER, REPAIR_EXTENT_CONTENT_TYPE, REPAIR_REQUEST_DIGEST_HEADER,
    RepairExtentWireRequest,
};
use futures_core::Stream;
use tokio::sync::mpsc;

use super::super::authorization::ReplicationRead;
use super::super::{ApiError, AppState, PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER};
use super::{insert_header, insert_u64, no_store};
use crate::Error;

const STREAM_CHUNK_BYTES: usize = 64 * 1024;
const STREAM_CHANNEL_CHUNKS: usize = 2;

const REQUEST_DIGEST: HeaderName = HeaderName::from_static(REPAIR_REQUEST_DIGEST_HEADER);
const BODY_DIGEST: HeaderName = HeaderName::from_static(REPAIR_BODY_DIGEST_HEADER);

pub(super) async fn current_extent(
    State(state): State<AppState>,
    auth: ReplicationRead,
    Json(wire): Json<RepairExtentWireRequest>,
) -> Result<Response, ApiError> {
    let _tenant = auth.tenant();
    let request = wire
        .into_local_request()
        .map_err(|error| Error::InvalidInput(error.to_string()))?;
    let request_digest = request.identity.request_digest.clone();
    let declared_bytes = request.identity.bytes;
    let maximum_response_header_bytes = request.maximum_response_header_bytes;
    let deadline = request.deadline;
    let budget_headers = response_headers(declared_bytes, &request_digest, &request_digest)?;
    if header_bytes(&budget_headers)? > maximum_response_header_bytes {
        return Err(Error::InvalidInput("repair response header limit is too small".into()).into());
    }
    let permit = state.db.admit_repair_extent_transfer()?;
    let database = Arc::clone(&state.db);
    let (validated, permit) = tokio::task::spawn_blocking(move || {
        let response = database.open_current_repair_extent(&request)?;
        let validated = response
            .into_validated(&request)
            .map_err(|error| Error::Corruption {
                offset: 0,
                reason: format!("repair source response is invalid: {error}"),
            })?;
        Ok::<_, Error>((validated, permit))
    })
    .await
    .map_err(|_| Error::Corruption {
        offset: 0,
        reason: "repair extent worker failed".into(),
    })??;

    let body_digest = validated.declared_digest().clone();
    let mut response = Response::new(Body::empty());
    *response.headers_mut() = response_headers(declared_bytes, &request_digest, &body_digest)?;
    let (sender, receiver) = mpsc::channel(STREAM_CHANNEL_CHUNKS);
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let mut reader = validated.into_reader();
        let mut buffer = [0_u8; STREAM_CHUNK_BYTES];
        loop {
            let read = match reader.read(&mut buffer) {
                Ok(read) => read,
                Err(error) => {
                    send_chunk(&runtime, &sender, Err(error), deadline);
                    break;
                }
            };
            if read == 0 {
                break;
            }
            if !send_chunk(
                &runtime,
                &sender,
                Ok(Bytes::copy_from_slice(&buffer[..read])),
                deadline,
            ) {
                break;
            }
        }
    });
    *response.body_mut() = Body::from_stream(RepairChunkStream { receiver });
    Ok(response)
}

fn response_headers(
    declared_bytes: u64,
    request_digest: &cognivium_common::Digest,
    body_digest: &cognivium_common::Digest,
) -> Result<HeaderMap, ApiError> {
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static(REPAIR_EXTENT_CONTENT_TYPE),
    );
    insert_u64(&mut headers, CONTENT_LENGTH, declared_bytes)?;
    insert_header(
        &mut headers,
        REQUEST_DIGEST,
        &format!("{}:{}", request_digest.algorithm, request_digest.value),
    )?;
    insert_header(
        &mut headers,
        BODY_DIGEST,
        &format!("{}:{}", body_digest.algorithm, body_digest.value),
    )?;
    headers.insert(
        HeaderName::from_static(PROTOCOL_VERSION_HEADER),
        HeaderValue::from_static(PROTOCOL_VERSION),
    );
    no_store(&mut headers);
    Ok(headers)
}

fn send_chunk(
    runtime: &tokio::runtime::Handle,
    sender: &mpsc::Sender<io::Result<Bytes>>,
    chunk: io::Result<Bytes>,
    deadline: cognivium_common::Deadline,
) -> bool {
    let remaining = deadline.remaining();
    !remaining.is_zero()
        && runtime
            .block_on(tokio::time::timeout(remaining, sender.send(chunk)))
            .is_ok_and(|sent| sent.is_ok())
}

fn header_bytes(headers: &HeaderMap) -> Result<u64, ApiError> {
    let mut bytes = 32_u64;
    for (name, value) in headers {
        bytes = bytes
            .checked_add(name.as_str().len() as u64)
            .and_then(|total| total.checked_add(value.as_bytes().len() as u64))
            .and_then(|total| total.checked_add(4))
            .ok_or_else(|| Error::InvalidInput("repair response headers overflow".into()))?;
    }
    Ok(bytes)
}

struct RepairChunkStream {
    receiver: mpsc::Receiver<io::Result<Bytes>>,
}

impl Stream for RepairChunkStream {
    type Item = io::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.receiver.poll_recv(context)
    }
}
