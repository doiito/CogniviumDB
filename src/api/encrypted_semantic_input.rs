//! Admission follows the body through extraction, queuing and native execution.
use super::EncryptedDatabaseState;
use crate::api::{ApiError, encrypted_http::encoded};
use crate::engine::{EncryptedSemanticWrite, MAX_SEMANTIC_DEADLINE_MS, validate_semantic_deadline};
use crate::{EncryptedDatabase, Error};
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, FromRequest, Json, Request};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use cognivium_common::MemoryReservation;
use http_body::{Body as HttpBody, Frame};
use serde::de::DeserializeOwned;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

pub(super) const TASK_BYTES: usize = 8192;

fn budget_error() -> Error {
    Error::Backpressure {
        code: "SEMANTIC_HTTP_MEMORY".into(),
        message: "encrypted semantic HTTP input memory unavailable".into(),
    }
}

fn worker_error() -> ApiError {
    Error::RecoveryRequired {
        code: "SEMANTIC_HTTP_WORKER_FAILED".into(),
        message: "semantic write worker failed; retry with the original key".into(),
    }
    .into()
}

pub(super) struct SemanticJson<T> {
    request: T,
    started: Instant,
    memory: MemoryReservation,
}

struct MeteredBody {
    body: Body,
    remaining: usize,
    memory: Option<MemoryReservation>,
    finished: Option<oneshot::Sender<(MemoryReservation, bool)>>,
    denied: bool,
    in_string: bool,
    escaped: bool,
}

impl MeteredBody {
    fn admit_frame(&mut self, bytes: &[u8]) -> bool {
        if bytes.is_empty() {
            return true;
        }
        self.remaining -= bytes.len();
        // Four wire copies cover collection, coalescing, strings and decode scratch.
        // Charge object members for a B-tree entry, and container/array growth
        // for two Value slots plus allocation overhead. Punctuation inside a
        // string, including a string split between frames, allocates no slots.
        let mut nodes = 0usize;
        for &byte in bytes {
            if self.in_string {
                if self.escaped {
                    self.escaped = false;
                } else if byte == b'\\' {
                    self.escaped = true;
                } else if byte == b'"' {
                    self.in_string = false;
                }
            } else if byte == b'"' {
                self.in_string = true;
            } else if byte == b':' {
                nodes = nodes.saturating_add(1024);
            } else if matches!(byte, b'[' | b'{' | b',') {
                nodes = nodes.saturating_add(128);
            }
        }
        let fee = bytes
            .len()
            .saturating_mul(4)
            .saturating_add(nodes)
            .saturating_add(128); // bookkeeping for this collected frame
        self.memory
            .as_mut()
            .expect("body owns admission")
            .grow(fee)
            .is_ok()
    }
}

impl HttpBody for MeteredBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let frame = std::task::ready!(Pin::new(&mut self.body).poll_frame(cx));
        let frame = match frame {
            Some(Ok(frame)) => frame,
            other => return Poll::Ready(other),
        };
        let bytes = match frame.into_data() {
            Ok(bytes) => bytes,
            // JSON extraction has no use for trailing headers.
            Err(_) => return Poll::Ready(Some(Ok(Frame::data(Bytes::new())))),
        };
        if bytes.len() > self.remaining {
            // The outer limit rejects this frame without collecting it.
            return Poll::Ready(Some(Ok(Frame::data(bytes))));
        }
        if !self.admit_frame(&bytes) {
            self.denied = true;
            return Poll::Ready(Some(Err(axum::Error::new(budget_error()))));
        }
        // A Bytes slice may retain a much larger transport allocation.
        let owned = Bytes::copy_from_slice(&bytes);
        Poll::Ready(Some(Ok(Frame::data(owned))))
    }
}

impl Drop for MeteredBody {
    fn drop(&mut self) {
        if let (Some(memory), Some(finished)) = (self.memory.take(), self.finished.take()) {
            let _ = finished.send((memory, self.denied));
        }
    }
}

impl<T: DeserializeOwned + Send> FromRequest<EncryptedDatabaseState> for SemanticJson<T> {
    type Rejection = Response;

    async fn from_request(req: Request, state: &EncryptedDatabaseState) -> Result<Self, Response> {
        let started = Instant::now();
        let memory = state
            .db
            .reserve_semantic_http(TASK_BYTES)
            .map_err(ApiError::from)
            .map_err(IntoResponse::into_response)?;
        let (finished, received) = oneshot::channel();
        let mut req = req.map(|body| {
            Body::new(MeteredBody {
                body,
                remaining: state.max_body_bytes,
                memory: Some(memory),
                finished: Some(finished),
                denied: false,
                in_string: false,
                escaped: false,
            })
        });
        DefaultBodyLimit::max(state.max_body_bytes).apply(&mut req);
        let latest = (started + Duration::from_millis(MAX_SEMANTIC_DEADLINE_MS)).into();
        let json = tokio::time::timeout_at(latest, Json::<T>::from_request(req, state))
            .await
            .map_err(|_| ApiError::from(Error::DeadlineExceeded).into_response())?;
        let (memory, denied) = received.await.map_err(|_| worker_error().into_response())?;
        if denied {
            return Err(ApiError::from(budget_error()).into_response());
        }
        Ok(Self {
            request: json.map_err(IntoResponse::into_response)?.0,
            started,
            memory,
        })
    }
}

impl<T: Send + 'static> SemanticJson<T> {
    pub(super) async fn run(
        self,
        db: Arc<EncryptedDatabase>,
        tenant: &str,
        key: &str,
        status: StatusCode,
        operation: impl FnOnce(T) -> EncryptedSemanticWrite,
    ) -> Result<Response, ApiError> {
        let command = operation(self.request);
        let deadline_ms = command.deadline_ms();
        validate_semantic_deadline(deadline_ms)?;
        let deadline = self.started + Duration::from_millis(deadline_ms);
        if Instant::now() >= deadline {
            return Err(Error::DeadlineExceeded.into());
        }
        let started = self.started;
        let mut memory = self.memory;
        memory
            .grow(
                command
                    .path_bytes()
                    .saturating_add(tenant.len())
                    .saturating_add(key.len()),
            )
            .map_err(|_| budget_error())?;
        let tenant = tenant.to_owned();
        let key = key.to_owned();
        let dispatch = db.reserve_semantic_http(TASK_BYTES)?;
        let job = move || {
            let _input = memory;
            let response = command.commit(&db, &tenant, &key, started)?;
            encoded(&db, status, &response)
        };
        run_before_deadline(deadline, dispatch, job).await
    }
}

async fn run_before_deadline<F>(
    deadline: Instant,
    dispatch: MemoryReservation,
    job: F,
) -> Result<Response, ApiError>
where
    F: FnOnce() -> Result<Response, ApiError> + Send + 'static,
{
    let (ready, available) = oneshot::channel();
    let (submit, work) = oneshot::channel::<F>();
    let mut workers = JoinSet::new();
    workers.spawn_blocking(move || {
        let _dispatch = dispatch;
        ready.send(()).map_err(|_| Error::DeadlineExceeded)?;
        let job = work.blocking_recv().map_err(|_| Error::DeadlineExceeded)?;
        job()
    });
    // Only hand the input to a running worker. A timed out or cancelled
    // caller can never leave a queued mutation behind.
    tokio::time::timeout_at(deadline.into(), available)
        .await
        .map_err(|_| Error::DeadlineExceeded)?
        .map_err(|_| worker_error())?;
    if Instant::now() >= deadline {
        return Err(Error::DeadlineExceeded.into());
    }
    submit.send(job).map_err(|_| worker_error())?;
    workers
        .join_next()
        .await
        .ok_or_else(worker_error)?
        .map_err(|_| worker_error())?
}
