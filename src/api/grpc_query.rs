//! Bounded gRPC-over-HTTP/2 adapter for the governed page engine.
//! The body owns each page witness until its DATA frame is handed to HTTP/2.
use super::*;
use axum::extract::FromRequestParts;
use axum::http::{HeaderValue, Version};
use bytes::Bytes;
use cognivium_common::{Deadline, MemoryReservation};
use cognivium_transport_tls::TransportSession;
use http_body::{Body as HttpBody, Frame, SizeHint};
use prost::Message;
use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::mpsc;
use zeroize::Zeroizing;

#[cfg(feature = "sql")]
mod sql;
#[cfg(feature = "sql")]
use crate::engine::AuthorizedPointWire;
#[cfg(feature = "sql")]
pub(super) use sql::execute_sql_rpc;

#[cfg(feature = "sql")]
pub(super) const SQL_PATH: &str = "/cognivium.query.v1.SqlService/Execute";

pub(super) fn is_query_rpc(path: &str) -> bool {
    #[cfg(feature = "sql")]
    if path == SQL_PATH {
        return true;
    }
    path == "/cognivium.query.v1.QueryService/StreamPages"
}

const CONTENT_TYPE_GRPC: &str = "application/grpc+proto";
const FRAME_OWNER_BYTES: usize = 256;
const AUTHORITY_CONTENTION_RETRIES: u8 = 16;
const MAX_PAGE_WORKERS: usize = 16;

pub(super) fn page_worker_gate() -> Arc<tokio::sync::Semaphore> {
    // Reserve execution capacity for transport, other queries and maintenance.
    let parallelism = std::thread::available_parallelism()
        .map_or(1, |available| available.get().div_ceil(2))
        .min(MAX_PAGE_WORKERS);
    Arc::new(tokio::sync::Semaphore::new(parallelism))
}

fn authority_contention_retry(
    error: &Error,
    completed_retries: u8,
    deadline: Deadline,
) -> Option<Duration> {
    if completed_retries >= AUTHORITY_CONTENTION_RETRIES
        || !matches!(
            error,
            Error::Backpressure { code, .. }
                if matches!(
                    code.as_str(),
                    "OBJECT_POLICY_READ_BUSY"
                        | "OBJECT_LABEL_READ_BUSY"
                        | "OBJECT_SECURITY_HEALTH_BUSY"
                )
        )
    {
        return None;
    }
    let delay = Duration::from_millis(1_u64 << completed_retries.min(3));
    (deadline.remaining() > delay).then_some(delay)
}

fn terminal_error_class(error: &Error) -> &'static str {
    match error {
        Error::Io(_) => "io",
        Error::Serialization(_) => "serialization",
        Error::AlreadyOpen(_) => "already_open",
        Error::IncompatibleFormat(_) => "incompatible_format",
        Error::Corruption { .. } => "corruption",
        Error::InvalidInput(_) => "invalid_input",
        Error::NotFound => "not_found",
        Error::Conflict(_) => "conflict",
        Error::CodedConflict { .. } => "coded_conflict",
        Error::Backpressure { .. } => "backpressure",
        Error::RecoveryRequired { .. } => "recovery_required",
        Error::Unauthorized => "unauthorized",
        Error::Forbidden => "forbidden",
        Error::DeadlineExceeded => "deadline_exceeded",
    }
}

fn query_corruption_code(reason: &str) -> &'static str {
    match reason {
        "query projection exceeded its pre-admission upper bound" => "QUERY_PROJECTION_BOUND",
        "cloned query page rows exceeded their admitted upper bound" => "QUERY_PAGE_CLONE_BOUND",
        "governed result insert exceeds its shape" => "QUERY_RESULT_INSERT_SHAPE",
        "governed result replacement is outside rows" => "QUERY_RESULT_REPLACE_SHAPE",
        "governed result row vanished during replacement" => "QUERY_RESULT_ROW_MISSING",
        "governed result charge vanished during replacement" => "QUERY_RESULT_CHARGE_MISSING",
        "governed result row and charge lengths diverged" => "QUERY_RESULT_CHARGE_SHAPE",
        "query result collector received a duplicate logical identity" => {
            "QUERY_RESULT_DUPLICATE_ID"
        }
        "row collector received a count increment" => "QUERY_RESULT_COUNT_STATE",
        "row collector has no projection shape" => "QUERY_RESULT_PROJECTION_STATE",
        "count collector reached row projection materialization" => {
            "QUERY_RESULT_COUNT_MATERIALIZATION"
        }
        "query page offset exceeds the materialized result" => "QUERY_MATERIALIZED_PAGE_OFFSET",
        "governed query page offset exceeds the result" => "QUERY_PAGE_OFFSET",
        "authority Claim batch lost caller-order alignment" => "QUERY_AUTHORITY_CLAIM_ALIGNMENT",
        "authority Resource batch lost caller-order alignment" => {
            "QUERY_AUTHORITY_RESOURCE_ALIGNMENT"
        }
        "authority closure batch lost caller-order alignment" => "QUERY_AUTHORITY_CLOSURE_UNDERRUN",
        "authority closure batch exceeded caller-order alignment" => {
            "QUERY_AUTHORITY_CLOSURE_OVERRUN"
        }
        _ if reason.starts_with("query witness pre-verification:") => {
            "QUERY_WITNESS_PRE_VERIFICATION"
        }
        _ if reason.starts_with("query witness post-verification:") => {
            "QUERY_WITNESS_POST_VERIFICATION"
        }
        _ if reason
            == "query object label verification: trusted label authenticated node is invalid" =>
        {
            "QUERY_OBJECT_LABEL_NODE_INVALID"
        }
        _ if reason
            == "query object label verification: trusted label authenticated proof is invalid" =>
        {
            "QUERY_OBJECT_LABEL_PROOF_INVALID"
        }
        _ if reason
            == "query object label verification: trusted label authenticated proof exceeds its boundary" =>
        {
            "QUERY_OBJECT_LABEL_PROOF_BOUNDARY"
        }
        _ if reason
            == "query object label verification: trusted label authenticated node source is unavailable" =>
        {
            "QUERY_OBJECT_LABEL_SOURCE_UNAVAILABLE"
        }
        _ if reason
            == "query object label verification: trusted label authenticated node source is unsupported" =>
        {
            "QUERY_OBJECT_LABEL_SOURCE_UNSUPPORTED"
        }
        _ if reason.starts_with("query object label verification:") => {
            "QUERY_OBJECT_LABEL_VERIFICATION"
        }
        _ if reason.starts_with("query object policy evaluation:") => {
            "QUERY_OBJECT_POLICY_EVALUATION"
        }
        _ if reason.starts_with("query object authorization binding:") => {
            "QUERY_OBJECT_AUTHORIZATION_BINDING"
        }
        _ if reason.starts_with("query result memory contract failed:") => {
            "QUERY_RESULT_MEMORY_CONTRACT"
        }
        _ => "QUERY_CORRUPTION_UNCLASSIFIED",
    }
}

fn observe_terminal_failure(error: &Error, stage: &'static str) {
    let error_class = terminal_error_class(error);
    let status = Code::for_error(error) as u8;
    match error {
        Error::Backpressure { code, .. } => tracing::warn!(
            error_class,
            failure_stage = stage,
            grpc_status = status,
            error_code = code.as_str(),
            "governed gRPC stream terminated"
        ),
        Error::Corruption { reason, .. } => tracing::warn!(
            error_class,
            failure_stage = stage,
            grpc_status = status,
            error_code = query_corruption_code(reason),
            "governed gRPC stream terminated"
        ),
        _ => tracing::warn!(
            error_class,
            failure_stage = stage,
            grpc_status = status,
            "governed gRPC stream terminated"
        ),
    }
}

#[derive(Clone, PartialEq, Message)]
struct StreamPagesRequest {
    #[prost(bytes = "vec", tag = "1")]
    query_json: Vec<u8>,
    #[prost(uint32, tag = "2")]
    page_rows: u32,
    #[prost(enumeration = "Execution", tag = "3")]
    execution: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
enum Execution {
    Unspecified = 0,
    Materialized = 1,
    Streaming = 2,
    Auto = 3,
}

#[derive(Clone, Copy)]
pub(super) enum Code {
    Ok = 0,
    InvalidArgument = 3,
    DeadlineExceeded = 4,
    NotFound = 5,
    PermissionDenied = 7,
    ResourceExhausted = 8,
    FailedPrecondition = 9,
    Unimplemented = 12,
    Internal = 13,
    Unavailable = 14,
    Unauthenticated = 16,
}

impl Code {
    fn for_error(error: &Error) -> Self {
        match error {
            Error::Unauthorized => Self::Unauthenticated,
            Error::Forbidden => Self::PermissionDenied,
            Error::DeadlineExceeded => Self::DeadlineExceeded,
            Error::Backpressure { code, .. }
                if matches!(
                    code.as_str(),
                    "AUTHORIZATION_PROVIDER_UNAVAILABLE"
                        | "OBJECT_SECURITY_CONTROL_UNAVAILABLE"
                        | "OBJECT_POLICY_FLOOR_UNAVAILABLE"
                        | "QUERY_READINESS_UNAVAILABLE"
                ) =>
            {
                Self::Unavailable
            }
            Error::Backpressure { .. } => Self::ResourceExhausted,
            Error::RecoveryRequired { .. } => Self::Unavailable,
            Error::InvalidInput(_) | Error::Serialization(_) => Self::InvalidArgument,
            Error::CodedConflict { code, .. } if code == "QUERY_PAGE_REQUEST" => {
                Self::InvalidArgument
            }
            Error::NotFound => Self::NotFound,
            Error::Conflict(_) | Error::CodedConflict { .. } => Self::FailedPrecondition,
            _ => Self::Internal,
        }
    }
}

#[derive(Clone, Copy)]
struct Failure {
    status: Code,
    resource_code: Option<&'static str>,
}

impl Failure {
    const fn simple(status: Code) -> Self {
        Self {
            status,
            resource_code: None,
        }
    }

    fn from_error(error: &Error) -> Self {
        let status = Code::for_error(error);
        let resource_code = if matches!(status, Code::ResourceExhausted) {
            match error {
                Error::Backpressure { code, .. } => match code.as_str() {
                    "QUERY_RESULT_MEMORY" => Some("QUERY_RESULT_MEMORY"),
                    "QUERY_WIRE_MEMORY" => Some("QUERY_WIRE_MEMORY"),
                    "QUERY_GRPC_FRAME_MEMORY" => Some("QUERY_GRPC_FRAME_MEMORY"),
                    "SECURITY_QUERY_BUDGET" => Some("SECURITY_QUERY_BUDGET"),
                    "SECURITY_QUERY_ROWS" => Some("SECURITY_QUERY_ROWS"),
                    "QUERY_PAGE_CAPACITY" => Some("QUERY_PAGE_CAPACITY"),
                    "ORDERED_IDENTITY_STALE" => Some("ORDERED_IDENTITY_STALE"),
                    "OBJECT_POLICY_READ_BUSY" => Some("OBJECT_POLICY_READ_BUSY"),
                    "OBJECT_LABEL_READ_BUSY" => Some("OBJECT_LABEL_READ_BUSY"),
                    "OBJECT_SECURITY_HEALTH_BUSY" => Some("OBJECT_SECURITY_HEALTH_BUSY"),
                    _ => None,
                },
                _ => None,
            }
        } else {
            None
        };
        Self {
            status,
            resource_code,
        }
    }
}

fn grpc_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(CONTENT_TYPE_GRPC));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers
}

fn trailers(failure: Failure) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        "grpc-status",
        HeaderValue::from_static(match failure.status {
            Code::Ok => "0",
            Code::InvalidArgument => "3",
            Code::DeadlineExceeded => "4",
            Code::NotFound => "5",
            Code::PermissionDenied => "7",
            Code::ResourceExhausted => "8",
            Code::FailedPrecondition => "9",
            Code::Unimplemented => "12",
            Code::Internal => "13",
            Code::Unavailable => "14",
            Code::Unauthenticated => "16",
        }),
    );
    if let Some(code) = failure.resource_code {
        headers.insert("grpc-message", HeaderValue::from_static(code));
    }
    headers
}

pub(super) fn reject(code: Code) -> Response {
    reject_failure(Failure::simple(code))
}

fn reject_failure(failure: Failure) -> Response {
    let mut response = Response::new(Body::empty());
    *response.headers_mut() = grpc_headers();
    response.headers_mut().extend(trailers(failure));
    response
}

trait Wire: Send + Sync + Unpin + 'static {
    fn verify(&self, db: &Database) -> crate::Result<()>;
    fn encoded(&self) -> &[u8];
    fn has_continuation(&self) -> bool {
        false
    }
    fn rollback(&self, _db: &Database) {}
}

impl Wire for crate::engine::AuthorizedQueryPageWire {
    fn verify(&self, db: &Database) -> crate::Result<()> {
        self.verify(db)
    }
    fn encoded(&self) -> &[u8] {
        self.encoded()
    }
    fn has_continuation(&self) -> bool {
        self.continuation().is_some()
    }
    fn rollback(&self, db: &Database) {
        self.rollback(db);
    }
}

#[cfg(feature = "sql")]
impl Wire for crate::engine::SqlWire {
    fn verify(&self, db: &Database) -> crate::Result<()> {
        AuthorizedPointWire::verify(self, db)
    }
    fn encoded(&self) -> &[u8] {
        AuthorizedPointWire::encoded(self)
    }
}

struct FrameOwner<W: Wire> {
    db: Arc<Database>,
    readiness: Option<Arc<AtomicBool>>,
    wire: W,
    bytes: Vec<u8>,
    deadline: Deadline,
    _reservation: MemoryReservation,
}

impl<W: Wire> FrameOwner<W> {
    fn verify(&self) -> crate::Result<()> {
        query_body::check_readiness(self.readiness.as_ref())?;
        self.wire.verify(&self.db)?;
        query_body::check_readiness(self.readiness.as_ref())
    }
}

impl<W: Wire> AsRef<[u8]> for FrameOwner<W> {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

struct PendingFrame<W: Wire = crate::engine::AuthorizedQueryPageWire>(Option<FrameOwner<W>>);
impl<W: Wire> Drop for PendingFrame<W> {
    fn drop(&mut self) {
        if let Some(owner) = &self.0 {
            owner.wire.rollback(&owner.db);
        }
    }
}

struct GrpcBody<W: Wire> {
    frames: mpsc::Receiver<Result<PendingFrame<W>, Failure>>,
    verification_retry: Option<FrameVerificationRetry<W>>,
    done: bool,
}

struct FrameVerificationRetry<W: Wire> {
    owner: FrameOwner<W>,
    completed_retries: u8,
    delay: Pin<Box<tokio::time::Sleep>>,
}

impl<W: Wire> HttpBody for GrpcBody<W> {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if self.done {
            return Poll::Ready(None);
        }
        let (owner, completed_retries) = if let Some(mut retry) = self.verification_retry.take() {
            if retry.delay.as_mut().poll(cx).is_pending() {
                self.verification_retry = Some(retry);
                return Poll::Pending;
            }
            (retry.owner, retry.completed_retries)
        } else {
            match self.frames.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(mut pending))) => {
                    (pending.0.take().expect("pending gRPC frame has owner"), 0)
                }
                Poll::Ready(Some(Err(status))) => return self.finish(status),
                Poll::Ready(None) => return self.finish(Failure::simple(Code::Internal)),
            }
        };
        match owner.verify() {
            Ok(()) => {
                owner.db.record_query_egress_handoff(
                    owner.wire.encoded().len(),
                    owner.wire.has_continuation(),
                );
                Poll::Ready(Some(Ok(Frame::data(Bytes::from_owner(owner)))))
            }
            Err(error) => {
                if let Some(duration) =
                    authority_contention_retry(&error, completed_retries, owner.deadline)
                {
                    let mut delay = Box::pin(tokio::time::sleep(duration));
                    let _ = delay.as_mut().poll(cx);
                    self.verification_retry = Some(FrameVerificationRetry {
                        owner,
                        completed_retries: completed_retries.saturating_add(1),
                        delay,
                    });
                    Poll::Pending
                } else {
                    observe_terminal_failure(&error, "egress_verification");
                    owner.wire.rollback(&owner.db);
                    self.finish(Failure::from_error(&error))
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.done
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::default()
    }
}

impl<W: Wire> GrpcBody<W> {
    fn finish(
        mut self: Pin<&mut Self>,
        status: Failure,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.done = true;
        self.frames.close();
        while let Ok(frame) = self.frames.try_recv() {
            drop(frame);
        }
        Poll::Ready(Some(Ok(Frame::trailers(trailers(status)))))
    }
}

fn stream_response<W: Wire>(
    receiver: mpsc::Receiver<Result<PendingFrame<W>, Failure>>,
) -> Response {
    let mut response = Response::new(Body::new(GrpcBody {
        frames: receiver,
        verification_retry: None,
        done: false,
    }));
    *response.headers_mut() = grpc_headers();
    response
}

fn timeout(headers: &HeaderMap) -> Result<Option<Duration>, Code> {
    let mut values = headers.get_all("grpc-timeout").iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(Code::InvalidArgument);
    }
    let value = value.to_str().map_err(|_| Code::InvalidArgument)?;
    let (digits, unit) = value.split_at(value.len().checked_sub(1).ok_or(Code::InvalidArgument)?);
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Code::InvalidArgument);
    }
    let n: u64 = digits.parse().map_err(|_| Code::InvalidArgument)?;
    let duration = match unit {
        "H" => Duration::from_secs(n.saturating_mul(3600)),
        "M" => Duration::from_secs(n.saturating_mul(60)),
        "S" => Duration::from_secs(n),
        "m" => Duration::from_millis(n),
        "u" => Duration::from_micros(n),
        "n" => Duration::from_nanos(n),
        _ => return Err(Code::InvalidArgument),
    };
    Ok(Some(duration))
}

fn validate_frame(bytes: &[u8]) -> Result<(), Code> {
    if bytes.len() < 5 || bytes[0] != 0 {
        return Err(Code::InvalidArgument);
    }
    let size =
        u32::from_be_bytes(bytes[1..5].try_into().map_err(|_| Code::InvalidArgument)?) as usize;
    if size != bytes.len() - 5 {
        return Err(Code::InvalidArgument);
    }
    Ok(())
}

fn decode_request(bytes: &[u8]) -> Result<QueryPageRequest, Code> {
    validate_frame(bytes)?;
    let message = StreamPagesRequest::decode(&bytes[5..]).map_err(|_| Code::InvalidArgument)?;
    let query = serde_json::from_slice(&message.query_json).map_err(|_| Code::InvalidArgument)?;
    let execution =
        match Execution::try_from(message.execution).map_err(|_| Code::InvalidArgument)? {
            Execution::Unspecified => return Err(Code::InvalidArgument),
            Execution::Materialized => QueryPageExecution::Materialized,
            Execution::Streaming => QueryPageExecution::Streaming,
            Execution::Auto => QueryPageExecution::Auto,
        };
    Ok(QueryPageRequest {
        query: Some(query),
        continuation: None,
        page_rows: (message.page_rows != 0).then_some(message.page_rows as usize),
        execution: Some(execution),
    })
}

fn push_varint(mut n: usize, bytes: &mut Vec<u8>) {
    while n >= 128 {
        bytes.push((n as u8) | 0x80);
        n >>= 7;
    }
    bytes.push(n as u8);
}

fn build_frame<W: Wire>(
    db: Arc<Database>,
    readiness: Option<Arc<AtomicBool>>,
    wire: W,
    deadline: Deadline,
) -> crate::Result<PendingFrame<W>> {
    let encoded = (|| -> crate::Result<(Vec<u8>, MemoryReservation)> {
        let json_len = wire.encoded().len();
        let varint_len = ((usize::BITS - json_len.max(1).leading_zeros()) as usize).div_ceil(7);
        let payload_len = json_len
            .checked_add(varint_len + 1)
            .ok_or(Error::Forbidden)?;
        let grpc_len = u32::try_from(payload_len).map_err(|_| Error::Forbidden)?;
        let frame_len = payload_len.checked_add(5).ok_or(Error::Forbidden)?;
        let upper = frame_len
            .checked_mul(2)
            .and_then(|n| n.checked_add(FRAME_OWNER_BYTES))
            .ok_or(Error::Forbidden)?;
        let mut reservation = db.reserve_query_grpc_frame(upper)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(frame_len)
            .map_err(|_| Error::Backpressure {
                code: "QUERY_GRPC_FRAME_MEMORY".into(),
                message: "query frame memory unavailable".into(),
            })?;
        if bytes.capacity() > upper - FRAME_OWNER_BYTES {
            return Err(Error::Forbidden);
        }
        bytes.push(0);
        bytes.extend_from_slice(&grpc_len.to_be_bytes());
        bytes.push(0x0a);
        push_varint(json_len, &mut bytes);
        bytes.extend_from_slice(wire.encoded());
        if bytes.len() != frame_len {
            return Err(Error::Forbidden);
        }
        reservation
            .shrink(upper - bytes.capacity() - FRAME_OWNER_BYTES)
            .map_err(|_| Error::Forbidden)?;
        Ok((bytes, reservation))
    })();
    match encoded {
        Ok((bytes, reservation)) => Ok(PendingFrame(Some(FrameOwner {
            db,
            readiness,
            wire,
            bytes,
            deadline,
            _reservation: reservation,
        }))),
        Err(error) => {
            wire.rollback(&db);
            Err(error)
        }
    }
}

struct StreamAuthority {
    credential: Zeroizing<Vec<u8>>,
    _identity_owner: MemoryReservation,
    context: RequestSecurityContext,
    session: Option<TransportSession>,
    deadline: Deadline,
    principal: Option<crate::SecurityQueryPrincipal>,
}

pub(super) struct GrpcQueryPageExecute(QueryPageExecute);

impl FromRequestParts<AppState> for GrpcQueryPageExecute {
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        QueryPageExecute::from_request_parts(parts, state)
            .await
            .map(Self)
            .map_err(|error| reject_failure(Failure::from_error(error.source_error())))
    }
}

struct StreamSession {
    db: Arc<Database>,
    latest: Option<String>,
    predecessor: Option<String>,
}

impl Drop for StreamSession {
    fn drop(&mut self) {
        if let Some(token) = &self.latest {
            self.db.cancel_query_page_session(token);
        }
        if let Some(token) = &self.predecessor {
            self.db.cancel_query_page_session(token);
        }
    }
}

struct PageProduction {
    state: AppState,
    authority: StreamAuthority,
    page: QueryPageRequest,
}

impl PageProduction {
    fn produce(&mut self) -> Result<(PendingFrame, Option<String>), (Error, &'static str)> {
        let state = &self.state;
        let authority = &mut self.authority;
        let page = &self.page;
        let mut failure_stage = "readiness";
        let result = (|| -> crate::Result<(PendingFrame, Option<String>)> {
            query_body::check_readiness(state.readiness.as_ref())?;
            failure_stage = "authorization";
            let principal = if let Some(principal) = authority.principal.take() {
                principal
            } else {
                let transport = match &state.transport {
                    Some(controller) => Some(DataQueryTransport::new(
                        controller.clone(),
                        authority.session.clone().ok_or(Error::Forbidden)?,
                    )),
                    None => None,
                };
                match transport {
                    Some(transport) => authorize_data_query_with_transport(
                        &state.db,
                        state.authorizer.clone(),
                        &authority.credential,
                        authority.context.clone(),
                        authority.deadline,
                        transport,
                    )?,
                    None => authorize_data_query(
                        &state.db,
                        state.authorizer.clone(),
                        &authority.credential,
                        authority.context.clone(),
                        authority.deadline,
                    )?,
                }
            };
            failure_stage = "security_context";
            let control = state.object_security.as_ref().ok_or(Error::Forbidden)?;
            let context = state.db.security_query_context_with_control(
                principal,
                control.clone(),
                page.query.as_ref().map_or_else(
                    || crate::SecurityQueryOptions::bounded(authority.deadline),
                    |query| {
                        crate::SecurityQueryOptions::bounded_query(
                            authority.deadline,
                            query.max_rows,
                        )
                    },
                ),
            )?;
            failure_stage = "query_page";
            let result = state.db.query_page_with_security_context(context, page)?;
            failure_stage = "query_wire";
            let wire = state.db.encode_authorized_query_page(result)?;
            let next = wire.continuation().map(str::to_owned);
            failure_stage = "grpc_frame";
            let frame = build_frame(
                state.db.clone(),
                state.readiness.clone(),
                wire,
                authority.deadline,
            )?;
            Ok((frame, next))
        })();
        result.map_err(|error| (error, failure_stage))
    }
}

async fn run_pages(
    state: AppState,
    authority: StreamAuthority,
    page: QueryPageRequest,
    sender: mpsc::Sender<Result<PendingFrame, Failure>>,
) {
    let mut completed_retries = 0;
    let mut session = StreamSession {
        db: state.db.clone(),
        latest: None,
        predecessor: None,
    };
    let mut production = PageProduction {
        state,
        authority,
        page,
    };
    loop {
        // Obtain transport capacity before scheduling synchronous page work.
        let Ok(permit) = sender.reserve().await else {
            return;
        };
        let remaining = production.authority.deadline.remaining();
        if remaining.is_zero() {
            permit.send(Err(Failure::simple(Code::DeadlineExceeded)));
            return;
        }
        let worker = tokio::select! {
            _ = sender.closed() => return,
            admission = tokio::time::timeout(
                remaining,
                production.state.grpc_page_workers.clone().acquire_owned(),
            ) => match admission {
                Ok(Ok(worker)) => worker,
                Ok(Err(_)) => {
                    permit.send(Err(Failure::simple(Code::Unavailable)));
                    return;
                }
                Err(_) => {
                    permit.send(Err(Failure::simple(Code::DeadlineExceeded)));
                    return;
                }
            },
        };
        let Ok((returned, result, worker)) = tokio::task::spawn_blocking(move || {
            let result = production.produce();
            (production, result, worker)
        })
        .await
        else {
            permit.send(Err(Failure::simple(Code::Internal)));
            return;
        };
        drop(worker);
        production = returned;

        let (frame, next) = match result {
            Ok(value) => value,
            Err((error, failure_stage)) => {
                if let Some(delay) = authority_contention_retry(
                    &error,
                    completed_retries,
                    production.authority.deadline,
                ) {
                    completed_retries = completed_retries.saturating_add(1);
                    drop(permit);
                    tokio::time::sleep(delay).await;
                    continue;
                }
                observe_terminal_failure(&error, failure_stage);
                permit.send(Err(Failure::from_error(&error)));
                return;
            }
        };
        completed_retries = 0;
        if let Some(token) = &next {
            session.predecessor = session.latest.replace(token.clone());
        }
        permit.send(Ok(frame));
        let Some(token) = next else {
            let _ = sender.send(Err(Failure::simple(Code::Ok))).await;
            return;
        };
        production.page = QueryPageRequest {
            query: None,
            continuation: Some(token),
            page_rows: None,
            execution: None,
        };
    }
}

fn transport(parts: &axum::http::request::Parts) -> Result<Option<Duration>, Code> {
    if parts.version != Version::HTTP_2 {
        return Err(Code::Unimplemented);
    }
    let content_type_ok = parts
        .headers
        .get(CONTENT_TYPE)
        .is_some_and(|value| value == "application/grpc" || value == CONTENT_TYPE_GRPC);
    if !content_type_ok
        || parts
            .headers
            .get("grpc-encoding")
            .is_some_and(|v| v != "identity")
    {
        return Err(Code::Unimplemented);
    }
    timeout(&parts.headers)
}

pub(super) async fn stream_pages(
    State(state): State<AppState>,
    auth: GrpcQueryPageExecute,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let timeout = match transport(&parts) {
        Ok(timeout) => timeout,
        Err(code) => return reject(code),
    };
    let (authorization, mut deadline, _) = auth.0.into_authorization();
    let authorization::PointAuthorization::Secured(principal) = authorization else {
        return reject(Code::FailedPrecondition);
    };
    if state.object_security.is_none() {
        return reject(Code::FailedPrecondition);
    }
    if let Some(timeout) = timeout {
        deadline = deadline.min(Deadline::after(timeout));
    }
    let context = match RequestSecurityContext::from_headers(Action::QueryExecute, &parts.headers) {
        Ok(value) => value,
        Err(_) => return reject(Code::InvalidArgument),
    };
    let bearer = match authorization::bearer(&parts.headers, "authorization") {
        Ok(value) => value,
        Err(_) => return reject(Code::Unauthenticated),
    };
    let identity_owner = match state.db.retain_query_identity() {
        Ok(value) => value,
        Err(error) => return reject_failure(Failure::from_error(&error)),
    };
    let mut credential = Vec::new();
    if credential.try_reserve_exact(bearer.len()).is_err() {
        return reject(Code::ResourceExhausted);
    }
    credential.extend_from_slice(bearer);
    let credential = Zeroizing::new(credential);
    let session = parts.extensions.get::<TransportSession>().cloned();
    if state.transport.is_some() && session.is_none() {
        return reject(Code::Unavailable);
    }
    if deadline.remaining().is_zero() {
        return reject(Code::DeadlineExceeded);
    }
    let body = match tokio::time::timeout(
        deadline.remaining(),
        axum::body::to_bytes(body, state.max_body_bytes),
    )
    .await
    {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => return reject(Code::ResourceExhausted),
        Err(_) => return reject(Code::DeadlineExceeded),
    };
    let page = match decode_request(&body) {
        Ok(value) => value,
        Err(code) => return reject(code),
    };
    let authority = StreamAuthority {
        credential,
        _identity_owner: identity_owner,
        context,
        session,
        deadline,
        principal: Some(principal),
    };
    let (sender, receiver) = mpsc::channel(1);
    tokio::spawn(run_pages(state, authority, page, sender));
    stream_response(receiver)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grpc_trailers_never_reflect_unlisted_or_security_error_text() {
        let unlisted = Error::Backpressure {
            code: "QUERY_WIRE_MEMORY\r\nx-secret".into(),
            message: "bearer-secret".into(),
        };
        let unlisted_trailers = trailers(Failure::from_error(&unlisted));
        assert_eq!(unlisted_trailers["grpc-status"], "8");
        assert!(unlisted_trailers.get("grpc-message").is_none());
        let security = Error::Backpressure {
            code: "OBJECT_POLICY_FLOOR_UNAVAILABLE".into(),
            message: "policy-secret".into(),
        };
        let security_trailers = trailers(Failure::from_error(&security));
        assert_eq!(security_trailers["grpc-status"], "14");
        assert!(security_trailers.get("grpc-message").is_none());
        let busy = Error::Backpressure {
            code: "OBJECT_POLICY_READ_BUSY".into(),
            message: "policy state is busy".into(),
        };
        let busy_trailers = trailers(Failure::from_error(&busy));
        assert_eq!(busy_trailers["grpc-status"], "8");
        assert_eq!(busy_trailers["grpc-message"], "OBJECT_POLICY_READ_BUSY");
        let label_busy = Error::Backpressure {
            code: "OBJECT_LABEL_READ_BUSY".into(),
            message: "label state is busy".into(),
        };
        let label_trailers = trailers(Failure::from_error(&label_busy));
        assert_eq!(label_trailers["grpc-status"], "8");
        assert_eq!(label_trailers["grpc-message"], "OBJECT_LABEL_READ_BUSY");
        let health_busy = Error::Backpressure {
            code: "OBJECT_SECURITY_HEALTH_BUSY".into(),
            message: "health account is busy".into(),
        };
        let health_trailers = trailers(Failure::from_error(&health_busy));
        assert_eq!(health_trailers["grpc-status"], "8");
        assert_eq!(
            health_trailers["grpc-message"],
            "OBJECT_SECURITY_HEALTH_BUSY"
        );
        let health_scope = Error::Backpressure {
            code: "OBJECT_SECURITY_HEALTH_SCOPE".into(),
            message: "not exposed".into(),
        };
        let scope_trailers = trailers(Failure::from_error(&health_scope));
        assert_eq!(scope_trailers["grpc-status"], "8");
        assert!(scope_trailers.get("grpc-message").is_none());
    }

    #[test]
    fn authority_contention_retry_is_exact_deadline_bound_and_finite() {
        let deadline = Deadline::after(Duration::from_secs(1));
        for code in [
            "OBJECT_POLICY_READ_BUSY",
            "OBJECT_LABEL_READ_BUSY",
            "OBJECT_SECURITY_HEALTH_BUSY",
        ] {
            let error = Error::Backpressure {
                code: code.into(),
                message: "not exposed".into(),
            };
            let delays: Vec<_> = (0..AUTHORITY_CONTENTION_RETRIES)
                .map(|attempt| {
                    authority_contention_retry(&error, attempt, deadline)
                        .expect("read contention remains retryable")
                })
                .collect();
            assert_eq!(delays[0], Duration::from_millis(1));
            assert_eq!(delays[1], Duration::from_millis(2));
            assert_eq!(delays[2], Duration::from_millis(4));
            assert!(
                delays[3..]
                    .iter()
                    .all(|delay| *delay == Duration::from_millis(8))
            );
            assert_eq!(delays.iter().sum::<Duration>(), Duration::from_millis(111));
            assert!(
                authority_contention_retry(&error, AUTHORITY_CONTENTION_RETRIES, deadline)
                    .is_none()
            );
        }
        for code in ["QUERY_RESULT_MEMORY", "OBJECT_SECURITY_HEALTH_SCOPE"] {
            let unrelated = Error::Backpressure {
                code: code.into(),
                message: "not retryable".into(),
            };
            assert!(authority_contention_retry(&unrelated, 0, deadline).is_none());
        }
        let expired = Deadline::after(Duration::ZERO);
        let busy = Error::Backpressure {
            code: "OBJECT_POLICY_READ_BUSY".into(),
            message: "not exposed".into(),
        };
        assert!(authority_contention_retry(&busy, 0, expired).is_none());
    }

    #[test]
    fn terminal_observation_is_low_cardinality() {
        assert_eq!(
            terminal_error_class(&Error::Corruption {
                offset: 7,
                reason: "secret path and row".into(),
            }),
            "corruption"
        );
        assert_eq!(
            terminal_error_class(&Error::Io(std::io::Error::other("secret path"))),
            "io"
        );
        assert_eq!(
            query_corruption_code("query projection exceeded its pre-admission upper bound"),
            "QUERY_PROJECTION_BOUND"
        );
        assert_eq!(
            query_corruption_code("authority Resource batch lost caller-order alignment"),
            "QUERY_AUTHORITY_RESOURCE_ALIGNMENT"
        );
        assert_eq!(
            query_corruption_code("authority closure batch exceeded caller-order alignment"),
            "QUERY_AUTHORITY_CLOSURE_OVERRUN"
        );
        assert_eq!(
            query_corruption_code(
                "query object label verification: trusted label authenticated node source is unavailable"
            ),
            "QUERY_OBJECT_LABEL_SOURCE_UNAVAILABLE"
        );
        assert_eq!(
            query_corruption_code("query object label verification: secret path and row"),
            "QUERY_OBJECT_LABEL_VERIFICATION"
        );
        assert_eq!(
            query_corruption_code("secret path and row"),
            "QUERY_CORRUPTION_UNCLASSIFIED"
        );
    }
}
