use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use h2::RecvStream;
use h2::client::SendRequest;
use http::header::{AUTHORIZATION, CONTENT_TYPE, TE, USER_AGENT};
use http::{HeaderMap, HeaderValue, Request, Response, StatusCode, Uri, Version};
use serde_json::Value;
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};
use tokio_rustls::TlsConnector;

use crate::grpc_codec::{
    GrpcFrameDecoder, MAXIMUM_HEADER_FIELDS, MAXIMUM_HEADER_VALUE_BYTES, PreparedGrpcStream,
    STREAM_WINDOW_BYTES, StreamLimits, decode_page_message, grpc_timeout, prepare_stream, protocol,
};
use crate::{
    ClientConfig, ClientError, GrpcClientOptions, GrpcQueryPage, GrpcServerError, GrpcStatus,
    GrpcStreamOptions, PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER, TransportFailure,
};

const MAXIMUM_HEADER_NAME_BYTES: usize = 64;

pub struct GrpcQueryClient {
    config: ClientConfig,
    options: GrpcClientOptions,
    sender: SendRequest<Bytes>,
    uri: Uri,
    shared: Arc<ClientShared>,
}

impl fmt::Debug for GrpcQueryClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GrpcQueryClient")
            .field("base_url", &self.config.base_url)
            .field("closed", &lock(&self.shared.state).closed)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelReason {
    None,
    Stream,
    Client,
    Connection,
}

struct ActiveStream {
    cancel: watch::Sender<CancelReason>,
    abort: Option<tokio::task::AbortHandle>,
}

#[derive(Debug, Clone, Copy)]
enum CloseOutcome {
    Success,
    Timeout,
}

enum CloseAction {
    Complete(CloseOutcome),
    Owner(Vec<watch::Sender<CancelReason>>),
    Wait,
}

struct ClientState {
    closed: bool,
    closing: bool,
    connection_failed: bool,
    close_outcome: Option<CloseOutcome>,
    next_stream_id: u64,
    active: BTreeMap<u64, ActiveStream>,
    driver: Option<JoinHandle<()>>,
}

struct ClientShared {
    state: Mutex<ClientState>,
    changed: Notify,
}

impl ClientShared {
    fn new() -> Self {
        Self {
            state: Mutex::new(ClientState {
                closed: false,
                closing: false,
                connection_failed: false,
                close_outcome: None,
                next_stream_id: 1,
                active: BTreeMap::new(),
                driver: None,
            }),
            changed: Notify::new(),
        }
    }

    fn register(
        &self,
        maximum_streams: usize,
        cancel: watch::Sender<CancelReason>,
    ) -> Result<u64, ClientError> {
        let mut state = lock(&self.state);
        if state.closed {
            return Err(transport("gRPC client is closed"));
        }
        if state.connection_failed {
            return Err(transport("gRPC HTTP/2 session is unavailable"));
        }
        if state.active.len() >= maximum_streams {
            return Err(ClientError::request(
                "gRPC client concurrent stream limit reached",
            ));
        }
        let id = state.next_stream_id;
        state.next_stream_id = state.next_stream_id.checked_add(1).unwrap_or(1);
        state.active.insert(
            id,
            ActiveStream {
                cancel,
                abort: None,
            },
        );
        Ok(id)
    }

    fn attach_abort(&self, id: u64, abort: tokio::task::AbortHandle) {
        if let Some(active) = lock(&self.state).active.get_mut(&id) {
            active.abort = Some(abort);
        } else {
            abort.abort();
        }
    }

    fn release(&self, id: u64) {
        if lock(&self.state).active.remove(&id).is_some() {
            self.changed.notify_waiters();
        }
    }

    fn connection_finished(&self) {
        let cancellations = {
            let mut state = lock(&self.state);
            if state.closing || state.closed {
                return;
            }
            state.connection_failed = true;
            state
                .active
                .values()
                .map(|active| active.cancel.clone())
                .collect::<Vec<_>>()
        };
        for cancel in cancellations {
            set_cancel(&cancel, CancelReason::Connection);
        }
        self.changed.notify_waiters();
    }

    fn begin_close(&self) -> CloseAction {
        let mut state = lock(&self.state);
        if let Some(outcome) = state.close_outcome {
            return CloseAction::Complete(outcome);
        }
        if state.closing {
            return CloseAction::Wait;
        }
        state.closing = true;
        state.closed = true;
        CloseAction::Owner(
            state
                .active
                .values()
                .map(|active| active.cancel.clone())
                .collect(),
        )
    }
}

struct ActiveGuard {
    shared: Arc<ClientShared>,
    id: u64,
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.shared.release(self.id);
    }
}

pub struct GrpcPageStream {
    pages: mpsc::Receiver<GrpcQueryPage>,
    terminal: Option<oneshot::Receiver<Result<(), ClientError>>>,
    cancel: watch::Sender<CancelReason>,
    worker: Option<JoinHandle<()>>,
    close_timeout: std::time::Duration,
    finished: bool,
}

impl fmt::Debug for GrpcPageStream {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GrpcPageStream")
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

impl GrpcPageStream {
    pub async fn next_page(&mut self) -> Result<Option<GrpcQueryPage>, ClientError> {
        if self.finished {
            return Ok(None);
        }
        match *self.cancel.borrow() {
            CancelReason::Client => {
                self.finished = true;
                return Err(ClientError::Cancelled);
            }
            CancelReason::Connection => {
                self.finished = true;
                return Err(transport("gRPC HTTP/2 session is unavailable"));
            }
            CancelReason::None | CancelReason::Stream => {}
        }
        if let Some(page) = self.pages.recv().await {
            return Ok(Some(page));
        }
        self.finished = true;
        let terminal = self
            .terminal
            .take()
            .ok_or_else(|| transport("gRPC stream terminated without an ownership result"))?;
        match terminal.await {
            Ok(result) => result.map(|()| None),
            Err(_) => match *self.cancel.borrow() {
                CancelReason::Client | CancelReason::Stream => Err(ClientError::Cancelled),
                CancelReason::Connection => Err(transport("gRPC HTTP/2 session is unavailable")),
                CancelReason::None => Err(transport("gRPC stream ownership task terminated")),
            },
        }
    }

    pub async fn close(&mut self) -> Result<(), ClientError> {
        if self.finished && self.worker.is_none() {
            return Ok(());
        }
        self.finished = true;
        set_cancel(&self.cancel, CancelReason::Stream);
        self.pages.close();
        if let Some(mut worker) = self.worker.take() {
            let deadline = Instant::now() + self.close_timeout;
            if timeout_at(deadline, &mut worker).await.is_err() {
                worker.abort();
                let _ = worker.await;
                return Err(ClientError::DeadlineExceeded);
            }
        }
        Ok(())
    }
}

impl Drop for GrpcPageStream {
    fn drop(&mut self) {
        set_cancel(&self.cancel, CancelReason::Stream);
    }
}

impl GrpcQueryClient {
    pub async fn connect(
        config: ClientConfig,
        options: GrpcClientOptions,
    ) -> Result<Self, ClientError> {
        options.validate()?;
        if config.base_url.scheme() != "https" {
            return Err(ClientError::configuration("production gRPC requires HTTPS"));
        }
        let tls = config.tls.grpc().ok_or_else(|| {
            ClientError::configuration(
                "production gRPC requires CA, mutual TLS identity and server name",
            )
        })?;
        if !tls.has_roots || !tls.has_identity {
            return Err(ClientError::configuration(
                "production gRPC requires CA, mutual TLS identity and server name",
            ));
        }
        let host = config
            .base_url
            .host_str()
            .ok_or_else(|| ClientError::configuration("base URL must include a host"))?
            .to_owned();
        let port = config.base_url.port_or_known_default().ok_or_else(|| {
            ClientError::configuration("gRPC HTTPS origin must include a valid port")
        })?;
        let deadline = Instant::now() + config.connect_timeout;
        let tcp = timeout_at(deadline, TcpStream::connect((host.as_str(), port)))
            .await
            .map_err(|_| timeout("gRPC TCP connection deadline expired"))?
            .map_err(|_| transport_connect("gRPC TCP connection failed"))?;
        tcp.set_nodelay(true)
            .map_err(|_| transport_connect("gRPC TCP configuration failed"))?;
        let connector = TlsConnector::from(tls.config.clone());
        let tls_stream = timeout_at(deadline, connector.connect(tls.server_name.clone(), tcp))
            .await
            .map_err(|_| timeout("gRPC TLS handshake deadline expired"))?
            .map_err(|_| transport_connect("gRPC TLS handshake failed"))?;
        if tls_stream.get_ref().1.alpn_protocol() != Some(b"h2") {
            return Err(transport_connect("gRPC TLS did not negotiate HTTP/2"));
        }
        let connection_window = STREAM_WINDOW_BYTES
            .checked_mul(options.max_concurrent_streams() as u32)
            .ok_or_else(|| ClientError::configuration("gRPC connection window overflow"))?;
        let mut builder = h2::client::Builder::new();
        builder
            .enable_push(false)
            .initial_window_size(STREAM_WINDOW_BYTES)
            .initial_connection_window_size(connection_window)
            .max_header_list_size(
                u32::try_from(MAXIMUM_HEADER_FIELDS * MAXIMUM_HEADER_VALUE_BYTES)
                    .expect("header boundary fits u32"),
            )
            .max_concurrent_reset_streams(options.max_concurrent_streams())
            .max_send_buffer_size(config.max_request_bytes.saturating_add(64));
        let (sender, connection) = timeout_at(deadline, builder.handshake(tls_stream))
            .await
            .map_err(|_| timeout("gRPC HTTP/2 handshake deadline expired"))?
            .map_err(|_| transport_connect("gRPC HTTP/2 handshake failed"))?;
        let uri = config
            .base_url
            .join(crate::grpc_codec::GRPC_METHOD.trim_start_matches('/'))
            .map_err(|_| ClientError::configuration("gRPC method URL is invalid"))?
            .as_str()
            .parse::<Uri>()
            .map_err(|_| ClientError::configuration("gRPC method URI is invalid"))?;
        let shared = Arc::new(ClientShared::new());
        let driver_shared = shared.clone();
        let driver = tokio::spawn(async move {
            let _ = connection.await;
            driver_shared.connection_finished();
        });
        lock(&shared.state).driver = Some(driver);
        Ok(Self {
            config,
            options,
            sender,
            uri,
            shared,
        })
    }

    pub async fn stream_pages(
        &self,
        query: &Value,
        options: GrpcStreamOptions,
    ) -> Result<GrpcPageStream, ClientError> {
        let prepared = prepare_stream(&self.config, query, options)?;
        let deadline = Instant::now() + prepared.timeout;
        let (cancel, mut cancellation) = watch::channel(CancelReason::None);
        let id = self
            .shared
            .register(self.options.max_concurrent_streams(), cancel.clone())?;
        let guard = ActiveGuard {
            shared: self.shared.clone(),
            id,
        };
        let response = match self
            .start_stream(&prepared, deadline, &mut cancellation)
            .await
        {
            Ok(response) => response,
            Err(error) => {
                drop(guard);
                return Err(error);
            }
        };
        let (parts, body) = response.into_parts();
        if let Some(status) = validate_initial(&parts)? {
            drop(guard);
            return Err(if status == 0 {
                protocol("gRPC trailers-only success omitted a complete page")
            } else {
                status_error(status, resource_code(&parts.headers))
            });
        }
        let (pages_tx, pages) = mpsc::channel(1);
        let (terminal_tx, terminal) = oneshot::channel();
        let close_timeout = self.options.close_timeout();
        let worker = tokio::spawn(async move {
            let result = consume_stream(body, prepared, cancellation, deadline, pages_tx).await;
            let _ = terminal_tx.send(result);
            drop(guard);
        });
        self.shared.attach_abort(id, worker.abort_handle());
        Ok(GrpcPageStream {
            pages,
            terminal: Some(terminal),
            cancel,
            worker: Some(worker),
            close_timeout,
            finished: false,
        })
    }

    async fn start_stream(
        &self,
        prepared: &PreparedGrpcStream,
        deadline: Instant,
        cancellation: &mut watch::Receiver<CancelReason>,
    ) -> Result<Response<RecvStream>, ClientError> {
        let request = self.request(prepared)?;
        let ready = self.sender.clone().ready();
        let mut sender = select_transport(ready, cancellation, deadline)
            .await?
            .map_err(|_| transport("gRPC HTTP/2 session is unavailable"))?;
        let (response, mut body) = sender
            .send_request(request, false)
            .map_err(|_| transport("gRPC HTTP/2 request could not be started"))?;
        body.send_data(prepared.request_frame.clone(), true)
            .map_err(|_| transport("gRPC request body could not be sent"))?;
        select_transport(response, cancellation, deadline)
            .await?
            .map_err(|_| transport("gRPC HTTP/2 response headers failed"))
    }

    fn request(&self, prepared: &PreparedGrpcStream) -> Result<Request<()>, ClientError> {
        let mut authorization =
            HeaderValue::from_str(&format!("Bearer {}", self.config.bearer_token.expose()))
                .map_err(|_| {
                    ClientError::configuration("bearer token is not a valid HTTP header")
                })?;
        authorization.set_sensitive(true);
        let mut request = Request::post(self.uri.clone())
            .version(Version::HTTP_2)
            .header(CONTENT_TYPE, "application/grpc+proto")
            .header(TE, "trailers")
            .header("grpc-encoding", "identity")
            .header("grpc-timeout", grpc_timeout(prepared.timeout))
            .header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION)
            .header(USER_AGENT, self.config.user_agent.as_str())
            .body(())
            .map_err(|_| ClientError::configuration("gRPC request metadata is invalid"))?;
        request.headers_mut().insert(AUTHORIZATION, authorization);
        if let Some(purpose) = &prepared.purpose {
            request.headers_mut().insert(
                "x-cognivium-purpose",
                HeaderValue::from_str(purpose)
                    .map_err(|_| ClientError::request("gRPC purpose metadata is invalid"))?,
            );
        }
        if let Some(workspace) = &prepared.workspace {
            request.headers_mut().insert(
                "x-cognivium-workspace",
                HeaderValue::from_str(workspace)
                    .map_err(|_| ClientError::request("gRPC workspace metadata is invalid"))?,
            );
        }
        Ok(request)
    }

    pub async fn close(&self) -> Result<(), ClientError> {
        loop {
            let notified = self.shared.changed.notified();
            match self.shared.begin_close() {
                CloseAction::Complete(outcome) => return close_result(outcome),
                CloseAction::Owner(cancellations) => {
                    for cancel in cancellations {
                        set_cancel(&cancel, CancelReason::Client);
                    }
                    break;
                }
                CloseAction::Wait => notified.await,
            }
        }
        let deadline = Instant::now() + self.options.close_timeout();
        let drained = loop {
            let notified = self.shared.changed.notified();
            if lock(&self.shared.state).active.is_empty() {
                break true;
            }
            if timeout_at(deadline, notified).await.is_err() {
                break false;
            }
        };
        let (driver, aborts) = {
            let mut state = lock(&self.shared.state);
            let aborts = if drained {
                Vec::new()
            } else {
                state
                    .active
                    .values()
                    .filter_map(|active| active.abort.clone())
                    .collect()
            };
            (state.driver.take(), aborts)
        };
        for abort in aborts {
            abort.abort();
        }
        if let Some(driver) = driver {
            driver.abort();
            let _ = driver.await;
        }
        let outcome = if drained {
            CloseOutcome::Success
        } else {
            CloseOutcome::Timeout
        };
        lock(&self.shared.state).close_outcome = Some(outcome);
        self.shared.changed.notify_waiters();
        close_result(outcome)
    }
}

impl Drop for GrpcQueryClient {
    fn drop(&mut self) {
        let (cancellations, driver) = {
            let mut state = lock(&self.shared.state);
            state.closed = true;
            let cancellations = state
                .active
                .values()
                .map(|active| active.cancel.clone())
                .collect::<Vec<_>>();
            (cancellations, state.driver.take())
        };
        for cancel in cancellations {
            set_cancel(&cancel, CancelReason::Client);
        }
        if let Some(driver) = driver {
            driver.abort();
        }
    }
}

async fn consume_stream(
    mut body: RecvStream,
    prepared: PreparedGrpcStream,
    mut cancellation: watch::Receiver<CancelReason>,
    deadline: Instant,
    pages: mpsc::Sender<GrpcQueryPage>,
) -> Result<(), ClientError> {
    let mut decoder = GrpcFrameDecoder::new(prepared.maximum_page_bytes)?;
    let mut limits = StreamLimits::new(&prepared);
    loop {
        let permit = select_page_capacity(pages.reserve(), &mut cancellation, deadline).await?;
        let messages = loop {
            let data = select_transport(body.data(), &mut cancellation, deadline).await?;
            match data {
                Some(Ok(chunk)) => {
                    let messages = decoder.push(&chunk)?;
                    body.flow_control()
                        .release_capacity(chunk.len())
                        .map_err(|_| transport("gRPC receive flow control failed"))?;
                    if !messages.is_empty() {
                        break messages;
                    }
                }
                Some(Err(_)) => return Err(transport("gRPC response DATA failed")),
                None => {
                    decoder.finish()?;
                    drop(permit);
                    let trailers = select_transport(body.trailers(), &mut cancellation, deadline)
                        .await?
                        .map_err(|_| transport("gRPC response trailers failed"))?
                        .ok_or_else(|| protocol("gRPC response omitted final trailers"))?;
                    validate_terminal(&trailers)?;
                    return limits.finish();
                }
            }
        };
        let mut messages = messages.into_iter().peekable();
        let first = messages.next().expect("non-empty message batch");
        let (page, page_bytes) = decode_page_message(&first, prepared.maximum_page_bytes)?;
        limits.accept(&page, page_bytes)?;
        let complete = page.complete();
        permit.send(page);
        while let Some(message) = messages.next() {
            let permit = select_page_capacity(pages.reserve(), &mut cancellation, deadline).await?;
            let (page, page_bytes) = decode_page_message(&message, prepared.maximum_page_bytes)?;
            limits.accept(&page, page_bytes)?;
            let current_complete = page.complete();
            permit.send(page);
            if complete {
                return Err(protocol("gRPC stream returned data after complete page"));
            }
            if current_complete {
                if messages.peek().is_some() {
                    return Err(protocol("gRPC stream returned data after complete page"));
                }
                return finish_after_complete(
                    &mut body,
                    &decoder,
                    &limits,
                    &mut cancellation,
                    deadline,
                )
                .await;
            }
        }
        if complete {
            return finish_after_complete(
                &mut body,
                &decoder,
                &limits,
                &mut cancellation,
                deadline,
            )
            .await;
        }
    }
}

async fn finish_after_complete(
    body: &mut RecvStream,
    decoder: &GrpcFrameDecoder,
    limits: &StreamLimits,
    cancellation: &mut watch::Receiver<CancelReason>,
    deadline: Instant,
) -> Result<(), ClientError> {
    match select_transport(body.data(), cancellation, deadline).await? {
        Some(Ok(_)) => Err(protocol("gRPC stream returned data after complete page")),
        Some(Err(_)) => Err(transport("gRPC response DATA failed")),
        None => {
            decoder.finish()?;
            let trailers = select_transport(body.trailers(), cancellation, deadline)
                .await?
                .map_err(|_| transport("gRPC response trailers failed"))?
                .ok_or_else(|| protocol("gRPC response omitted final trailers"))?;
            validate_terminal(&trailers)?;
            limits.finish()
        }
    }
}

fn validate_initial(parts: &http::response::Parts) -> Result<Option<u8>, ClientError> {
    if parts.status != StatusCode::OK || parts.version != Version::HTTP_2 {
        return Err(protocol("gRPC response is not HTTP/2 status 200"));
    }
    validate_header_bounds(&parts.headers)?;
    let content_types = parts
        .headers
        .get_all(CONTENT_TYPE)
        .iter()
        .collect::<Vec<_>>();
    if content_types.len() != 1 {
        return Err(protocol(
            "gRPC response content type is missing or repeated",
        ));
    }
    let media_type = content_types[0]
        .to_str()
        .map_err(|_| protocol("gRPC response content type is invalid"))?
        .split(';')
        .next()
        .unwrap_or_default()
        .trim();
    if media_type != "application/grpc" && media_type != "application/grpc+proto" {
        return Err(protocol("gRPC response content type is invalid"));
    }
    let encodings = parts
        .headers
        .get_all("grpc-encoding")
        .iter()
        .collect::<Vec<_>>();
    if encodings.len() > 1
        || encodings
            .first()
            .is_some_and(|value| value.as_bytes() != b"identity")
    {
        return Err(protocol("compressed gRPC response is unsupported"));
    }
    parse_status(&parts.headers)
}

fn validate_terminal(headers: &HeaderMap) -> Result<(), ClientError> {
    validate_header_bounds(headers)?;
    let status =
        parse_status(headers)?.ok_or_else(|| protocol("gRPC response omitted final status"))?;
    if status == 0 {
        Ok(())
    } else {
        Err(status_error(status, resource_code(headers)))
    }
}

fn validate_header_bounds(headers: &HeaderMap) -> Result<(), ClientError> {
    if headers.len() > MAXIMUM_HEADER_FIELDS {
        return Err(protocol("gRPC response metadata exceeded its boundary"));
    }
    for (name, value) in headers {
        if name.as_str().len() > MAXIMUM_HEADER_NAME_BYTES
            || value.as_bytes().len() > MAXIMUM_HEADER_VALUE_BYTES
            || value.to_str().is_err()
        {
            return Err(protocol("gRPC response metadata exceeded its boundary"));
        }
    }
    Ok(())
}

fn parse_status(headers: &HeaderMap) -> Result<Option<u8>, ClientError> {
    let values = headers.get_all("grpc-status").iter().collect::<Vec<_>>();
    if values.len() > 1 {
        return Err(protocol("gRPC status is repeated"));
    }
    let Some(value) = values.first() else {
        return Ok(None);
    };
    let bytes = value.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 2
        || (bytes.len() > 1 && bytes[0] == b'0')
        || !bytes.iter().all(u8::is_ascii_digit)
    {
        return Err(protocol("gRPC status is not canonical"));
    }
    let status = bytes
        .iter()
        .fold(0u8, |value, digit| value * 10 + (digit - b'0'));
    if status > 16 {
        return Err(protocol("gRPC status is outside 0..=16"));
    }
    Ok(Some(status))
}

fn resource_code(headers: &HeaderMap) -> Option<&'static str> {
    let values = headers.get_all("grpc-message").iter().collect::<Vec<_>>();
    if values.len() != 1 {
        return None;
    }
    match values[0].as_bytes() {
        b"QUERY_RESULT_MEMORY" => Some("QUERY_RESULT_MEMORY"),
        b"QUERY_WIRE_MEMORY" => Some("QUERY_WIRE_MEMORY"),
        b"QUERY_GRPC_FRAME_MEMORY" => Some("QUERY_GRPC_FRAME_MEMORY"),
        b"SECURITY_QUERY_BUDGET" => Some("SECURITY_QUERY_BUDGET"),
        b"SECURITY_QUERY_ROWS" => Some("SECURITY_QUERY_ROWS"),
        b"QUERY_PAGE_CAPACITY" => Some("QUERY_PAGE_CAPACITY"),
        b"ORDERED_IDENTITY_STALE" => Some("ORDERED_IDENTITY_STALE"),
        b"OBJECT_POLICY_READ_BUSY" => Some("OBJECT_POLICY_READ_BUSY"),
        b"OBJECT_LABEL_READ_BUSY" => Some("OBJECT_LABEL_READ_BUSY"),
        b"OBJECT_SECURITY_HEALTH_BUSY" => Some("OBJECT_SECURITY_HEALTH_BUSY"),
        _ => None,
    }
}

fn status_error(status: u8, resource_code: Option<&'static str>) -> ClientError {
    match status {
        1 => ClientError::Cancelled,
        4 => ClientError::DeadlineExceeded,
        value => {
            let status = GrpcStatus::from_wire(value).expect("non-zero canonical gRPC status");
            let resource_code = if status == GrpcStatus::ResourceExhausted {
                resource_code
            } else {
                None
            };
            ClientError::GrpcServer(Box::new(GrpcServerError::new(status, resource_code)))
        }
    }
}

async fn select_transport<F, T>(
    future: F,
    cancellation: &mut watch::Receiver<CancelReason>,
    deadline: Instant,
) -> Result<T, ClientError>
where
    F: std::future::Future<Output = T>,
{
    tokio::select! {
        value = future => Ok(value),
        _ = cancellation.changed() => Err(cancel_error(*cancellation.borrow())),
        _ = tokio::time::sleep_until(deadline) => Err(ClientError::DeadlineExceeded),
    }
}

async fn select_page_capacity<'a>(
    future: impl std::future::Future<
        Output = Result<mpsc::Permit<'a, GrpcQueryPage>, mpsc::error::SendError<()>>,
    >,
    cancellation: &mut watch::Receiver<CancelReason>,
    deadline: Instant,
) -> Result<mpsc::Permit<'a, GrpcQueryPage>, ClientError> {
    tokio::select! {
        value = future => value.map_err(|_| ClientError::Cancelled),
        _ = cancellation.changed() => Err(cancel_error(*cancellation.borrow())),
        _ = tokio::time::sleep_until(deadline) => Err(ClientError::DeadlineExceeded),
    }
}

fn set_cancel(sender: &watch::Sender<CancelReason>, reason: CancelReason) {
    sender.send_if_modified(|current| {
        if *current == CancelReason::None {
            *current = reason;
            true
        } else {
            false
        }
    });
}

fn cancel_error(reason: CancelReason) -> ClientError {
    match reason {
        CancelReason::Connection => transport("gRPC HTTP/2 session is unavailable"),
        CancelReason::None | CancelReason::Stream | CancelReason::Client => ClientError::Cancelled,
    }
}

fn close_result(outcome: CloseOutcome) -> Result<(), ClientError> {
    match outcome {
        CloseOutcome::Success => Ok(()),
        CloseOutcome::Timeout => Err(ClientError::DeadlineExceeded),
    }
}

fn transport(message: &'static str) -> ClientError {
    ClientError::Transport {
        kind: TransportFailure::RequestOrResponse,
        message: message.to_owned(),
    }
}

fn transport_connect(message: &'static str) -> ClientError {
    ClientError::Transport {
        kind: TransportFailure::Connect,
        message: message.to_owned(),
    }
}

fn timeout(message: &'static str) -> ClientError {
    ClientError::Transport {
        kind: TransportFailure::Timeout,
        message: message.to_owned(),
    }
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statuses_are_canonical_low_cardinality_and_resource_codes_are_allowlisted() {
        let mut headers = HeaderMap::new();
        headers.insert("grpc-status", HeaderValue::from_static("08"));
        assert!(parse_status(&headers).is_err());
        headers.insert("grpc-status", HeaderValue::from_static("8"));
        headers.insert(
            "grpc-message",
            HeaderValue::from_static("QUERY_WIRE_MEMORY"),
        );
        let error = status_error(
            parse_status(&headers).unwrap().unwrap(),
            resource_code(&headers),
        );
        let ClientError::GrpcServer(error) = error else {
            panic!("expected gRPC server error");
        };
        assert_eq!(error.status(), GrpcStatus::ResourceExhausted);
        assert_eq!(error.resource_code(), Some("QUERY_WIRE_MEMORY"));
        assert!(!format!("{error:?} {error}").contains("grpc-message"));
    }
}
