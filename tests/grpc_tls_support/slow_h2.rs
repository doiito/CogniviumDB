use std::{fmt, net::SocketAddr, sync::Arc, time::Duration};

use bytes::Bytes;
use h2::RecvStream;
use http::{Method, Request, StatusCode, Version, header};
use prost::Message;
use tokio::{net::TcpStream, task::JoinHandle};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore,
        pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName},
    },
};

use super::{Execution, READER_KEY, STREAM_PATH, StreamPage, StreamPagesRequest};

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAXIMUM_GRPC_RESPONSE_BYTES: usize = 1024 * 1024;
const MAXIMUM_EMPTY_DATA_FRAMES: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StreamTerminal {
    Grpc(u16),
    Transport,
}

#[derive(Debug)]
pub(super) enum SlowGrpcOpenError {
    BeforeFirst {
        status: Option<u16>,
        resource_code: Option<String>,
    },
    Other(String),
}

impl SlowGrpcOpenError {
    pub(super) const fn status(&self) -> Option<u16> {
        match self {
            Self::BeforeFirst { status, .. } => *status,
            Self::Other(_) => None,
        }
    }
}

impl From<String> for SlowGrpcOpenError {
    fn from(value: String) -> Self {
        Self::Other(value)
    }
}

impl fmt::Display for SlowGrpcOpenError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BeforeFirst {
                status,
                resource_code,
            } => write!(
                formatter,
                "slow-client stream ended before its first page with grpc-status={}, grpc-message={}",
                status.map_or_else(|| "missing".to_owned(), |value| value.to_string()),
                resource_code.as_deref().unwrap_or("missing")
            ),
            Self::Other(message) => formatter.write_str(message),
        }
    }
}

pub(super) struct SlowGrpcStream {
    body: RecvStream,
    driver: JoinHandle<Result<(), h2::Error>>,
    held_capacity: usize,
    received_bytes: usize,
}

impl SlowGrpcStream {
    pub(super) async fn connect_and_pause_after_first_page(
        address: SocketAddr,
        root_der: &[u8],
        identity_der: &[u8],
        identity_key_der: &[u8],
    ) -> Result<(Self, StreamPage), SlowGrpcOpenError> {
        tokio::time::timeout(
            IO_TIMEOUT,
            Self::connect_and_pause_inner(address, root_der, identity_der, identity_key_der),
        )
        .await
        .map_err(|_| {
            SlowGrpcOpenError::Other("slow gRPC connection or first page timed out".to_owned())
        })?
    }

    async fn connect_and_pause_inner(
        address: SocketAddr,
        root_der: &[u8],
        identity_der: &[u8],
        identity_key_der: &[u8],
    ) -> Result<(Self, StreamPage), SlowGrpcOpenError> {
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from(root_der.to_vec()))
            .map_err(|_| "invalid slow-client root certificate".to_owned())?;
        let mut config =
            ClientConfig::builder_with_protocol_versions(&[&tokio_rustls::rustls::version::TLS13])
                .with_root_certificates(roots)
                .with_client_auth_cert(
                    vec![CertificateDer::from(identity_der.to_vec())],
                    PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(identity_key_der.to_vec())),
                )
                .map_err(|_| "invalid slow-client identity".to_owned())?;
        config.alpn_protocols = vec![b"h2".to_vec()];
        config.resumption = tokio_rustls::rustls::client::Resumption::disabled();

        let tcp = TcpStream::connect(address)
            .await
            .map_err(|_| "slow-client TCP connection failed".to_owned())?;
        tcp.set_nodelay(true)
            .map_err(|_| "slow-client TCP_NODELAY failed".to_owned())?;
        let tls = TlsConnector::from(Arc::new(config))
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .map_err(|_| "slow-client TLS handshake failed".to_owned())?;
        if tls.get_ref().1.alpn_protocol() != Some(b"h2".as_slice()) {
            return Err("slow-client did not negotiate h2".to_owned().into());
        }

        let mut builder = h2::client::Builder::new();
        builder.initial_window_size(1);
        let (sender, connection) = builder
            .handshake(tls)
            .await
            .map_err(|_| "slow-client HTTP/2 handshake failed".to_owned())?;
        let driver = tokio::spawn(connection);
        let mut sender = sender
            .ready()
            .await
            .map_err(|_| "slow-client HTTP/2 sender unavailable".to_owned())?;

        let request_message = StreamPagesRequest {
            query_json: serde_json::to_vec(&serde_json::json!({
                "cypher":"MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT 4",
                "deadline_ms":30000
            }))
            .map_err(|_| "slow-client query serialization failed".to_owned())?,
            page_rows: 1,
            execution: Execution::Materialized as i32,
        };
        let mut message = Vec::new();
        request_message
            .encode(&mut message)
            .map_err(|_| "slow-client protobuf encoding failed".to_owned())?;
        let message_len = u32::try_from(message.len())
            .map_err(|_| "slow-client request exceeds gRPC frame bound".to_owned())?;
        let mut request_body = Vec::with_capacity(message.len() + 5);
        request_body.push(0);
        request_body.extend_from_slice(&message_len.to_be_bytes());
        request_body.extend_from_slice(&message);

        let uri = format!("https://localhost:{}{STREAM_PATH}", address.port());
        let request = Request::builder()
            .method(Method::POST)
            .version(Version::HTTP_2)
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/grpc+proto")
            .header("te", "trailers")
            .header(header::AUTHORIZATION, format!("Bearer {READER_KEY}"))
            .header("x-cognivium-purpose", "research")
            .header("x-cognivium-workspace", "space-a")
            .header("grpc-timeout", "30S")
            .body(())
            .map_err(|_| "slow-client request construction failed".to_owned())?;
        let (response, mut upload) = sender
            .send_request(request, false)
            .map_err(|_| "slow-client request send failed".to_owned())?;
        upload
            .send_data(Bytes::from(request_body), true)
            .map_err(|_| "slow-client request body send failed".to_owned())?;
        let response = response
            .await
            .map_err(|_| "slow-client response head failed".to_owned())?;
        if response.status() != StatusCode::OK {
            return Err(format!("slow-client gRPC HTTP status was {}", response.status()).into());
        }
        let mut stream = Self {
            body: response.into_body(),
            driver,
            held_capacity: 0,
            received_bytes: 0,
        };
        let page = stream.read_first_message_and_hold_capacity().await?;
        Ok((stream, page))
    }

    async fn read_first_message_and_hold_capacity(
        &mut self,
    ) -> Result<StreamPage, SlowGrpcOpenError> {
        let mut frame = Vec::new();
        let mut expected = None;
        let mut empty_frames = 0;
        loop {
            let chunk = match self.body.data().await {
                Some(Ok(chunk)) => chunk,
                Some(Err(_)) => {
                    return Err("slow-client stream failed before its first page"
                        .to_owned()
                        .into());
                }
                None => {
                    let trailers = self.body.trailers().await.ok().flatten();
                    let status = trailers
                        .as_ref()
                        .and_then(|trailers| trailers.get("grpc-status"))
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.parse::<u16>().ok());
                    let resource_code = trailers
                        .as_ref()
                        .and_then(|trailers| trailers.get("grpc-message"))
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned);
                    return Err(SlowGrpcOpenError::BeforeFirst {
                        status,
                        resource_code,
                    });
                }
            };
            if chunk.is_empty() {
                empty_frames += 1;
                if empty_frames > MAXIMUM_EMPTY_DATA_FRAMES {
                    return Err("slow-client received excessive empty DATA frames"
                        .to_owned()
                        .into());
                }
                continue;
            }
            if chunk.len() != 1 {
                return Err(format!(
                    "one-byte HTTP/2 receive window yielded {} bytes",
                    chunk.len()
                )
                .into());
            }
            self.received_bytes = self
                .received_bytes
                .checked_add(chunk.len())
                .ok_or_else(|| "slow-client response byte count overflow".to_owned())?;
            if self.received_bytes > MAXIMUM_GRPC_RESPONSE_BYTES {
                return Err("slow-client response exceeded its bound".to_owned().into());
            }
            frame.extend_from_slice(&chunk);
            if frame.len() == 5 {
                if frame[0] != 0 {
                    return Err("slow-client received a compressed gRPC frame"
                        .to_owned()
                        .into());
                }
                let length = u32::from_be_bytes(frame[1..5].try_into().unwrap()) as usize;
                let total = length
                    .checked_add(5)
                    .filter(|value| *value <= MAXIMUM_GRPC_RESPONSE_BYTES)
                    .ok_or_else(|| "slow-client gRPC frame length is invalid".to_owned())?;
                expected = Some(total);
            }
            if expected == Some(frame.len()) {
                self.held_capacity = chunk.len();
                return StreamPage::decode(&frame[5..]).map_err(|_| {
                    SlowGrpcOpenError::Other(
                        "slow-client first page protobuf is invalid".to_owned(),
                    )
                });
            }
            self.body
                .flow_control()
                .release_capacity(chunk.len())
                .map_err(|_| "slow-client flow-control release failed".to_owned())?;
        }
    }

    pub(super) async fn drain_after_revocation(
        &mut self,
    ) -> Result<(usize, StreamTerminal), String> {
        tokio::time::timeout(IO_TIMEOUT, self.drain_after_revocation_inner())
            .await
            .map_err(|_| "revoked slow gRPC stream did not terminate".to_owned())?
    }

    async fn drain_after_revocation_inner(&mut self) -> Result<(usize, StreamTerminal), String> {
        if self.held_capacity == 0 {
            return Err("slow-client did not retain its flow-control boundary".to_owned());
        }
        self.body
            .flow_control()
            .release_capacity(self.held_capacity)
            .map_err(|_| "slow-client boundary release failed".to_owned())?;
        self.held_capacity = 0;

        let mut frame = Vec::new();
        let mut expected = None;
        let mut pages = 0;
        let mut empty_frames = 0;
        loop {
            let Some(chunk) = self.body.data().await else {
                let trailers = match self.body.trailers().await {
                    Ok(Some(value)) => value,
                    Ok(None) | Err(_) => return Ok((pages, StreamTerminal::Transport)),
                };
                let status = trailers
                    .get("grpc-status")
                    .ok_or_else(|| "slow-client terminal trailers omitted grpc-status".to_owned())?
                    .to_str()
                    .map_err(|_| "slow-client grpc-status is not ASCII".to_owned())?
                    .parse::<u16>()
                    .map_err(|_| "slow-client grpc-status is invalid".to_owned())?;
                if !frame.is_empty() {
                    return Err("slow-client received a partial page before trailers".to_owned());
                }
                return Ok((pages, StreamTerminal::Grpc(status)));
            };
            let chunk = match chunk {
                Ok(value) => value,
                Err(_) => return Ok((pages, StreamTerminal::Transport)),
            };
            if chunk.is_empty() {
                empty_frames += 1;
                if empty_frames > MAXIMUM_EMPTY_DATA_FRAMES {
                    return Err("slow-client received excessive empty DATA frames".to_owned());
                }
                continue;
            }
            self.received_bytes = self
                .received_bytes
                .checked_add(chunk.len())
                .ok_or_else(|| "slow-client response byte count overflow".to_owned())?;
            if self.received_bytes > MAXIMUM_GRPC_RESPONSE_BYTES {
                return Err("slow-client response exceeded its bound".to_owned());
            }
            frame.extend_from_slice(&chunk);
            self.body
                .flow_control()
                .release_capacity(chunk.len())
                .map_err(|_| "slow-client flow-control release failed".to_owned())?;
            if frame.len() == 5 {
                if frame[0] != 0 {
                    return Err("slow-client received a compressed gRPC frame".to_owned());
                }
                let length = u32::from_be_bytes(frame[1..5].try_into().unwrap()) as usize;
                expected = Some(
                    length
                        .checked_add(5)
                        .filter(|value| *value <= MAXIMUM_GRPC_RESPONSE_BYTES)
                        .ok_or_else(|| "slow-client gRPC frame length is invalid".to_owned())?,
                );
            }
            if expected == Some(frame.len()) {
                StreamPage::decode(&frame[5..])
                    .map_err(|_| "slow-client page protobuf is invalid".to_owned())?;
                pages += 1;
                if pages > 1 {
                    return Err(
                        "revoked slow gRPC stream returned more than one prefetched page"
                            .to_owned(),
                    );
                }
                frame.clear();
                expected = None;
            } else if expected.is_some_and(|length| frame.len() > length) {
                return Err("slow-client gRPC frame exceeded its declared length".to_owned());
            }
        }
    }

    pub(super) async fn close(mut self) -> Result<(), String> {
        self.driver.abort();
        match (&mut self.driver).await {
            Err(error) if error.is_cancelled() => Ok(()),
            Ok(Ok(())) => Ok(()),
            _ => Err("slow-client HTTP/2 driver cleanup failed".to_owned()),
        }
    }
}

impl Drop for SlowGrpcStream {
    fn drop(&mut self) {
        self.driver.abort();
    }
}
