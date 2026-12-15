use std::{net::SocketAddr, sync::Arc, time::Duration};

use bytes::Bytes;
use http::{Method, Request, StatusCode, Version, header};
use tokio::{net::TcpStream, task::JoinHandle};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore,
        pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName},
    },
};

use crate::certificates::ClientIdentity;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);
const MAXIMUM_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

pub struct H2Client {
    sender: h2::client::SendRequest<Bytes>,
    driver: JoinHandle<Result<(), h2::Error>>,
    local_port: u16,
    authority: String,
}

pub struct H2Connector(TlsConnector);

#[derive(Debug)]
pub struct Response {
    pub status: StatusCode,
    pub json: serde_json::Value,
}

impl H2Client {
    pub async fn connect(
        address: SocketAddr,
        root_der: &[u8],
        identity: &ClientIdentity,
    ) -> Result<Self, String> {
        H2Connector::new(root_der, identity)?.connect(address).await
    }

    pub const fn local_port(&self) -> u16 {
        self.local_port
    }

    /// Join cancellation before a current-thread caller enters a synchronous
    /// daemon wait. Drop alone cannot guarantee that the socket is released.
    pub async fn close(mut self) -> Result<(), String> {
        self.driver.abort();
        match (&mut self.driver).await {
            Ok(Ok(())) => Ok(()),
            Err(error) if error.is_cancelled() => Ok(()),
            _ => Err("HTTP/2 driver failed during connection cleanup".into()),
        }
    }

    pub async fn get(&mut self, path: &str, token: Option<&str>) -> Result<Response, String> {
        tokio::time::timeout(REQUEST_TIMEOUT, self.get_inner(path, token))
            .await
            .map_err(|_| "HTTP/2 complete request timed out".to_owned())?
    }

    async fn get_inner(&mut self, path: &str, token: Option<&str>) -> Result<Response, String> {
        tokio::time::timeout(
            REQUEST_TIMEOUT,
            std::future::poll_fn(|context| self.sender.poll_ready(context)),
        )
        .await
        .map_err(|_| "HTTP/2 sender readiness timed out".to_owned())?
        .map_err(|_| "HTTP/2 connection is unavailable".to_owned())?;

        let uri = format!("https://{}{path}", self.authority);
        let mut request = Request::builder()
            .method(Method::GET)
            .version(Version::HTTP_2)
            .uri(uri);
        if let Some(token) = token {
            request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let request = request
            .body(())
            .map_err(|_| "HTTP/2 request construction failed".to_owned())?;
        let (response, _) = self
            .sender
            .send_request(request, true)
            .map_err(|_| "HTTP/2 request send failed".to_owned())?;
        let response = response
            .await
            .map_err(|_| "HTTP/2 response failed".to_owned())?;
        let status = response.status();
        let mut stream = response.into_body();
        let mut body = Vec::new();
        while let Some(chunk) = stream.data().await {
            let chunk = chunk.map_err(|_| "HTTP/2 body failed".to_owned())?;
            if body.len().saturating_add(chunk.len()) > MAXIMUM_RESPONSE_BYTES {
                return Err("HTTP/2 response exceeded its bound".to_owned());
            }
            body.extend_from_slice(&chunk);
            stream
                .flow_control()
                .release_capacity(chunk.len())
                .map_err(|_| "HTTP/2 flow control failed".to_owned())?;
        }
        let json = if body.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null)
        };
        Ok(Response { status, json })
    }
}

impl H2Connector {
    pub fn new(root_der: &[u8], identity: &ClientIdentity) -> Result<Self, String> {
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from(root_der.to_vec()))
            .map_err(|_| "invalid test root certificate".to_owned())?;
        let mut config =
            ClientConfig::builder_with_protocol_versions(&[&tokio_rustls::rustls::version::TLS13])
                .with_root_certificates(roots)
                .with_client_auth_cert(
                    vec![CertificateDer::from(identity.certificate_der().to_vec())],
                    PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
                        identity.private_key_der().to_vec(),
                    )),
                )
                .map_err(|_| "invalid test client identity".to_owned())?;
        config.alpn_protocols = vec![b"h2".to_vec()];
        config.resumption = tokio_rustls::rustls::client::Resumption::disabled();
        Ok(Self(TlsConnector::from(Arc::new(config))))
    }

    pub async fn connect(&self, address: SocketAddr) -> Result<H2Client, String> {
        tokio::time::timeout(REQUEST_TIMEOUT, self.connect_inner(address))
            .await
            .map_err(|_| "complete TCP/TLS/HTTP2 connection timed out".to_owned())?
    }

    async fn connect_inner(&self, address: SocketAddr) -> Result<H2Client, String> {
        let tcp = tokio::time::timeout(REQUEST_TIMEOUT, TcpStream::connect(address))
            .await
            .map_err(|_| "TCP connection timed out".to_owned())?
            .map_err(|_| "TCP connection failed".to_owned())?;
        tcp.set_nodelay(true)
            .map_err(|_| "TCP_NODELAY could not be configured".to_owned())?;
        let local_port = tcp
            .local_addr()
            .map_err(|_| "local socket address is unavailable".to_owned())?
            .port();
        let tls = tokio::time::timeout(
            REQUEST_TIMEOUT,
            self.0
                .connect(ServerName::try_from("localhost").unwrap(), tcp),
        )
        .await
        .map_err(|_| "TLS handshake timed out".to_owned())?
        .map_err(|_| "TLS handshake failed".to_owned())?;
        if tls.get_ref().1.alpn_protocol() != Some(b"h2".as_slice()) {
            return Err("TLS connection did not negotiate h2".to_owned());
        }
        let (sender, connection) =
            tokio::time::timeout(REQUEST_TIMEOUT, h2::client::handshake(tls))
                .await
                .map_err(|_| "HTTP/2 handshake timed out".to_owned())?
                .map_err(|_| "HTTP/2 handshake failed".to_owned())?;
        let driver = tokio::spawn(connection);
        Ok(H2Client {
            sender,
            driver,
            local_port,
            authority: format!("localhost:{}", address.port()),
        })
    }
}

impl Drop for H2Client {
    fn drop(&mut self) {
        self.driver.abort();
    }
}
