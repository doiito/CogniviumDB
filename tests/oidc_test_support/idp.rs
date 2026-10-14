use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use rcgen::{CertifiedKey, generate_simple_self_signed};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::PrivatePkcs8KeyDer;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum ResponseMode {
    #[default]
    Normal,
    Redirect,
    WrongIssuer,
    WrongJwksUri,
    OversizedBody,
    OversizedHeader,
    Encoded,
    NoStore,
}

#[derive(Debug, Default)]
struct IdpState {
    issuer: String,
    jwks: Vec<u8>,
    jwks_version: u64,
    discovery_requests: u64,
    jwks_requests: u64,
    unavailable_requests: u64,
    unavailable: bool,
    mode: ResponseMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdpRequestCounts {
    pub discovery: u64,
    pub jwks: u64,
    pub unavailable: u64,
}

impl IdpRequestCounts {
    pub const fn total(self) -> u64 {
        self.discovery
            .saturating_add(self.jwks)
            .saturating_add(self.unavailable)
    }
}

pub struct TlsIdp {
    address: SocketAddr,
    ca_pem: String,
    state: Arc<Mutex<IdpState>>,
    task: JoinHandle<()>,
}

impl TlsIdp {
    pub async fn start() -> Self {
        Self::start_with(&tokio_rustls::rustls::version::TLS13, "localhost").await
    }

    pub async fn start_with(
        protocol: &'static tokio_rustls::rustls::SupportedProtocolVersion,
        certificate_name: &str,
    ) -> Self {
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec![certificate_name.to_owned()])
                .expect("generate test TLS certificate");
        let ca_pem = cert.pem();
        let private_key = PrivatePkcs8KeyDer::from(key_pair.serialize_der());
        let mut tls = ServerConfig::builder_with_protocol_versions(&[protocol])
            .with_no_client_auth()
            .with_single_cert(vec![cert.der().clone()], private_key.into())
            .expect("build test TLS server configuration");
        tls.alpn_protocols = vec![b"http/1.1".to_vec()];
        let acceptor = TlsAcceptor::from(Arc::new(tls));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test IdP");
        let address = listener.local_addr().expect("test IdP address");
        let issuer = format!("https://localhost:{}/tenant", address.port());
        let state = Arc::new(Mutex::new(IdpState {
            issuer,
            ..IdpState::default()
        }));
        let server_state = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let acceptor = acceptor.clone();
                let state = server_state.clone();
                tokio::spawn(async move {
                    let Ok(mut stream) = acceptor.accept(stream).await else {
                        return;
                    };
                    let mut request = Vec::with_capacity(2_048);
                    let mut chunk = [0_u8; 1_024];
                    while request.len() <= 16 * 1_024 {
                        let Ok(read) = stream.read(&mut chunk).await else {
                            return;
                        };
                        if read == 0 {
                            return;
                        }
                        request.extend_from_slice(&chunk[..read]);
                        if request.windows(4).any(|window| window == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let response = response(&request, &state);
                    let _ = stream.write_all(&response).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        Self {
            address,
            ca_pem,
            state,
            task,
        }
    }

    pub fn issuer(&self) -> String {
        self.state.lock().expect("IdP state lock").issuer.clone()
    }

    pub fn jwks_uri(&self) -> String {
        format!("https://localhost:{}/keys", self.address.port())
    }

    pub fn ca_pem(&self) -> &str {
        &self.ca_pem
    }

    pub fn set_jwks(&self, keys: Vec<Value>) {
        let mut state = self.state.lock().expect("IdP state lock");
        state.jwks = serde_json::to_vec(&json!({"keys": keys})).expect("serialize test JWKS");
        state.jwks_version = state.jwks_version.saturating_add(1);
    }

    pub fn set_unavailable(&self, unavailable: bool) {
        self.state.lock().expect("IdP state lock").unavailable = unavailable;
    }

    pub fn set_mode(&self, mode: ResponseMode) {
        self.state.lock().expect("IdP state lock").mode = mode;
    }

    pub fn request_counts(&self) -> IdpRequestCounts {
        let state = self.state.lock().expect("IdP state lock");
        IdpRequestCounts {
            discovery: state.discovery_requests,
            jwks: state.jwks_requests,
            unavailable: state.unavailable_requests,
        }
    }

    pub fn request_count(&self) -> u64 {
        self.request_counts().total()
    }

    pub fn state_debug(&self) -> String {
        format!("{:?}", self.state.lock().expect("IdP state lock"))
    }
}

impl Drop for TlsIdp {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn response(request: &[u8], state: &Arc<Mutex<IdpState>>) -> Vec<u8> {
    let request = String::from_utf8_lossy(request);
    let path = request
        .lines()
        .next()
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .unwrap_or("");
    let if_none_match = request.lines().find_map(|line| {
        line.split_once(':')
            .filter(|(name, _)| name.eq_ignore_ascii_case("if-none-match"))
            .map(|(_, value)| value.trim().to_owned())
    });
    let mut state = state.lock().expect("IdP state lock");
    if state.unavailable {
        state.unavailable_requests = state.unavailable_requests.saturating_add(1);
        return http_response("503 Service Unavailable", "application/json", None, "", b"");
    }
    if state.mode == ResponseMode::Redirect {
        return http_response(
            "302 Found",
            "application/json",
            None,
            "Location: https://redirect.invalid/\r\n",
            b"",
        );
    }
    let (mut body, content_type, etag) = if path == "/tenant/.well-known/openid-configuration" {
        state.discovery_requests = state.discovery_requests.saturating_add(1);
        let body = serde_json::to_vec(&json!({
            "issuer": if state.mode == ResponseMode::WrongIssuer {
                "https://wrong-issuer.invalid/tenant".to_owned()
            } else {
                state.issuer.clone()
            },
            "jwks_uri": if state.mode == ResponseMode::WrongJwksUri {
                format!("https://localhost:{}/other-keys", issuer_port(&state.issuer))
            } else {
                format!("https://localhost:{}/keys", issuer_port(&state.issuer))
            }
        }))
        .expect("serialize discovery response");
        (body, "application/json", "\"discovery-v1\"".to_owned())
    } else if path == "/keys" {
        state.jwks_requests = state.jwks_requests.saturating_add(1);
        (
            state.jwks.clone(),
            "application/jwk-set+json",
            format!("\"jwks-v{}\"", state.jwks_version),
        )
    } else {
        return http_response("404 Not Found", "application/json", None, "", b"");
    };
    if state.mode == ResponseMode::OversizedBody {
        body = vec![b' '; 65_537];
    }
    let extra_headers = match state.mode {
        ResponseMode::OversizedHeader => format!("X-Oversized: {}\r\n", "a".repeat(8_193)),
        ResponseMode::Encoded => "Content-Encoding: gzip\r\n".to_owned(),
        ResponseMode::NoStore => "Cache-Control: no-store\r\n".to_owned(),
        _ => String::new(),
    };
    if if_none_match.as_deref() == Some(etag.as_str()) {
        http_response(
            "304 Not Modified",
            content_type,
            Some(&etag),
            &extra_headers,
            b"",
        )
    } else {
        http_response("200 OK", content_type, Some(&etag), &extra_headers, &body)
    }
}

fn issuer_port(issuer: &str) -> u16 {
    issuer
        .strip_prefix("https://localhost:")
        .and_then(|tail| tail.split('/').next())
        .and_then(|port| port.parse().ok())
        .expect("test issuer port")
}

fn http_response(
    status: &str,
    content_type: &str,
    etag: Option<&str>,
    extra_headers: &str,
    body: &[u8],
) -> Vec<u8> {
    let etag = etag.map_or_else(String::new, |value| format!("ETag: {value}\r\n"));
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: max-age=30\r\n{etag}{extra_headers}Connection: close\r\n\r\n",
        body.len()
    )
    .bytes()
    .chain(body.iter().copied())
    .collect()
}
