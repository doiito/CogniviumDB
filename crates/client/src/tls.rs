use std::fmt;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cognivium_private_file::read_private_bytes;
use reqwest::tls::{Certificate, Identity};
use rustls_pki_types::pem::{PemObject, SectionKind};
use tokio_rustls::rustls::client::Resumption;
use tokio_rustls::rustls::pki_types::{
    CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName,
};
use tokio_rustls::rustls::{ClientConfig as RustlsClientConfig, RootCertStore};
use zeroize::Zeroizing;

use crate::ClientError;

const MAXIMUM_CA_BYTES: u64 = 4 * 1024 * 1024;
const MAXIMUM_CERTIFICATE_BYTES: u64 = 1024 * 1024;
const MAXIMUM_PRIVATE_KEY_BYTES: u64 = 64 * 1024;
const MAXIMUM_CA_CERTIFICATES: usize = 256;
const MAXIMUM_CERTIFICATE_CHAIN: usize = 16;

#[derive(Clone, Default)]
pub(crate) struct TlsClientPaths {
    pub server_ca_file: Option<PathBuf>,
    pub client_certificate_file: Option<PathBuf>,
    pub client_private_key_file: Option<PathBuf>,
    pub server_name: Option<String>,
}

impl TlsClientPaths {
    pub(crate) fn is_configured(&self) -> bool {
        self.server_ca_file.is_some()
            || self.client_certificate_file.is_some()
            || self.client_private_key_file.is_some()
            || self.server_name.is_some()
    }
}

impl fmt::Debug for TlsClientPaths {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TlsClientPaths")
            .field("server_ca_file", &configured(&self.server_ca_file))
            .field(
                "client_certificate_file",
                &configured(&self.client_certificate_file),
            )
            .field(
                "client_private_key_file",
                &configured(&self.client_private_key_file),
            )
            .field(
                "server_name",
                &self.server_name.as_ref().map(|_| "[CONFIGURED]"),
            )
            .finish()
    }
}

#[derive(Clone, Default)]
pub(crate) struct TlsClientMaterial {
    roots: Option<Vec<Certificate>>,
    identity: Option<Identity>,
    grpc: Option<GrpcTlsMaterial>,
}

#[derive(Clone)]
pub(crate) struct GrpcTlsMaterial {
    pub(crate) config: Arc<RustlsClientConfig>,
    pub(crate) server_name: ServerName<'static>,
    pub(crate) has_roots: bool,
    pub(crate) has_identity: bool,
}

impl TlsClientMaterial {
    pub(crate) fn is_configured(&self) -> bool {
        self.roots.is_some() || self.identity.is_some()
    }

    pub(crate) fn apply(&self, mut builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        if let Some(roots) = &self.roots {
            builder = builder.tls_certs_only(roots.clone());
        }
        if let Some(identity) = &self.identity {
            builder = builder.identity(identity.clone());
        }
        builder
    }

    pub(crate) fn grpc(&self) -> Option<&GrpcTlsMaterial> {
        self.grpc.as_ref()
    }
}

impl fmt::Debug for TlsClientMaterial {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TlsClientMaterial")
            .field("server_ca", &self.roots.as_ref().map(|_| "[CONFIGURED]"))
            .field(
                "client_identity",
                &self.identity.as_ref().map(|_| "[CONFIGURED]"),
            )
            .field("grpc", &self.grpc.as_ref().map(|_| "[CONFIGURED]"))
            .finish()
    }
}

pub(crate) fn load_tls_material(
    scheme: &str,
    url_host: Option<&str>,
    paths: &TlsClientPaths,
) -> Result<TlsClientMaterial, ClientError> {
    if !paths.is_configured() {
        return Ok(TlsClientMaterial::default());
    }
    if scheme != "https" {
        return Err(configuration(
            "TLS material is only valid for an HTTPS base URL",
        ));
    }
    let server_name = paths
        .server_name
        .as_deref()
        .ok_or_else(|| configuration("server_name is required when TLS material is configured"))?;
    validate_server_name(server_name, url_host)?;
    let client_pair = match (
        paths.client_certificate_file.as_deref(),
        paths.client_private_key_file.as_deref(),
    ) {
        (None, None) => None,
        (Some(certificate), Some(key)) => Some((certificate, key)),
        _ => {
            return Err(configuration(
                "client certificate and private key must be configured together",
            ));
        }
    };

    let loaded_roots = paths
        .server_ca_file
        .as_deref()
        .map(load_roots)
        .transpose()?;
    let loaded_identity = client_pair.map(load_identity).transpose()?;
    let grpc = Some(build_grpc_material(
        loaded_roots.as_ref(),
        loaded_identity.as_ref(),
        server_name,
    )?);
    Ok(TlsClientMaterial {
        roots: loaded_roots.map(|value| value.reqwest),
        identity: loaded_identity.map(|value| value.reqwest),
        grpc,
    })
}

struct LoadedRoots {
    reqwest: Vec<Certificate>,
    rustls: Vec<CertificateDer<'static>>,
}

fn load_roots(path: &Path) -> Result<LoadedRoots, ClientError> {
    let snapshot = read_private_bytes(path, "client server CA", MAXIMUM_CA_BYTES)
        .map_err(|error| configuration(error.to_string()))?;
    let sections = parse_sections(&snapshot.bytes, "server CA bundle")?;
    if sections.is_empty()
        || sections.len() > MAXIMUM_CA_CERTIFICATES
        || sections
            .iter()
            .any(|(kind, _)| *kind != SectionKind::Certificate)
    {
        return Err(configuration("server CA bundle is invalid"));
    }
    let rustls = sections
        .iter()
        .map(|(_, der)| CertificateDer::from(der.clone()))
        .collect();
    let reqwest = sections
        .into_iter()
        .map(|(_, der)| {
            Certificate::from_der(&der).map_err(|_| configuration("server CA bundle is invalid"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(LoadedRoots { reqwest, rustls })
}

struct LoadedIdentity {
    reqwest: Identity,
    certificate_chain: Vec<CertificateDer<'static>>,
    private_key: PrivateKeyDer<'static>,
}

fn load_identity(paths: (&Path, &Path)) -> Result<LoadedIdentity, ClientError> {
    let certificate = read_private_bytes(
        paths.0,
        "client certificate chain",
        MAXIMUM_CERTIFICATE_BYTES,
    )
    .map_err(|error| configuration(error.to_string()))?;
    let certificate_sections = parse_sections(&certificate.bytes, "client certificate chain")?;
    if certificate_sections.is_empty()
        || certificate_sections.len() > MAXIMUM_CERTIFICATE_CHAIN
        || certificate_sections
            .iter()
            .any(|(kind, _)| *kind != SectionKind::Certificate)
    {
        return Err(configuration("client certificate chain is invalid"));
    }

    let key = read_private_bytes(paths.1, "client private key", MAXIMUM_PRIVATE_KEY_BYTES)
        .map_err(|error| configuration(error.to_string()))?;
    let key_sections = parse_sections(&key.bytes, "client private key")?;
    if key_sections.len() != 1 || key_sections[0].0 != SectionKind::PrivateKey {
        return Err(configuration(
            "client private key must contain exactly one PKCS#8 key",
        ));
    }

    let mut combined = Zeroizing::new(Vec::with_capacity(
        certificate.bytes.len().saturating_add(key.bytes.len() + 1),
    ));
    combined.extend_from_slice(&certificate.bytes);
    if !combined.ends_with(b"\n") {
        combined.push(b'\n');
    }
    combined.extend_from_slice(&key.bytes);
    let reqwest = Identity::from_pem(&combined)
        .map_err(|_| configuration("client certificate and private key are invalid"))?;
    let certificate_chain = certificate_sections
        .into_iter()
        .map(|(_, der)| CertificateDer::from(der))
        .collect();
    let private_key = PrivatePkcs8KeyDer::from(key_sections[0].1.clone()).into();
    Ok(LoadedIdentity {
        reqwest,
        certificate_chain,
        private_key,
    })
}

fn build_grpc_material(
    roots: Option<&LoadedRoots>,
    identity: Option<&LoadedIdentity>,
    server_name: &str,
) -> Result<GrpcTlsMaterial, ClientError> {
    let mut root_store = RootCertStore::empty();
    if let Some(roots) = roots {
        for certificate in &roots.rustls {
            root_store
                .add(certificate.clone())
                .map_err(|_| configuration("server CA bundle is invalid"))?;
        }
    }
    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let builder = RustlsClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&tokio_rustls::rustls::version::TLS13])
        .map_err(|_| configuration("TLS1.3 client could not be constructed"))?
        .with_root_certificates(root_store);
    let mut config = match identity {
        Some(identity) => builder
            .with_client_auth_cert(
                identity.certificate_chain.clone(),
                identity.private_key.clone_key(),
            )
            .map_err(|_| configuration("client certificate and private key are invalid"))?,
        None => builder.with_no_client_auth(),
    };
    config.alpn_protocols = vec![b"h2".to_vec()];
    config.enable_early_data = false;
    config.resumption = Resumption::disabled();
    let server_name = ServerName::try_from(server_name.to_owned())
        .map_err(|_| configuration("server_name is not canonical"))?;
    Ok(GrpcTlsMaterial {
        config: Arc::new(config),
        server_name,
        has_roots: roots.is_some(),
        has_identity: identity.is_some(),
    })
}

fn parse_sections(
    bytes: &[u8],
    category: &'static str,
) -> Result<Vec<(SectionKind, Vec<u8>)>, ClientError> {
    if bytes.is_empty() {
        return Err(configuration(format!("{category} is empty")));
    }
    <(SectionKind, Vec<u8>)>::pem_slice_iter(bytes)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| configuration(format!("{category} is invalid")))
}

fn validate_server_name(server_name: &str, url_host: Option<&str>) -> Result<(), ClientError> {
    if server_name.is_empty()
        || server_name.len() > 253
        || !server_name.is_ascii()
        || server_name.ends_with('.')
        || server_name.contains('*')
        || server_name
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
        return Err(configuration("server_name is not canonical"));
    }
    let canonical = if let Ok(address) = server_name.parse::<IpAddr>() {
        address.to_string()
    } else {
        validate_dns_name(server_name)?;
        server_name.to_ascii_lowercase()
    };
    let host = url_host.ok_or_else(|| configuration("base URL must include a host"))?;
    let canonical_host = host
        .parse::<IpAddr>()
        .map_or_else(|_| host.to_ascii_lowercase(), |address| address.to_string());
    if canonical != canonical_host || server_name != canonical {
        return Err(configuration(
            "server_name must exactly match the canonical base URL host",
        ));
    }
    Ok(())
}

fn validate_dns_name(name: &str) -> Result<(), ClientError> {
    if name.split('.').any(|label| {
        label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    }) {
        return Err(configuration("server_name is not canonical"));
    }
    Ok(())
}

fn configured<T>(value: &Option<T>) -> Option<&'static str> {
    value.as_ref().map(|_| "[CONFIGURED]")
}

fn configuration(message: impl Into<String>) -> ClientError {
    ClientError::configuration(message)
}

#[cfg(test)]
mod tests {
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    use rcgen::{CertifiedKey, generate_simple_self_signed};
    use tempfile::TempDir;

    use super::*;
    use crate::transport::ReqwestTransport;
    use crate::{Client, ClientConfig};

    fn write_private(directory: &TempDir, name: &str, bytes: &[u8]) -> PathBuf {
        let path = directory.path().join(name);
        fs::write(&path, bytes).unwrap();
        #[cfg(unix)]
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        path
    }

    #[test]
    fn valid_ca_and_identity_are_loaded_without_exposing_paths() {
        let directory = TempDir::new().unwrap();
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let ca = write_private(&directory, "ca.pem", cert.pem().as_bytes());
        let certificate = write_private(&directory, "client.pem", cert.pem().as_bytes());
        let key = write_private(
            &directory,
            "client.key",
            key_pair.serialize_pem().as_bytes(),
        );
        let paths = TlsClientPaths {
            server_ca_file: Some(ca.clone()),
            client_certificate_file: Some(certificate),
            client_private_key_file: Some(key),
            server_name: Some("localhost".to_owned()),
        };
        let material = load_tls_material("https", Some("localhost"), &paths).unwrap();
        assert!(material.is_configured());
        let debug = format!("{paths:?} {material:?}");
        assert!(!debug.contains(directory.path().to_str().unwrap()));
        assert!(!debug.contains("PRIVATE KEY"));
    }

    #[test]
    fn tls_combinations_and_server_name_are_fail_closed() {
        let directory = TempDir::new().unwrap();
        let key = write_private(&directory, "key.pem", b"not a key");
        let base = TlsClientPaths {
            client_private_key_file: Some(key),
            server_name: Some("localhost".to_owned()),
            ..TlsClientPaths::default()
        };
        assert!(load_tls_material("https", Some("localhost"), &base).is_err());
        assert!(load_tls_material("http", Some("localhost"), &base).is_err());

        for name in ["LOCALHOST", "localhost.", "*.localhost", "wrong.example"] {
            let paths = TlsClientPaths {
                server_ca_file: Some(directory.path().join("missing")),
                server_name: Some(name.to_owned()),
                ..TlsClientPaths::default()
            };
            assert!(load_tls_material("https", Some("localhost"), &paths).is_err());
        }
    }

    #[test]
    fn private_file_contract_and_pem_shape_are_enforced() {
        let directory = TempDir::new().unwrap();
        let empty = write_private(&directory, "empty.pem", b"");
        let paths = TlsClientPaths {
            server_ca_file: Some(empty),
            server_name: Some("localhost".to_owned()),
            ..TlsClientPaths::default()
        };
        assert!(load_tls_material("https", Some("localhost"), &paths).is_err());

        #[cfg(unix)]
        {
            let wide = write_private(&directory, "wide.pem", b"invalid");
            fs::set_permissions(&wide, fs::Permissions::from_mode(0o644)).unwrap();
            let paths = TlsClientPaths {
                server_ca_file: Some(wide),
                server_name: Some("localhost".to_owned()),
                ..TlsClientPaths::default()
            };
            assert!(load_tls_material("https", Some("localhost"), &paths).is_err());
        }
    }

    #[test]
    fn client_construction_checks_key_pair_and_custom_transport_conflict() {
        let directory = TempDir::new().unwrap();
        let first = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let second = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let ca = write_private(&directory, "ca.pem", first.cert.pem().as_bytes());
        let certificate = write_private(&directory, "client.pem", first.cert.pem().as_bytes());
        let key = write_private(
            &directory,
            "client.key",
            first.key_pair.serialize_pem().as_bytes(),
        );
        let configured = ClientConfig::builder("https://localhost", "secret-token")
            .server_ca_file(&ca)
            .client_certificate_file(&certificate)
            .client_private_key_file(&key)
            .server_name("localhost")
            .build()
            .unwrap();
        assert!(Client::new(configured.clone()).is_ok());

        let plain = ClientConfig::builder("https://localhost", "secret-token")
            .build()
            .unwrap();
        let custom = ReqwestTransport::new(&plain).unwrap();
        assert!(Client::with_transport(configured, std::sync::Arc::new(custom)).is_err());

        write_private(
            &directory,
            "client.key",
            second.key_pair.serialize_pem().as_bytes(),
        );
        assert!(
            ClientConfig::builder("https://localhost", "secret-token")
                .server_ca_file(ca)
                .client_certificate_file(certificate)
                .client_private_key_file(key)
                .server_name("localhost")
                .build()
                .is_err()
        );
    }
}
