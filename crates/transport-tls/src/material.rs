use std::sync::Arc;

use tokio_rustls::rustls::pki_types::{
    CertificateDer, CertificateRevocationListDer, PrivateKeyDer, PrivatePkcs8KeyDer,
    pem::{PemObject, SectionKind},
};
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::{RootCertStore, ServerConfig};

use crate::{
    MAXIMUM_CA_CERTIFICATES, MAXIMUM_CERTIFICATE_CHAIN, TlsError, TlsErrorKind, TransportTlsMode,
    revocation::{RevocationState, unix_time_now},
};

pub struct TlsMaterial<'a> {
    pub certificate_chain_pem: &'a [u8],
    pub private_key_pem: &'a [u8],
    pub client_ca_pem: Option<&'a [u8]>,
    pub client_crl_pem: Option<&'a [u8]>,
}

impl std::fmt::Debug for TlsMaterial<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TlsMaterial")
            .field("certificate_chain_pem", &"[REDACTED]")
            .field("private_key_pem", &"[REDACTED]")
            .field("client_ca_pem", &self.client_ca_pem.map(|_| "[REDACTED]"))
            .field("client_crl_pem", &self.client_crl_pem.map(|_| "[REDACTED]"))
            .finish()
    }
}

pub fn build_server_config(
    mode: TransportTlsMode,
    material: TlsMaterial<'_>,
) -> Result<Arc<ServerConfig>, TlsError> {
    Ok(build_server_material(mode, material, unix_time_now()?)?.server_config)
}

pub(crate) struct ServerMaterial {
    pub(crate) server_config: Arc<ServerConfig>,
    pub(crate) revocation: RevocationState,
}

pub(crate) fn build_server_material(
    mode: TransportTlsMode,
    material: TlsMaterial<'_>,
    now: u64,
) -> Result<ServerMaterial, TlsError> {
    let certificates = parse_certificates(
        material.certificate_chain_pem,
        MAXIMUM_CERTIFICATE_CHAIN,
        TlsErrorKind::Certificate,
        "server certificate chain is invalid",
    )?;
    let key = parse_private_key(material.private_key_pem)?;
    let builder =
        ServerConfig::builder_with_protocol_versions(&[&tokio_rustls::rustls::version::TLS13]);
    let (server, revocation) = match mode {
        TransportTlsMode::Server => {
            if material.client_ca_pem.is_some() || material.client_crl_pem.is_some() {
                return Err(TlsError::new(
                    TlsErrorKind::Configuration,
                    "server TLS mode cannot contain client trust material",
                ));
            }
            (
                builder
                    .with_no_client_auth()
                    .with_single_cert(certificates, key),
                RevocationState::default(),
            )
        }
        TransportTlsMode::MutualSpiffe => {
            let ca = material.client_ca_pem.ok_or_else(|| {
                TlsError::new(
                    TlsErrorKind::Trust,
                    "mutual TLS requires client trust anchors",
                )
            })?;
            let roots = parse_certificates(
                ca,
                MAXIMUM_CA_CERTIFICATES,
                TlsErrorKind::Trust,
                "client trust anchors are invalid",
            )?;
            let crls = material.client_crl_pem.map(parse_crls).transpose()?;
            let revocation = RevocationState::build(&roots, crls.as_deref().unwrap_or(&[]), now)?;
            let mut store = RootCertStore::empty();
            for root in &roots {
                store.add(root.clone()).map_err(|_| {
                    TlsError::new(TlsErrorKind::Trust, "client trust anchors are invalid")
                })?;
            }
            let mut verifier = WebPkiClientVerifier::builder(Arc::new(store));
            if let Some(crls) = crls {
                verifier = verifier.with_crls(crls).enforce_revocation_expiration();
            }
            let verifier = verifier.build().map_err(|_| {
                TlsError::new(
                    TlsErrorKind::Trust,
                    "client certificate verifier is invalid",
                )
            })?;
            (
                builder
                    .with_client_cert_verifier(verifier)
                    .with_single_cert(certificates, key),
                revocation,
            )
        }
    };
    let mut server = server.map_err(|_| {
        TlsError::new(
            TlsErrorKind::Certificate,
            "server certificate and private key are invalid",
        )
    })?;
    server.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    server.max_early_data_size = 0;
    Ok(ServerMaterial {
        server_config: Arc::new(server),
        revocation,
    })
}

pub(crate) fn parse_certificates(
    pem: &[u8],
    maximum: usize,
    kind: TlsErrorKind,
    message: &'static str,
) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    let sections = parse_sections(pem).map_err(|_| TlsError::new(kind, message))?;
    if sections.is_empty()
        || sections.len() > maximum
        || sections
            .iter()
            .any(|(section, _)| *section != SectionKind::Certificate)
    {
        return Err(TlsError::new(kind, message));
    }
    Ok(sections
        .into_iter()
        .map(|(_, der)| CertificateDer::from(der))
        .collect())
}

pub(crate) fn parse_crls(
    pem: &[u8],
) -> Result<Vec<CertificateRevocationListDer<'static>>, TlsError> {
    let sections = parse_sections(pem)
        .map_err(|_| TlsError::new(TlsErrorKind::Revocation, "client CRL bundle is invalid"))?;
    if sections.is_empty()
        || sections.len() > super::config::MAXIMUM_CRLS
        || sections
            .iter()
            .any(|(section, _)| *section != SectionKind::Crl)
    {
        return Err(TlsError::new(
            TlsErrorKind::Revocation,
            "client CRL bundle is invalid",
        ));
    }
    Ok(sections
        .into_iter()
        .map(|(_, der)| CertificateRevocationListDer::from(der))
        .collect())
}

pub(crate) fn parse_private_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, TlsError> {
    let mut keys = parse_sections(pem)?;
    if keys.len() != 1 || keys[0].0 != SectionKind::PrivateKey {
        return Err(TlsError::new(
            TlsErrorKind::PrivateKey,
            "server private key must contain exactly one PKCS#8 key",
        ));
    }
    Ok(PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
        keys.remove(0).1,
    )))
}

pub(crate) fn parse_sections(pem: &[u8]) -> Result<Vec<(SectionKind, Vec<u8>)>, TlsError> {
    <(SectionKind, Vec<u8>)>::pem_slice_iter(pem)
        .collect::<Result<_, _>>()
        .map_err(|_| TlsError::new(TlsErrorKind::Certificate, "PEM material is invalid"))
}

#[cfg(test)]
mod tests {
    use rcgen::{CertifiedKey, generate_simple_self_signed};

    use super::*;

    fn identity() -> CertifiedKey {
        generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap()
    }

    #[test]
    fn extracted_key_parser_preserves_framing_and_section_error_kinds() {
        let framing = b"-----BEGIN PRIVATE KEY-----\n!\n-----END PRIVATE KEY-----\n";
        assert_eq!(
            parse_private_key(framing).unwrap_err().kind(),
            TlsErrorKind::Certificate
        );
        let certificate = identity().cert.pem();
        assert_eq!(
            parse_private_key(certificate.as_bytes())
                .unwrap_err()
                .kind(),
            TlsErrorKind::PrivateKey
        );
    }

    #[test]
    fn server_configuration_is_tls13_only_and_redacts_material() {
        let CertifiedKey { cert, key_pair } = identity();
        let certificate = cert.pem();
        let key = key_pair.serialize_pem();
        let material = TlsMaterial {
            certificate_chain_pem: certificate.as_bytes(),
            private_key_pem: key.as_bytes(),
            client_ca_pem: None,
            client_crl_pem: None,
        };
        assert!(!format!("{material:?}").contains("PRIVATE KEY"));
        let config = build_server_config(TransportTlsMode::Server, material).unwrap();
        assert_eq!(
            config.alpn_protocols,
            [b"h2".as_slice(), b"http/1.1".as_slice()]
        );
        assert_eq!(config.max_early_data_size, 0);
    }

    #[test]
    fn wrong_key_and_client_material_in_server_mode_fail() {
        let first = identity();
        let second = identity();
        let result = build_server_config(
            TransportTlsMode::Server,
            TlsMaterial {
                certificate_chain_pem: first.cert.pem().as_bytes(),
                private_key_pem: second.key_pair.serialize_pem().as_bytes(),
                client_ca_pem: None,
                client_crl_pem: None,
            },
        );
        assert!(result.is_err());

        let first_key = first.key_pair.serialize_pem();
        let second_key = second.key_pair.serialize_pem();
        let multiple_keys = format!("{first_key}{second_key}");
        assert!(
            build_server_config(
                TransportTlsMode::Server,
                TlsMaterial {
                    certificate_chain_pem: first.cert.pem().as_bytes(),
                    private_key_pem: multiple_keys.as_bytes(),
                    client_ca_pem: None,
                    client_crl_pem: None,
                }
            )
            .is_err()
        );

        let certificate = first.cert.pem();
        let key = first.key_pair.serialize_pem();
        assert!(
            build_server_config(
                TransportTlsMode::Server,
                TlsMaterial {
                    certificate_chain_pem: certificate.as_bytes(),
                    private_key_pem: key.as_bytes(),
                    client_ca_pem: Some(certificate.as_bytes()),
                    client_crl_pem: None,
                }
            )
            .is_err()
        );
    }

    #[test]
    fn mutual_mode_requires_and_accepts_a_root_store() {
        let CertifiedKey { cert, key_pair } = identity();
        let certificate = cert.pem();
        let key = key_pair.serialize_pem();
        assert!(
            build_server_config(
                TransportTlsMode::MutualSpiffe,
                TlsMaterial {
                    certificate_chain_pem: certificate.as_bytes(),
                    private_key_pem: key.as_bytes(),
                    client_ca_pem: Some(certificate.as_bytes()),
                    client_crl_pem: None,
                }
            )
            .is_ok()
        );
    }
}
