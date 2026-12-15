use std::{collections::BTreeSet, fmt};

use x509_parser::{extensions::GeneralName, parse_x509_certificate};

use crate::config::validate_trust_domain;
use crate::{TlsError, TlsErrorKind};

const PREFIX: &str = "spiffe://";
const MAXIMUM_IDENTITY_BYTES: usize = 2_048;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SpiffeId {
    value: String,
    trust_domain_end: usize,
}

impl SpiffeId {
    pub fn parse(value: &str) -> Result<Self, TlsError> {
        if value.len() > MAXIMUM_IDENTITY_BYTES || !value.is_ascii() || !value.starts_with(PREFIX) {
            return Err(identity_error());
        }
        let remainder = &value[PREFIX.len()..];
        let (trust_domain, path) = remainder.split_once('/').ok_or_else(identity_error)?;
        if !validate_trust_domain(trust_domain)
            || path.is_empty()
            || path.split('/').any(|segment| {
                segment.is_empty()
                    || matches!(segment, "." | "..")
                    || segment.bytes().any(|byte| {
                        !(byte.is_ascii_alphanumeric()
                            || matches!(byte, b'.' | b'_' | b'-' | b'~' | b':' | b'@'))
                    })
            })
        {
            return Err(identity_error());
        }
        Ok(Self {
            value: value.to_owned(),
            trust_domain_end: PREFIX.len() + trust_domain.len(),
        })
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.value
    }

    #[must_use]
    pub fn trust_domain(&self) -> &str {
        &self.value[PREFIX.len()..self.trust_domain_end]
    }
}

impl fmt::Debug for SpiffeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SpiffeId([REDACTED])")
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct TransportSession {
    generation: u64,
    identity: Option<SpiffeId>,
    leaf_fingerprint: Option<[u8; 32]>,
}

impl TransportSession {
    #[must_use]
    pub const fn server_authenticated(generation: u64) -> Self {
        Self {
            generation,
            identity: None,
            leaf_fingerprint: None,
        }
    }

    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    #[must_use]
    pub fn identity(&self) -> Option<&SpiffeId> {
        self.identity.as_ref()
    }

    #[must_use]
    pub const fn leaf_fingerprint(&self) -> Option<&[u8; 32]> {
        self.leaf_fingerprint.as_ref()
    }

    #[must_use]
    pub const fn is_mutual_tls(&self) -> bool {
        self.identity.is_some()
    }
}

impl fmt::Debug for TransportSession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TransportSession")
            .field("generation", &self.generation)
            .field("identity", &"[REDACTED]")
            .field("leaf_fingerprint", &"[REDACTED]")
            .finish()
    }
}

pub fn extract_workload_identity(
    leaf_certificate_der: &[u8],
    generation: u64,
    trust_domains: &BTreeSet<String>,
) -> Result<TransportSession, TlsError> {
    if generation == 0 || trust_domains.is_empty() {
        return Err(identity_error());
    }
    let (remainder, certificate) = parse_x509_certificate(leaf_certificate_der)
        .map_err(|_| TlsError::new(TlsErrorKind::Certificate, "client certificate is invalid"))?;
    if !remainder.is_empty() {
        return Err(TlsError::new(
            TlsErrorKind::Certificate,
            "client certificate has trailing DER content",
        ));
    }
    let san = certificate
        .subject_alternative_name()
        .map_err(|_| identity_error())?
        .ok_or_else(identity_error)?;
    let mut selected = None;
    for name in &san.value.general_names {
        let GeneralName::URI(value) = name else {
            continue;
        };
        if !value.starts_with(PREFIX) {
            continue;
        }
        let candidate = SpiffeId::parse(value)?;
        if selected.is_some() || !trust_domains.contains(candidate.trust_domain()) {
            return Err(identity_error());
        }
        selected = Some(candidate);
    }
    let identity = selected.ok_or_else(identity_error)?;
    Ok(TransportSession {
        generation,
        identity: Some(identity),
        leaf_fingerprint: Some(*blake3::hash(leaf_certificate_der).as_bytes()),
    })
}

const fn identity_error() -> TlsError {
    TlsError::new(
        TlsErrorKind::Identity,
        "client workload identity is invalid",
    )
}

#[cfg(test)]
mod tests {
    use rcgen::{CertificateParams, Ia5String, KeyPair, SanType};

    use super::*;

    fn certificate(uris: &[&str]) -> Vec<u8> {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.subject_alt_names = uris
            .iter()
            .map(|uri| SanType::URI(Ia5String::try_from((*uri).to_owned()).unwrap()))
            .collect();
        let key = KeyPair::generate().unwrap();
        params.self_signed(&key).unwrap().der().to_vec()
    }

    fn domains() -> BTreeSet<String> {
        ["example.org".to_owned()].into_iter().collect()
    }

    #[test]
    fn strict_spiffe_grammar_and_redaction() {
        let identity = SpiffeId::parse("spiffe://example.org/agents/reader").unwrap();
        assert_eq!(identity.trust_domain(), "example.org");
        assert_eq!(identity.as_str(), "spiffe://example.org/agents/reader");
        assert!(!format!("{identity:?}").contains("example.org"));
        for value in [
            "SPIFFE://example.org/a",
            "spiffe://Example.org/a",
            "spiffe://example.org/",
            "spiffe://example.org/a//b",
            "spiffe://example.org/a/../b",
            "spiffe://example.org/a?query",
            "spiffe://example.org/a%2fb",
            "spiffe://user@example.org/a",
        ] {
            assert!(SpiffeId::parse(value).is_err(), "{value}");
        }
    }

    #[test]
    fn leaf_must_have_one_allowed_spiffe_uri() {
        let der = certificate(&["spiffe://example.org/agents/reader"]);
        let session = extract_workload_identity(&der, 9, &domains()).unwrap();
        assert_eq!(session.generation(), 9);
        assert_eq!(session.identity().unwrap().trust_domain(), "example.org");
        assert_eq!(
            session.leaf_fingerprint().unwrap(),
            blake3::hash(&der).as_bytes()
        );
        assert!(session.is_mutual_tls());
        assert!(!format!("{session:?}").contains("example.org"));

        let server = TransportSession::server_authenticated(9);
        assert!(!server.is_mutual_tls());
        assert!(server.identity().is_none());

        for uris in [
            vec![],
            vec!["https://example.org/agent"],
            vec!["spiffe://other.example/agent"],
            vec![
                "spiffe://example.org/agent-a",
                "spiffe://example.org/agent-b",
            ],
        ] {
            assert!(extract_workload_identity(&certificate(&uris), 9, &domains()).is_err());
        }
    }
}
