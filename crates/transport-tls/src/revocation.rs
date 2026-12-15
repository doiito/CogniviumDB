use std::{
    collections::{BTreeMap, BTreeSet},
    time::{SystemTime, UNIX_EPOCH},
};

use tokio_rustls::rustls::pki_types::{CertificateDer, CertificateRevocationListDer};
use x509_parser::{extensions::ParsedExtension, parse_x509_certificate, parse_x509_crl};

use crate::{TlsError, TlsErrorKind};

const MAXIMUM_CLOCK_SKEW_SECONDS: i64 = 300;
const MAXIMUM_CRL_NUMBER_BYTES: usize = 20;

type Fingerprint = [u8; 32];
type ScopeId = [u8; 32];

#[derive(Clone, Debug, PartialEq, Eq)]
struct RevocationRecord {
    number: Vec<u8>,
    digest: Fingerprint,
    next_update: u64,
}

/// Immutable revocation metadata bound to one TLS material snapshot.
///
/// The TLS verifier remains authoritative for certificate-path revocation. This state adds
/// activation-time freshness and signer checks plus cross-generation anti-rollback rules.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RevocationState {
    trust_anchors: BTreeSet<Fingerprint>,
    records: BTreeMap<ScopeId, RevocationRecord>,
    earliest_expiration: Option<u64>,
}

impl RevocationState {
    pub(crate) fn build(
        trust_anchors: &[CertificateDer<'_>],
        crls: &[CertificateRevocationListDer<'_>],
        now: u64,
    ) -> Result<Self, TlsError> {
        let now = i64::try_from(now).map_err(|_| invalid_crl())?;
        let mut trust_fingerprints = BTreeSet::new();
        for certificate in trust_anchors {
            let authority = parse_certificate(certificate.as_ref())?;
            trust_fingerprints.insert(authority_id(&authority));
        }

        let mut records = BTreeMap::new();
        let mut earliest_expiration = None;
        for crl_der in crls {
            let der = crl_der.as_ref();
            let (remaining, crl) = parse_x509_crl(der).map_err(|_| invalid_crl())?;
            if !remaining.is_empty() || crl.as_raw().len() != der.len() {
                return Err(invalid_crl());
            }
            crl.tbs_cert_list
                .extensions_map()
                .map_err(|_| invalid_crl())?;

            let this_update = crl.last_update().timestamp();
            let next_update = crl.next_update().ok_or_else(invalid_crl)?.timestamp();
            if this_update > now.saturating_add(MAXIMUM_CLOCK_SKEW_SECONDS)
                || next_update <= now
                || next_update <= this_update
            {
                return Err(TlsError::new(
                    TlsErrorKind::Revocation,
                    "client CRL is outside its activation window",
                ));
            }
            let next_update = u64::try_from(next_update).map_err(|_| invalid_crl())?;
            let number = normalize_number(crl.crl_number().ok_or_else(invalid_crl)?.to_bytes_be())?;

            let issuer = crl.issuer().as_raw();
            let mut signature_verified = false;
            for certificate in trust_anchors {
                let authority = parse_certificate(certificate.as_ref())?;
                if authority.subject().as_raw() == issuer
                    && crl.verify_signature(authority.public_key()).is_ok()
                {
                    signature_verified = true;
                    break;
                }
            }
            if !signature_verified {
                return Err(TlsError::new(
                    TlsErrorKind::Revocation,
                    "client CRL is not signed by a current trust anchor",
                ));
            }

            let scope = scope_id(issuer, issuing_distribution_point(&crl)?);
            let record = RevocationRecord {
                number,
                digest: fingerprint(der),
                next_update,
            };
            if records.insert(scope, record).is_some() {
                return Err(TlsError::new(
                    TlsErrorKind::Revocation,
                    "client CRL bundle contains a duplicate scope",
                ));
            }
            earliest_expiration = Some(
                earliest_expiration.map_or(next_update, |current: u64| current.min(next_update)),
            );
        }

        Ok(Self {
            trust_anchors: trust_fingerprints,
            records,
            earliest_expiration,
        })
    }

    pub(crate) fn validate_successor(&self, candidate: &Self) -> Result<(), TlsError> {
        let trusts_overlap = self
            .trust_anchors
            .iter()
            .any(|fingerprint| candidate.trust_anchors.contains(fingerprint));
        if !trusts_overlap {
            return Ok(());
        }

        for (scope, current) in &self.records {
            let next = candidate.records.get(scope).ok_or_else(|| {
                TlsError::new(
                    TlsErrorKind::Revocation,
                    "client CRL scope cannot be removed while trust anchors overlap",
                )
            })?;
            match compare_number(&next.number, &current.number) {
                std::cmp::Ordering::Less => {
                    return Err(TlsError::new(
                        TlsErrorKind::Revocation,
                        "client CRL number cannot decrease",
                    ));
                }
                std::cmp::Ordering::Equal if next.digest != current.digest => {
                    return Err(TlsError::new(
                        TlsErrorKind::Revocation,
                        "a client CRL number cannot identify different content",
                    ));
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(crate) fn is_available_at(&self, now: u64) -> bool {
        self.earliest_expiration
            .is_none_or(|deadline| now < deadline)
    }

    pub(crate) const fn expiration(&self) -> Option<u64> {
        self.earliest_expiration
    }

    #[cfg(test)]
    pub(crate) fn with_expiration(earliest_expiration: u64) -> Self {
        Self {
            earliest_expiration: Some(earliest_expiration),
            ..Self::default()
        }
    }
}

pub(crate) fn unix_time_now() -> Result<u64, TlsError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|_| {
            TlsError::new(
                TlsErrorKind::Revocation,
                "system time is invalid for TLS revocation checks",
            )
        })
}

fn parse_certificate(
    der: &[u8],
) -> Result<x509_parser::certificate::X509Certificate<'_>, TlsError> {
    let (remaining, certificate) = parse_x509_certificate(der).map_err(|_| invalid_trust())?;
    if !remaining.is_empty() || certificate.as_raw().len() != der.len() {
        return Err(invalid_trust());
    }
    Ok(certificate)
}

fn issuing_distribution_point<'a>(
    crl: &'a x509_parser::revocation_list::CertificateRevocationList<'a>,
) -> Result<Option<&'a [u8]>, TlsError> {
    let mut value = None;
    for extension in crl.extensions() {
        if matches!(
            extension.parsed_extension(),
            ParsedExtension::IssuingDistributionPoint(_)
        ) && value.replace(extension.value).is_some()
        {
            return Err(invalid_crl());
        }
    }
    Ok(value)
}

fn scope_id(issuer: &[u8], issuing_distribution_point: Option<&[u8]>) -> ScopeId {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.transport-tls.crl-scope.v1\0");
    hash_framed(&mut hasher, issuer);
    match issuing_distribution_point {
        Some(value) => {
            hasher.update(&[1]);
            hash_framed(&mut hasher, value);
        }
        None => {
            hasher.update(&[0]);
        }
    }
    *hasher.finalize().as_bytes()
}

fn authority_id(authority: &x509_parser::certificate::X509Certificate<'_>) -> Fingerprint {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.transport-tls.trust-authority.v1\0");
    hash_framed(&mut hasher, authority.subject().as_raw());
    hash_framed(&mut hasher, authority.public_key().raw);
    *hasher.finalize().as_bytes()
}

fn hash_framed(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

fn fingerprint(value: &[u8]) -> Fingerprint {
    *blake3::hash(value).as_bytes()
}

fn normalize_number(mut bytes: Vec<u8>) -> Result<Vec<u8>, TlsError> {
    let first_nonzero = bytes.iter().position(|byte| *byte != 0);
    bytes = first_nonzero.map_or_else(|| vec![0], |offset| bytes.split_off(offset));
    if bytes.len() > MAXIMUM_CRL_NUMBER_BYTES {
        return Err(invalid_crl());
    }
    Ok(bytes)
}

fn compare_number(left: &[u8], right: &[u8]) -> std::cmp::Ordering {
    left.len().cmp(&right.len()).then_with(|| left.cmp(right))
}

const fn invalid_crl() -> TlsError {
    TlsError::new(TlsErrorKind::Revocation, "client CRL bundle is invalid")
}

const fn invalid_trust() -> TlsError {
    TlsError::new(TlsErrorKind::Trust, "client trust anchors are invalid")
}

#[cfg(test)]
mod tests {
    use rcgen::{
        BasicConstraints, Certificate, CertificateParams, CertificateRevocationListParams,
        DistinguishedName, DnType, IsCa, KeyIdMethod, KeyPair, KeyUsagePurpose, SerialNumber,
        date_time_ymd,
    };

    use super::*;

    const NOW: u64 = 1_767_225_600; // 2026-01-01T00:00:00Z

    struct Authority {
        certificate: Certificate,
        key: KeyPair,
    }

    fn authority_parameters(name: &str) -> CertificateParams {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        let mut distinguished_name = DistinguishedName::new();
        distinguished_name.push(DnType::CommonName, name);
        params.distinguished_name = distinguished_name;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        params
    }

    fn authority(name: &str) -> Authority {
        let params = authority_parameters(name);
        let key = KeyPair::generate().unwrap();
        let certificate = params.self_signed(&key).unwrap();
        Authority { certificate, key }
    }

    fn crl(authority: &Authority, number: u64, first_year: i32, last_year: i32) -> Vec<u8> {
        CertificateRevocationListParams {
            this_update: date_time_ymd(first_year, 1, 1),
            next_update: date_time_ymd(last_year, 1, 1),
            crl_number: SerialNumber::from(number),
            issuing_distribution_point: None,
            revoked_certs: Vec::new(),
            key_identifier_method: KeyIdMethod::Sha256,
        }
        .signed_by(&authority.certificate, &authority.key)
        .unwrap()
        .der()
        .to_vec()
    }

    fn state(authority: &Authority, crl: Option<Vec<u8>>) -> Result<RevocationState, TlsError> {
        let anchors = [CertificateDer::from(authority.certificate.der().to_vec())];
        let crls = crl
            .map(CertificateRevocationListDer::from)
            .into_iter()
            .collect::<Vec<_>>();
        RevocationState::build(&anchors, &crls, NOW)
    }

    #[test]
    fn validates_signature_freshness_and_expiration_boundary() {
        let first = authority("first");
        let second = authority("second");
        let fresh_der = crl(&first, 7, 2025, 2028);
        let fresh = state(&first, Some(fresh_der.clone())).unwrap();
        assert!(fresh.is_available_at(NOW));
        assert!(fresh.is_available_at(1_830_297_599));
        assert!(!fresh.is_available_at(1_830_297_600));

        assert_eq!(
            state(&second, Some(fresh_der)).unwrap_err().kind(),
            TlsErrorKind::Revocation
        );
        assert_eq!(
            state(&first, Some(crl(&first, 8, 2024, 2025)))
                .unwrap_err()
                .kind(),
            TlsErrorKind::Revocation
        );
    }

    #[test]
    fn enforces_monotonicity_only_while_trust_sets_overlap() {
        let first = authority("first");
        let second = authority("second");
        let current = state(&first, Some(crl(&first, 7, 2025, 2028))).unwrap();
        let higher = state(&first, Some(crl(&first, 8, 2025, 2028))).unwrap();
        current.validate_successor(&higher).unwrap();

        let lower = state(&first, Some(crl(&first, 6, 2025, 2028))).unwrap();
        assert!(current.validate_successor(&lower).is_err());
        let changed = state(&first, Some(crl(&first, 7, 2024, 2028))).unwrap();
        assert!(current.validate_successor(&changed).is_err());
        assert!(
            current
                .validate_successor(&state(&first, None).unwrap())
                .is_err()
        );

        let replacement = state(&second, None).unwrap();
        current.validate_successor(&replacement).unwrap();
    }

    #[test]
    fn rejects_duplicate_scope() {
        let authority = authority("duplicate");
        let der = crl(&authority, 1, 2025, 2028);
        let anchors = [CertificateDer::from(authority.certificate.der().to_vec())];
        let crls = [
            CertificateRevocationListDer::from(der.clone()),
            CertificateRevocationListDer::from(der),
        ];
        assert!(RevocationState::build(&anchors, &crls, NOW).is_err());
    }

    #[test]
    fn authority_identity_is_stable_across_certificate_reissuance() {
        let key = KeyPair::generate().unwrap();
        let mut first_params = authority_parameters("stable-authority");
        first_params.serial_number = Some(SerialNumber::from(1_u64));
        let first = first_params.self_signed(&key).unwrap();
        let mut second_params = authority_parameters("stable-authority");
        second_params.serial_number = Some(SerialNumber::from(2_u64));
        let second = second_params.self_signed(&key).unwrap();
        assert_ne!(first.der(), second.der());

        let first = parse_certificate(first.der()).unwrap();
        let second = parse_certificate(second.der()).unwrap();
        assert_eq!(authority_id(&first), authority_id(&second));
    }
}
