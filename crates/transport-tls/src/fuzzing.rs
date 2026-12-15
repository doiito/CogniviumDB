//! Narrow entry points that exercise production TLS parsers from external fuzz targets.

use std::collections::BTreeSet;

use tokio_rustls::rustls::pki_types::{CertificateDer, CertificateRevocationListDer};

use crate::{
    MAXIMUM_CA_CERTIFICATES, MAXIMUM_CERTIFICATE_CHAIN, TransportTlsConfig, TransportTlsMode,
    extract_workload_identity,
    material::{
        TlsMaterial, build_server_material, parse_certificates, parse_crls, parse_private_key,
        parse_sections,
    },
    revocation::RevocationState,
};

const MAXIMUM_FUZZ_BYTES: usize = 1_048_576;
const MAXIMUM_SEGMENT_BYTES: usize = 256 * 1_024;
const EARLIEST_TEST_TIME: u64 = 946_684_800; // 2000-01-01T00:00:00Z
const TEST_TIME_SPAN: u64 = 3_155_760_001; // through 2100-01-01T00:00:00Z

/// Exercises strict configuration, PEM framing, material decoding and explicit-time assembly.
pub fn exercise_config_material(data: &[u8]) {
    if data.len() > MAXIMUM_FUZZ_BYTES {
        return;
    }
    let Some((&selector, payload)) = data.split_first() else {
        return;
    };
    match select_config_branch(selector) {
        0 => {
            let _ = TransportTlsConfig::from_json(payload, known_action);
        }
        1 => {
            let _ = parse_sections(payload);
        }
        2 => {
            let _ = parse_certificates(
                payload,
                MAXIMUM_CERTIFICATE_CHAIN,
                crate::TlsErrorKind::Certificate,
                "server certificate chain is invalid",
            );
        }
        3 => {
            let _ = parse_certificates(
                payload,
                MAXIMUM_CA_CERTIFICATES,
                crate::TlsErrorKind::Trust,
                "client trust anchors are invalid",
            );
        }
        4 => {
            let _ = parse_crls(payload);
        }
        5 => {
            if payload.len() as u64 <= crate::MAXIMUM_PRIVATE_KEY_PEM_BYTES {
                let _ = parse_private_key(payload);
            }
        }
        _ => exercise_combined_material(payload),
    }
}

/// Exercises leaf identity DER, CA/CRL state construction and anti-rollback succession.
pub fn exercise_x509_revocation(data: &[u8]) {
    if data.len() > MAXIMUM_FUZZ_BYTES {
        return;
    }
    let Some((&selector, payload)) = data.split_first() else {
        return;
    };
    match select_x509_branch(selector) {
        0 => {
            let domains = BTreeSet::from(["example.org".to_owned()]);
            let _ = extract_workload_identity(payload, 1, &domains);
        }
        1 => {
            let mut cursor = Cursor::new(payload);
            let _ = decode_state(&mut cursor).filter(|_| cursor.is_empty());
        }
        _ => {
            let mut cursor = Cursor::new(payload);
            let current = decode_state(&mut cursor);
            let candidate = decode_state(&mut cursor);
            if cursor.is_empty()
                && let (Some(Ok(current)), Some(Ok(candidate))) = (current, candidate)
            {
                let _ = current.validate_successor(&candidate);
            }
        }
    }
}

fn exercise_combined_material(payload: &[u8]) {
    let Some((mode, material, now)) = decode_combined_material(payload) else {
        return;
    };
    let _ = build_server_material(mode, material, now);
}

fn decode_combined_material(payload: &[u8]) -> Option<(TransportTlsMode, TlsMaterial<'_>, u64)> {
    let mut cursor = Cursor::new(payload);
    let mode_byte = cursor.byte()?;
    let now = cursor.normalized_time()?;
    let certificate_chain_pem = cursor.frame()?;
    let private_key_pem = cursor.frame()?;
    let client_ca_pem = cursor.optional_frame()?;
    let client_crl_pem = cursor.optional_frame()?;
    if !cursor.is_empty()
        || certificate_chain_pem.len() as u64 > crate::MAXIMUM_CERTIFICATE_PEM_BYTES
        || private_key_pem.len() as u64 > crate::MAXIMUM_PRIVATE_KEY_PEM_BYTES
        || client_ca_pem.is_some_and(|pem| pem.len() as u64 > crate::MAXIMUM_CA_PEM_BYTES)
        || client_crl_pem.is_some_and(|pem| pem.len() as u64 > crate::MAXIMUM_CRL_PEM_BYTES)
    {
        return None;
    }
    let mode = if mode_byte & 1 == 0 {
        TransportTlsMode::Server
    } else {
        TransportTlsMode::MutualSpiffe
    };
    Some((
        mode,
        TlsMaterial {
            certificate_chain_pem,
            private_key_pem,
            client_ca_pem,
            client_crl_pem,
        },
        now,
    ))
}

fn decode_state(cursor: &mut Cursor<'_>) -> Option<Result<RevocationState, crate::TlsError>> {
    let now = cursor.normalized_time()?;
    let authority_count = usize::from(cursor.byte()?);
    let crl_count = usize::from(cursor.byte()?);
    if authority_count > MAXIMUM_CA_CERTIFICATES || crl_count > crate::config::MAXIMUM_CRLS {
        return None;
    }

    let mut authorities = Vec::with_capacity(authority_count);
    for _ in 0..authority_count {
        authorities.push(CertificateDer::from(cursor.frame()?.to_vec()));
    }
    let mut crls = Vec::with_capacity(crl_count);
    for _ in 0..crl_count {
        crls.push(CertificateRevocationListDer::from(cursor.frame()?.to_vec()));
    }
    Some(RevocationState::build(&authorities, &crls, now))
}

struct Cursor<'a> {
    remaining: &'a [u8],
}

impl<'a> Cursor<'a> {
    const fn new(input: &'a [u8]) -> Self {
        Self { remaining: input }
    }

    fn byte(&mut self) -> Option<u8> {
        let (&value, remaining) = self.remaining.split_first()?;
        self.remaining = remaining;
        Some(value)
    }

    fn normalized_time(&mut self) -> Option<u64> {
        let raw = u64::from_le_bytes(self.take(8)?.try_into().ok()?);
        Some(EARLIEST_TEST_TIME + raw % TEST_TIME_SPAN)
    }

    fn optional_frame(&mut self) -> Option<Option<&'a [u8]>> {
        self.frame()
            .map(|value| (!value.is_empty()).then_some(value))
    }

    fn frame(&mut self) -> Option<&'a [u8]> {
        let length = usize::try_from(u32::from_le_bytes(self.take(4)?.try_into().ok()?)).ok()?;
        if length > MAXIMUM_SEGMENT_BYTES {
            return None;
        }
        self.take(length)
    }

    fn take(&mut self, length: usize) -> Option<&'a [u8]> {
        let (value, remaining) = self.remaining.split_at_checked(length)?;
        self.remaining = remaining;
        Some(value)
    }

    const fn is_empty(&self) -> bool {
        self.remaining.is_empty()
    }
}

const fn select_config_branch(selector: u8) -> u8 {
    match selector {
        b'J' => 0,
        b'P' => 1,
        b'C' => 2,
        b'A' => 3,
        b'R' => 4,
        b'K' => 5,
        b'M' => 6,
        other => other % 7,
    }
}

const fn select_x509_branch(selector: u8) -> u8 {
    match selector {
        b'I' => 0,
        b'R' => 1,
        b'S' => 2,
        other => other % 3,
    }
}

fn known_action(action: &str) -> bool {
    matches!(
        action,
        "metrics.read"
            | "knowledge.read"
            | "knowledge.write"
            | "knowledge.manage"
            | "schema.read"
            | "schema.manage"
            | "semantic.read"
            | "semantic.write"
            | "resource.read"
            | "resource.write"
            | "resource.manage"
            | "memory.read"
            | "memory.write"
            | "memory.manage"
            | "provenance.read"
            | "provenance.write"
            | "receipt.read"
            | "receipt.write"
            | "event.read"
            | "event.ack"
            | "query.execute"
            | "retrieval.execute"
            | "index.read"
            | "index.manage"
            | "audit.read"
            | "deletion.govern"
            | "replication.read"
            | "retention.read"
            | "retention.manage"
    )
}

#[cfg(test)]
mod tests {
    mod target_input {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../fuzz/fuzz_targets/support.rs"
        ));
    }

    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use rcgen::{
        BasicConstraints, CertificateParams, CertificateRevocationListParams, DistinguishedName,
        DnType, Ia5String, IsCa, KeyIdMethod, KeyPair, KeyUsagePurpose, SanType, SerialNumber,
        date_time_ymd,
    };

    use super::*;

    const NOW: u64 = 1_767_225_600;

    #[test]
    fn actual_target_decodes_committed_armored_seed_with_newline() {
        let seed =
            include_bytes!("../../../fuzz/corpus/tls-x509-revocation/valid_revocation_state");
        let decoded = decode_committed_seed(seed);
        let calls = std::cell::RefCell::new(Vec::new());
        target_input::exercise_input(seed, |payload| calls.borrow_mut().push(payload.to_vec()));
        let calls = calls.into_inner();
        assert_eq!(calls.len(), 2);
        assert!(calls[0] == seed);
        assert!(calls[1] == decoded);
    }

    #[test]
    fn actual_target_preserves_raw_inputs_and_rejects_malformed_armor() {
        for seed in [b"B64:%%%\n".as_slice(), b"B64:SQ==\n\n", b"Iraw DER"] {
            let count = std::cell::Cell::new(0);
            target_input::exercise_input(seed, |_| count.set(count.get() + 1));
            assert_eq!(count.get(), 1);
        }
    }

    #[test]
    fn committed_material_seed_exercises_real_server_assembly() {
        let seed = include_bytes!("../../../fuzz/corpus/tls-config-material/valid_server_material");
        let decoded = decode_committed_seed(seed);
        assert_eq!(decoded[0], b'M');
        let (mode, material, now) = decode_combined_material(&decoded[1..]).unwrap();
        assert!(build_server_material(mode, material, now).is_ok());
        let successes = std::cell::Cell::new(0);
        target_input::exercise_input(seed, |input| {
            exercise_config_material(input);
            if input.first() == Some(&b'M')
                && let Some((mode, material, now)) = decode_combined_material(&input[1..])
                && build_server_material(mode, material, now).is_ok()
            {
                successes.set(successes.get() + 1);
            }
        });
        assert_eq!(successes.get(), 1);
    }

    fn frame(output: &mut Vec<u8>, value: &[u8]) {
        output.extend_from_slice(&u32::try_from(value.len()).unwrap().to_le_bytes());
        output.extend_from_slice(value);
    }

    fn state_wire(authority: &[u8], crl: &[u8]) -> Vec<u8> {
        let mut wire = (NOW - EARLIEST_TEST_TIME).to_le_bytes().to_vec();
        wire.extend_from_slice(&[1, 1]);
        frame(&mut wire, authority);
        frame(&mut wire, crl);
        wire
    }

    struct TestAuthority {
        certificate: rcgen::Certificate,
        key: KeyPair,
    }

    fn authority(name_value: &str) -> TestAuthority {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        let mut name = DistinguishedName::new();
        name.push(DnType::CommonName, name_value);
        params.distinguished_name = name;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let key = KeyPair::generate().unwrap();
        let certificate = params.self_signed(&key).unwrap();
        TestAuthority { certificate, key }
    }

    fn crl(authority: &TestAuthority, number: u64, this_year: i32, next_year: i32) -> Vec<u8> {
        CertificateRevocationListParams {
            this_update: date_time_ymd(this_year, 1, 1),
            next_update: date_time_ymd(next_year, 1, 1),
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

    #[test]
    fn bounded_wire_rejects_truncation_oversize_and_trailing_bytes() {
        for seed in [
            b"".as_slice(),
            b"R".as_slice(),
            b"R12345678\x01\x00\xff\xff\xff\xff".as_slice(),
            b"S12345678\x00\x00trailing".as_slice(),
        ] {
            exercise_x509_revocation(seed);
        }
        let mut cursor = Cursor::new(&[0xff, 0xff, 0xff, 0xff]);
        assert!(cursor.frame().is_none());
    }

    #[test]
    fn valid_identity_and_revocation_seeds_reach_success_paths() {
        let mut identity = CertificateParams::new(Vec::<String>::new()).unwrap();
        identity.subject_alt_names = vec![SanType::URI(
            Ia5String::try_from("spiffe://example.org/agents/fuzzer".to_owned()).unwrap(),
        )];
        let identity_key = KeyPair::generate().unwrap();
        let identity = identity.self_signed(&identity_key).unwrap();
        let domains = BTreeSet::from(["example.org".to_owned()]);
        extract_workload_identity(identity.der(), 1, &domains).unwrap();
        let mut identity_seed = vec![b'I'];
        identity_seed.extend_from_slice(identity.der());
        exercise_x509_revocation(&identity_seed);

        let primary = authority("fuzz authority");
        let valid_crl = crl(&primary, 7, 2025, 2028);
        let wire = state_wire(primary.certificate.der(), &valid_crl);
        let mut cursor = Cursor::new(&wire);
        assert!(decode_state(&mut cursor).unwrap().is_ok());
        assert!(cursor.is_empty());
        let mut state_seed = vec![b'R'];
        state_seed.extend_from_slice(&wire);
        exercise_x509_revocation(&state_seed);
        validate_committed_seed(
            include_bytes!("../../../fuzz/corpus/tls-x509-revocation/valid_spiffe_leaf"),
            b'I',
        );
        validate_committed_seed(
            include_bytes!("../../../fuzz/corpus/tls-x509-revocation/valid_revocation_state"),
            b'R',
        );
        validate_committed_seed(
            include_bytes!("../../../fuzz/corpus/tls-x509-revocation/valid_equal_successor"),
            b'S',
        );
        validate_committed_seed(
            include_bytes!("../../../fuzz/corpus/tls-x509-revocation/crl_number_upgrade"),
            b'S',
        );
    }

    #[test]
    fn committed_expiry_signature_and_rollback_seeds_fail_closed() {
        for seed in [
            include_bytes!("../../../fuzz/corpus/tls-x509-revocation/expired_crl").as_slice(),
            include_bytes!("../../../fuzz/corpus/tls-x509-revocation/wrong_crl_signature")
                .as_slice(),
        ] {
            let decoded = decode_committed_seed(seed);
            assert_eq!(decoded.first(), Some(&b'R'));
            let mut cursor = Cursor::new(&decoded[1..]);
            assert!(decode_state(&mut cursor).unwrap().is_err());
            assert!(cursor.is_empty());
            exercise_x509_revocation(&decoded);
        }

        let decoded = decode_committed_seed(include_bytes!(
            "../../../fuzz/corpus/tls-x509-revocation/crl_number_rollback"
        ));
        assert_eq!(decoded.first(), Some(&b'S'));
        let mut cursor = Cursor::new(&decoded[1..]);
        let current = decode_state(&mut cursor).unwrap().unwrap();
        let candidate = decode_state(&mut cursor).unwrap().unwrap();
        assert!(cursor.is_empty());
        assert!(current.validate_successor(&candidate).is_err());
        exercise_x509_revocation(&decoded);
    }

    #[test]
    fn config_and_material_harnesses_accept_valid_and_adversarial_shapes() {
        let valid = br#"J{"format":"cognivium.transport-tls.v1","generation":1,"mode":"server","certificateChainFile":"/cert.pem","privateKeyFile":"/key.pem","connections":{"maximumConcurrent":2,"maximumPerIp":1},"handshake":{"timeoutMillis":1000,"maximumConcurrent":1,"acceptedQueue":1}}"#;
        exercise_config_material(valid);
        assert!(TransportTlsConfig::from_json(&valid[1..], known_action).is_ok());
        for seed in [
            b"".as_slice(),
            b"J{}".as_slice(),
            b"P-----BEGIN CERTIFICATE-----".as_slice(),
            b"Knot a key".as_slice(),
            b"M\0\0\0\0\0\0\0\0\0".as_slice(),
        ] {
            exercise_config_material(seed);
        }
    }

    fn validate_committed_seed(seed: &[u8], selector: u8) {
        let decoded = decode_committed_seed(seed);
        assert_eq!(decoded.first(), Some(&selector));
        match selector {
            b'I' => {
                let domains = BTreeSet::from(["example.org".to_owned()]);
                extract_workload_identity(&decoded[1..], 1, &domains).unwrap();
            }
            b'R' => {
                let mut cursor = Cursor::new(&decoded[1..]);
                assert!(decode_state(&mut cursor).unwrap().is_ok());
                assert!(cursor.is_empty());
            }
            b'S' => {
                let mut cursor = Cursor::new(&decoded[1..]);
                let current = decode_state(&mut cursor).unwrap().unwrap();
                let candidate = decode_state(&mut cursor).unwrap().unwrap();
                assert!(cursor.is_empty());
                current.validate_successor(&candidate).unwrap();
            }
            _ => unreachable!(),
        }
        exercise_x509_revocation(&decoded);
    }

    fn decode_committed_seed(seed: &[u8]) -> Vec<u8> {
        let seed = seed.strip_suffix(b"\n").unwrap_or(seed);
        STANDARD
            .decode(seed.strip_prefix(b"B64:").unwrap())
            .unwrap()
    }
}
