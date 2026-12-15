use std::path::Path;

use rcgen::{
    BasicConstraints, Certificate, CertificateParams, CertificateRevocationListParams,
    DistinguishedName, DnType, ExtendedKeyUsagePurpose, Ia5String, IsCa, KeyIdMethod, KeyPair,
    KeyUsagePurpose, RevokedCertParams, SanType, SerialNumber,
};
use time::{Duration, OffsetDateTime};

use crate::private_file::write_private;

const SPIFFE_ID: &str = "spiffe://example.org/agents/reader";

pub struct ClientIdentity {
    certificate_der: Vec<u8>,
    private_key_der: Vec<u8>,
}

impl ClientIdentity {
    pub fn certificate_der(&self) -> &[u8] {
        &self.certificate_der
    }

    pub fn private_key_der(&self) -> &[u8] {
        &self.private_key_der
    }
}

pub struct AuthorityFixture {
    label: &'static str,
    root: Certificate,
    root_key: KeyPair,
    root_pem: Vec<u8>,
    root_der: Vec<u8>,
    server_pem: Vec<u8>,
    server_key_pem: Vec<u8>,
    pub first_client: ClientIdentity,
    pub second_client: ClientIdentity,
}

impl AuthorityFixture {
    pub fn new(label: &'static str, first_serial: u64, second_serial: u64) -> Self {
        let (root, root_key) = authority(label);
        let (server, server_key) = server_identity(&root, &root_key);
        let first_client = client_identity(&root, &root_key, first_serial);
        let second_client = client_identity(&root, &root_key, second_serial);
        Self {
            label,
            root_pem: root.pem().into_bytes(),
            root_der: root.der().to_vec(),
            server_pem: server.pem().into_bytes(),
            server_key_pem: server_key.serialize_pem().into_bytes(),
            first_client,
            second_client,
            root,
            root_key,
        }
    }

    pub fn root_der(&self) -> &[u8] {
        &self.root_der
    }

    pub fn write_to(&self, root: &Path) {
        write_private(
            &root.join(format!("server-{}.pem", self.label)),
            &self.server_pem,
        );
        write_private(
            &root.join(format!("server-{}.key", self.label)),
            &self.server_key_pem,
        );
        write_private(
            &root.join(format!("client-ca-{}.pem", self.label)),
            &self.root_pem,
        );
    }

    #[allow(dead_code)] // Used by the performance consumer, not rotation scenarios.
    pub fn fresh_non_revoking_crl(&self) -> Vec<u8> {
        let now = OffsetDateTime::now_utc();
        crl(
            &self.root,
            &self.root_key,
            1,
            now - Duration::minutes(1),
            now + Duration::hours(1),
            None,
        )
    }
}

pub struct RotationCertificates {
    pub authority_a: AuthorityFixture,
    pub authority_b: AuthorityFixture,
    fresh_a_two_pem: Vec<u8>,
    expired_a_three_pem: Vec<u8>,
    fresh_a_four_pem: Vec<u8>,
}

impl RotationCertificates {
    pub fn new() -> Self {
        let now = OffsetDateTime::now_utc();
        let authority_a = AuthorityFixture::new("a", 101, 102);
        let authority_b = AuthorityFixture::new("b", 201, 202);
        let fresh_a_two_pem = crl(
            &authority_a.root,
            &authority_a.root_key,
            2,
            now - Duration::minutes(1),
            now + Duration::hours(1),
            Some(101),
        );
        let expired_a_three_pem = crl(
            &authority_a.root,
            &authority_a.root_key,
            3,
            now - Duration::hours(2),
            now - Duration::hours(1),
            Some(101),
        );
        let fresh_a_four_pem = crl(
            &authority_a.root,
            &authority_a.root_key,
            4,
            now - Duration::minutes(1),
            now + Duration::hours(1),
            Some(101),
        );
        Self {
            authority_a,
            authority_b,
            fresh_a_two_pem,
            expired_a_three_pem,
            fresh_a_four_pem,
        }
    }

    pub fn write_base_materials(&self, root: &Path) {
        self.authority_a.write_to(root);
        self.authority_b.write_to(root);
    }

    pub fn publish_rotation_materials(&self, root: &Path) {
        write_private(&root.join("crl-a-2.pem"), &self.fresh_a_two_pem);
        write_private(&root.join("crl-a-3-expired.pem"), &self.expired_a_three_pem);
        write_private(&root.join("crl-a-4-fresh.pem"), &self.fresh_a_four_pem);
    }

    pub fn publish_short_crl(&self, root: &Path) -> u64 {
        let now = OffsetDateTime::now_utc();
        let expiration = now + Duration::seconds(12);
        let short = crl(
            &self.authority_a.root,
            &self.authority_a.root_key,
            3,
            now - Duration::minutes(1),
            expiration,
            Some(101),
        );
        write_private(&root.join("crl-a-3-short.pem"), &short);
        u64::try_from(expiration.unix_timestamp()).unwrap()
    }
}

pub fn configuration(root: &Path, generation: u64, authority: &str, crl: Option<&str>) -> Vec<u8> {
    let mut value = serde_json::json!({
        "format":"cognivium.transport-tls.v1",
        "generation":generation,
        "mode":"mutual-spiffe",
        "certificateChainFile":root.join(format!("server-{authority}.pem")).to_str().unwrap(),
        "privateKeyFile":root.join(format!("server-{authority}.key")).to_str().unwrap(),
        "clientCaFile":root.join(format!("client-ca-{authority}.pem")).to_str().unwrap(),
        "trustDomains":["example.org"],
        "bindings":[{
            "identity":SPIFFE_ID,
            "tenants":["tenant-a"],
            "subjects":["agent-a"],
            "actions":["metrics.read"]
        }],
        "connections":{
            "maximumConcurrent":32,
            "maximumPerIp":16
        },
        "handshake":{
            "timeoutMillis":1000,
            "maximumConcurrent":8,
            "acceptedQueue":8
        }
    });
    if let Some(crl) = crl {
        value["clientCrlFile"] =
            serde_json::Value::String(root.join(crl).to_str().expect("UTF-8 CRL path").to_owned());
    }
    serde_json::to_vec_pretty(&value).unwrap()
}

fn authority(label: &str) -> (Certificate, KeyPair) {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    let mut name = DistinguishedName::new();
    name.push(
        DnType::CommonName,
        format!("CogniviumDB rotation root {label}"),
    );
    params.distinguished_name = name;
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let key = KeyPair::generate().unwrap();
    let certificate = params.self_signed(&key).unwrap();
    (certificate, key)
}

fn server_identity(root: &Certificate, root_key: &KeyPair) -> (Certificate, KeyPair) {
    let mut params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let key = KeyPair::generate().unwrap();
    let certificate = params.signed_by(&key, root, root_key).unwrap();
    (certificate, key)
}

fn client_identity(root: &Certificate, root_key: &KeyPair, serial: u64) -> ClientIdentity {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.serial_number = Some(SerialNumber::from(serial));
    params.subject_alt_names = vec![SanType::URI(Ia5String::try_from(SPIFFE_ID).unwrap())];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let key = KeyPair::generate().unwrap();
    let certificate = params.signed_by(&key, root, root_key).unwrap();
    ClientIdentity {
        certificate_der: certificate.der().to_vec(),
        private_key_der: key.serialize_der(),
    }
}

fn crl(
    root: &Certificate,
    root_key: &KeyPair,
    number: u64,
    this_update: OffsetDateTime,
    next_update: OffsetDateTime,
    revoked_serial: Option<u64>,
) -> Vec<u8> {
    CertificateRevocationListParams {
        this_update,
        next_update,
        crl_number: SerialNumber::from(number),
        issuing_distribution_point: None,
        revoked_certs: revoked_serial
            .into_iter()
            .map(|serial| RevokedCertParams {
                serial_number: SerialNumber::from(serial),
                revocation_time: this_update,
                reason_code: None,
                invalidity_date: None,
            })
            .collect(),
        key_identifier_method: KeyIdMethod::Sha256,
    }
    .signed_by(root, root_key)
    .unwrap()
    .pem()
    .unwrap()
    .into_bytes()
}
