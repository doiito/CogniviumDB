use std::path::Path;

use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, ExtendedKeyUsagePurpose,
    Ia5String, IsCa, KeyPair, KeyUsagePurpose, SanType,
};

use super::write_private;

pub struct CertificateFixture {
    root_pem: Vec<u8>,
    #[allow(dead_code)]
    root_der: Vec<u8>,
    server_pem: Vec<u8>,
    server_key_pem: Vec<u8>,
    allowed_identity_pem: Vec<u8>,
    #[allow(dead_code)]
    allowed_identity_der: Vec<u8>,
    #[allow(dead_code)]
    allowed_identity_key_der: Vec<u8>,
    wrong_identity_pem: Vec<u8>,
    untrusted_identity_pem: Vec<u8>,
    #[allow(dead_code)]
    untrusted_identity_der: Vec<u8>,
    #[allow(dead_code)]
    untrusted_identity_key_der: Vec<u8>,
    wrong_eku_identity_pem: Vec<u8>,
    no_spiffe_identity_pem: Vec<u8>,
    multiple_spiffe_identity_pem: Vec<u8>,
}

impl CertificateFixture {
    pub fn new() -> Self {
        let (root, root_key) = authority("CogniviumDB inbound TLS test root");
        let (server, server_key) = server_identity(&root, &root_key);
        let allowed = client_identity(&root, &root_key, "spiffe://example.org/agents/reader");
        let wrong = client_identity(&root, &root_key, "spiffe://other.example/agents/reader");
        let (untrusted_root, untrusted_root_key) =
            authority("CogniviumDB untrusted inbound TLS test root");
        let untrusted = client_identity(
            &untrusted_root,
            &untrusted_root_key,
            "spiffe://example.org/agents/reader",
        );
        let wrong_eku = identity(
            &root,
            &root_key,
            &["spiffe://example.org/agents/reader"],
            ExtendedKeyUsagePurpose::ServerAuth,
        );
        let no_spiffe = identity(&root, &root_key, &[], ExtendedKeyUsagePurpose::ClientAuth);
        let multiple_spiffe = identity(
            &root,
            &root_key,
            &[
                "spiffe://example.org/agents/reader",
                "spiffe://example.org/agents/second",
            ],
            ExtendedKeyUsagePurpose::ClientAuth,
        );
        Self {
            root_pem: root.pem().into_bytes(),
            root_der: root.der().to_vec(),
            server_pem: server.pem().into_bytes(),
            server_key_pem: server_key.serialize_pem().into_bytes(),
            allowed_identity_pem: identity_pem(&allowed.0, &allowed.1),
            allowed_identity_der: allowed.0.der().to_vec(),
            allowed_identity_key_der: allowed.1.serialize_der(),
            wrong_identity_pem: identity_pem(&wrong.0, &wrong.1),
            untrusted_identity_pem: identity_pem(&untrusted.0, &untrusted.1),
            untrusted_identity_der: untrusted.0.der().to_vec(),
            untrusted_identity_key_der: untrusted.1.serialize_der(),
            wrong_eku_identity_pem: identity_pem(&wrong_eku.0, &wrong_eku.1),
            no_spiffe_identity_pem: identity_pem(&no_spiffe.0, &no_spiffe.1),
            multiple_spiffe_identity_pem: identity_pem(&multiple_spiffe.0, &multiple_spiffe.1),
        }
    }

    pub fn write_to(&self, root: &Path) {
        write_private(&root.join("client-ca.pem"), &self.root_pem);
        write_private(&root.join("server.pem"), &self.server_pem);
        write_private(&root.join("server.key"), &self.server_key_pem);
    }

    pub fn root_pem(&self) -> &[u8] {
        &self.root_pem
    }

    #[allow(dead_code)]
    pub fn root_der(&self) -> &[u8] {
        &self.root_der
    }

    pub fn allowed_identity_pem(&self) -> &[u8] {
        &self.allowed_identity_pem
    }

    #[allow(dead_code)]
    pub fn allowed_identity_der(&self) -> &[u8] {
        &self.allowed_identity_der
    }

    #[allow(dead_code)]
    pub fn allowed_identity_key_der(&self) -> &[u8] {
        &self.allowed_identity_key_der
    }

    pub fn wrong_identity_pem(&self) -> &[u8] {
        &self.wrong_identity_pem
    }

    pub fn untrusted_identity_pem(&self) -> &[u8] {
        &self.untrusted_identity_pem
    }

    #[allow(dead_code)]
    pub fn untrusted_identity_der(&self) -> &[u8] {
        &self.untrusted_identity_der
    }

    #[allow(dead_code)]
    pub fn untrusted_identity_key_der(&self) -> &[u8] {
        &self.untrusted_identity_key_der
    }

    pub fn wrong_eku_identity_pem(&self) -> &[u8] {
        &self.wrong_eku_identity_pem
    }

    pub fn no_spiffe_identity_pem(&self) -> &[u8] {
        &self.no_spiffe_identity_pem
    }

    pub fn multiple_spiffe_identity_pem(&self) -> &[u8] {
        &self.multiple_spiffe_identity_pem
    }
}

fn authority(common_name: &str) -> (Certificate, KeyPair) {
    let mut params = CertificateParams::new(Vec::<String>::new()).expect("CA parameters");
    let mut name = DistinguishedName::new();
    name.push(rcgen::DnType::CommonName, common_name);
    params.distinguished_name = name;
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
    ];
    let key = KeyPair::generate().expect("CA key");
    let certificate = params.self_signed(&key).expect("self-signed CA");
    (certificate, key)
}

fn server_identity(root: &Certificate, root_key: &KeyPair) -> (Certificate, KeyPair) {
    let mut params = CertificateParams::new(vec!["localhost".to_owned()]).expect("server SAN");
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let key = KeyPair::generate().expect("server key");
    let certificate = params
        .signed_by(&key, root, root_key)
        .expect("root-signed server certificate");
    (certificate, key)
}

fn client_identity(
    root: &Certificate,
    root_key: &KeyPair,
    spiffe_id: &str,
) -> (Certificate, KeyPair) {
    identity(
        root,
        root_key,
        &[spiffe_id],
        ExtendedKeyUsagePurpose::ClientAuth,
    )
}

fn identity(
    root: &Certificate,
    root_key: &KeyPair,
    spiffe_ids: &[&str],
    purpose: ExtendedKeyUsagePurpose,
) -> (Certificate, KeyPair) {
    let mut params = CertificateParams::new(Vec::<String>::new()).expect("client parameters");
    params.subject_alt_names = spiffe_ids
        .iter()
        .map(|spiffe_id| {
            SanType::URI(Ia5String::try_from((*spiffe_id).to_owned()).expect("SPIFFE IA5 string"))
        })
        .collect();
    params.extended_key_usages = vec![purpose];
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let key = KeyPair::generate().expect("client key");
    let certificate = params
        .signed_by(&key, root, root_key)
        .expect("root-signed client certificate");
    (certificate, key)
}

fn identity_pem(certificate: &Certificate, key: &KeyPair) -> Vec<u8> {
    format!("{}{}", certificate.pem(), key.serialize_pem()).into_bytes()
}
