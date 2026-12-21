use std::time::{SystemTime, UNIX_EPOCH};

use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, ExtendedKeyUsagePurpose,
    Ia5String, IsCa, KeyPair, KeyUsagePurpose, SanType,
};
use serde::Serialize;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::filesystem::write_private;
use super::layout::Layout;
use crate::{FixtureError, FixtureResult};

const SPIFFE_ID: &str = "spiffe://example.org/agents/performance-reader";

#[derive(Serialize)]
struct ClientSecrets<'a> {
    schema: &'static str,
    bearer_token: &'a str,
    server_ca_file: &'a str,
    client_certificate_file: &'a str,
    client_private_key_file: &'a str,
    server_name: &'static str,
    expires_at_ms: u64,
}

pub(crate) fn write_shared(layout: &Layout) -> FixtureResult<()> {
    let (authority, authority_key) = authority()?;
    let (server, server_key) = server_identity(&authority, &authority_key)?;
    let (client, client_key) = client_identity(&authority, &authority_key)?;
    let shared = layout.shared();
    let server_ca = shared.join("server-ca.pem");
    let client_ca = shared.join("client-ca.pem");
    let server_certificate = shared.join("server.pem");
    let server_private_key = shared.join("server.key");
    let client_certificate = shared.join("client.pem");
    let client_private_key = shared.join("client.key");
    write_private(&server_ca, authority.pem().as_bytes())?;
    write_private(&client_ca, authority.pem().as_bytes())?;
    write_private(&server_certificate, server.pem().as_bytes())?;
    write_private(&server_private_key, server_key.serialize_pem().as_bytes())?;
    write_private(&client_certificate, client.pem().as_bytes())?;
    write_private(&client_private_key, client_key.serialize_pem().as_bytes())?;

    let expires_at_ms = current_time_ms()?
        .checked_add(48 * 60 * 60 * 1_000)
        .ok_or_else(|| FixtureError::new("fixture-clock"))?;
    let token = Zeroizing::new(format!(
        "grpc-performance-{}{}",
        Uuid::new_v4().simple(),
        Uuid::new_v4().simple()
    ));
    let api_keys = Zeroizing::new(format!(
        "{}=tenant-a|subject=reader|allow=resource.read+query.execute+metrics.read+audit.read|workspaces=space-a|purposes=research|resources=resource+query+metrics|policy_generation=7|expires_at_ms={expires_at_ms}",
        token.as_str()
    ));
    cogniviumdb::api::ApiKeys::parse(api_keys.as_str())
        .map_err(|_| FixtureError::new("fixture-api-key"))?;
    write_private(&shared.join("api-keys.txt"), api_keys.as_bytes())?;

    let tls = serde_json::json!({
        "format":"cognivium.transport-tls.v1",
        "generation":1,
        "mode":"mutual-spiffe",
        "certificateChainFile":server_certificate,
        "privateKeyFile":server_private_key,
        "clientCaFile":client_ca,
        "trustDomains":["example.org"],
        "bindings":[{
            "identity":SPIFFE_ID,
            "tenants":["tenant-a"],
            "subjects":["reader"],
            "actions":["audit.read","metrics.read","query.execute","resource.read"]
        }],
        "connections":{
            "maximumConcurrent":64,
            "maximumPerIp":64
        },
        "handshake":{
            "timeoutMillis":3000,
            "maximumConcurrent":16,
            "acceptedQueue":16
        }
    });
    write_private(
        &shared.join("transport-tls.json"),
        &serde_json::to_vec(&tls).map_err(|_| FixtureError::new("fixture-tls"))?,
    )?;
    let secrets = ClientSecrets {
        schema: "cognivium.grpc-performance-client-secrets.v1",
        bearer_token: token.as_str(),
        server_ca_file: path(&server_ca)?,
        client_certificate_file: path(&client_certificate)?,
        client_private_key_file: path(&client_private_key)?,
        server_name: "localhost",
        expires_at_ms,
    };
    let encoded = Zeroizing::new(
        serde_json::to_vec(&secrets).map_err(|_| FixtureError::new("fixture-client-secrets"))?,
    );
    write_private(&shared.join("client-secrets.json"), encoded.as_slice())
}

fn authority() -> FixtureResult<(Certificate, KeyPair)> {
    let mut parameters = CertificateParams::new(Vec::<String>::new())
        .map_err(|_| FixtureError::new("fixture-certificate"))?;
    let mut name = DistinguishedName::new();
    name.push(
        rcgen::DnType::CommonName,
        "CogniviumDB gRPC performance ephemeral root",
    );
    parameters.distinguished_name = name;
    parameters.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    parameters.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
    ];
    let key = KeyPair::generate().map_err(|_| FixtureError::new("fixture-certificate"))?;
    let certificate = parameters
        .self_signed(&key)
        .map_err(|_| FixtureError::new("fixture-certificate"))?;
    Ok((certificate, key))
}

fn server_identity(
    authority: &Certificate,
    authority_key: &KeyPair,
) -> FixtureResult<(Certificate, KeyPair)> {
    let mut parameters = CertificateParams::new(vec!["localhost".to_owned()])
        .map_err(|_| FixtureError::new("fixture-certificate"))?;
    parameters.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    parameters.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    signed_identity(parameters, authority, authority_key)
}

fn client_identity(
    authority: &Certificate,
    authority_key: &KeyPair,
) -> FixtureResult<(Certificate, KeyPair)> {
    let mut parameters = CertificateParams::new(Vec::<String>::new())
        .map_err(|_| FixtureError::new("fixture-certificate"))?;
    parameters.subject_alt_names = vec![SanType::URI(
        Ia5String::try_from(SPIFFE_ID).map_err(|_| FixtureError::new("fixture-certificate"))?,
    )];
    parameters.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    parameters.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    signed_identity(parameters, authority, authority_key)
}

fn signed_identity(
    parameters: CertificateParams,
    authority: &Certificate,
    authority_key: &KeyPair,
) -> FixtureResult<(Certificate, KeyPair)> {
    let key = KeyPair::generate().map_err(|_| FixtureError::new("fixture-certificate"))?;
    let certificate = parameters
        .signed_by(&key, authority, authority_key)
        .map_err(|_| FixtureError::new("fixture-certificate"))?;
    Ok((certificate, key))
}

fn current_time_ms() -> FixtureResult<u64> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| FixtureError::new("fixture-clock"))?
            .as_millis(),
    )
    .map_err(|_| FixtureError::new("fixture-clock"))
}

fn path(value: &std::path::Path) -> FixtureResult<&str> {
    value
        .to_str()
        .ok_or_else(|| FixtureError::new("fixture-path"))
}
