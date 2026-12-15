use super::*;
use cognivium_transport_tls::extract_workload_identity;
use rcgen::{
    BasicConstraints, CertificateParams, Ia5String, IsCa, KeyPair, KeyUsagePurpose, SanType,
};

fn mutual(subject: &str, action: &str) -> (Arc<ReloadableTls>, TransportSession) {
    let body = serde_json::json!({"format":"cognivium.transport-tls.v1","generation":1,"mode":"mutual-spiffe","certificateChainFile":"/run/server.pem","privateKeyFile":"/run/server.key","clientCaFile":"/run/ca.pem","trustDomains":["example.org"],"bindings":[{"identity":"spiffe://example.org/agents/reader","tenants":["tenant-a"],"subjects":[subject],"actions":[action]}]});
    let config = TransportTlsConfig::from_json(&serde_json::to_vec(&body).unwrap(), |value| {
        Action::parse(value).is_some()
    })
    .unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let rcgen::CertifiedKey { cert, key_pair } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert = cert.pem();
    let key = key_pair.serialize_pem();
    let ca_pem = ca.pem();
    let tls = Arc::new(ReloadableTls::new(
        TransportSnapshot::build(
            &config,
            TlsMaterial {
                certificate_chain_pem: cert.as_bytes(),
                private_key_pem: key.as_bytes(),
                client_ca_pem: Some(ca_pem.as_bytes()),
                client_crl_pem: None,
            },
            [1; 32],
        )
        .unwrap(),
    ));
    let mut client_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    client_params.subject_alt_names = vec![SanType::URI(
        Ia5String::try_from("spiffe://example.org/agents/reader".to_owned()).unwrap(),
    )];
    let client_key = KeyPair::generate().unwrap();
    let client = client_params.signed_by(&client_key, &ca, &ca_key).unwrap();
    let domains = BTreeSet::from(["example.org".into()]);
    let session = extract_workload_identity(client.der().as_ref(), 1, &domains).unwrap();
    (tls, session)
}

#[test]
fn actual_certificate_identity_and_tls_policy_intersect_with_database_reader() {
    let (_root, db, control) = data_fixture();
    let (tls, session) = mutual("reader", "resource.read");
    let mut context = reader(
        &db,
        control.clone(),
        Some(DataQueryTransport::new(tls.clone(), session.clone())),
    )
    .unwrap();
    let result = db
        .resource_with_security_context(&mut context, &target())
        .unwrap();
    assert_eq!(result.value(&db).unwrap().id, "guarded");
    assert!(reader(&db, control.clone(), Some(input(&tls, 1))).is_err());
    for (subject, action) in [("foreign", "resource.read"), ("reader", "resource.write")] {
        let (foreign, session) = mutual(subject, action);
        assert!(
            reader(
                &db,
                control.clone(),
                Some(DataQueryTransport::new(foreign, session))
            )
            .is_err()
        );
    }
}
