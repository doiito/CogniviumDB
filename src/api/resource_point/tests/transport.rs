use super::*;
use cognivium_transport_tls::{
    ReloadableTls, TlsMaterial, TransportSession, TransportSnapshot, TransportTlsConfig,
};

pub(super) fn tls() -> Arc<ReloadableTls> {
    let config=TransportTlsConfig::from_json(br#"{"format":"cognivium.transport-tls.v1","generation":1,"mode":"server","certificateChainFile":"/run/server.pem","privateKeyFile":"/run/server.key"}"#,|a|Action::parse(a).is_some()).unwrap();
    let rcgen::CertifiedKey { cert, key_pair } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert = cert.pem();
    let key = key_pair.serialize_pem();
    Arc::new(ReloadableTls::new(
        TransportSnapshot::build(
            &config,
            TlsMaterial {
                certificate_chain_pem: cert.as_bytes(),
                private_key_pem: key.as_bytes(),
                client_ca_pem: None,
                client_crl_pem: None,
            },
            [1; 32],
        )
        .unwrap(),
    ))
}
fn with_session(path: &str) -> Request<Body> {
    let mut request = request(path);
    request
        .extensions_mut()
        .insert(TransportSession::server_authenticated(1));
    request
}
#[tokio::test]
async fn actual_http_data_body_checks_tls_original_session_and_same_config_recovery() {
    let f = fixture();
    let tls = tls();
    let app = router_with_runtime_security(
        f.db.clone(),
        f.identity.clone(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            transport: Some(tls.clone()),
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    assert_eq!(
        app.clone()
            .oneshot(request("/v1/resources/resource"))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let response = app
        .oneshot(with_session("/v1/resources/resource"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(tls.mark_unavailable());
    assert!(tls.recover_same_snapshot(&[1; 32]));
    assert!(
        to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .is_err()
    );
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[tokio::test]
async fn governed_query_body_checks_original_tls_session_after_same_config_recovery() {
    let f = fixture();
    let tls = tls();
    let app = router_with_runtime_security(
        f.db.clone(),
        f.identity.clone(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            transport: Some(tls.clone()),
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    let mut request = Request::builder()
        .method("POST")
        .uri("/v1/query")
        .header("authorization", "Bearer http-reader-key")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::json!({
                "cypher":"MATCH (r:Resource) WHERE r.id = 'resource' RETURN r.id LIMIT 1"
            })
            .to_string(),
        ))
        .unwrap();
    request
        .extensions_mut()
        .insert(TransportSession::server_authenticated(1));
    let response = app.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(tls.mark_unavailable());
    assert!(tls.recover_same_snapshot(&[1; 32]));
    assert!(to_bytes(response.into_body(), 32 * 1024).await.is_err());
    assert_eq!(f.db.metrics().unwrap().query_wire_memory.used, 0);
}
#[derive(Debug)]
struct RecoverTlsDuringCoarse {
    inner: SharedAuthorizer,
    tls: Arc<ReloadableTls>,
    armed: AtomicBool,
}
impl AuthorizationProvider for RecoverTlsDuringCoarse {
    fn policy_generation(&self) -> u64 {
        self.inner.policy_generation()
    }
    fn query_identity_epoch(&self) -> Option<[u8; 32]> {
        self.inner.query_identity_epoch()
    }
    fn authorize(
        &self,
        credential: &[u8],
        context: &RequestSecurityContext,
        now: u64,
    ) -> Result<AuthorizedPrincipal, AuthorizationDenial> {
        let principal = self.inner.authorize(credential, context, now)?;
        if self.armed.swap(false, Ordering::AcqRel) {
            assert!(self.tls.mark_unavailable());
            assert!(self.tls.recover_same_snapshot(&[1; 32]));
        }
        Ok(principal)
    }
}
#[tokio::test]
async fn pre_coarse_tls_receipt_cannot_be_replaced_after_hidden_same_config_recovery() {
    let f = fixture();
    let tls = tls();
    let authorizer = Arc::new(RecoverTlsDuringCoarse {
        inner: f.identity.clone(),
        tls: tls.clone(),
        armed: AtomicBool::new(true),
    });
    let app = router_with_runtime_security(
        f.db.clone(),
        authorizer,
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            transport: Some(tls),
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    let response = app
        .oneshot(with_session("/v1/resources/resource"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}
