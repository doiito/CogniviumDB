use super::*;
use crate::api::{self, ApiKeys, ReloadableAuthorizer, RouterRuntimeSecurity};
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
};
use tower::ServiceExt;
mod neutral;

async fn status(app: &Router, path: &str, token: Option<&str>) -> StatusCode {
    let mut request = Request::builder().uri(path);
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    app.clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
        .status()
}
#[tokio::test]
async fn actual_http_gate_binds_authenticated_tenant_and_does_not_cache_background_success() {
    let (root, db, control) = setup();
    let db = Arc::new(db);
    let keys =
        ApiKeys::parse("health-a=tenant-a|allow=metrics.read,health-b=tenant-b|allow=metrics.read")
            .unwrap();
    let gate = Arc::new(AtomicBool::new(true));
    let app = api::router_with_runtime_security(
        db.clone(),
        keys.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            readiness: Some(gate.clone()),
            object_security: Some(control.clone()),
            transport: None,
        },
    );
    assert_eq!(status(&app, "/health/ready", None).await, StatusCode::OK);
    assert_eq!(
        status(&app, "/health/security", None).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        status(&app, "/health/security", Some("health-b")).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        status(&app, "/health/security", Some("health-a")).await,
        StatusCode::OK
    );
    publish(root.path(), &db, &control, 2, "admin");
    assert_eq!(
        status(&app, "/health/ready", None).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        control
            .refresh(&db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    assert_eq!(
        status(&app, "/health/security", Some("health-a")).await,
        StatusCode::OK
    );
    gate.store(false, Ordering::Release);
    control.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        status(&app, "/health/ready", None).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn anchor_refresh_cannot_override_unavailable_identity_or_transport_components() {
    use cognivium_transport_tls::{
        ReloadableTls, TlsMaterial, TransportSnapshot, TransportTlsConfig,
    };
    let (_root, db, control) = setup();
    let db = Arc::new(db);
    let keys = ApiKeys::parse("health-a=tenant-a|allow=metrics.read").unwrap();
    let identity = Arc::new(ReloadableAuthorizer::new(keys.authorizer()).unwrap());
    let rcgen::CertifiedKey { cert, key_pair } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert = cert.pem();
    let key = key_pair.serialize_pem();
    let config=TransportTlsConfig::from_json(br#"{"format":"cognivium.transport-tls.v1","generation":1,"mode":"server","certificateChainFile":"/run/server.pem","privateKeyFile":"/run/server.key"}"#,|_|true).unwrap();
    let tls = Arc::new(ReloadableTls::new(
        TransportSnapshot::build(
            &config,
            TlsMaterial {
                certificate_chain_pem: cert.as_bytes(),
                private_key_pem: key.as_bytes(),
                client_ca_pem: None,
                client_crl_pem: None,
            },
            [0x77; 32],
        )
        .unwrap(),
    ));
    let app = api::router_with_runtime_security(
        db.clone(),
        identity.clone(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            readiness: Some(Arc::new(AtomicBool::new(true))),
            object_security: Some(control.clone()),
            transport: Some(tls.clone()),
        },
    );
    assert_eq!(status(&app, "/health/ready", None).await, StatusCode::OK);
    identity.mark_unavailable();
    control.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        status(&app, "/health/ready", None).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(identity.recover_same_snapshot());
    tls.mark_unavailable();
    control.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        status(&app, "/health/ready", None).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(tls.recover_same_snapshot(&[0x77; 32]));
    assert_eq!(status(&app, "/health/ready", None).await, StatusCode::OK);
}
