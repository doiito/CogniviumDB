use super::*;
use crate::api::{
    AuthorizationDenial, AuthorizationProvider, AuthorizedPrincipal, SharedAuthorizer,
};
mod mutual;
use cognivium_transport_tls::{
    ReloadableTls, TlsMaterial, TransportSession, TransportSnapshot, TransportTlsConfig,
};

fn snapshot(generation: u64) -> TransportSnapshot {
    let config=TransportTlsConfig::from_json(format!(r#"{{"format":"cognivium.transport-tls.v1","generation":{generation},"mode":"server","certificateChainFile":"/run/server.pem","privateKeyFile":"/run/server.key"}}"#).as_bytes(),|action|Action::parse(action).is_some()).unwrap();
    let rcgen::CertifiedKey { cert, key_pair } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert = cert.pem();
    let key = key_pair.serialize_pem();
    TransportSnapshot::build(
        &config,
        TlsMaterial {
            certificate_chain_pem: cert.as_bytes(),
            private_key_pem: key.as_bytes(),
            client_ca_pem: None,
            client_crl_pem: None,
        },
        [generation as u8; 32],
    )
    .unwrap()
}
fn input(tls: &Arc<ReloadableTls>, generation: u64) -> DataQueryTransport {
    DataQueryTransport::new(
        tls.clone(),
        TransportSession::server_authenticated(generation),
    )
}

#[test]
fn actual_data_result_binds_tls_session_failure_recovery_and_rotation() {
    let (_root, db, control) = data_fixture();
    let tls = Arc::new(ReloadableTls::new(snapshot(1)));
    let plain = reader(&db, control.clone(), None)
        .unwrap()
        .identity_context_digest();
    let mut ctx = reader(&db, control.clone(), Some(input(&tls, 1))).unwrap();
    assert_ne!(ctx.identity_context_digest(), plain);
    let result = db
        .resource_with_security_context(&mut ctx, &target())
        .unwrap();
    assert!(result.value(&db).is_ok());
    assert!(tls.mark_unavailable());
    assert!(tls.recover_same_snapshot(&[1; 32]));
    assert!(result.value(&db).is_err());
    let mut fresh = reader(&db, control.clone(), Some(input(&tls, 1))).unwrap();
    let current = db
        .resource_with_security_context(&mut fresh, &target())
        .unwrap();
    tls.activate(snapshot(2)).unwrap();
    assert!(current.value(&db).is_err());
    assert!(reader(&db, control.clone(), Some(input(&tls, 1))).is_err());
    assert!(reader(&db, control, Some(input(&tls, 2))).is_ok());
}

#[derive(Debug)]
struct CycleTlsDuringIdentity {
    inner: SharedAuthorizer,
    tls: Arc<ReloadableTls>,
    cycle: AtomicBool,
}
impl AuthorizationProvider for CycleTlsDuringIdentity {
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
    ) -> std::result::Result<AuthorizedPrincipal, AuthorizationDenial> {
        let principal = self.inner.authorize(credential, context, now)?;
        if self.cycle.swap(false, Ordering::AcqRel) {
            assert!(self.tls.mark_unavailable());
            assert!(self.tls.recover_same_snapshot(&[1; 32]));
        }
        Ok(principal)
    }
}

#[test]
fn tls_receipt_captured_before_actual_credential_validation_rejects_interleaved_recovery() {
    let (_root, db, control) = data_fixture();
    let tls = Arc::new(ReloadableTls::new(snapshot(1)));
    let provider = Arc::new(CycleTlsDuringIdentity {
        inner: identity(),
        tls: tls.clone(),
        cycle: AtomicBool::new(true),
    });
    assert!(
        reader_with_identity(&db, control.clone(), Some(input(&tls, 1)), provider.clone()).is_err()
    );
    let mut ctx =
        reader_with_identity(&db, control.clone(), Some(input(&tls, 1)), provider.clone()).unwrap();
    let result = db
        .resource_with_security_context(&mut ctx, &target())
        .unwrap();
    provider.cycle.store(true, Ordering::Release);
    assert!(result.value(&db).is_err());
    assert!(result.value(&db).is_err());
    assert!(reader_with_identity(&db, control, Some(input(&tls, 1)), provider).is_ok());
}
