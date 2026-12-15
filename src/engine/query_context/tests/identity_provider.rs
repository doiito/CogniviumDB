use super::*;
use crate::api::{
    Action, ApiKeys, AuthorizationDenial, AuthorizationProvider, AuthorizedPrincipal,
    ReloadableAuthorizer, RequestSecurityContext, SharedAuthorizer, authorize_data_query,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
mod signed;
mod source_race;

fn keys(generation: u64) -> SharedAuthorizer {
    ApiKeys::parse(&format!("actual-reader-key=tenant-a|subject=reader|allow=resource.read|purposes=research|workspaces=space-a|resources=resource|policy_generation={generation}"))
        .unwrap().authorizer()
}
fn request() -> RequestSecurityContext {
    RequestSecurityContext {
        action: Action::ResourceRead,
        purpose: Some("research".into()),
        workspace: Some("space-a".into()),
        resource_domain: "resource",
    }
}
fn authenticated(f: &Fixture, authorizer: SharedAuthorizer) -> Result<SecurityQueryContext> {
    let options = options();
    let principal = authorize_data_query(
        &f.db,
        authorizer,
        b"actual-reader-key",
        request(),
        options.deadline,
    )?;
    f.db.security_query_context(principal, authority(), f.source.clone(), options)
}

#[test]
fn actual_key_context_reads_without_manage_and_preserves_constraints_and_owner() {
    let f = fixture();
    let before = f.db.metrics().unwrap().query_result_memory.used;
    let mut context = authenticated(&f, keys(7)).unwrap();
    let result =
        f.db.resource_with_security_context(&mut context, &target("labeled"))
            .unwrap();
    assert_eq!(result.value(&f.db).unwrap().id, "labeled");
    drop(context);
    assert!(f.db.metrics().unwrap().query_result_memory.used >= before + 64 * 1024);
    assert!(result.value(&f.db).is_ok());
    drop(result);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, before);
    for context in [
        RequestSecurityContext {
            workspace: Some("foreign".into()),
            ..request()
        },
        RequestSecurityContext {
            purpose: Some("foreign".into()),
            ..request()
        },
        RequestSecurityContext {
            resource_domain: "memory",
            ..request()
        },
        RequestSecurityContext {
            action: Action::ResourceManage,
            ..request()
        },
    ] {
        assert!(
            authorize_data_query(
                &f.db,
                keys(7),
                b"actual-reader-key",
                context,
                options().deadline
            )
            .is_err()
        );
    }
    let no_read =
        ApiKeys::parse("actual-reader-key=tenant-a|subject=reader|allow=resource.write").unwrap();
    assert!(authenticated(&f, no_read.authorizer()).is_err());
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, before);
}

#[test]
fn real_authorizer_failure_recovery_and_rotation_cannot_revive_owned_result() {
    let f = fixture();
    let provider = Arc::new(ReloadableAuthorizer::new(keys(7)).unwrap());
    let mut context = authenticated(&f, provider.clone()).unwrap();
    let result =
        f.db.resource_with_security_context(&mut context, &target("labeled"))
            .unwrap();
    // There is deliberately no read between failure and same-value recovery.
    assert!(provider.mark_unavailable());
    assert!(provider.recover_same_snapshot());
    assert!(matches!(result.value(&f.db), Err(Error::Forbidden)));
    assert!(
        f.db.resource_with_security_context(&mut context, &target("labeled"))
            .is_err()
    );
    let mut fresh = authenticated(&f, provider.clone()).unwrap();
    let next =
        f.db.resource_with_security_context(&mut fresh, &target("labeled"))
            .unwrap();
    assert!(next.value(&f.db).is_ok());
    provider.activate(keys(8)).unwrap();
    assert!(next.value(&f.db).is_err());
    assert!(result.value(&f.db).is_err());
    assert!(authenticated(&f, provider).is_ok());
}

#[test]
fn nested_authorizer_recovery_changes_identity_even_when_outer_generation_does_not() {
    let f = fixture();
    let inner = Arc::new(ReloadableAuthorizer::new(keys(7)).unwrap());
    let outer = Arc::new(ReloadableAuthorizer::new(inner.clone()).unwrap());
    let mut context = authenticated(&f, outer.clone()).unwrap();
    let result =
        f.db.resource_with_security_context(&mut context, &target("labeled"))
            .unwrap();
    assert!(inner.mark_unavailable());
    assert!(inner.recover_same_snapshot());
    assert_eq!(outer.policy_generation(), 7);
    assert!(result.value(&f.db).is_err());
    assert!(authenticated(&f, outer).is_ok());
}

#[derive(Debug)]
struct CycleDuringAuthorization {
    inner: Arc<ReloadableAuthorizer>,
    cycle: AtomicBool,
}
impl AuthorizationProvider for CycleDuringAuthorization {
    fn authorize(
        &self,
        credential: &[u8],
        context: &RequestSecurityContext,
        now: u64,
    ) -> std::result::Result<AuthorizedPrincipal, AuthorizationDenial> {
        let principal = self.inner.authorize(credential, context, now)?;
        if self.cycle.swap(false, Ordering::AcqRel) {
            assert!(self.inner.mark_unavailable());
            assert!(self.inner.recover_same_snapshot());
        }
        Ok(principal)
    }
    fn policy_generation(&self) -> u64 {
        self.inner.policy_generation()
    }
    fn query_identity_epoch(&self) -> Option<[u8; 32]> {
        self.inner.query_identity_epoch()
    }
}
#[test]
fn failure_recovery_inside_actual_authentication_fences_issuance_and_result_access() {
    let f = fixture();
    let provider = Arc::new(CycleDuringAuthorization {
        inner: Arc::new(ReloadableAuthorizer::new(keys(7)).unwrap()),
        cycle: AtomicBool::new(true),
    });
    assert!(authenticated(&f, provider.clone()).is_err());
    let mut context = authenticated(&f, provider.clone()).unwrap();
    let result =
        f.db.resource_with_security_context(&mut context, &target("labeled"))
            .unwrap();
    provider.cycle.store(true, Ordering::Release);
    assert!(result.value(&f.db).is_err());
    assert!(result.value(&f.db).is_err());
    assert!(authenticated(&f, provider).is_ok());
}

#[derive(Debug)]
struct ProviderClock {
    inner: SharedAuthorizer,
    now: AtomicU64,
}
impl AuthorizationProvider for ProviderClock {
    fn authorize(
        &self,
        credential: &[u8],
        context: &RequestSecurityContext,
        _: u64,
    ) -> std::result::Result<AuthorizedPrincipal, AuthorizationDenial> {
        self.inner
            .authorize(credential, context, self.now.load(Ordering::Acquire))
    }
    fn policy_generation(&self) -> u64 {
        self.inner.policy_generation()
    }
    fn query_identity_epoch(&self) -> Option<[u8; 32]> {
        self.inner.query_identity_epoch()
    }
}
#[test]
fn actual_static_expiry_verifier_denies_expired_result_and_clock_rollback_cannot_revive_it() {
    let f = fixture();
    // Deterministic time injection affects only the test wrapper. Production
    // adapter always supplies current_time_millis to the real provider.
    let now = u64::try_from(now_millis()).unwrap();
    let expiry = now + 60_000;
    let inner = ApiKeys::parse(&format!("actual-reader-key=tenant-a|subject=reader|allow=resource.read|purposes=research|workspaces=space-a|expires_at_ms={expiry}")).unwrap().authorizer();
    let provider = Arc::new(ProviderClock {
        inner,
        now: AtomicU64::new(now),
    });
    let mut context = authenticated(&f, provider.clone()).unwrap();
    let result =
        f.db.resource_with_security_context(&mut context, &target("labeled"))
            .unwrap();
    provider.now.store(expiry, Ordering::Release);
    assert!(matches!(result.value(&f.db), Err(Error::Forbidden)));
    assert!(authenticated(&f, provider.clone()).is_err());
    provider.now.store(now, Ordering::Release);
    assert!(result.value(&f.db).is_err());
    assert!(authenticated(&f, provider).is_ok());
}

#[test]
fn unobserved_credential_expiry_is_monotonic_even_when_provider_clock_rolls_back() {
    let f = fixture();
    let now = u64::try_from(now_millis()).unwrap();
    let expiry = now + 2_000;
    let inner = ApiKeys::parse(&format!(
        "actual-reader-key=tenant-a|subject=reader|allow=resource.read|expires_at_ms={expiry}"
    ))
    .unwrap()
    .authorizer();
    let provider = Arc::new(ProviderClock {
        inner,
        now: AtomicU64::new(now),
    });
    let principal = authorize_data_query(
        &f.db,
        provider.clone(),
        b"actual-reader-key",
        request(),
        options().deadline,
    )
    .unwrap();
    assert!(principal.grant.expires_at.remaining() <= Duration::from_secs(2));
    std::thread::sleep(principal.grant.expires_at.remaining() + Duration::from_millis(10));
    // The real provider is still valid at its injected old wall time. No prior
    // result observation or observed denial is required for monotonic expiry.
    assert!(
        provider
            .authorize(b"actual-reader-key", &request(), now)
            .is_ok()
    );
    assert!(matches!(
        f.db.security_query_context(principal, authority(), f.source.clone(), options()),
        Err(Error::DeadlineExceeded)
    ));
}

#[derive(Debug)]
struct LegacyProvider;
impl AuthorizationProvider for LegacyProvider {
    fn authorize(
        &self,
        _: &[u8],
        _: &RequestSecurityContext,
        _: u64,
    ) -> std::result::Result<AuthorizedPrincipal, AuthorizationDenial> {
        panic!("unsupported lifecycle provider must be rejected before authentication")
    }
    fn policy_generation(&self) -> u64 {
        7
    }
}
#[test]
fn providers_without_lifecycle_fencing_are_not_implicitly_trusted() {
    let f = fixture();
    let before = f.db.metrics().unwrap().query_result_memory.used;
    assert!(matches!(
        authenticated(&f, Arc::new(LegacyProvider)),
        Err(Error::Forbidden)
    ));
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, before);
}
