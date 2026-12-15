//! Database-domain binding for one otherwise independent authorization provider.

use std::fmt;

use super::{
    AuthorizationDenial, AuthorizationMetrics, AuthorizationObservation, AuthorizationProvider,
    AuthorizedPrincipal, RequestSecurityContext, SharedAuthorizer,
};

pub struct DatabaseBoundAuthorizer {
    inner: SharedAuthorizer,
    database_id: [u8; 16],
}

impl DatabaseBoundAuthorizer {
    pub fn new(inner: SharedAuthorizer, database_id: [u8; 16]) -> Self {
        Self { inner, database_id }
    }

    pub fn shared(inner: SharedAuthorizer, database_id: [u8; 16]) -> SharedAuthorizer {
        std::sync::Arc::new(Self::new(inner, database_id))
    }

    fn bind(&self, principal: AuthorizedPrincipal) -> AuthorizedPrincipal {
        principal.bind_database(&self.database_id)
    }

    fn bind_epoch(&self, epoch: [u8; 32]) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium.authorization.database-epoch.v1\0");
        hasher.update(&self.database_id);
        hasher.update(&epoch);
        *hasher.finalize().as_bytes()
    }
}

impl fmt::Debug for DatabaseBoundAuthorizer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DatabaseBoundAuthorizer")
            .field("database", &"[REDACTED]")
            .field("provider", &"[REDACTED]")
            .finish()
    }
}

impl AuthorizationProvider for DatabaseBoundAuthorizer {
    fn authorize(
        &self,
        credential: &[u8],
        context: &RequestSecurityContext,
        now_ms: u64,
    ) -> Result<AuthorizedPrincipal, AuthorizationDenial> {
        self.inner
            .authorize(credential, context, now_ms)
            .map(|principal| self.bind(principal))
    }

    fn policy_generation(&self) -> u64 {
        self.inner.policy_generation()
    }

    fn query_identity_epoch(&self) -> Option<[u8; 32]> {
        self.inner
            .query_identity_epoch()
            .map(|epoch| self.bind_epoch(epoch))
    }

    fn authorize_pair(
        &self,
        initiator: &[u8],
        approver: &[u8],
        context: &RequestSecurityContext,
        now_ms: u64,
    ) -> Result<(AuthorizedPrincipal, AuthorizedPrincipal), AuthorizationDenial> {
        self.inner
            .authorize_pair(initiator, approver, context, now_ms)
            .map(|(initiator, approver)| (self.bind(initiator), self.bind(approver)))
    }

    fn is_available(&self) -> bool {
        self.inner.is_available()
    }

    fn metrics(&self) -> AuthorizationMetrics {
        self.inner.metrics()
    }

    fn observe(&self, observation: AuthorizationObservation) {
        self.inner.observe(observation);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::api::{Action, DenialReason};

    #[derive(Debug)]
    struct Provider {
        pair_calls: AtomicUsize,
        observations: AtomicUsize,
        epoch: Option<[u8; 32]>,
    }

    impl AuthorizationProvider for Provider {
        fn authorize(
            &self,
            credential: &[u8],
            _context: &RequestSecurityContext,
            _now_ms: u64,
        ) -> Result<AuthorizedPrincipal, AuthorizationDenial> {
            if credential != b"valid" {
                return Err(AuthorizationDenial::new(DenialReason::InvalidCredential));
            }
            Ok(AuthorizedPrincipal::new(
                "tenant-a".into(),
                "subject-a".into(),
                u64::MAX,
                7,
                [9; 32],
            ))
        }

        fn authorize_pair(
            &self,
            initiator: &[u8],
            approver: &[u8],
            context: &RequestSecurityContext,
            now_ms: u64,
        ) -> Result<(AuthorizedPrincipal, AuthorizedPrincipal), AuthorizationDenial> {
            self.pair_calls.fetch_add(1, Ordering::SeqCst);
            Ok((
                self.authorize(initiator, context, now_ms)?,
                self.authorize(approver, context, now_ms)?,
            ))
        }

        fn policy_generation(&self) -> u64 {
            7
        }

        fn query_identity_epoch(&self) -> Option<[u8; 32]> {
            self.epoch
        }

        fn metrics(&self) -> AuthorizationMetrics {
            AuthorizationMetrics {
                attempts: 11,
                configuration_generation: 7,
                configuration_available: true,
                ..AuthorizationMetrics::default()
            }
        }

        fn observe(&self, _observation: AuthorizationObservation) {
            self.observations.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn context() -> RequestSecurityContext {
        RequestSecurityContext::for_action(Action::KnowledgeRead, None, None).unwrap()
    }

    #[test]
    fn database_binding_is_domain_separated_and_delegates_lifecycle() {
        let provider = Arc::new(Provider {
            pair_calls: AtomicUsize::new(0),
            observations: AtomicUsize::new(0),
            epoch: Some([8; 32]),
        });
        let erased: SharedAuthorizer = provider.clone();
        let first = DatabaseBoundAuthorizer::new(erased.clone(), [1; 16]);
        let second = DatabaseBoundAuthorizer::new(erased, [2; 16]);
        let unbound = provider.authorize(b"valid", &context(), 1).unwrap();
        let first_principal = first.authorize(b"valid", &context(), 1).unwrap();
        let second_principal = second.authorize(b"valid", &context(), 1).unwrap();
        assert_ne!(first_principal.context_digest(), unbound.context_digest());
        assert_ne!(
            first_principal.context_digest(),
            second_principal.context_digest()
        );
        assert_ne!(first.query_identity_epoch(), second.query_identity_epoch());
        assert_eq!(first.policy_generation(), 7);
        assert_eq!(first.metrics().attempts, 11);

        let (initiator, approver) = first
            .authorize_pair(b"valid", b"valid", &context(), 1)
            .unwrap();
        assert_eq!(initiator.context_digest(), approver.context_digest());
        assert_eq!(provider.pair_calls.load(Ordering::SeqCst), 1);
        first.observe(AuthorizationObservation::Attempt);
        assert_eq!(provider.observations.load(Ordering::SeqCst), 1);
        let debug = format!("{first:?}");
        assert!(!debug.contains("1, 1"));
    }

    #[test]
    fn absent_epoch_and_denial_remain_fail_closed() {
        let provider: SharedAuthorizer = Arc::new(Provider {
            pair_calls: AtomicUsize::new(0),
            observations: AtomicUsize::new(0),
            epoch: None,
        });
        let bound = DatabaseBoundAuthorizer::new(provider, [3; 16]);
        assert_eq!(bound.query_identity_epoch(), None);
        assert!(matches!(
            bound.authorize(b"invalid", &context(), 1),
            Err(AuthorizationDenial {
                reason: DenialReason::InvalidCredential
            })
        ));
    }
}
