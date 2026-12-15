use std::fmt;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

use super::{
    AuthorizationDenial, AuthorizationMetrics, AuthorizationObservation, AuthorizationProvider,
    AuthorizedPrincipal, DenialReason, RequestSecurityContext, SharedAuthorizer,
};
use crate::Error;

#[derive(Debug)]
struct Snapshot {
    provider: SharedAuthorizer,
    generation: u64,
    available: bool,
    identity_epoch: u64,
}

impl Snapshot {
    fn advance_identity_epoch(&mut self) -> bool {
        self.identity_epoch = self.identity_epoch.checked_add(1).unwrap_or(0);
        if self.identity_epoch == 0 {
            self.available = false;
        }
        self.identity_epoch != 0
    }
}

#[derive(Default)]
struct Metrics {
    attempts: AtomicU64,
    authenticated: AtomicU64,
    authorized: AtomicU64,
    unauthorized: AtomicU64,
    forbidden: AtomicU64,
    expired: AtomicU64,
    constraint_denied: AtomicU64,
    unavailable: AtomicU64,
    reload_successes: AtomicU64,
    reload_failures: AtomicU64,
}

impl fmt::Debug for Metrics {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Metrics { .. }")
    }
}

/// Atomically leases immutable authorization providers across configuration changes.
pub struct ReloadableAuthorizer {
    snapshot: RwLock<Snapshot>,
    generation: AtomicU64,
    metrics: Metrics,
}

impl ReloadableAuthorizer {
    pub fn new(initial: SharedAuthorizer) -> Result<Self, Error> {
        let generation = initial.policy_generation();
        if generation == 0 {
            return Err(invalid("authorization policy generation must be non-zero"));
        }
        Ok(Self {
            snapshot: RwLock::new(Snapshot {
                provider: initial,
                generation,
                available: true,
                identity_epoch: 1,
            }),
            generation: AtomicU64::new(generation),
            metrics: Metrics::default(),
        })
    }

    /// Publishes a fully constructed provider. Existing leases keep the old provider.
    pub fn activate(&self, candidate: SharedAuthorizer) -> Result<(u64, u64), Error> {
        let candidate_generation = candidate.policy_generation();
        if candidate_generation == 0 {
            return Err(invalid("authorization policy generation must be non-zero"));
        }
        let mut snapshot = self.snapshot.write().map_err(|_| unavailable_error())?;
        if candidate_generation <= snapshot.generation {
            return Err(invalid(
                "authorization policy generation must strictly increase",
            ));
        }
        let previous = snapshot.generation;
        if snapshot.identity_epoch == 0 || !snapshot.advance_identity_epoch() {
            return Err(unavailable_error());
        }
        snapshot.provider = candidate;
        snapshot.generation = candidate_generation;
        snapshot.available = true;
        self.generation
            .store(candidate_generation, Ordering::Release);
        increment(&self.metrics.reload_successes);
        Ok((previous, candidate_generation))
    }

    /// Refuses new authorization attempts while retaining old in-flight leases.
    pub fn mark_unavailable(&self) -> bool {
        let Ok(mut snapshot) = self.snapshot.write() else {
            return false;
        };
        if !snapshot.available {
            return false;
        }
        snapshot.available = false;
        snapshot.advance_identity_epoch();
        increment(&self.metrics.reload_failures);
        true
    }

    /// Recovers availability when the source is proven equal to the last good snapshot.
    pub fn recover_same_snapshot(&self) -> bool {
        let Ok(mut snapshot) = self.snapshot.write() else {
            return false;
        };
        if snapshot.available || snapshot.identity_epoch == 0 || !snapshot.advance_identity_epoch()
        {
            return false;
        }
        snapshot.available = true;
        increment(&self.metrics.reload_successes);
        true
    }

    fn provider_lease(&self) -> Result<SharedAuthorizer, AuthorizationDenial> {
        let snapshot = self
            .snapshot
            .read()
            .map_err(|_| AuthorizationDenial::new(DenialReason::ProviderUnavailable))?;
        if !snapshot.available {
            return Err(AuthorizationDenial::new(DenialReason::ProviderUnavailable));
        }
        Ok(snapshot.provider.clone())
    }

    fn snapshot_metrics(&self) -> AuthorizationMetrics {
        let (configuration_generation, configuration_available, provider_metrics) = self
            .snapshot
            .read()
            .map(|snapshot| {
                (
                    snapshot.generation,
                    snapshot.available,
                    snapshot.provider.metrics(),
                )
            })
            .unwrap_or_else(|_| {
                (
                    self.generation.load(Ordering::Acquire),
                    false,
                    AuthorizationMetrics::default(),
                )
            });
        AuthorizationMetrics {
            attempts: self.metrics.attempts.load(Ordering::Relaxed),
            authenticated: self.metrics.authenticated.load(Ordering::Relaxed),
            authorized: self.metrics.authorized.load(Ordering::Relaxed),
            unauthorized: self.metrics.unauthorized.load(Ordering::Relaxed),
            forbidden: self.metrics.forbidden.load(Ordering::Relaxed),
            expired: self.metrics.expired.load(Ordering::Relaxed),
            constraint_denied: self.metrics.constraint_denied.load(Ordering::Relaxed),
            unavailable: self.metrics.unavailable.load(Ordering::Relaxed),
            configuration_generation,
            configuration_reload_successes: self.metrics.reload_successes.load(Ordering::Relaxed),
            configuration_reload_failures: self.metrics.reload_failures.load(Ordering::Relaxed),
            configuration_available,
            signature_verifications: provider_metrics.signature_verifications,
            signature_cache_hits: provider_metrics.signature_cache_hits,
            signature_verification_overloads: provider_metrics.signature_verification_overloads,
            ..AuthorizationMetrics::default()
        }
    }
}

impl fmt::Debug for ReloadableAuthorizer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReloadableAuthorizer")
            .field("generation", &self.generation.load(Ordering::Acquire))
            .field("available", &self.is_available())
            .finish_non_exhaustive()
    }
}

impl AuthorizationProvider for ReloadableAuthorizer {
    fn query_identity_epoch(&self) -> Option<[u8; 32]> {
        let (provider, epoch, generation) = {
            let snapshot = self.snapshot.try_read().ok()?;
            if !snapshot.available || snapshot.identity_epoch == 0 {
                return None;
            }
            (
                snapshot.provider.clone(),
                snapshot.identity_epoch,
                snapshot.generation,
            )
        };
        let child = provider.query_identity_epoch()?;
        let snapshot = self.snapshot.try_read().ok()?;
        if !snapshot.available || snapshot.identity_epoch != epoch {
            return None;
        }
        let mut hash = blake3::Hasher::new();
        hash.update(b"cognivium.reloadable.data-identity.v1\0");
        hash.update(&epoch.to_le_bytes());
        hash.update(&generation.to_le_bytes());
        hash.update(&child);
        Some(*hash.finalize().as_bytes())
    }

    fn authorize(
        &self,
        credential: &[u8],
        context: &RequestSecurityContext,
        now_ms: u64,
    ) -> Result<AuthorizedPrincipal, AuthorizationDenial> {
        self.provider_lease()?
            .authorize(credential, context, now_ms)
    }

    fn authorize_pair(
        &self,
        initiator: &[u8],
        approver: &[u8],
        context: &RequestSecurityContext,
        now_ms: u64,
    ) -> Result<(AuthorizedPrincipal, AuthorizedPrincipal), AuthorizationDenial> {
        self.provider_lease()?
            .authorize_pair(initiator, approver, context, now_ms)
    }

    fn policy_generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn is_available(&self) -> bool {
        self.snapshot
            .read()
            .map(|snapshot| snapshot.available)
            .unwrap_or(false)
    }

    fn metrics(&self) -> AuthorizationMetrics {
        self.snapshot_metrics()
    }

    fn observe(&self, observation: AuthorizationObservation) {
        match observation {
            AuthorizationObservation::Attempt => increment(&self.metrics.attempts),
            AuthorizationObservation::Authorized => {
                increment(&self.metrics.authenticated);
                increment(&self.metrics.authorized);
            }
            AuthorizationObservation::Denied(DenialReason::ProviderUnavailable) => {
                increment(&self.metrics.unavailable);
            }
            AuthorizationObservation::Denied(reason) if reason.is_unauthorized() => {
                increment(&self.metrics.unauthorized);
            }
            AuthorizationObservation::Denied(reason) => {
                increment(&self.metrics.authenticated);
                increment(&self.metrics.forbidden);
                if reason == DenialReason::Expired {
                    increment(&self.metrics.expired);
                }
                if reason == DenialReason::ConstraintDenied {
                    increment(&self.metrics.constraint_denied);
                }
            }
        }
    }
}

fn increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(1))
    });
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.to_owned())
}

fn unavailable_error() -> Error {
    Error::Backpressure {
        code: "AUTHORIZATION_PROVIDER_UNAVAILABLE".to_owned(),
        message: "authorization provider is unavailable".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Condvar, Mutex};
    use std::thread;

    use super::*;
    use crate::api::{Action, ApiKeys};

    #[test]
    fn data_identity_receipt_rejects_busy_lock_and_seals_event_overflow() {
        let provider =
            ReloadableAuthorizer::new(keys("old-key-1", "tenant", 7).authorizer()).unwrap();
        let original = provider.query_identity_epoch().unwrap();
        {
            let mut state = provider.snapshot.write().unwrap();
            assert!(provider.query_identity_epoch().is_none());
            state.identity_epoch = u64::MAX;
        }
        assert_ne!(provider.query_identity_epoch().unwrap(), original);
        assert!(provider.mark_unavailable());
        assert!(provider.query_identity_epoch().is_none());
        assert!(!provider.recover_same_snapshot());
        assert!(
            provider
                .activate(keys("new-key-1", "tenant", 8).authorizer())
                .is_err()
        );
        assert!(!provider.is_available());
    }

    fn keys(key: &str, tenant: &str, generation: u64) -> ApiKeys {
        ApiKeys::parse(&format!(
            "{key}={tenant}|subject=agent|roles=reader|policy_generation={generation}"
        ))
        .unwrap()
    }

    fn context() -> RequestSecurityContext {
        RequestSecurityContext {
            action: Action::KnowledgeRead,
            purpose: None,
            workspace: None,
            resource_domain: Action::KnowledgeRead.resource_domain(),
        }
    }

    #[test]
    fn activation_is_monotonic_and_unavailability_fails_closed() {
        let authorizer =
            ReloadableAuthorizer::new(keys("old-key-1", "old", 7).authorizer()).unwrap();
        assert_eq!(
            authorizer
                .authorize(b"old-key-1", &context(), 1)
                .unwrap()
                .tenant(),
            "old"
        );
        assert!(
            authorizer
                .activate(keys("same-key", "same", 7).authorizer())
                .is_err()
        );
        assert!(
            authorizer
                .activate(keys("older-key", "older", 6).authorizer())
                .is_err()
        );
        assert!(authorizer.mark_unavailable());
        assert!(!authorizer.mark_unavailable());
        assert_eq!(
            authorizer
                .authorize(b"old-key-1", &context(), 1)
                .unwrap_err()
                .reason,
            DenialReason::ProviderUnavailable
        );
        assert!(authorizer.recover_same_snapshot());
        assert_eq!(authorizer.policy_generation(), 7);
        assert_eq!(
            authorizer
                .activate(keys("new-key-1", "new", 8).authorizer())
                .unwrap(),
            (7, 8)
        );
        assert!(authorizer.authorize(b"old-key-1", &context(), 1).is_err());
        assert_eq!(
            authorizer
                .authorize(b"new-key-1", &context(), 1)
                .unwrap()
                .tenant(),
            "new"
        );
        let metrics = authorizer.metrics();
        assert_eq!(metrics.configuration_generation, 8);
        assert_eq!(metrics.configuration_reload_successes, 2);
        assert_eq!(metrics.configuration_reload_failures, 1);
        assert!(metrics.configuration_available);
    }

    #[derive(Debug)]
    struct BlockingProvider {
        generation: u64,
        tenant: &'static str,
        gate: Arc<(Mutex<(bool, bool)>, Condvar)>,
    }

    impl AuthorizationProvider for BlockingProvider {
        fn authorize(
            &self,
            _credential: &[u8],
            _context: &RequestSecurityContext,
            _now_ms: u64,
        ) -> Result<AuthorizedPrincipal, AuthorizationDenial> {
            let (lock, changed) = &*self.gate;
            let mut state = lock.lock().unwrap();
            state.0 = true;
            changed.notify_all();
            while !state.1 {
                state = changed.wait(state).unwrap();
            }
            Ok(AuthorizedPrincipal::new(
                self.tenant.to_owned(),
                "agent".to_owned(),
                Action::KnowledgeRead.bit(),
                self.generation,
                [self.generation as u8; 32],
            ))
        }

        fn policy_generation(&self) -> u64 {
            self.generation
        }
    }

    #[test]
    fn in_flight_call_keeps_old_snapshot_while_future_calls_use_new_one() {
        let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
        let old: SharedAuthorizer = Arc::new(BlockingProvider {
            generation: 4,
            tenant: "old",
            gate: gate.clone(),
        });
        let authorizer = Arc::new(ReloadableAuthorizer::new(old).unwrap());
        let in_flight = {
            let authorizer = authorizer.clone();
            thread::spawn(move || authorizer.authorize(b"credential", &context(), 1).unwrap())
        };
        let (lock, changed) = &*gate;
        let mut state = lock.lock().unwrap();
        while !state.0 {
            state = changed.wait(state).unwrap();
        }
        authorizer
            .activate(keys("new-key-1", "new", 5).authorizer())
            .unwrap();
        state.1 = true;
        changed.notify_all();
        drop(state);
        assert_eq!(in_flight.join().unwrap().tenant(), "old");
        assert_eq!(
            authorizer
                .authorize(b"new-key-1", &context(), 1)
                .unwrap()
                .tenant(),
            "new"
        );
    }

    #[test]
    fn paired_call_uses_one_snapshot_across_concurrent_activation() {
        let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
        let old: SharedAuthorizer = Arc::new(BlockingProvider {
            generation: 4,
            tenant: "old",
            gate: gate.clone(),
        });
        let authorizer = Arc::new(ReloadableAuthorizer::new(old).unwrap());
        let in_flight = {
            let authorizer = authorizer.clone();
            thread::spawn(move || {
                authorizer
                    .authorize_pair(b"first", b"second", &context(), 1)
                    .unwrap()
            })
        };
        let (lock, changed) = &*gate;
        let mut state = lock.lock().unwrap();
        while !state.0 {
            state = changed.wait(state).unwrap();
        }
        authorizer
            .activate(keys("new-key-1", "new", 5).authorizer())
            .unwrap();
        state.1 = true;
        changed.notify_all();
        drop(state);
        let (initiator, approver) = in_flight.join().unwrap();
        assert_eq!(initiator.tenant(), "old");
        assert_eq!(approver.tenant(), "old");
        assert_eq!(initiator.policy_generation(), 4);
        assert_eq!(approver.policy_generation(), 4);
        let (initiator, approver) = authorizer
            .authorize_pair(b"new-key-1", b"new-key-1", &context(), 1)
            .unwrap();
        assert_eq!(initiator.tenant(), "new");
        assert_eq!(approver.tenant(), "new");
        assert_eq!(initiator.policy_generation(), 5);
        assert_eq!(approver.policy_generation(), 5);
    }
}
