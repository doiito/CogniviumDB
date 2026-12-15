use std::{
    fmt,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
    sync::{Arc, RwLock},
};

use serde::Serialize;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio_rustls::rustls::{ServerConfig, pki_types::CertificateDer};

use crate::{
    ConnectionLimits, HandshakeLimits, TlsError, TlsErrorKind, TlsMaterial, TransportPolicy,
    TransportPolicyDenial, TransportSession, TransportTlsConfig, TransportTlsMode,
    extract_workload_identity,
    material::build_server_material,
    revocation::{RevocationState, unix_time_now},
};

pub struct TransportSnapshot {
    generation: u64,
    composite_digest: [u8; 32],
    mode: TransportTlsMode,
    server_config: Arc<ServerConfig>,
    revocation: RevocationState,
    policy: TransportPolicy,
    trust_domains: std::collections::BTreeSet<String>,
    connections: ConnectionLimits,
    connection_permits: Arc<Semaphore>,
    handshake: HandshakeLimits,
    handshake_permits: Arc<Semaphore>,
}

impl fmt::Debug for TransportSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TransportSnapshot")
            .field("generation", &self.generation)
            .field("composite_digest", &"[REDACTED]")
            .field("mode", &self.mode)
            .field("connections", &self.connections)
            .field("handshake", &self.handshake)
            .finish_non_exhaustive()
    }
}

impl TransportSnapshot {
    pub fn build(
        config: &TransportTlsConfig,
        material: TlsMaterial<'_>,
        composite_digest: [u8; 32],
    ) -> Result<Self, TlsError> {
        crate::process_limit::validate_open_file_capacity(
            config.connections().maximum_concurrent(),
        )?;
        let built = build_server_material(config.mode(), material, unix_time_now()?)?;
        Ok(Self {
            generation: config.generation(),
            composite_digest,
            mode: config.mode(),
            server_config: built.server_config,
            revocation: built.revocation,
            policy: TransportPolicy::from_config(config),
            trust_domains: config.trust_domains().clone(),
            connections: config.connections(),
            connection_permits: Arc::new(Semaphore::new(config.connections().maximum_concurrent())),
            handshake: config.handshake(),
            handshake_permits: Arc::new(Semaphore::new(config.handshake().maximum_concurrent())),
        })
    }

    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    #[must_use]
    pub const fn mode(&self) -> TransportTlsMode {
        self.mode
    }

    #[must_use]
    pub fn server_config(&self) -> Arc<ServerConfig> {
        self.server_config.clone()
    }

    #[must_use]
    pub const fn handshake(&self) -> HandshakeLimits {
        self.handshake
    }

    #[must_use]
    pub const fn connections(&self) -> ConnectionLimits {
        self.connections
    }

    pub(crate) fn try_connection_permit(&self) -> Result<OwnedSemaphorePermit, ()> {
        self.connection_permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| ())
    }

    pub(crate) fn try_handshake_permit(&self) -> Result<OwnedSemaphorePermit, ()> {
        self.handshake_permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| ())
    }

    pub fn session(
        &self,
        peer_certificates: Option<&[CertificateDer<'_>]>,
    ) -> Result<TransportSession, TlsError> {
        match self.mode {
            TransportTlsMode::Server => {
                if peer_certificates.is_some_and(|certificates| !certificates.is_empty()) {
                    return Err(TlsError::new(
                        TlsErrorKind::Identity,
                        "unexpected client identity in server TLS mode",
                    ));
                }
                Ok(TransportSession::server_authenticated(self.generation))
            }
            TransportTlsMode::MutualSpiffe => {
                let leaf = peer_certificates
                    .and_then(|certificates| certificates.first())
                    .ok_or_else(|| {
                        TlsError::new(
                            TlsErrorKind::Identity,
                            "mutual TLS client certificate is missing",
                        )
                    })?;
                extract_workload_identity(leaf.as_ref(), self.generation, &self.trust_domains)
            }
        }
    }

    fn temporal_available_at(&self, now: u64) -> bool {
        self.revocation.is_available_at(now)
    }

    fn temporal_available_now(&self) -> bool {
        unix_time_now().is_ok_and(|now| self.temporal_available_at(now))
    }
}

#[derive(Debug)]
struct ControllerState {
    snapshot: Arc<TransportSnapshot>,
    available: bool,
    data_epoch: u64,
}

#[path = "snapshot/data_identity.rs"]
mod data_identity;
pub use data_identity::TransportDataIdentity;

#[derive(Debug)]
pub struct TransportSnapshotLease {
    snapshot: Arc<TransportSnapshot>,
}

impl TransportSnapshotLease {
    #[must_use]
    pub fn snapshot(&self) -> &TransportSnapshot {
        &self.snapshot
    }
}

#[derive(Debug, Default)]
pub(crate) struct TransportMetrics {
    tcp_accepted: AtomicU64,
    connections_admitted: AtomicU64,
    connections_closed: AtomicU64,
    connections_overloaded: AtomicU64,
    connections_per_peer_rejected: AtomicU64,
    connections_unavailable: AtomicU64,
    handshake_started: AtomicU64,
    handshake_succeeded: AtomicU64,
    handshake_failed: AtomicU64,
    handshake_timed_out: AtomicU64,
    handshake_overloaded: AtomicU64,
    accepted_queue_rejected: AtomicU64,
    identity_rejected: AtomicU64,
    handshake_cancelled: AtomicU64,
    authorization_attempts: AtomicU64,
    authorization_succeeded: AtomicU64,
    authorization_denied: AtomicU64,
    authorization_unavailable: AtomicU64,
    stale_sessions: AtomicU64,
    active_handshakes: AtomicUsize,
    peak_active_handshakes: AtomicUsize,
    active_connections: AtomicUsize,
    peak_active_connections: AtomicUsize,
    active_peers: AtomicUsize,
    peak_active_peers: AtomicUsize,
    queued_connections: AtomicUsize,
    peak_queued_connections: AtomicUsize,
    metric_contract_failures: AtomicU64,
    reload_successes: AtomicU64,
    reload_failures: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TransportMetricSnapshot {
    pub tcp_accepted: u64,
    pub connections_admitted: u64,
    pub connections_closed: u64,
    pub connections_overloaded: u64,
    pub connections_per_peer_rejected: u64,
    pub connections_unavailable: u64,
    pub handshake_started: u64,
    pub handshake_succeeded: u64,
    pub handshake_failed: u64,
    pub handshake_timed_out: u64,
    pub handshake_overloaded: u64,
    pub accepted_queue_rejected: u64,
    pub identity_rejected: u64,
    pub handshake_cancelled: u64,
    pub authorization_attempts: u64,
    pub authorization_succeeded: u64,
    pub authorization_denied: u64,
    pub authorization_unavailable: u64,
    pub stale_sessions: u64,
    pub active_handshakes: usize,
    pub peak_active_handshakes: usize,
    pub active_connections: usize,
    pub peak_active_connections: usize,
    pub active_peers: usize,
    pub peak_active_peers: usize,
    pub queued_connections: usize,
    pub peak_queued_connections: usize,
    pub metric_contract_failures: u64,
    pub configuration_generation: u64,
    pub configuration_reload_successes: u64,
    pub configuration_reload_failures: u64,
    pub configuration_available: bool,
}

pub struct ReloadableTls {
    state: RwLock<ControllerState>,
    generation: AtomicU64,
    metrics: TransportMetrics,
}

impl ReloadableTls {
    #[must_use]
    pub fn new(initial: TransportSnapshot) -> Self {
        let generation = initial.generation;
        Self {
            state: RwLock::new(ControllerState {
                snapshot: Arc::new(initial),
                available: true,
                data_epoch: 1,
            }),
            generation: AtomicU64::new(generation),
            metrics: TransportMetrics::default(),
        }
    }

    pub fn lease(&self) -> Result<TransportSnapshotLease, TransportPolicyDenial> {
        let state = self
            .state
            .read()
            .map_err(|_| TransportPolicyDenial::Unavailable)?;
        if !state.available || !state.snapshot.temporal_available_now() {
            return Err(TransportPolicyDenial::Unavailable);
        }
        Ok(TransportSnapshotLease {
            snapshot: state.snapshot.clone(),
        })
    }

    pub fn authorize(
        &self,
        session: Option<&TransportSession>,
        tenant: &str,
        subject: &str,
        action: &str,
    ) -> Result<(), TransportPolicyDenial> {
        let state = self
            .state
            .read()
            .map_err(|_| TransportPolicyDenial::Unavailable)?;
        increment(&self.metrics.authorization_attempts);
        let available = state.available && state.snapshot.temporal_available_now();
        let result = state
            .snapshot
            .policy
            .authorize(available, session, tenant, subject, action);
        match result {
            Ok(()) => increment(&self.metrics.authorization_succeeded),
            Err(TransportPolicyDenial::Unavailable) => {
                increment(&self.metrics.authorization_unavailable);
            }
            Err(TransportPolicyDenial::StaleSession) => {
                increment(&self.metrics.stale_sessions);
            }
            Err(_) => increment(&self.metrics.authorization_denied),
        }
        result
    }

    pub fn activate(&self, candidate: TransportSnapshot) -> Result<(u64, u64), TlsError> {
        let mut state = self.state.write().map_err(|_| unavailable())?;
        if candidate.generation <= state.snapshot.generation {
            return Err(TlsError::new(
                TlsErrorKind::Configuration,
                "TLS configuration generation must strictly increase",
            ));
        }
        state
            .snapshot
            .revocation
            .validate_successor(&candidate.revocation)?;
        if !candidate.temporal_available_now() {
            return Err(TlsError::new(
                TlsErrorKind::Revocation,
                "client CRL expired before snapshot activation",
            ));
        }
        let previous = state.snapshot.generation;
        let next = candidate.generation;
        if state.data_epoch == 0 || !state.advance_data_epoch() {
            return Err(unavailable());
        }
        state.snapshot = Arc::new(candidate);
        state.available = true;
        self.generation.store(next, Ordering::Release);
        increment(&self.metrics.reload_successes);
        Ok((previous, next))
    }

    pub fn mark_unavailable(&self) -> bool {
        let Ok(mut state) = self.state.write() else {
            return false;
        };
        if !state.available {
            return false;
        }
        state.available = false;
        state.advance_data_epoch();
        increment(&self.metrics.reload_failures);
        true
    }

    pub fn recover_same_snapshot(&self, digest: &[u8; 32]) -> bool {
        let Ok(mut state) = self.state.write() else {
            return false;
        };
        if state.available
            || state.data_epoch == 0
            || &state.snapshot.composite_digest != digest
            || !state.snapshot.temporal_available_now()
        {
            return false;
        }
        if !state.advance_data_epoch() {
            return false;
        }
        state.available = true;
        increment(&self.metrics.reload_successes);
        true
    }

    #[must_use]
    pub fn is_available(&self) -> bool {
        self.state
            .read()
            .map(|state| state.available && state.snapshot.temporal_available_now())
            .unwrap_or(false)
    }

    /// Converts the first observed CRL deadline crossing (or invalid system clock) into the
    /// controller's persistent unavailable state and one reload-failure event.
    pub fn expire_if_needed(&self) -> bool {
        let now = unix_time_now();
        let Ok(mut state) = self.state.write() else {
            return false;
        };
        if !state.available {
            return false;
        }
        if now.is_ok_and(|now| state.snapshot.temporal_available_at(now)) {
            return false;
        }
        state.available = false;
        state.advance_data_epoch();
        increment(&self.metrics.reload_failures);
        true
    }

    #[must_use]
    pub fn metrics(&self) -> TransportMetricSnapshot {
        let (generation, available) = self
            .state
            .read()
            .map(|state| {
                (
                    state.snapshot.generation,
                    state.available && state.snapshot.temporal_available_now(),
                )
            })
            .unwrap_or_else(|_| (self.generation.load(Ordering::Acquire), false));
        TransportMetricSnapshot {
            tcp_accepted: load(&self.metrics.tcp_accepted),
            connections_admitted: load(&self.metrics.connections_admitted),
            connections_closed: load(&self.metrics.connections_closed),
            connections_overloaded: load(&self.metrics.connections_overloaded),
            connections_per_peer_rejected: load(&self.metrics.connections_per_peer_rejected),
            connections_unavailable: load(&self.metrics.connections_unavailable),
            handshake_started: load(&self.metrics.handshake_started),
            handshake_succeeded: load(&self.metrics.handshake_succeeded),
            handshake_failed: load(&self.metrics.handshake_failed),
            handshake_timed_out: load(&self.metrics.handshake_timed_out),
            handshake_overloaded: load(&self.metrics.handshake_overloaded),
            accepted_queue_rejected: load(&self.metrics.accepted_queue_rejected),
            identity_rejected: load(&self.metrics.identity_rejected),
            handshake_cancelled: load(&self.metrics.handshake_cancelled),
            authorization_attempts: load(&self.metrics.authorization_attempts),
            authorization_succeeded: load(&self.metrics.authorization_succeeded),
            authorization_denied: load(&self.metrics.authorization_denied),
            authorization_unavailable: load(&self.metrics.authorization_unavailable),
            stale_sessions: load(&self.metrics.stale_sessions),
            active_handshakes: self.metrics.active_handshakes.load(Ordering::Relaxed),
            peak_active_handshakes: self.metrics.peak_active_handshakes.load(Ordering::Relaxed),
            active_connections: self.metrics.active_connections.load(Ordering::Relaxed),
            peak_active_connections: self.metrics.peak_active_connections.load(Ordering::Relaxed),
            active_peers: self.metrics.active_peers.load(Ordering::Relaxed),
            peak_active_peers: self.metrics.peak_active_peers.load(Ordering::Relaxed),
            queued_connections: self.metrics.queued_connections.load(Ordering::Relaxed),
            peak_queued_connections: self.metrics.peak_queued_connections.load(Ordering::Relaxed),
            metric_contract_failures: load(&self.metrics.metric_contract_failures),
            configuration_generation: generation,
            configuration_reload_successes: load(&self.metrics.reload_successes),
            configuration_reload_failures: load(&self.metrics.reload_failures),
            configuration_available: available,
        }
    }

    pub(crate) const fn metric_sink(&self) -> &TransportMetrics {
        &self.metrics
    }
}

impl fmt::Debug for ReloadableTls {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReloadableTls")
            .field("generation", &self.generation.load(Ordering::Acquire))
            .field("available", &self.is_available())
            .finish_non_exhaustive()
    }
}

impl TransportMetrics {
    pub(crate) fn tcp_accepted(&self) {
        increment(&self.tcp_accepted);
    }
    pub(crate) fn handshake_started(&self) {
        increment(&self.handshake_started);
        let active = self
            .active_handshakes
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        update_peak(&self.peak_active_handshakes, active);
    }
    pub(crate) fn handshake_finished(&self) {
        self.decrement_active(&self.active_handshakes);
    }
    pub(crate) fn handshake_succeeded(&self) {
        increment(&self.handshake_succeeded);
    }
    pub(crate) fn handshake_failed(&self) {
        increment(&self.handshake_failed);
    }
    pub(crate) fn handshake_timed_out(&self) {
        increment(&self.handshake_timed_out);
    }
    pub(crate) fn handshake_overloaded(&self) {
        increment(&self.handshake_overloaded);
    }
    pub(crate) fn queue_rejected(&self) {
        increment(&self.accepted_queue_rejected);
    }
    pub(crate) fn identity_rejected(&self) {
        increment(&self.identity_rejected);
    }
    pub(crate) fn handshake_cancelled(&self) {
        increment(&self.handshake_cancelled);
    }
    pub(crate) fn connection_admitted(&self) {
        increment(&self.connections_admitted);
        let active = self
            .active_connections
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        update_peak(&self.peak_active_connections, active);
    }
    pub(crate) fn connection_closed(&self) {
        if self.decrement_active(&self.active_connections) {
            increment(&self.connections_closed);
        }
    }
    pub(crate) fn connection_overloaded(&self) {
        increment(&self.connections_overloaded);
    }
    pub(crate) fn connection_per_peer_rejected(&self) {
        increment(&self.connections_per_peer_rejected);
    }
    pub(crate) fn connection_unavailable(&self) {
        increment(&self.connections_unavailable);
    }
    pub(crate) fn peer_opened(&self) {
        let active = self
            .active_peers
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        update_peak(&self.peak_active_peers, active);
    }
    pub(crate) fn peer_closed(&self) {
        self.decrement_active(&self.active_peers);
    }
    pub(crate) fn contract_failure(&self) {
        increment(&self.metric_contract_failures);
    }
    pub(crate) fn try_queue(&self, maximum: usize) -> bool {
        let previous =
            self.queued_connections
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                    (value < maximum).then_some(value + 1)
                });
        if let Ok(previous) = previous {
            update_peak(&self.peak_queued_connections, previous.saturating_add(1));
            true
        } else {
            false
        }
    }
    pub(crate) fn dequeue(&self) {
        self.decrement_active(&self.queued_connections);
    }
    fn decrement_active(&self, counter: &AtomicUsize) -> bool {
        if counter
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_sub(1)
            })
            .is_ok()
        {
            true
        } else {
            increment(&self.metric_contract_failures);
            false
        }
    }
}

fn update_peak(peak: &AtomicUsize, candidate: usize) {
    let _ = peak.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        (candidate > current).then_some(candidate)
    });
}

fn increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(1))
    });
}

fn load(counter: &AtomicU64) -> u64 {
    counter.load(Ordering::Relaxed)
}

const fn unavailable() -> TlsError {
    TlsError::new(
        TlsErrorKind::Policy,
        "TLS snapshot controller is unavailable",
    )
}

#[cfg(test)]
mod tests {
    use rcgen::{CertifiedKey, generate_simple_self_signed};

    use super::*;

    fn config(generation: u64) -> TransportTlsConfig {
        TransportTlsConfig::from_json(
            format!(
                r#"{{
                    "format":"cognivium.transport-tls.v1",
                    "generation":{generation},
                    "mode":"server",
                    "certificateChainFile":"/run/tls/server.pem",
                    "privateKeyFile":"/run/tls/server.key"
                }}"#
            )
            .as_bytes(),
            |_| true,
        )
        .unwrap()
    }

    pub(super) fn snapshot(generation: u64, digest: [u8; 32]) -> TransportSnapshot {
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let certificate = cert.pem();
        let key = key_pair.serialize_pem();
        TransportSnapshot::build(
            &config(generation),
            TlsMaterial {
                certificate_chain_pem: certificate.as_bytes(),
                private_key_pem: key.as_bytes(),
                client_ca_pem: None,
                client_crl_pem: None,
            },
            digest,
        )
        .unwrap()
    }

    #[test]
    fn controller_is_monotonic_fail_closed_and_redacted() {
        let controller = ReloadableTls::new(snapshot(3, [3; 32]));
        let session = TransportSession::server_authenticated(3);
        assert!(
            controller
                .authorize(Some(&session), "tenant", "subject", "knowledge.read")
                .is_ok()
        );
        assert!(controller.mark_unavailable());
        assert!(!controller.mark_unavailable());
        assert_eq!(
            controller.authorize(Some(&session), "tenant", "subject", "knowledge.read"),
            Err(TransportPolicyDenial::Unavailable)
        );
        assert!(!controller.recover_same_snapshot(&[4; 32]));
        assert!(controller.recover_same_snapshot(&[3; 32]));
        assert!(controller.activate(snapshot(3, [5; 32])).is_err());
        assert_eq!(controller.activate(snapshot(4, [4; 32])).unwrap(), (3, 4));
        assert_eq!(
            controller.authorize(Some(&session), "tenant", "subject", "knowledge.read"),
            Err(TransportPolicyDenial::StaleSession)
        );
        let metrics = controller.metrics();
        assert_eq!(metrics.configuration_generation, 4);
        assert_eq!(metrics.configuration_reload_successes, 2);
        assert_eq!(metrics.configuration_reload_failures, 1);
        assert!(metrics.configuration_available);
        let debug = format!("{controller:?}");
        assert!(!debug.contains("030303"));
    }

    #[test]
    fn expired_revocation_state_denies_all_authority_and_counts_once() {
        let mut expired = snapshot(3, [3; 32]);
        expired.revocation = RevocationState::with_expiration(0);
        let controller = ReloadableTls::new(expired);
        let session = TransportSession::server_authenticated(3);

        assert!(!controller.is_available());
        assert!(controller.lease().is_err());
        assert_eq!(
            controller.authorize(Some(&session), "tenant", "subject", "knowledge.read"),
            Err(TransportPolicyDenial::Unavailable)
        );
        assert!(controller.expire_if_needed());
        assert!(!controller.expire_if_needed());
        assert!(!controller.recover_same_snapshot(&[3; 32]));

        let metrics = controller.metrics();
        assert!(!metrics.configuration_available);
        assert_eq!(metrics.configuration_reload_failures, 1);
        assert_eq!(metrics.authorization_unavailable, 1);
    }
}
