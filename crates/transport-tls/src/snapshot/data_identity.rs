//! Data-result lifetime fence, independent of ordinary connection leases.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct TransportDataIdentity {
    digest: [u8; 32],
    expires_at: Option<u64>,
}
impl TransportDataIdentity {
    #[must_use]
    pub const fn digest(&self) -> &[u8; 32] {
        &self.digest
    }
    #[must_use]
    pub const fn expires_at_unix_seconds(&self) -> Option<u64> {
        self.expires_at
    }
}
impl std::fmt::Debug for TransportDataIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TransportDataIdentity([REDACTED])")
    }
}

impl ControllerState {
    pub(super) fn advance_data_epoch(&mut self) -> bool {
        self.data_epoch = self.data_epoch.checked_add(1).unwrap_or(0);
        if self.data_epoch == 0 {
            self.available = false;
        }
        self.data_epoch != 0
    }
}

impl ReloadableTls {
    /// Non-blocking receipt, captured before data authentication and checked
    /// again at result use. Failure/recovery cannot revive an older receipt.
    #[must_use]
    pub fn data_identity_receipt(&self) -> Option<TransportDataIdentity> {
        let state = self.state.try_read().ok()?;
        if !state.available || state.data_epoch == 0 || !state.snapshot.temporal_available_now() {
            return None;
        }
        let mut hash = blake3::Hasher::new();
        hash.update(b"cognivium.tls.data-identity.v1\0");
        hash.update(&state.data_epoch.to_le_bytes());
        hash.update(&state.snapshot.generation.to_le_bytes());
        hash.update(&state.snapshot.composite_digest);
        Some(TransportDataIdentity {
            digest: *hash.finalize().as_bytes(),
            expires_at: state.snapshot.revocation.expiration(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::snapshot;
    use super::*;
    use crate::revocation::RevocationState;

    #[test]
    fn data_receipt_survives_healthy_checks_but_not_same_snapshot_recovery_or_activation() {
        let controller = ReloadableTls::new(snapshot(3, [3; 32]));
        let first = controller.data_identity_receipt().unwrap();
        assert_eq!(controller.data_identity_receipt(), Some(first));
        assert!(controller.mark_unavailable());
        assert!(controller.data_identity_receipt().is_none());
        assert!(controller.recover_same_snapshot(&[3; 32]));
        let second = controller.data_identity_receipt().unwrap();
        assert_ne!(first, second);
        controller.activate(snapshot(4, [4; 32])).unwrap();
        assert_ne!(controller.data_identity_receipt().unwrap(), second);
        assert!(!format!("{first:?}").contains("030303"));
    }

    #[test]
    fn data_receipt_fails_closed_on_busy_lock_and_event_exhaustion() {
        let controller = ReloadableTls::new(snapshot(3, [3; 32]));
        {
            let mut state = controller.state.write().unwrap();
            assert!(controller.data_identity_receipt().is_none());
            state.data_epoch = u64::MAX;
        }
        assert!(controller.mark_unavailable());
        assert!(!controller.recover_same_snapshot(&[3; 32]));
        assert!(controller.activate(snapshot(4, [4; 32])).is_err());
        assert!(controller.data_identity_receipt().is_none());
        assert!(!controller.is_available());
    }

    #[test]
    fn data_receipt_captures_crl_expiry_and_expiry_event_is_permanent() {
        let mut candidate = snapshot(3, [3; 32]);
        let expiry = unix_time_now().unwrap() + 60;
        candidate.revocation = RevocationState::with_expiration(expiry);
        let controller = ReloadableTls::new(candidate);
        assert_eq!(
            controller
                .data_identity_receipt()
                .unwrap()
                .expires_at_unix_seconds(),
            Some(expiry)
        );
        controller.state.write().unwrap().snapshot = Arc::new({
            let mut expired = snapshot(3, [3; 32]);
            expired.revocation = RevocationState::with_expiration(0);
            expired
        });
        assert!(controller.data_identity_receipt().is_none());
        assert!(controller.expire_if_needed());
        assert!(!controller.expire_if_needed());
        assert!(controller.data_identity_receipt().is_none());
    }
}
