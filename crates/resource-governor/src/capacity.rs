use std::sync::{Arc, Mutex};

use cognivium_common::{Result, StableError};
use serde::Serialize;

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct DeviceCapacitySnapshot {
    pub reserved_bytes: u64,
    pub peak_reserved_bytes: u64,
    pub admissions: u64,
    pub rejections: u64,
    pub observations: u64,
    pub last_available_bytes: u64,
    pub last_required_bytes: u64,
    pub last_emergency_reserve_bytes: u64,
}

#[derive(Debug, Default)]
struct CapacityState {
    snapshot: DeviceCapacitySnapshot,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct DeviceCapacityGovernor(Arc<Mutex<CapacityState>>);

impl DeviceCapacityGovernor {
    pub(crate) fn reserve(
        &self,
        available_bytes: u64,
        requested_bytes: u64,
        emergency_reserve_bytes: u64,
    ) -> Result<DeviceCapacityPermit> {
        if requested_bytes == 0 {
            return Err(StableError::new(
                "DEVICE_CAPACITY_CONFIG",
                "device capacity reservation must be nonzero",
            ));
        }
        let mut state = self.state()?;
        state.snapshot.observations = state.snapshot.observations.saturating_add(1);
        state.snapshot.last_available_bytes = available_bytes;
        state.snapshot.last_required_bytes = requested_bytes;
        state.snapshot.last_emergency_reserve_bytes = emergency_reserve_bytes;
        let required_free = state
            .snapshot
            .reserved_bytes
            .checked_add(requested_bytes)
            .and_then(|bytes| bytes.checked_add(emergency_reserve_bytes));
        if required_free.is_none_or(|required| required > available_bytes) {
            state.snapshot.rejections = state.snapshot.rejections.saturating_add(1);
            return Err(retryable(
                "DEVICE_CAPACITY",
                format!(
                    "device free space is below admitted task reservations and emergency reserve: available={available_bytes}, requested={requested_bytes}, already_reserved={}, emergency_reserve={emergency_reserve_bytes}",
                    state.snapshot.reserved_bytes
                ),
            ));
        }
        state.snapshot.reserved_bytes = state
            .snapshot
            .reserved_bytes
            .checked_add(requested_bytes)
            .ok_or_else(|| limit("device capacity reservation overflow"))?;
        state.snapshot.peak_reserved_bytes = state
            .snapshot
            .peak_reserved_bytes
            .max(state.snapshot.reserved_bytes);
        state.snapshot.admissions = state.snapshot.admissions.saturating_add(1);
        Ok(DeviceCapacityPermit {
            governor: self.clone(),
            reserved_bytes: requested_bytes,
            active: true,
        })
    }

    pub(crate) fn snapshot(&self) -> Result<DeviceCapacitySnapshot> {
        Ok(self.state()?.snapshot)
    }

    fn release(&self, bytes: u64) {
        let Ok(mut state) = self.0.lock() else {
            return;
        };
        state.snapshot.reserved_bytes = state.snapshot.reserved_bytes.saturating_sub(bytes);
    }

    fn state(&self) -> Result<std::sync::MutexGuard<'_, CapacityState>> {
        self.0.lock().map_err(|_| {
            StableError::new(
                "DEVICE_CAPACITY_LOCK",
                "device capacity reservation lock is poisoned",
            )
        })
    }
}

#[derive(Debug)]
pub struct DeviceCapacityPermit {
    governor: DeviceCapacityGovernor,
    reserved_bytes: u64,
    active: bool,
}

impl DeviceCapacityPermit {
    pub fn reserved_bytes(&self) -> u64 {
        self.reserved_bytes
    }
}

impl Drop for DeviceCapacityPermit {
    fn drop(&mut self) {
        if self.active {
            self.governor.release(self.reserved_bytes);
            self.active = false;
        }
    }
}

fn retryable(code: &'static str, message: impl Into<String>) -> StableError {
    StableError {
        code: code.into(),
        message: message.into(),
        retryable: true,
    }
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("DEVICE_CAPACITY_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::*;

    #[test]
    fn shared_reservations_enforce_exact_free_boundary_and_release() {
        let governor = DeviceCapacityGovernor::default();
        let first = governor.reserve(1_000, 400, 100).unwrap();
        let second = governor.reserve(1_000, 500, 100).unwrap();
        assert_eq!(governor.snapshot().unwrap().reserved_bytes, 900);
        let error = governor.reserve(1_000, 1, 100).unwrap_err();
        assert_eq!(error.code, "DEVICE_CAPACITY");
        assert!(error.message.contains("available=1000"));
        assert!(error.message.contains("requested=1"));
        assert!(error.message.contains("already_reserved=900"));
        assert!(error.message.contains("emergency_reserve=100"));
        drop(first);
        assert_eq!(governor.snapshot().unwrap().reserved_bytes, 500);
        drop(second);
        let snapshot = governor.snapshot().unwrap();
        assert_eq!(snapshot.reserved_bytes, 0);
        assert_eq!(snapshot.peak_reserved_bytes, 900);
        assert_eq!(snapshot.admissions, 2);
        assert_eq!(snapshot.rejections, 1);
    }

    #[test]
    fn error_overflow_and_unwind_never_leak_reservations() {
        let governor = DeviceCapacityGovernor::default();
        assert_eq!(
            governor.reserve(10, 0, 0).unwrap_err().code,
            "DEVICE_CAPACITY_CONFIG"
        );
        assert_eq!(
            governor.reserve(u64::MAX, u64::MAX, 1).unwrap_err().code,
            "DEVICE_CAPACITY"
        );
        let unwind = catch_unwind(AssertUnwindSafe(|| {
            let _permit = governor.reserve(10, 10, 0).unwrap();
            panic!("injected unwind");
        }));
        assert!(unwind.is_err());
        assert_eq!(governor.snapshot().unwrap().reserved_bytes, 0);
    }
}
