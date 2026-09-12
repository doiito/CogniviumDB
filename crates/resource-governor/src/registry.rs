use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use cognivium_common::{Result, StableError};
use serde::Serialize;

use crate::{DeviceIoGovernor, DeviceIoSnapshot, IoGovernorConfig};

const DEFAULT_MAX_DEVICES: usize = 64;
const MAX_DEVICES: usize = 4_096;
const MAX_IDENTITY_BYTES: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct DeviceIdentity(String);

impl DeviceIdentity {
    pub fn parse(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        if value.is_empty()
            || value.len() > MAX_IDENTITY_BYTES
            || value.chars().any(char::is_control)
        {
            return Err(StableError::new(
                "INVALID_DEVICE_IDENTITY",
                "device identity must be nonempty, bounded and free of control characters",
            ));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone)]
pub struct DeviceIoRegistry(Arc<RegistryInner>);

#[derive(Debug)]
struct RegistryInner {
    max_devices: usize,
    devices: Mutex<BTreeMap<DeviceIdentity, DeviceIoGovernor>>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RegisteredDeviceIoSnapshot {
    pub identity: DeviceIdentity,
    pub io: DeviceIoSnapshot,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct DeviceIoRegistrySnapshot {
    pub max_devices: usize,
    pub registered_devices: usize,
    pub devices: Vec<RegisteredDeviceIoSnapshot>,
}

impl DeviceIoRegistry {
    pub fn new(max_devices: usize) -> Result<Self> {
        if max_devices == 0 || max_devices > MAX_DEVICES {
            return Err(StableError::new(
                "INVALID_DEVICE_IO_REGISTRY_CONFIG",
                "device registry capacity must be within the supported bound",
            ));
        }
        Ok(Self(Arc::new(RegistryInner {
            max_devices,
            devices: Mutex::new(BTreeMap::new()),
        })))
    }

    pub fn acquire(
        &self,
        identity: DeviceIdentity,
        config: &IoGovernorConfig,
    ) -> Result<DeviceIoGovernor> {
        config.validate()?;
        let mut devices = self.devices()?;
        if let Some(existing) = devices.get(&identity) {
            if existing.config() != config {
                return Err(StableError::new(
                    "DEVICE_IO_CONFIG_CONFLICT",
                    "one device identity cannot use multiple I/O policies in the same runtime",
                ));
            }
            return Ok(existing.clone());
        }
        if devices.len() >= self.0.max_devices {
            return Err(StableError::new(
                "DEVICE_IO_REGISTRY_LIMIT",
                "device registry capacity is exhausted",
            ));
        }
        let governor = DeviceIoGovernor::new(config.clone())?;
        devices.insert(identity, governor.clone());
        Ok(governor)
    }

    pub fn snapshot(&self) -> Result<DeviceIoRegistrySnapshot> {
        let devices = self
            .devices()?
            .iter()
            .map(|(identity, governor)| {
                Ok(RegisteredDeviceIoSnapshot {
                    identity: identity.clone(),
                    io: governor.snapshot()?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(DeviceIoRegistrySnapshot {
            max_devices: self.0.max_devices,
            registered_devices: devices.len(),
            devices,
        })
    }

    fn devices(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, BTreeMap<DeviceIdentity, DeviceIoGovernor>>> {
        self.0.devices.lock().map_err(|_| {
            StableError::new(
                "DEVICE_IO_REGISTRY_LOCK",
                "device registry lock is poisoned",
            )
        })
    }
}

impl Default for DeviceIoRegistry {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_DEVICES).expect("default device registry capacity is valid")
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use crate::{IoClass, IoRequest, WorkloadId};

    use super::*;

    fn identity(value: &str) -> DeviceIdentity {
        DeviceIdentity::parse(value).unwrap()
    }

    #[test]
    fn identity_capacity_and_config_conflicts_fail_closed() {
        for invalid in ["", "bad\nidentity"] {
            assert_eq!(
                DeviceIdentity::parse(invalid).unwrap_err().code,
                "INVALID_DEVICE_IDENTITY"
            );
        }
        assert_eq!(
            DeviceIoRegistry::new(0).unwrap_err().code,
            "INVALID_DEVICE_IO_REGISTRY_CONFIG"
        );
        let registry = DeviceIoRegistry::new(1).unwrap();
        let config = IoGovernorConfig::default();
        registry.acquire(identity("device-a"), &config).unwrap();
        let mut different = config.clone();
        different.max_queued_operations += 1;
        assert_eq!(
            registry
                .acquire(identity("device-a"), &different)
                .unwrap_err()
                .code,
            "DEVICE_IO_CONFIG_CONFLICT"
        );
        assert_eq!(
            registry
                .acquire(identity("device-b"), &config)
                .unwrap_err()
                .code,
            "DEVICE_IO_REGISTRY_LIMIT"
        );
    }

    #[test]
    fn same_identity_shares_counters_and_different_identities_are_isolated() {
        let registry = DeviceIoRegistry::new(2).unwrap();
        let config = IoGovernorConfig::default();
        let first = registry.acquire(identity("device-a"), &config).unwrap();
        let second = registry.acquire(identity("device-a"), &config).unwrap();
        let other = registry.acquire(identity("device-b"), &config).unwrap();
        first
            .acquire_default(IoRequest::new(IoClass::Interactive, WorkloadId(1), 32))
            .unwrap()
            .finish(32, crate::IoOutcome::Success)
            .unwrap();
        assert_eq!(
            second.snapshot().unwrap().classes[&IoClass::Interactive].completed_bytes_total,
            32
        );
        assert_eq!(
            other.snapshot().unwrap().classes[&IoClass::Interactive].completed_bytes_total,
            0
        );
        let reservation = first.reserve_capacity(1_000, 600, 100).unwrap();
        assert_eq!(second.snapshot().unwrap().capacity.reserved_bytes, 600);
        assert_eq!(
            second.reserve_capacity(1_000, 301, 100).unwrap_err().code,
            "DEVICE_CAPACITY"
        );
        assert_eq!(other.snapshot().unwrap().capacity.reserved_bytes, 0);
        drop(reservation);
        assert_eq!(second.snapshot().unwrap().capacity.reserved_bytes, 0);
        let snapshot = registry.snapshot().unwrap();
        assert_eq!(snapshot.registered_devices, 2);
        assert_eq!(snapshot.devices[0].identity.as_str(), "device-a");
        assert_eq!(snapshot.devices[1].identity.as_str(), "device-b");
    }

    #[test]
    fn concurrent_acquire_installs_one_shared_domain_and_poison_is_sticky() {
        let registry = DeviceIoRegistry::default();
        let start = Arc::new(Barrier::new(16));
        let mut threads = Vec::new();
        for workload in 0..16 {
            let registry = registry.clone();
            let start = start.clone();
            threads.push(std::thread::spawn(move || {
                start.wait();
                let governor = registry
                    .acquire(identity("shared-device"), &IoGovernorConfig::default())
                    .unwrap();
                governor
                    .acquire_default(IoRequest::new(
                        IoClass::Interactive,
                        WorkloadId(workload),
                        1,
                    ))
                    .unwrap()
                    .finish(1, crate::IoOutcome::Success)
                    .unwrap();
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        let snapshot = registry.snapshot().unwrap();
        assert_eq!(snapshot.registered_devices, 1);
        assert_eq!(
            snapshot.devices[0].io.classes[&IoClass::Interactive].completed_bytes_total,
            16
        );

        let poisoned = registry.clone();
        let _ = std::panic::catch_unwind(move || {
            let _guard = poisoned.0.devices.lock().unwrap();
            panic!("poison registry");
        });
        assert_eq!(
            registry.snapshot().unwrap_err().code,
            "DEVICE_IO_REGISTRY_LOCK"
        );
        assert_eq!(
            registry
                .acquire(identity("after-poison"), &IoGovernorConfig::default())
                .unwrap_err()
                .code,
            "DEVICE_IO_REGISTRY_LOCK"
        );
    }
}
