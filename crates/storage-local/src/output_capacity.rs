use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, current_io_context, filesystem_capacity,
    stream_io::metadata_result_operation,
};
use serde::Serialize;

#[cfg(test)]
mod bench;

pub const DEFAULT_STORAGE_CAPACITY_EMERGENCY_RESERVE_BYTES: u64 = 1024 * 1024 * 1024;
const NAMESPACE_OBJECT_ENVELOPE_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct StorageOutputCapacityPlan {
    pub requested_bytes: u64,
    pub payload_maximum_bytes: u64,
    pub payload_allocated_upper_bytes: u64,
    pub namespace_objects: u64,
    pub namespace_envelope_bytes: u64,
}

impl StorageOutputCapacityPlan {
    pub fn manifest(maximum_bytes: u64, allocation_unit_bytes: u64) -> Result<Self> {
        Self::new(maximum_bytes, 1, allocation_unit_bytes)
    }

    pub fn file(maximum_bytes: u64, allocation_unit_bytes: u64) -> Result<Self> {
        Self::new(maximum_bytes, 2, allocation_unit_bytes)
    }

    fn new(maximum_bytes: u64, namespace_objects: u64, allocation_unit_bytes: u64) -> Result<Self> {
        if allocation_unit_bytes == 0 || namespace_objects == 0 {
            return Err(limit(
                "storage output capacity requires nonzero allocation unit and namespace",
            ));
        }
        let payload_allocated_upper_bytes = round_up(maximum_bytes, allocation_unit_bytes)?;
        let namespace_envelope_bytes = namespace_objects
            .checked_mul(NAMESPACE_OBJECT_ENVELOPE_BYTES)
            .ok_or_else(|| limit("storage output namespace capacity envelope overflow"))?;
        let requested_bytes = payload_allocated_upper_bytes
            .checked_add(namespace_envelope_bytes)
            .ok_or_else(|| limit("storage output device capacity plan overflow"))?;
        Ok(Self {
            requested_bytes,
            payload_maximum_bytes: maximum_bytes,
            payload_allocated_upper_bytes,
            namespace_objects,
            namespace_envelope_bytes,
        })
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct OutputCapacityMetrics {
    pub(crate) manifest_admissions: u64,
    pub(crate) file_admissions: u64,
    pub(crate) rejections: u64,
    pub(crate) last_file_required_bytes: u64,
    pub(crate) max_file_required_bytes: u64,
}

#[derive(Debug, Default)]
pub(crate) struct OutputCapacityCounters {
    manifest_admissions: AtomicU64,
    file_admissions: AtomicU64,
    rejections: AtomicU64,
    last_file_required_bytes: AtomicU64,
    max_file_required_bytes: AtomicU64,
}

impl OutputCapacityCounters {
    pub(crate) fn snapshot(&self) -> OutputCapacityMetrics {
        OutputCapacityMetrics {
            manifest_admissions: self.manifest_admissions.load(Ordering::Relaxed),
            file_admissions: self.file_admissions.load(Ordering::Relaxed),
            rejections: self.rejections.load(Ordering::Relaxed),
            last_file_required_bytes: self.last_file_required_bytes.load(Ordering::Relaxed),
            max_file_required_bytes: self.max_file_required_bytes.load(Ordering::Relaxed),
        }
    }

    fn record_manifest(&self, result: &Result<DeviceCapacityPermit>) {
        match result {
            Ok(_) => saturating_increment(&self.manifest_admissions),
            Err(error) if error.code == "DEVICE_CAPACITY" => saturating_increment(&self.rejections),
            Err(_) => {}
        }
    }

    fn record_file(&self, required_bytes: u64, result: &Result<DeviceCapacityPermit>) {
        self.last_file_required_bytes
            .store(required_bytes, Ordering::Relaxed);
        self.max_file_required_bytes
            .fetch_max(required_bytes, Ordering::Relaxed);
        match result {
            Ok(_) => saturating_increment(&self.file_admissions),
            Err(error) if error.code == "DEVICE_CAPACITY" => saturating_increment(&self.rejections),
            Err(_) => {}
        }
    }
}

#[derive(Debug)]
pub(crate) struct ManifestCapacityGuard {
    plan: StorageOutputCapacityPlan,
    _permit: DeviceCapacityPermit,
}

impl ManifestCapacityGuard {
    pub(crate) fn covers(&self, actual_bytes: usize) -> Result<()> {
        let actual = u64::try_from(actual_bytes)
            .map_err(|_| limit("storage Manifest length exceeds the byte address space"))?;
        if actual > self.plan.payload_maximum_bytes {
            return Err(limit("storage Manifest exceeds its device capacity guard"));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct FileCapacityAdmission {
    maximum_bytes: u64,
    recorded: bool,
    _permit: DeviceCapacityPermit,
}

impl FileCapacityAdmission {
    #[cfg(test)]
    pub(crate) fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    pub(crate) fn record(&mut self, actual_bytes: u64) -> Result<()> {
        if self.recorded {
            return Err(StableError::new(
                "STORAGE_LIMIT",
                "storage output capacity admission was already recorded",
            ));
        }
        if actual_bytes > self.maximum_bytes {
            return Err(StableError::new(
                "STORAGE_LIMIT",
                "encoded storage output exceeds its admission limit",
            ));
        }
        self.recorded = true;
        Ok(())
    }
}

pub(crate) fn reserve_manifest(
    directory: &Path,
    maximum_bytes: u64,
    emergency_reserve_bytes: u64,
    governor: &DeviceIoGovernor,
    counters: &OutputCapacityCounters,
) -> Result<ManifestCapacityGuard> {
    let filesystem = observe(directory, governor)?;
    let plan =
        StorageOutputCapacityPlan::manifest(maximum_bytes, filesystem.allocation_unit_bytes)?;
    let permit = governor.reserve_capacity(
        filesystem.available_bytes,
        plan.requested_bytes,
        emergency_reserve_bytes,
    );
    counters.record_manifest(&permit);
    Ok(ManifestCapacityGuard {
        plan,
        _permit: permit?,
    })
}

pub(crate) fn reserve_file(
    directory: &Path,
    maximum_bytes: u64,
    emergency_reserve_bytes: u64,
    governor: &DeviceIoGovernor,
    counters: &OutputCapacityCounters,
) -> Result<FileCapacityAdmission> {
    let filesystem = observe(directory, governor)?;
    let plan = StorageOutputCapacityPlan::file(maximum_bytes, filesystem.allocation_unit_bytes)?;
    let permit = governor.reserve_capacity(
        filesystem.available_bytes,
        plan.requested_bytes,
        emergency_reserve_bytes,
    );
    counters.record_file(plan.requested_bytes, &permit);
    Ok(FileCapacityAdmission {
        maximum_bytes,
        recorded: false,
        _permit: permit?,
    })
}

fn observe(
    directory: &Path,
    governor: &DeviceIoGovernor,
) -> Result<cognivium_resource_governor::FilesystemCapacity> {
    metadata_result_operation(governor, current_io_context(), || {
        filesystem_capacity(directory)
    })
}

fn round_up(bytes: u64, unit: u64) -> Result<u64> {
    if unit == 0 {
        return Err(limit(
            "storage output allocation rounding requires a nonzero unit",
        ));
    }
    if bytes == 0 {
        return Ok(0);
    }
    bytes
        .checked_add(unit - 1)
        .map(|value| value / unit * unit)
        .ok_or_else(|| limit("storage output allocation rounding overflow"))
}

fn saturating_increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(1))
    });
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_CAPACITY_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plans_round_payload_and_separate_manifest_from_file_namespace() {
        let manifest = StorageOutputCapacityPlan::manifest(4_097, 4_096).unwrap();
        assert_eq!(manifest.payload_allocated_upper_bytes, 8_192);
        assert_eq!(manifest.namespace_objects, 1);
        assert_eq!(manifest.requested_bytes, 8_192 + 64 * 1024);

        let file = StorageOutputCapacityPlan::file(1, 65_536).unwrap();
        assert_eq!(file.payload_allocated_upper_bytes, 65_536);
        assert_eq!(file.namespace_objects, 2);
        assert_eq!(file.requested_bytes, 3 * 65_536);
    }

    #[test]
    fn plans_reject_zero_and_rounding_overflow() {
        for result in [
            StorageOutputCapacityPlan::file(1, 0),
            StorageOutputCapacityPlan::manifest(u64::MAX, 4_096),
        ] {
            assert_eq!(result.unwrap_err().code, "STORAGE_CAPACITY_LIMIT");
        }
    }
}
