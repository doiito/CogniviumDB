use cognivium_common::{Result, StableError};
use serde::Serialize;

pub(crate) const NAMESPACE_OBJECT_ENVELOPE_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct BackupCapacityPlan {
    pub requested_bytes: u64,
    pub payload_bytes: u64,
    pub payload_allocated_upper_bytes: u64,
    pub manifest_bytes: u64,
    pub manifest_allocated_upper_bytes: u64,
    pub namespace_objects: u64,
    pub namespace_envelope_bytes: u64,
}

impl BackupCapacityPlan {
    pub fn new(
        source_bytes: impl IntoIterator<Item = u64>,
        directory_count: usize,
        manifest_bytes: usize,
        allocation_unit_bytes: u64,
    ) -> Result<Self> {
        if allocation_unit_bytes == 0 || manifest_bytes == 0 {
            return Err(limit(
                "backup capacity requires nonzero allocation unit and Manifest",
            ));
        }
        let mut source_files = 0_u64;
        let mut payload_bytes = 0_u64;
        let mut payload_allocated_upper_bytes = 0_u64;
        for bytes in source_bytes {
            source_files = source_files
                .checked_add(1)
                .ok_or_else(|| limit("backup source count overflow"))?;
            payload_bytes = payload_bytes
                .checked_add(bytes)
                .ok_or_else(|| limit("backup payload byte count overflow"))?;
            payload_allocated_upper_bytes = payload_allocated_upper_bytes
                .checked_add(round_up(bytes, allocation_unit_bytes)?)
                .ok_or_else(|| limit("backup allocated payload byte count overflow"))?;
        }
        if source_files == 0 {
            return Err(limit("backup capacity plan requires at least one source"));
        }
        let manifest_bytes = u64::try_from(manifest_bytes)
            .map_err(|_| limit("backup Manifest length exceeds the byte address space"))?;
        let manifest_allocated_upper_bytes = round_up(manifest_bytes, allocation_unit_bytes)?;
        let namespace_objects = source_files
            .checked_add(
                u64::try_from(directory_count)
                    .map_err(|_| limit("backup directory count exceeds the byte address space"))?,
            )
            .and_then(|count| count.checked_add(2))
            .ok_or_else(|| limit("backup namespace object count overflow"))?;
        let namespace_envelope_bytes = namespace_objects
            .checked_mul(NAMESPACE_OBJECT_ENVELOPE_BYTES)
            .ok_or_else(|| limit("backup namespace capacity envelope overflow"))?;
        let requested_bytes = payload_allocated_upper_bytes
            .checked_add(manifest_allocated_upper_bytes)
            .and_then(|bytes| bytes.checked_add(namespace_envelope_bytes))
            .ok_or_else(|| limit("backup destination capacity plan overflow"))?;
        Ok(Self {
            requested_bytes,
            payload_bytes,
            payload_allocated_upper_bytes,
            manifest_bytes,
            manifest_allocated_upper_bytes,
            namespace_objects,
            namespace_envelope_bytes,
        })
    }
}

fn round_up(bytes: u64, unit: u64) -> Result<u64> {
    if unit == 0 {
        return Err(limit("backup allocation unit must be nonzero"));
    }
    if bytes == 0 {
        return Ok(0);
    }
    bytes
        .checked_add(unit - 1)
        .map(|value| value / unit * unit)
        .ok_or_else(|| limit("backup allocation rounding overflow"))
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("BACKUP_CAPACITY_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_plan_rounds_every_file_and_counts_namespace_objects() {
        let plan = BackupCapacityPlan::new([0, 1, 4097], 2, 101, 4096).unwrap();
        assert_eq!(plan.payload_bytes, 4098);
        assert_eq!(plan.payload_allocated_upper_bytes, 4096 + 8192);
        assert_eq!(plan.manifest_bytes, 101);
        assert_eq!(plan.manifest_allocated_upper_bytes, 4096);
        assert_eq!(plan.namespace_objects, 3 + 2 + 2);
        assert_eq!(
            plan.namespace_envelope_bytes,
            7 * NAMESPACE_OBJECT_ENVELOPE_BYTES
        );
        assert_eq!(
            plan.requested_bytes,
            4096 + 8192 + 4096 + 7 * NAMESPACE_OBJECT_ENVELOPE_BYTES
        );
    }

    #[test]
    fn capacity_plan_rejects_empty_zero_and_every_arithmetic_overflow() {
        assert_eq!(
            BackupCapacityPlan::new([], 0, 1, 1).unwrap_err().code,
            "BACKUP_CAPACITY_LIMIT"
        );
        assert_eq!(
            BackupCapacityPlan::new([1], 0, 0, 1).unwrap_err().code,
            "BACKUP_CAPACITY_LIMIT"
        );
        assert_eq!(
            BackupCapacityPlan::new([1], 0, 1, 0).unwrap_err().code,
            "BACKUP_CAPACITY_LIMIT"
        );
        assert_eq!(
            BackupCapacityPlan::new([u64::MAX], 0, 1, 4096)
                .unwrap_err()
                .code,
            "BACKUP_CAPACITY_LIMIT"
        );
        assert_eq!(
            BackupCapacityPlan::new([u64::MAX, 1], 0, 1, 1)
                .unwrap_err()
                .code,
            "BACKUP_CAPACITY_LIMIT"
        );
    }
}
