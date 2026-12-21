use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, FilesystemCapacity, IoContext, filesystem_capacity,
    stream_io::metadata_result_operation,
};
use serde::Serialize;

use crate::MAX_MANIFEST_BYTES;

#[cfg(test)]
mod bench;

const NAMESPACE_OBJECT_ENVELOPE_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactCapacityKind {
    Buffered,
    Streaming,
    External,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct ArtifactCapacityPlan {
    pub kind: ArtifactCapacityKind,
    pub requested_bytes: u64,
    pub payload_logical_upper_bytes: u64,
    pub payload_allocated_upper_bytes: u64,
    pub manifest_logical_upper_bytes: u64,
    pub manifest_allocated_upper_bytes: u64,
    pub namespace_objects: u64,
    pub namespace_envelope_bytes: u64,
    pub allocation_unit_bytes: u64,
}

impl ArtifactCapacityPlan {
    pub fn buffered(
        file_lengths: impl IntoIterator<Item = u64>,
        manifest_bytes: u64,
        allocation_unit_bytes: u64,
    ) -> Result<Self> {
        nonzero_unit(allocation_unit_bytes)?;
        let mut file_count = 0_u64;
        let mut payload_logical = 0_u64;
        let mut payload_allocated = 0_u64;
        for length in file_lengths {
            file_count = file_count
                .checked_add(1)
                .ok_or_else(|| limit("artifact file count overflow"))?;
            payload_logical = payload_logical
                .checked_add(length)
                .ok_or_else(|| limit("artifact payload byte count overflow"))?;
            payload_allocated = payload_allocated
                .checked_add(round_up(length, allocation_unit_bytes)?)
                .ok_or_else(|| limit("artifact allocated payload overflow"))?;
        }
        Self::finish(
            ArtifactCapacityKind::Buffered,
            file_count,
            payload_logical,
            payload_allocated,
            manifest_bytes,
            allocation_unit_bytes,
        )
    }

    pub fn streaming(
        maximum_total_bytes: u64,
        file_count: usize,
        allocation_unit_bytes: u64,
    ) -> Result<Self> {
        let file_count = checked_count(file_count)?;
        let payload_allocated =
            distributed_upper(maximum_total_bytes, file_count, allocation_unit_bytes)?;
        Self::finish(
            ArtifactCapacityKind::Streaming,
            file_count,
            maximum_total_bytes,
            payload_allocated,
            MAX_MANIFEST_BYTES as u64,
            allocation_unit_bytes,
        )
    }

    pub fn external(
        maximum_workspace_bytes: u64,
        live_file_count: u64,
        allocation_unit_bytes: u64,
    ) -> Result<Self> {
        let payload_allocated = distributed_upper(
            maximum_workspace_bytes,
            live_file_count,
            allocation_unit_bytes,
        )?;
        Self::finish(
            ArtifactCapacityKind::External,
            live_file_count,
            maximum_workspace_bytes,
            payload_allocated,
            MAX_MANIFEST_BYTES as u64,
            allocation_unit_bytes,
        )
    }

    fn finish(
        kind: ArtifactCapacityKind,
        file_count: u64,
        payload_logical_upper_bytes: u64,
        payload_allocated_upper_bytes: u64,
        manifest_logical_upper_bytes: u64,
        allocation_unit_bytes: u64,
    ) -> Result<Self> {
        nonzero_unit(allocation_unit_bytes)?;
        if file_count == 0 {
            return Err(limit("artifact capacity plan requires at least one file"));
        }
        let manifest_allocated_upper_bytes =
            round_up(manifest_logical_upper_bytes, allocation_unit_bytes)?;
        let namespace_objects = file_count
            .checked_add(2)
            .ok_or_else(|| limit("artifact namespace object count overflow"))?;
        let namespace_envelope_bytes = namespace_objects
            .checked_mul(NAMESPACE_OBJECT_ENVELOPE_BYTES)
            .ok_or_else(|| limit("artifact namespace capacity envelope overflow"))?;
        let requested_bytes = payload_allocated_upper_bytes
            .checked_add(manifest_allocated_upper_bytes)
            .and_then(|bytes| bytes.checked_add(namespace_envelope_bytes))
            .ok_or_else(|| limit("artifact device capacity plan overflow"))?;
        Ok(Self {
            kind,
            requested_bytes,
            payload_logical_upper_bytes,
            payload_allocated_upper_bytes,
            manifest_logical_upper_bytes,
            manifest_allocated_upper_bytes,
            namespace_objects,
            namespace_envelope_bytes,
            allocation_unit_bytes,
        })
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct ArtifactCapacitySnapshot {
    pub buffered_admissions: u64,
    pub streaming_admissions: u64,
    pub external_admissions: u64,
    pub rejections: u64,
    pub last_required_bytes: u64,
    pub max_required_bytes: u64,
}

#[derive(Debug, Default)]
pub(crate) struct ArtifactCapacityCounters {
    pub(crate) staging: crate::staging::metrics::StagingCounters,
    buffered_admissions: AtomicU64,
    streaming_admissions: AtomicU64,
    external_admissions: AtomicU64,
    rejections: AtomicU64,
    last_required_bytes: AtomicU64,
    max_required_bytes: AtomicU64,
}

impl ArtifactCapacityCounters {
    pub(crate) fn snapshot(&self) -> ArtifactCapacitySnapshot {
        ArtifactCapacitySnapshot {
            buffered_admissions: self.buffered_admissions.load(Ordering::Relaxed),
            streaming_admissions: self.streaming_admissions.load(Ordering::Relaxed),
            external_admissions: self.external_admissions.load(Ordering::Relaxed),
            rejections: self.rejections.load(Ordering::Relaxed),
            last_required_bytes: self.last_required_bytes.load(Ordering::Relaxed),
            max_required_bytes: self.max_required_bytes.load(Ordering::Relaxed),
        }
    }

    fn record(&self, plan: ArtifactCapacityPlan, result: &Result<DeviceCapacityPermit>) {
        self.last_required_bytes
            .store(plan.requested_bytes, Ordering::Relaxed);
        self.max_required_bytes
            .fetch_max(plan.requested_bytes, Ordering::Relaxed);
        match result {
            Ok(_) => saturating_increment(match plan.kind {
                ArtifactCapacityKind::Buffered => &self.buffered_admissions,
                ArtifactCapacityKind::Streaming => &self.streaming_admissions,
                ArtifactCapacityKind::External => &self.external_admissions,
            }),
            Err(error) if error.code == "DEVICE_CAPACITY" => {
                saturating_increment(&self.rejections);
            }
            Err(_) => {}
        }
    }
}

pub(crate) fn reserve_buffered(
    lengths: impl IntoIterator<Item = u64>,
    manifest_bytes: u64,
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    emergency_reserve_bytes: u64,
    counters: &ArtifactCapacityCounters,
) -> Result<DeviceCapacityPermit> {
    let filesystem = observe(root, governor, context)?;
    let plan =
        ArtifactCapacityPlan::buffered(lengths, manifest_bytes, filesystem.allocation_unit_bytes)?;
    reserve_observed(
        plan,
        filesystem.available_bytes,
        emergency_reserve_bytes,
        governor,
        counters,
    )
}

pub(crate) fn reserve_streaming(
    maximum_total_bytes: u64,
    file_count: usize,
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    emergency_reserve_bytes: u64,
    counters: &ArtifactCapacityCounters,
) -> Result<DeviceCapacityPermit> {
    let filesystem = observe(root, governor, context)?;
    let plan = ArtifactCapacityPlan::streaming(
        maximum_total_bytes,
        file_count,
        filesystem.allocation_unit_bytes,
    )?;
    reserve_observed(
        plan,
        filesystem.available_bytes,
        emergency_reserve_bytes,
        governor,
        counters,
    )
}

pub(crate) fn reserve_external(
    maximum_workspace_bytes: u64,
    live_file_count: u64,
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    emergency_reserve_bytes: u64,
    counters: &ArtifactCapacityCounters,
) -> Result<DeviceCapacityPermit> {
    let filesystem = observe(root, governor, context)?;
    let plan = ArtifactCapacityPlan::external(
        maximum_workspace_bytes,
        live_file_count,
        filesystem.allocation_unit_bytes,
    )?;
    reserve_observed(
        plan,
        filesystem.available_bytes,
        emergency_reserve_bytes,
        governor,
        counters,
    )
}

fn reserve_observed(
    plan: ArtifactCapacityPlan,
    available_bytes: u64,
    emergency_reserve_bytes: u64,
    governor: &DeviceIoGovernor,
    counters: &ArtifactCapacityCounters,
) -> Result<DeviceCapacityPermit> {
    let permit = governor.reserve_capacity(
        available_bytes,
        plan.requested_bytes,
        emergency_reserve_bytes,
    );
    counters.record(plan, &permit);
    permit
}

fn observe(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<FilesystemCapacity> {
    metadata_result_operation(governor, context, || filesystem_capacity(root))
}

fn distributed_upper(total: u64, file_count: u64, unit: u64) -> Result<u64> {
    nonzero_unit(unit)?;
    if file_count == 0 {
        return Err(limit("artifact distributed capacity requires a file"));
    }
    let allocation_slack = file_count
        .checked_sub(1)
        .and_then(|count| count.checked_mul(unit - 1))
        .ok_or_else(|| limit("artifact allocation slack overflow"))?;
    round_up(total, unit)?
        .checked_add(allocation_slack)
        .ok_or_else(|| limit("artifact distributed allocation upper bound overflow"))
}

fn checked_count(value: usize) -> Result<u64> {
    let value = u64::try_from(value).map_err(|_| limit("artifact file count overflow"))?;
    if value == 0 {
        return Err(limit("artifact capacity plan requires at least one file"));
    }
    Ok(value)
}

fn round_up(bytes: u64, unit: u64) -> Result<u64> {
    nonzero_unit(unit)?;
    if bytes == 0 {
        return Ok(0);
    }
    bytes
        .checked_add(unit - 1)
        .map(|value| value / unit * unit)
        .ok_or_else(|| limit("artifact allocation rounding overflow"))
}

fn nonzero_unit(unit: u64) -> Result<()> {
    if unit == 0 {
        return Err(limit("artifact allocation unit must be nonzero"));
    }
    Ok(())
}

fn saturating_increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(1))
    });
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("ARTIFACT_CAPACITY_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffered_rounds_each_file_and_counts_generation_namespace() {
        let plan = ArtifactCapacityPlan::buffered([0, 1, 4_097], 1, 4_096).unwrap();
        assert_eq!(plan.payload_logical_upper_bytes, 4_098);
        assert_eq!(plan.payload_allocated_upper_bytes, 12_288);
        assert_eq!(plan.manifest_allocated_upper_bytes, 4_096);
        assert_eq!(plan.namespace_objects, 5);
        assert_eq!(plan.requested_bytes, 344_064);
    }

    #[test]
    fn distributed_plans_cover_per_file_rounding_slack() {
        let streaming = ArtifactCapacityPlan::streaming(4_097, 3, 4_096).unwrap();
        assert_eq!(streaming.payload_allocated_upper_bytes, 16_382);
        let external = ArtifactCapacityPlan::external(1, 4_096, 65_536).unwrap();
        assert_eq!(
            external.payload_allocated_upper_bytes,
            65_536 + 4_095 * 65_535
        );
    }

    #[test]
    fn plans_reject_zero_and_all_overflow_boundaries() {
        for result in [
            ArtifactCapacityPlan::streaming(1, 0, 4_096),
            ArtifactCapacityPlan::streaming(u64::MAX, 1, 4_096),
            ArtifactCapacityPlan::external(1, u64::MAX, 4_096),
            ArtifactCapacityPlan::buffered([1], 1, 0),
        ] {
            assert_eq!(result.unwrap_err().code, "ARTIFACT_CAPACITY_LIMIT");
        }
    }
}
