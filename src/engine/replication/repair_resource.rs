use std::{fmt, sync::Mutex};

use cognivium_common::{Deadline, Result as StableResult, StableError};
use cognivium_replication_local::{
    GenerationRepairExtentRequest, GenerationRepairExtentResponse, GenerationRepairExtentSource,
    GenerationRepairSemanticReceipt, GenerationRepairSource, ReplicaGenerationManifest,
};
use cognivium_resource_governor::{
    DeviceIoOperationLimits, DeviceIoOperationObserver, DeviceIoOperationReceipt, ResourceGovernor,
};
use serde::Serialize;

use super::*;

const REPAIR_RESOURCE_FORMAT_VERSION: u16 = 1;

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct ManagedReplicaRepairSourceReceipt {
    pub manifest_requests: u64,
    pub extent_requests: u64,
    pub extent_response_header_bytes: u64,
    pub extent_response_body_bytes: u64,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ManagedReplicaRepairResourceReceipt {
    pub format_version: u16,
    pub local_maximum_admitted_data_bytes: u64,
    pub local_maximum_metadata_operations: u64,
    pub local_io: DeviceIoOperationReceipt,
    pub source: ManagedReplicaRepairSourceReceipt,
    pub semantic_included: bool,
    pub total_logical_read_bytes: u64,
    pub total_local_backend_read_bytes: u64,
    pub total_local_backend_write_bytes: u64,
    pub total_metadata_operations: u64,
    pub operation_memory_limit_bytes: usize,
    pub operation_memory_peak_bytes: usize,
    pub transport_wire_complete: bool,
}

pub(super) struct ObservedRepairSource<'a> {
    inner: &'a dyn GenerationRepairSource,
    counters: Mutex<ManagedReplicaRepairSourceReceipt>,
}

impl fmt::Debug for ObservedRepairSource<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ObservedRepairSource")
            .field("inner", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl<'a> ObservedRepairSource<'a> {
    pub(super) fn new(inner: &'a dyn GenerationRepairSource) -> Self {
        Self {
            inner,
            counters: Mutex::new(ManagedReplicaRepairSourceReceipt::default()),
        }
    }

    pub(super) fn receipt(&self) -> Result<ManagedReplicaRepairSourceReceipt> {
        self.counters
            .lock()
            .map(|counters| *counters)
            .map_err(|_| corrupt_message("repair source resource ledger is poisoned"))
    }

    fn record_manifest(&self) -> StableResult<()> {
        let mut counters = self.counters.lock().map_err(|_| source_state_error())?;
        counters.manifest_requests = checked_source_add(counters.manifest_requests, 1)?;
        Ok(())
    }

    fn record_extent(&self, header_bytes: u64, body_bytes: u64) -> StableResult<()> {
        let mut counters = self.counters.lock().map_err(|_| source_state_error())?;
        counters.extent_requests = checked_source_add(counters.extent_requests, 1)?;
        counters.extent_response_header_bytes =
            checked_source_add(counters.extent_response_header_bytes, header_bytes)?;
        counters.extent_response_body_bytes =
            checked_source_add(counters.extent_response_body_bytes, body_bytes)?;
        Ok(())
    }
}

impl GenerationRepairExtentSource for ObservedRepairSource<'_> {
    fn open_extent(
        &self,
        request: &GenerationRepairExtentRequest,
    ) -> StableResult<GenerationRepairExtentResponse> {
        let response = self.inner.open_extent(request)?;
        self.record_extent(
            response.response_header_bytes(),
            request.maximum_response_body_bytes,
        )?;
        Ok(response)
    }
}

impl GenerationRepairSource for ObservedRepairSource<'_> {
    fn current_manifest(&self, deadline: Deadline) -> StableResult<ReplicaGenerationManifest> {
        let manifest = self.inner.current_manifest(deadline)?;
        self.record_manifest()?;
        Ok(manifest)
    }
}

pub(super) fn require_new_workspace_io_budget(
    observer: &DeviceIoOperationObserver,
    limits: DeviceIoOperationLimits,
    execution_data_bytes: u64,
    execution_metadata_operations: u64,
) -> Result<()> {
    let used = observer.receipt().map_err(resource_error)?;
    let required_data = used
        .admitted_data_bytes
        .checked_add(execution_data_bytes)
        .ok_or_else(|| Error::InvalidInput("repair operation I/O budget overflows".into()))?;
    let required_metadata = used
        .metadata_operations
        .checked_add(execution_metadata_operations)
        .ok_or_else(|| Error::InvalidInput("repair operation metadata budget overflows".into()))?;
    if required_data > limits.maximum_admitted_data_bytes
        || required_metadata > limits.maximum_metadata_operations
    {
        return Err(Error::Backpressure {
            code: "IO_OPERATION_LIMIT".into(),
            message: "repair execution upper bound exceeds the remaining operation I/O budget"
                .into(),
        });
    }
    Ok(())
}

pub(super) fn finalize_repair_resources(
    limits: DeviceIoOperationLimits,
    observer: DeviceIoOperationObserver,
    source: &ObservedRepairSource<'_>,
    semantic: Option<&GenerationRepairSemanticReceipt>,
    resources: &ResourceGovernor,
    require_read_only: bool,
) -> Result<ManagedReplicaRepairResourceReceipt> {
    let local_io = observer.seal().map_err(resource_error)?;
    let directional_bytes = local_io
        .completed_read_bytes
        .checked_add(local_io.completed_write_bytes)
        .and_then(|bytes| bytes.checked_add(local_io.completed_unclassified_bytes))
        .ok_or_else(|| corrupt_message("repair local I/O direction counters overflow"))?;
    if local_io.completed_data_bytes != directional_bytes
        || local_io.completed_data_bytes > local_io.admitted_data_bytes
        || local_io.completed_unclassified_bytes != 0
        || local_io.failed_operations != 0
        || local_io.cancelled_operations != 0
        || (require_read_only && local_io.completed_write_bytes != 0)
    {
        return Err(corrupt_message(format!(
            "repair operation has inconsistent or unsuccessful local device I/O: {local_io:?}"
        )));
    }
    drop(observer);
    let operation_memory = resources.retained_memory().usage();
    if operation_memory.used != 0 {
        return Err(corrupt_message(
            "repair operation retained memory was not fully released",
        ));
    }
    let source = source.receipt()?;
    let semantic_logical = semantic.map_or(0, |receipt| receipt.logical_read_bytes);
    let semantic_backend = semantic.map_or(0, |receipt| receipt.backend_read_bytes);
    let semantic_metadata = semantic.map_or(0, |receipt| receipt.metadata_operations);
    let total_logical_read_bytes = checked_receipt_add(
        checked_receipt_add(
            local_io.completed_read_bytes,
            source.extent_response_body_bytes,
            "repair logical read receipt",
        )?,
        semantic_logical,
        "repair logical read receipt",
    )?;
    let total_local_backend_read_bytes = checked_receipt_add(
        local_io.completed_read_bytes,
        semantic_backend,
        "repair backend read receipt",
    )?;
    let total_metadata_operations = checked_receipt_add(
        local_io.metadata_operations,
        semantic_metadata,
        "repair metadata receipt",
    )?;
    Ok(ManagedReplicaRepairResourceReceipt {
        format_version: REPAIR_RESOURCE_FORMAT_VERSION,
        local_maximum_admitted_data_bytes: limits.maximum_admitted_data_bytes,
        local_maximum_metadata_operations: limits.maximum_metadata_operations,
        local_io,
        source,
        semantic_included: semantic.is_some(),
        total_logical_read_bytes,
        total_local_backend_read_bytes,
        total_local_backend_write_bytes: local_io.completed_write_bytes,
        total_metadata_operations,
        operation_memory_limit_bytes: operation_memory.limit,
        operation_memory_peak_bytes: operation_memory.peak,
        transport_wire_complete: false,
    })
}

fn checked_source_add(left: u64, right: u64) -> StableResult<u64> {
    left.checked_add(right).ok_or_else(|| {
        StableError::new(
            "REPAIR_RESOURCE_LIMIT",
            "repair source resource receipt overflows",
        )
    })
}

fn checked_receipt_add(left: u64, right: u64, label: &str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| corrupt_message(format!("{label} overflows")))
}

fn source_state_error() -> StableError {
    StableError::new(
        "REPAIR_RESOURCE_STATE",
        "repair source resource ledger is poisoned",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_counter_overflow_is_fail_closed() {
        assert!(checked_source_add(u64::MAX, 1).is_err());
    }
}
