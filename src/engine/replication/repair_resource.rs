use std::{fmt, sync::Mutex};

use cognivium_common::{Deadline, Digest, Result as StableResult, StableError};
use cognivium_replication_local::{
    GenerationRepairExtentRequest, GenerationRepairExtentResponse, GenerationRepairExtentSource,
    GenerationRepairManifestResponse, GenerationRepairSemanticReceipt, GenerationRepairSource,
    GenerationRepairTransferLayer, GenerationRepairTransferReceipt,
};
use cognivium_resource_governor::{
    DeviceIoOperationLimits, DeviceIoOperationObserver, DeviceIoOperationReceipt, ResourceGovernor,
};
use serde::Serialize;

use crate::DeviceIdentityResolutionReceipt;

use super::*;

const REPAIR_RESOURCE_FORMAT_VERSION: u16 = 4;

#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct ManagedReplicaRepairSourceReceipt {
    pub source_configuration_digest: Option<Digest>,
    pub transfer_layer: Option<GenerationRepairTransferLayer>,
    pub manifest_requests: u64,
    pub manifest_request_header_bytes: u64,
    pub manifest_request_body_bytes: u64,
    pub manifest_response_header_bytes: u64,
    pub manifest_response_body_bytes: u64,
    pub extent_requests: u64,
    pub extent_request_header_bytes: u64,
    pub extent_request_body_bytes: u64,
    pub extent_response_header_bytes: u64,
    pub extent_response_body_bytes: u64,
    pub http_application_complete: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ManagedReplicaRepairResourceReceipt {
    pub format_version: u16,
    pub local_maximum_admitted_data_bytes: u64,
    pub local_maximum_metadata_operations: u64,
    pub local_resolver: DeviceIdentityResolutionReceipt,
    pub local_io: DeviceIoOperationReceipt,
    pub source: ManagedReplicaRepairSourceReceipt,
    pub semantic_included: bool,
    pub total_logical_read_bytes: u64,
    pub total_local_backend_read_bytes: u64,
    pub total_local_backend_write_bytes: u64,
    pub total_metadata_operations: u64,
    pub total_bootstrap_metadata_operations: u64,
    pub resolver_bootstrap_complete: bool,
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
        let counters = ManagedReplicaRepairSourceReceipt {
            source_configuration_digest: inner.source_configuration_digest(),
            ..ManagedReplicaRepairSourceReceipt::default()
        };
        Self {
            inner,
            counters: Mutex::new(counters),
        }
    }

    pub(super) fn receipt(&self) -> Result<ManagedReplicaRepairSourceReceipt> {
        let current_configuration = self.inner.source_configuration_digest();
        let mut receipt = self
            .counters
            .lock()
            .map_err(|_| corrupt_message("repair source resource ledger is poisoned"))?
            .clone();
        if current_configuration != receipt.source_configuration_digest {
            return Err(corrupt_message(
                "repair source configuration changed before resource sealing",
            ));
        }
        receipt.http_application_complete = matches!(
            receipt.transfer_layer,
            Some(GenerationRepairTransferLayer::HttpApplication)
        ) && receipt.source_configuration_digest.is_some()
            && receipt.manifest_requests == 1
            && receipt.manifest_request_header_bytes > 0
            && receipt.manifest_response_header_bytes > 0
            && (receipt.extent_requests == 0 || receipt.extent_request_header_bytes > 0);
        Ok(receipt)
    }

    fn verify_source_configuration(&self) -> StableResult<()> {
        let current = self.inner.source_configuration_digest();
        let counters = self.counters.lock().map_err(|_| source_state_error())?;
        if current != counters.source_configuration_digest {
            return Err(StableError::new(
                "REPAIR_SOURCE_CONFIGURATION_CHANGED",
                "repair source configuration changed during one managed operation",
            ));
        }
        Ok(())
    }

    fn record_manifest(&self, transfer: GenerationRepairTransferReceipt) -> StableResult<()> {
        transfer.validate()?;
        self.verify_source_configuration()?;
        let mut counters = self.counters.lock().map_err(|_| source_state_error())?;
        let transfer_layer = merged_layer(counters.transfer_layer, transfer.layer)?;
        if matches!(
            transfer.layer,
            GenerationRepairTransferLayer::HttpApplication
        ) && (transfer.request_body_bytes != 0 || counters.source_configuration_digest.is_none())
        {
            return Err(StableError::new(
                "REPAIR_RESOURCE_PROTOCOL",
                "repair HTTP manifest evidence or configuration identity is invalid",
            ));
        }
        let manifest_requests = checked_source_add(counters.manifest_requests, 1)?;
        let manifest_request_header_bytes = checked_source_add(
            counters.manifest_request_header_bytes,
            transfer.request_header_bytes,
        )?;
        let manifest_request_body_bytes = checked_source_add(
            counters.manifest_request_body_bytes,
            transfer.request_body_bytes,
        )?;
        let manifest_response_header_bytes = checked_source_add(
            counters.manifest_response_header_bytes,
            transfer.response_header_bytes,
        )?;
        let manifest_response_body_bytes = checked_source_add(
            counters.manifest_response_body_bytes,
            transfer.response_body_bytes,
        )?;
        counters.transfer_layer = transfer_layer;
        counters.manifest_requests = manifest_requests;
        counters.manifest_request_header_bytes = manifest_request_header_bytes;
        counters.manifest_request_body_bytes = manifest_request_body_bytes;
        counters.manifest_response_header_bytes = manifest_response_header_bytes;
        counters.manifest_response_body_bytes = manifest_response_body_bytes;
        Ok(())
    }

    fn record_extent(&self, transfer: GenerationRepairTransferReceipt) -> StableResult<()> {
        transfer.validate()?;
        self.verify_source_configuration()?;
        let mut counters = self.counters.lock().map_err(|_| source_state_error())?;
        let transfer_layer = merged_layer(counters.transfer_layer, transfer.layer)?;
        if matches!(
            transfer.layer,
            GenerationRepairTransferLayer::HttpApplication
        ) && (transfer.request_body_bytes == 0 || counters.source_configuration_digest.is_none())
        {
            return Err(StableError::new(
                "REPAIR_RESOURCE_PROTOCOL",
                "repair HTTP extent evidence or configuration identity is invalid",
            ));
        }
        let extent_requests = checked_source_add(counters.extent_requests, 1)?;
        let extent_request_header_bytes = checked_source_add(
            counters.extent_request_header_bytes,
            transfer.request_header_bytes,
        )?;
        let extent_request_body_bytes = checked_source_add(
            counters.extent_request_body_bytes,
            transfer.request_body_bytes,
        )?;
        let extent_response_header_bytes = checked_source_add(
            counters.extent_response_header_bytes,
            transfer.response_header_bytes,
        )?;
        let extent_response_body_bytes = checked_source_add(
            counters.extent_response_body_bytes,
            transfer.response_body_bytes,
        )?;
        counters.transfer_layer = transfer_layer;
        counters.extent_requests = extent_requests;
        counters.extent_request_header_bytes = extent_request_header_bytes;
        counters.extent_request_body_bytes = extent_request_body_bytes;
        counters.extent_response_header_bytes = extent_response_header_bytes;
        counters.extent_response_body_bytes = extent_response_body_bytes;
        Ok(())
    }
}

impl GenerationRepairExtentSource for ObservedRepairSource<'_> {
    fn open_extent(
        &self,
        request: &GenerationRepairExtentRequest,
    ) -> StableResult<GenerationRepairExtentResponse> {
        self.verify_source_configuration()?;
        let response = self.inner.open_extent(request)?;
        self.record_extent(response.transfer_receipt())?;
        Ok(response)
    }
}

impl GenerationRepairSource for ObservedRepairSource<'_> {
    fn current_manifest(
        &self,
        deadline: Deadline,
    ) -> StableResult<GenerationRepairManifestResponse> {
        self.verify_source_configuration()?;
        let response = self.inner.current_manifest(deadline)?;
        self.record_manifest(response.transfer_receipt())?;
        Ok(response)
    }

    fn source_configuration_digest(&self) -> Option<Digest> {
        self.inner.source_configuration_digest()
    }
}

fn merged_layer(
    recorded: Option<GenerationRepairTransferLayer>,
    layer: GenerationRepairTransferLayer,
) -> StableResult<Option<GenerationRepairTransferLayer>> {
    match recorded {
        Some(recorded) if recorded != layer => Err(StableError::new(
            "REPAIR_SOURCE_LAYER_CHANGED",
            "repair source transfer layer changed during one managed operation",
        )),
        Some(recorded) => Ok(Some(recorded)),
        None => Ok(Some(layer)),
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
    resolver: DeviceIdentityResolutionReceipt,
    observer: DeviceIoOperationObserver,
    source: &ObservedRepairSource<'_>,
    semantic: Option<&GenerationRepairSemanticReceipt>,
    resources: &ResourceGovernor,
    require_read_only: bool,
) -> Result<ManagedReplicaRepairResourceReceipt> {
    let resolver = resolver.validate()?;
    let local_io = observer.seal().map_err(resource_error)?;
    let directional_bytes = local_io
        .completed_read_bytes
        .checked_add(local_io.completed_write_bytes)
        .and_then(|bytes| bytes.checked_add(local_io.completed_unclassified_bytes))
        .ok_or_else(|| corrupt_message("repair local I/O direction counters overflow"))?;
    if local_io.completed_data_bytes != directional_bytes
        || local_io.completed_data_bytes > local_io.admitted_data_bytes
        || local_io.bootstrap_metadata_operations > local_io.metadata_operations
        || local_io.bootstrap_metadata_operations != resolver.metadata_operations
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
            checked_receipt_add(
                local_io.completed_read_bytes,
                source.manifest_response_body_bytes,
                "repair logical read receipt",
            )?,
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
    let semantic_bootstrap = semantic.map_or(0, |receipt| receipt.bootstrap_metadata_operations);
    let total_bootstrap_metadata_operations = checked_receipt_add(
        local_io.bootstrap_metadata_operations,
        semantic_bootstrap,
        "repair bootstrap metadata receipt",
    )?;
    let resolver_bootstrap_complete =
        resolver.complete && semantic.is_none_or(|receipt| receipt.resolver_bootstrap_complete);
    Ok(ManagedReplicaRepairResourceReceipt {
        format_version: REPAIR_RESOURCE_FORMAT_VERSION,
        local_maximum_admitted_data_bytes: limits.maximum_admitted_data_bytes,
        local_maximum_metadata_operations: limits.maximum_metadata_operations,
        local_resolver: resolver,
        local_io,
        source,
        semantic_included: semantic.is_some(),
        total_logical_read_bytes,
        total_local_backend_read_bytes,
        total_local_backend_write_bytes: local_io.completed_write_bytes,
        total_metadata_operations,
        total_bootstrap_metadata_operations,
        resolver_bootstrap_complete,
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

    #[derive(Debug)]
    struct MutableConfigurationSource {
        configuration: Mutex<Option<Digest>>,
    }

    impl GenerationRepairExtentSource for MutableConfigurationSource {
        fn open_extent(
            &self,
            _request: &GenerationRepairExtentRequest,
        ) -> StableResult<GenerationRepairExtentResponse> {
            Err(StableError::new(
                "TEST_UNUSED",
                "test source was not called",
            ))
        }
    }

    impl GenerationRepairSource for MutableConfigurationSource {
        fn current_manifest(
            &self,
            _deadline: Deadline,
        ) -> StableResult<GenerationRepairManifestResponse> {
            Err(StableError::new(
                "TEST_UNUSED",
                "test source was not called",
            ))
        }

        fn source_configuration_digest(&self) -> Option<Digest> {
            self.configuration.lock().unwrap().clone()
        }
    }

    #[test]
    fn source_counter_overflow_is_fail_closed() {
        assert!(checked_source_add(u64::MAX, 1).is_err());
    }

    #[test]
    fn source_counter_failure_is_atomic() {
        let source = MutableConfigurationSource {
            configuration: Mutex::new(None),
        };
        let observed = ObservedRepairSource::new(&source);
        observed.counters.lock().unwrap().extent_requests = u64::MAX;
        assert_eq!(
            observed
                .record_extent(GenerationRepairTransferReceipt::logical(1))
                .unwrap_err()
                .code,
            "REPAIR_RESOURCE_LIMIT"
        );
        let receipt = observed.receipt().unwrap();
        assert_eq!(receipt.extent_requests, u64::MAX);
        assert_eq!(receipt.extent_response_body_bytes, 0);
        assert_eq!(receipt.transfer_layer, None);
    }

    #[test]
    fn request_header_counter_failure_is_atomic() {
        let source = MutableConfigurationSource {
            configuration: Mutex::new(Some(Digest::blake3(b"source-a"))),
        };
        let observed = ObservedRepairSource::new(&source);
        observed
            .counters
            .lock()
            .unwrap()
            .extent_request_header_bytes = u64::MAX;
        let transfer = GenerationRepairTransferReceipt::http_application(1, 32, 64, 128).unwrap();
        assert_eq!(
            observed.record_extent(transfer).unwrap_err().code,
            "REPAIR_RESOURCE_LIMIT"
        );
        let receipt = observed.receipt().unwrap();
        assert_eq!(receipt.extent_requests, 0);
        assert_eq!(receipt.extent_request_header_bytes, u64::MAX);
        assert_eq!(receipt.extent_request_body_bytes, 0);
        assert_eq!(receipt.extent_response_header_bytes, 0);
        assert_eq!(receipt.extent_response_body_bytes, 0);
        assert_eq!(receipt.transfer_layer, None);
    }

    #[test]
    fn application_completeness_requires_manifest_and_extent_request_headers() {
        let source = MutableConfigurationSource {
            configuration: Mutex::new(Some(Digest::blake3(b"source-a"))),
        };
        let observed = ObservedRepairSource::new(&source);
        observed
            .record_manifest(
                GenerationRepairTransferReceipt::http_application(64, 0, 128, 256).unwrap(),
            )
            .unwrap();
        let manifest_only = observed.receipt().unwrap();
        assert_eq!(manifest_only.manifest_request_header_bytes, 64);
        assert!(manifest_only.http_application_complete);

        observed
            .record_extent(
                GenerationRepairTransferReceipt::http_application(96, 32, 192, 512).unwrap(),
            )
            .unwrap();
        observed
            .record_extent(
                GenerationRepairTransferReceipt::http_application(97, 33, 193, 513).unwrap(),
            )
            .unwrap();
        let with_extent = observed.receipt().unwrap();
        assert_eq!(with_extent.extent_requests, 2);
        assert_eq!(with_extent.extent_request_header_bytes, 193);
        assert_eq!(with_extent.extent_request_body_bytes, 65);
        assert_eq!(with_extent.extent_response_header_bytes, 385);
        assert_eq!(with_extent.extent_response_body_bytes, 1025);
        assert!(with_extent.http_application_complete);
    }

    #[test]
    fn legacy_http_evidence_cannot_claim_current_application_completeness() {
        let source = MutableConfigurationSource {
            configuration: Mutex::new(Some(Digest::blake3(b"source-a"))),
        };
        let observed = ObservedRepairSource::new(&source);
        observed
            .record_manifest(GenerationRepairTransferReceipt {
                format_version: 1,
                layer: GenerationRepairTransferLayer::HttpApplication,
                request_header_bytes: 0,
                request_body_bytes: 0,
                response_header_bytes: 128,
                response_body_bytes: 256,
            })
            .unwrap();
        assert!(!observed.receipt().unwrap().http_application_complete);
    }

    #[test]
    fn transfer_layer_drift_is_fail_closed() {
        let layer = merged_layer(None, GenerationRepairTransferLayer::Logical).unwrap();
        assert_eq!(
            merged_layer(layer, GenerationRepairTransferLayer::HttpApplication)
                .unwrap_err()
                .code,
            "REPAIR_SOURCE_LAYER_CHANGED"
        );
    }

    #[test]
    fn source_configuration_drift_is_rejected_at_seal() {
        let source = MutableConfigurationSource {
            configuration: Mutex::new(Some(Digest::blake3(b"source-a"))),
        };
        let observed = ObservedRepairSource::new(&source);
        *source.configuration.lock().unwrap() = Some(Digest::blake3(b"source-b"));
        assert!(observed.receipt().is_err());
    }

    #[test]
    fn http_evidence_requires_a_non_secret_configuration_identity() {
        let source = MutableConfigurationSource {
            configuration: Mutex::new(None),
        };
        let observed = ObservedRepairSource::new(&source);
        let transfer =
            GenerationRepairTransferReceipt::http_application(64, 128, 256, 512).unwrap();
        assert_eq!(
            observed.record_extent(transfer).unwrap_err().code,
            "REPAIR_RESOURCE_PROTOCOL"
        );
    }
}
