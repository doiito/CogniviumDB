//! Locality-ordered, partition-bounded vector representation pages.

mod composite;
mod composite_extract;
mod composite_format;
mod composite_pipeline;
mod composite_reader;
mod composite_route_source;
mod composite_source;
mod composite_writer;
mod derivation;
mod extent_reader;
mod file;
mod observation;
mod page;
mod plan;
mod range_cursor;
mod read_plan;
mod reader;
mod route_spool;
mod source;
mod stream;
mod writer;

use cognivium_common::{Result, StableError};
use cognivium_index_api::partitioning::LocalityKey;
use cognivium_types::{CommitSeq, ResourceId, TenantId};

pub use composite::{
    FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES, FP32_ROUTE_COMPOSITE_FOOTER_BYTES,
    FP32_ROUTE_COMPOSITE_HEADER_BYTES, Fp32RouteCompositePlan, plan_fp32_route_composite,
};
pub use composite_extract::Fp32RouteCompositeDataEmitter;
pub use composite_format::{Fp32RouteCompositeBlockSummary, Fp32RouteCompositeSummary};
pub use composite_pipeline::{
    Fp32RouteFinalNames, Fp32RoutePipelinePlan, Fp32RoutePipelineReceipt, Fp32RouteScrubBudgets,
    PARTITION_POINT_ROUTE_FILE_NAME, build_fp32_route_finals, plan_fp32_route_pipeline,
};
pub use composite_reader::{
    Fp32RouteCompositeVerificationReport, verify_fp32_route_composite_source,
};
pub use composite_route_source::Fp32RouteCompositeRouteCursor;
pub use composite_writer::Fp32RouteCompositeEmitter;
pub use derivation::{Fp32PointRouteObserver, PointRouteDerivationSink};
pub use extent_reader::{
    PartitionDataExtentReadReport, PartitionDataExtentReader, PartitionDataQueryExtent,
};
pub use file::{
    PARTITION_DATA_FILE_HEADER_BYTES, PartitionDataFileHeader, PartitionDataFileIdentity,
    PartitionDataFileSummary, decode_partition_data_file_header, encode_partition_data_file_header,
    inspect_partition_data_file_header,
};
pub use observation::{
    PartitionDataObservationSummary, PartitionDataPageObservation, PartitionDataPageObserver,
};
pub use page::{
    PARTITION_DATA_PAGE_FIXED_HEADER_BYTES, PartitionDataDecodedPage, PartitionDataPagePosition,
    PartitionDataPageSummary, decode_partition_data_page, encode_partition_data_page,
};
pub use plan::{
    PartitionDataBuildConfig, PartitionDataBuildPlan, PartitionDataBuildShape,
    PartitionDataRecordFactory, PartitionDataRecordSource, partition_data_workspace_plan,
    plan_partition_data_build,
};
pub use range_cursor::{PartitionDataPhysicalRange, PartitionDataRangeCursor};
pub use read_plan::PartitionDataReadPlan;
pub use reader::{PartitionDataVerificationReport, verify_partition_data_source};
pub use route_spool::{
    POINT_ROUTE_SPOOL_HEADER_BYTES, PointRouteSpoolBodyWriter, PointRouteSpoolCursor,
    PointRouteSpoolSummary, encode_point_route_spool_header, inspect_point_route_spool_header,
};
pub use source::{PartitionLocalityFp32DataFactory, PartitionLocalityQuantizedDataFactory};
pub use writer::{
    PARTITION_FP32_DATA_FILE_NAME, PARTITION_QUANTIZED_DATA_FILE_NAME, PartitionDataFileEmitter,
    PartitionDataFinalReceipt, write_partition_data_final,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PartitionDataRepresentation {
    Fp32Authority = 1,
    QuantizedCandidate = 2,
}

impl PartitionDataRepresentation {
    pub(super) fn decode(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::Fp32Authority),
            2 => Ok(Self::QuantizedCandidate),
            _ => Err(corrupt("partition data representation code is invalid")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDataPageIdentity {
    pub representation: PartitionDataRepresentation,
    pub dimension: u32,
    pub representation_bytes: u32,
    pub partition_count: u32,
    pub maximum_decoded_payload_bytes: u32,
    pub maximum_page_bytes: u32,
    /// Hard decoded/encoded ratio admitted by the decoder. The decoded byte
    /// ceiling remains authoritative even when this ratio permits more.
    pub maximum_expansion_ratio: u32,
}

impl PartitionDataPageIdentity {
    pub fn validate(self) -> Result<Self> {
        let expected_fp32 = self.dimension.checked_mul(4);
        if self.dimension == 0
            || self.dimension > 65_536
            || self.representation_bytes == 0
            || self.representation_bytes > 4 * 1024 * 1024
            || self.partition_count == 0
            || self.partition_count > 1_048_576
            || !(16 * 1024..=4 * 1024 * 1024).contains(&self.maximum_decoded_payload_bytes)
            || !(16 * 1024..=4 * 1024 * 1024).contains(&self.maximum_page_bytes)
            || self.maximum_decoded_payload_bytes > self.maximum_page_bytes
            || self.maximum_expansion_ratio == 0
            || self.maximum_expansion_ratio > 4_096
            || (self.representation == PartitionDataRepresentation::Fp32Authority
                && expected_fp32 != Some(self.representation_bytes))
        {
            return Err(limit("partition data page identity is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PartitionDataKey {
    pub tenant: TenantId,
    pub partition_ordinal: u32,
    pub locality_key: LocalityKey,
    pub resource_id: ResourceId,
}

impl PartitionDataKey {
    pub fn new(
        tenant: TenantId,
        partition_ordinal: u32,
        locality_key: LocalityKey,
        resource_id: ResourceId,
    ) -> Self {
        Self {
            tenant,
            partition_ordinal,
            locality_key,
            resource_id,
        }
    }

    pub(super) fn validate(&self, identity: PartitionDataPageIdentity) -> Result<()> {
        if self.partition_ordinal >= identity.partition_count
            || self.tenant.as_str().len() > crate::config::MAX_STRING_BYTES
            || self.resource_id.as_str().len() > crate::config::MAX_STRING_BYTES
        {
            return Err(corrupt("partition data key is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionDataRecord {
    pub key: PartitionDataKey,
    pub source_commit: CommitSeq,
    pub representation: Vec<u8>,
}

impl PartitionDataRecord {
    pub fn from_fp32(
        key: PartitionDataKey,
        source_commit: CommitSeq,
        vector: &[f32],
        identity: PartitionDataPageIdentity,
    ) -> Result<Self> {
        if identity.validate()?.representation != PartitionDataRepresentation::Fp32Authority
            || vector.len() != identity.dimension as usize
            || vector.iter().any(|value| !value.is_finite())
        {
            return Err(corrupt("partition FP32 record is invalid"));
        }
        let mut representation = Vec::new();
        representation
            .try_reserve_exact(identity.representation_bytes as usize)
            .map_err(|_| limit("partition FP32 representation allocation failed"))?;
        for value in vector {
            representation.extend_from_slice(&value.to_bits().to_le_bytes());
        }
        Ok(Self {
            key,
            source_commit,
            representation,
        })
    }

    pub fn fp32_vector(&self, identity: PartitionDataPageIdentity) -> Result<Vec<f32>> {
        self.validate(identity)?;
        if identity.representation != PartitionDataRepresentation::Fp32Authority {
            return Err(contract("partition data record is not FP32 authority"));
        }
        let mut vector = Vec::new();
        vector
            .try_reserve_exact(identity.dimension as usize)
            .map_err(|_| limit("partition FP32 vector allocation failed"))?;
        for bytes in self.representation.as_chunks::<4>().0 {
            let value = f32::from_bits(u32::from_le_bytes(*bytes));
            if !value.is_finite() {
                return Err(corrupt("partition FP32 component is not finite"));
            }
            vector.push(value);
        }
        Ok(vector)
    }

    pub(super) fn validate(&self, identity: PartitionDataPageIdentity) -> Result<()> {
        self.key.validate(identity)?;
        if self.representation.len() != identity.representation_bytes as usize {
            return Err(corrupt("partition data representation width is invalid"));
        }
        let maximum_representation_capacity = (identity.representation_bytes as usize)
            .checked_mul(2)
            .and_then(|value| value.checked_add(64))
            .ok_or_else(|| limit("partition data representation capacity bound overflows"))?;
        if self.key.tenant.allocation_bytes() > crate::config::MAX_STRING_BYTES
            || self.key.resource_id.allocation_bytes() > crate::config::MAX_STRING_BYTES
            || self.representation.capacity() > maximum_representation_capacity
        {
            return Err(limit(
                "partition data record owns noncanonical excess capacity",
            ));
        }
        if identity.representation == PartitionDataRepresentation::Fp32Authority
            && self
                .representation
                .as_chunks::<4>()
                .0
                .iter()
                .any(|bytes| !f32::from_bits(u32::from_le_bytes(*bytes)).is_finite())
        {
            return Err(corrupt("partition FP32 representation is not finite"));
        }
        Ok(())
    }
}

pub(super) fn decoded_record_bytes(
    record: &PartitionDataRecord,
    identity: PartitionDataPageIdentity,
) -> Result<usize> {
    record.validate(identity)?;
    16_usize
        .checked_add(4)
        .and_then(|value| value.checked_add(8))
        .and_then(|value| value.checked_add(identity.representation_bytes as usize))
        .and_then(|value| value.checked_add(record.key.resource_id.as_str().len()))
        .ok_or_else(|| limit("partition data decoded record bytes overflow"))
}

pub(super) fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_DATA_CONTRACT", message)
}

pub(super) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_DATA_CORRUPT", message)
}

pub(super) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_DATA_LIMIT", message)
}

#[cfg(test)]
mod tests;
