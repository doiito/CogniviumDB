use std::fmt::Debug;

use cognivium_common::Result;
use cognivium_index_api::ArtifactWorkspacePlan;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use cognivium_page_codec::{PageCodecEncoderPool, PageCodecKey, PageCodecRuntime};

use super::stream::stream_partition_data_pages;
use super::{
    PARTITION_DATA_FILE_HEADER_BYTES, PartitionDataFileIdentity, PartitionDataFileSummary,
    PartitionDataPageIdentity, PartitionDataRecord, encode_partition_data_file_header, limit,
};

const RECORD_OWNER_OVERHEAD_BYTES: u64 = 256;
const ENCODER_TRANSIENT_MULTIPLIER: u64 = 3;
const WRITER_FIXED_OVERHEAD_BYTES: u64 = 16 * 1024;

pub trait PartitionDataRecordSource: Debug {
    /// Once this returns `None`, every later call must also return `None`.
    fn next_record(&mut self) -> Result<Option<PartitionDataRecord>>;
}

pub trait PartitionDataRecordFactory: Debug + Send + Sync {
    fn open(&self) -> Result<Box<dyn PartitionDataRecordSource + '_>>;

    /// Transient memory used while producing one record. Shared model memory
    /// is owned and charged by the composition root, not by this factory.
    fn transient_memory(&self) -> Result<IndexMemoryEstimate> {
        IndexMemoryEstimate::new(0, 0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDataBuildConfig {
    pub page: PartitionDataPageIdentity,
    pub target_decoded_payload_bytes: u32,
    pub requested_codec: PageCodecKey,
    pub partition_model_digest: [u8; 32],
    pub representation_model_digest: [u8; 32],
}

impl PartitionDataBuildConfig {
    pub fn validate_with_runtime(self, runtime: &PageCodecRuntime) -> Result<Self> {
        self.page.validate()?;
        if !(16 * 1024..=self.page.maximum_decoded_payload_bytes)
            .contains(&self.target_decoded_payload_bytes)
            || runtime.codec(self.requested_codec).is_none()
        {
            return Err(limit("partition data build config is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PartitionDataBuildShape {
    pub record_count: u64,
    pub page_count: u64,
    pub tenant_count: u64,
    pub nonempty_partition_count: u64,
    pub decoded_payload_bytes: u64,
    pub page_region_bytes: u64,
    pub maximum_page_bytes: u32,
    pub maximum_records_per_page: u32,
    pub maximum_tenant_bytes: u32,
    pub maximum_resource_id_bytes: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionDataBuildPlan {
    pub config: PartitionDataBuildConfig,
    pub identity: PartitionDataFileIdentity,
    pub shape: PartitionDataBuildShape,
    pub summary: PartitionDataFileSummary,
    pub final_bytes: u64,
    pub source_memory: IndexMemoryEstimate,
    pub memory: IndexMemoryEstimate,
}

impl PartitionDataBuildPlan {
    pub fn validate_with_runtime(&self, codecs: &PageCodecRuntime) -> Result<()> {
        self.config.validate_with_runtime(codecs)?;
        self.source_memory.validate()?;
        self.identity.validate()?;
        encode_partition_data_file_header(self.identity, self.summary)?;
        if self.identity.page != self.config.page
            || self.identity.target_decoded_payload_bytes
                != self.config.target_decoded_payload_bytes
            || self.identity.requested_codec != self.config.requested_codec
            || self.identity.partition_model_digest != self.config.partition_model_digest
            || self.identity.representation_model_digest != self.config.representation_model_digest
            || self.final_bytes != self.summary.file_bytes
            || self.shape.record_count != self.summary.record_count
            || self.shape.page_count != self.summary.page_count
            || self.shape.tenant_count != self.summary.tenant_count
            || self.shape.nonempty_partition_count != self.summary.nonempty_partition_count
            || self.shape.page_region_bytes != self.summary.page_region_bytes
            || self.shape.maximum_records_per_page != self.summary.maximum_records_per_page
            || self.shape.maximum_tenant_bytes != self.summary.maximum_tenant_bytes
            || self.shape.maximum_resource_id_bytes != self.summary.maximum_resource_id_bytes
            || self.shape.maximum_page_bytes > self.config.page.maximum_page_bytes
            || (self.shape.record_count == 0 && (self.shape != PartitionDataBuildShape::default()))
            || (self.shape.record_count != 0
                && (self.shape.page_count == 0
                    || self.shape.maximum_page_bytes
                        < super::PARTITION_DATA_PAGE_FIXED_HEADER_BYTES as u32
                    || self.shape.maximum_records_per_page == 0
                    || u64::from(self.shape.maximum_records_per_page) > self.shape.record_count
                    || self.shape.maximum_tenant_bytes == 0
                    || self.shape.maximum_resource_id_bytes == 0
                    || self.shape.decoded_payload_bytes == 0))
            || self.source_memory.retained_bytes != 0
            || self.memory != memory_for(self.config, self.shape, self.source_memory)?
        {
            return Err(limit("partition data build plan is not canonical"));
        }
        Ok(())
    }
}

pub fn plan_partition_data_build(
    factory: &dyn PartitionDataRecordFactory,
    config: PartitionDataBuildConfig,
    codecs: &PageCodecRuntime,
) -> Result<PartitionDataBuildPlan> {
    let config = config.validate_with_runtime(codecs)?;
    let source_memory = factory.transient_memory()?.validate()?;
    if source_memory.retained_bytes != 0 {
        return Err(limit(
            "partition data record factory retains per-record memory",
        ));
    }
    let mut source = factory.open()?;
    let mut encoders = PageCodecEncoderPool::with_runtime(codecs.clone());
    let stream = stream_partition_data_pages(
        source.as_mut(),
        config,
        &mut encoders,
        &mut |_, _, _| Ok(()),
    )?;
    let identity = PartitionDataFileIdentity {
        page: config.page,
        target_decoded_payload_bytes: config.target_decoded_payload_bytes,
        requested_codec: config.requested_codec,
        partition_model_digest: config.partition_model_digest,
        representation_model_digest: config.representation_model_digest,
        locality_layout_digest: stream.locality_layout_digest,
    };
    let final_bytes = (PARTITION_DATA_FILE_HEADER_BYTES as u64)
        .checked_add(stream.page_region_bytes)
        .ok_or_else(|| limit("partition data final bytes overflow"))?;
    let summary = PartitionDataFileSummary {
        record_count: stream.record_count,
        page_count: stream.page_count,
        tenant_count: stream.tenant_count,
        nonempty_partition_count: stream.nonempty_partition_count,
        file_bytes: final_bytes,
        page_region_bytes: stream.page_region_bytes,
        pages_digest: stream.pages_digest,
        maximum_records_per_page: stream.maximum_records_per_page,
        maximum_tenant_bytes: stream.maximum_tenant_bytes,
        maximum_resource_id_bytes: stream.maximum_resource_id_bytes,
    };
    encode_partition_data_file_header(identity, summary)?;
    let shape = PartitionDataBuildShape {
        record_count: stream.record_count,
        page_count: stream.page_count,
        tenant_count: stream.tenant_count,
        nonempty_partition_count: stream.nonempty_partition_count,
        decoded_payload_bytes: stream.decoded_payload_bytes,
        page_region_bytes: stream.page_region_bytes,
        maximum_page_bytes: stream.maximum_page_bytes,
        maximum_records_per_page: stream.maximum_records_per_page,
        maximum_tenant_bytes: stream.maximum_tenant_bytes,
        maximum_resource_id_bytes: stream.maximum_resource_id_bytes,
    };
    let memory = memory_for(config, shape, source_memory)?;
    let plan = PartitionDataBuildPlan {
        config,
        identity,
        shape,
        summary,
        final_bytes,
        source_memory,
        memory,
    };
    plan.validate_with_runtime(codecs)?;
    Ok(plan)
}

pub fn partition_data_workspace_plan(
    plan: &PartitionDataBuildPlan,
    codecs: &PageCodecRuntime,
) -> Result<ArtifactWorkspacePlan> {
    plan.validate_with_runtime(codecs)?;
    ArtifactWorkspacePlan {
        maximum_scratch_bytes: 0,
        maximum_workspace_bytes: plan.final_bytes,
        maximum_scratch_entries: 0,
        maximum_final_bytes: plan.final_bytes,
        final_file_count: 1,
    }
    .validate()
}

fn memory_for(
    config: PartitionDataBuildConfig,
    shape: PartitionDataBuildShape,
    source_memory: IndexMemoryEstimate,
) -> Result<IndexMemoryEstimate> {
    let record_owner_bytes = checked_add(
        RECORD_OWNER_OVERHEAD_BYTES,
        checked_add(
            u64::from(shape.maximum_tenant_bytes),
            checked_add(
                u64::from(shape.maximum_resource_id_bytes),
                u64::from(config.page.representation_bytes),
            )?,
        )?,
    )?;
    let buffered_records = checked_mul(
        u64::from(shape.maximum_records_per_page),
        record_owner_bytes,
    )?;
    let encoder_transient = checked_mul(
        u64::from(config.page.maximum_page_bytes),
        ENCODER_TRANSIENT_MULTIPLIER,
    )?;
    IndexMemoryEstimate::new(
        checked_add(
            checked_add(
                checked_add(buffered_records, encoder_transient)?,
                source_memory.peak_bytes,
            )?,
            WRITER_FIXED_OVERHEAD_BYTES,
        )?,
        0,
    )
}
