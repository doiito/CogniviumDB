use std::io::Write;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{ArtifactBuildWorkspace, ArtifactFile, ArtifactFileEmitter};
use cognivium_page_codec::{PageCodecEncoderPool, PageCodecRuntime};

use super::stream::stream_partition_data_pages;
use super::{
    PartitionDataBuildPlan, PartitionDataObservationSummary, PartitionDataPageObservation,
    PartitionDataPageObserver, PartitionDataRecordFactory, corrupt,
    encode_partition_data_file_header, partition_data_workspace_plan, verify_partition_data_source,
};

pub const PARTITION_FP32_DATA_FILE_NAME: &str = "vector.partition-fp32.bin";
pub const PARTITION_QUANTIZED_DATA_FILE_NAME: &str = "vector.partition-codes.bin";

#[derive(Debug)]
pub struct PartitionDataFileEmitter<'a> {
    factory: &'a dyn PartitionDataRecordFactory,
    plan: PartitionDataBuildPlan,
    codecs: PageCodecRuntime,
    observer: Option<&'a mut dyn PartitionDataPageObserver>,
    consumed: bool,
    emitted_digest: Option<[u8; 32]>,
}

impl<'a> PartitionDataFileEmitter<'a> {
    pub fn new(
        factory: &'a dyn PartitionDataRecordFactory,
        plan: PartitionDataBuildPlan,
        codecs: PageCodecRuntime,
    ) -> Result<Self> {
        plan.validate_with_runtime(&codecs)?;
        if factory.transient_memory()? != plan.source_memory {
            return Err(super::contract(
                "partition data source memory disagrees with its frozen plan",
            ));
        }
        Ok(Self {
            factory,
            plan,
            codecs,
            observer: None,
            consumed: false,
            emitted_digest: None,
        })
    }

    pub fn new_observed(
        factory: &'a dyn PartitionDataRecordFactory,
        plan: PartitionDataBuildPlan,
        codecs: PageCodecRuntime,
        observer: &'a mut dyn PartitionDataPageObserver,
    ) -> Result<Self> {
        let mut emitter = Self::new(factory, plan, codecs)?;
        emitter.observer = Some(observer);
        Ok(emitter)
    }

    pub fn plan(&self) -> &PartitionDataBuildPlan {
        &self.plan
    }

    pub fn emitted_digest(&self) -> Option<[u8; 32]> {
        self.emitted_digest
    }
}

impl ArtifactFileEmitter for PartitionDataFileEmitter<'_> {
    fn maximum_bytes(&self) -> u64 {
        self.plan.final_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.consumed {
            return Err(super::contract(
                "partition data file emitter cannot be consumed twice",
            ));
        }
        self.consumed = true;
        self.plan.validate_with_runtime(&self.codecs)?;
        let header = encode_partition_data_file_header(self.plan.identity, self.plan.summary)?;
        output.write_all(&header).map_err(stream_io)?;
        let mut file_hasher = blake3::Hasher::new();
        file_hasher.update(&header);
        let mut source = self.factory.open()?;
        let mut encoders = PageCodecEncoderPool::with_runtime(self.codecs.clone());
        let stream = stream_partition_data_pages(
            source.as_mut(),
            self.plan.config,
            &mut encoders,
            &mut |records, page, summary| {
                output.write_all(page).map_err(stream_io)?;
                file_hasher.update(page);
                if let Some(observer) = self.observer.as_deref_mut() {
                    observer.observe_page(
                        PartitionDataPageObservation {
                            identity: self.plan.config.page,
                            records,
                            summary,
                        }
                        .validate()?,
                    )?;
                }
                Ok(())
            },
        )?;
        if stream.record_count != self.plan.shape.record_count
            || stream.page_count != self.plan.shape.page_count
            || stream.tenant_count != self.plan.shape.tenant_count
            || stream.nonempty_partition_count != self.plan.shape.nonempty_partition_count
            || stream.decoded_payload_bytes != self.plan.shape.decoded_payload_bytes
            || stream.page_region_bytes != self.plan.shape.page_region_bytes
            || stream.maximum_page_bytes != self.plan.shape.maximum_page_bytes
            || stream.maximum_records_per_page != self.plan.shape.maximum_records_per_page
            || stream.maximum_tenant_bytes != self.plan.shape.maximum_tenant_bytes
            || stream.maximum_resource_id_bytes != self.plan.shape.maximum_resource_id_bytes
            || stream.locality_layout_digest != self.plan.identity.locality_layout_digest
            || stream.pages_digest != self.plan.summary.pages_digest
        {
            return Err(corrupt(
                "partition data replay disagrees with its frozen build plan",
            ));
        }
        if let Some(observer) = self.observer.as_deref_mut() {
            observer.finish(PartitionDataObservationSummary {
                record_count: stream.record_count,
                page_count: stream.page_count,
                tenant_count: stream.tenant_count,
                nonempty_partition_count: stream.nonempty_partition_count,
                page_region_bytes: stream.page_region_bytes,
                locality_layout_digest: stream.locality_layout_digest,
                pages_digest: stream.pages_digest,
            })?;
        }
        self.emitted_digest = Some(*file_hasher.finalize().as_bytes());
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionDataFinalReceipt {
    pub file: ArtifactFile,
    pub checked_bytes: u64,
    pub verification: super::PartitionDataVerificationReport,
}

pub fn write_partition_data_final(
    workspace: &mut dyn ArtifactBuildWorkspace,
    name: &str,
    emitter: &mut PartitionDataFileEmitter<'_>,
) -> Result<PartitionDataFinalReceipt> {
    if name.is_empty() || name.len() > 255 || name.contains('/') || name.contains('\\') {
        return Err(super::contract("partition data final file name is invalid"));
    }
    partition_data_workspace_plan(&emitter.plan, &emitter.codecs)?;
    let file = workspace.write_final(name, emitter)?;
    let emitted_digest = emitter
        .emitted_digest()
        .ok_or_else(|| corrupt("partition data emitter did not finish"))?;
    let expected = ArtifactFile {
        bytes: emitter.plan.final_bytes,
        digest: Digest::from_blake3_bytes(emitted_digest),
    };
    if file != expected {
        return Err(corrupt(
            "partition data final metadata disagrees with emitted bytes",
        ));
    }
    let reopened = workspace.open_final(name)?;
    if reopened.metadata != file || reopened.source.len() != file.bytes {
        return Err(corrupt("partition data final metadata changed after write"));
    }
    let report =
        verify_partition_data_source(reopened.source.as_ref(), &emitter.plan, &emitter.codecs)?;
    if report.file_digest != emitted_digest || report.checked_bytes != file.bytes {
        return Err(corrupt(
            "partition data final readback disagrees with emitted bytes",
        ));
    }
    Ok(PartitionDataFinalReceipt {
        file,
        checked_bytes: report.checked_bytes,
        verification: report,
    })
}

fn stream_io(error: std::io::Error) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_DATA_STREAM_IO", error.to_string())
}
