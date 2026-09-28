use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use cognivium_page_codec::PageCodecRuntime;

use super::{
    PARTITION_DATA_FILE_HEADER_BYTES, PartitionDataFileIdentity, PartitionDataFileSummary,
    decode_partition_data_file_header, limit,
};

const RECORD_OWNER_OVERHEAD_BYTES: u64 = 256;
const PAGE_AND_CODEC_MULTIPLIER: u64 = 3;
const READER_FIXED_OVERHEAD_BYTES: u64 = 16 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionDataReadPlan {
    pub identity: PartitionDataFileIdentity,
    pub summary: PartitionDataFileSummary,
    pub final_bytes: u64,
    pub memory: IndexMemoryEstimate,
}

impl PartitionDataReadPlan {
    pub fn open(source: Arc<dyn ArtifactByteSource>, codecs: &PageCodecRuntime) -> Result<Self> {
        let mut header = [0_u8; PARTITION_DATA_FILE_HEADER_BYTES];
        source.read_exact_at(0, &mut header).map_err(|error| {
            StableError::new("PAGED_VECTOR_PARTITION_DATA_SOURCE_IO", error.to_string())
        })?;
        let decoded = decode_partition_data_file_header(&header)?;
        if source.len() != decoded.summary.file_bytes {
            return Err(super::corrupt(
                "partition data source length disagrees with its header",
            ));
        }
        if codecs.codec(decoded.identity.requested_codec).is_none() {
            return Err(limit("partition data read codec is unavailable"));
        }
        let memory = read_memory(decoded.identity, decoded.summary)?;
        Ok(Self {
            identity: decoded.identity,
            summary: decoded.summary,
            final_bytes: decoded.summary.file_bytes,
            memory,
        })
    }
}

fn read_memory(
    identity: PartitionDataFileIdentity,
    summary: PartitionDataFileSummary,
) -> Result<IndexMemoryEstimate> {
    let owner = checked_add(
        RECORD_OWNER_OVERHEAD_BYTES,
        checked_add(
            u64::from(summary.maximum_tenant_bytes),
            checked_add(
                u64::from(summary.maximum_resource_id_bytes),
                u64::from(identity.page.representation_bytes),
            )?,
        )?,
    )?;
    let records = checked_mul(u64::from(summary.maximum_records_per_page), owner)?;
    let page_and_codec = checked_mul(
        u64::from(identity.page.maximum_page_bytes),
        PAGE_AND_CODEC_MULTIPLIER,
    )?;
    IndexMemoryEstimate::new(
        checked_add(
            checked_add(records, page_and_codec)?,
            READER_FIXED_OVERHEAD_BYTES,
        )?,
        0,
    )
}
