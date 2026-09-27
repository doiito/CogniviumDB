use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecRuntime};

use super::stream::{finish_layout_digest, new_layout_hasher, update_layout_hasher};
use super::{
    PARTITION_DATA_FILE_HEADER_BYTES, PARTITION_DATA_PAGE_FIXED_HEADER_BYTES,
    PartitionDataBuildPlan, PartitionDataPagePosition, corrupt, decode_partition_data_page,
    inspect_partition_data_file_header,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDataVerificationReport {
    pub checked_bytes: u64,
    pub checked_pages: u64,
    pub checked_records: u64,
    pub decoded_payload_bytes: u64,
    pub file_digest: [u8; 32],
}

pub fn verify_partition_data_source(
    source: &dyn ArtifactByteSource,
    plan: &PartitionDataBuildPlan,
    codecs: &PageCodecRuntime,
) -> Result<PartitionDataVerificationReport> {
    plan.validate_with_runtime(codecs)?;
    if source.len() != plan.final_bytes {
        return Err(corrupt("partition data source length changed"));
    }
    let mut header = [0_u8; PARTITION_DATA_FILE_HEADER_BYTES];
    source.read_exact_at(0, &mut header).map_err(source_io)?;
    let summary = inspect_partition_data_file_header(&header, plan.identity)?;
    if summary != plan.summary {
        return Err(corrupt(
            "partition data source header disagrees with its plan",
        ));
    }
    let mut file_hasher = blake3::Hasher::new();
    file_hasher.update(&header);
    let mut pages_hasher = blake3::Hasher::new();
    let mut layout_hasher = new_layout_hasher();
    let mut decoders = PageCodecDecoderPool::with_runtime(codecs.clone());
    let mut offset = PARTITION_DATA_FILE_HEADER_BYTES as u64;
    let mut record_ordinal = 0_u64;
    let mut page_count = 0_u64;
    let mut decoded_payload_bytes = 0_u64;
    let mut tenant_count = 0_u64;
    let mut partition_count = 0_u64;
    let mut previous = None::<super::PartitionDataKey>;
    while offset < source.len() {
        let remaining = source
            .len()
            .checked_sub(offset)
            .ok_or_else(|| corrupt("partition data source offset exceeds EOF"))?;
        if remaining < PARTITION_DATA_PAGE_FIXED_HEADER_BYTES as u64 {
            return Err(corrupt("partition data source has a truncated page prefix"));
        }
        let mut prefix = [0_u8; PARTITION_DATA_PAGE_FIXED_HEADER_BYTES];
        source
            .read_exact_at(offset, &mut prefix)
            .map_err(source_io)?;
        let page_bytes = u32::from_le_bytes(prefix[16..20].try_into().unwrap()) as usize;
        if page_bytes < PARTITION_DATA_PAGE_FIXED_HEADER_BYTES
            || page_bytes > plan.config.page.maximum_page_bytes as usize
            || page_bytes as u64 > remaining
        {
            return Err(corrupt("partition data page length is outside the source"));
        }
        let mut page = Vec::new();
        page.try_reserve_exact(page_bytes)
            .map_err(|_| super::limit("partition data readback page allocation failed"))?;
        page.resize(page_bytes, 0);
        source.read_exact_at(offset, &mut page).map_err(source_io)?;
        let decoded = decode_partition_data_page(
            &page,
            plan.config.page,
            PartitionDataPagePosition {
                page_offset: offset,
                first_record_ordinal: record_ordinal,
            },
            &mut decoders,
        )?;
        pages_hasher.update(&page);
        file_hasher.update(&page);
        page_count = page_count
            .checked_add(1)
            .ok_or_else(|| super::limit("partition data verified page count overflows"))?;
        decoded_payload_bytes = decoded_payload_bytes
            .checked_add(u64::from(decoded.summary.decoded_payload_bytes))
            .ok_or_else(|| super::limit("partition data verified payload bytes overflow"))?;
        for record in decoded.records {
            if let Some(prior) = &previous {
                if prior >= &record.key {
                    return Err(corrupt(
                        "partition data records are not globally strictly ordered",
                    ));
                }
                if prior.tenant != record.key.tenant {
                    tenant_count = tenant_count.checked_add(1).ok_or_else(|| {
                        super::limit("partition data verified tenant count overflows")
                    })?;
                    partition_count = partition_count.checked_add(1).ok_or_else(|| {
                        super::limit("partition data verified partition count overflows")
                    })?;
                } else if prior.partition_ordinal != record.key.partition_ordinal {
                    partition_count = partition_count.checked_add(1).ok_or_else(|| {
                        super::limit("partition data verified partition count overflows")
                    })?;
                }
            } else {
                tenant_count = 1;
                partition_count = 1;
            }
            update_layout_hasher(&mut layout_hasher, &record);
            record_ordinal = record_ordinal
                .checked_add(1)
                .ok_or_else(|| super::limit("partition data verified ordinal overflows"))?;
            previous = Some(record.key);
        }
        offset = decoded.summary.next_page_offset;
    }
    let layout_digest = finish_layout_digest(layout_hasher, record_ordinal);
    if offset != source.len()
        || record_ordinal != summary.record_count
        || page_count != summary.page_count
        || tenant_count != summary.tenant_count
        || partition_count != summary.nonempty_partition_count
        || decoded_payload_bytes != plan.shape.decoded_payload_bytes
        || *pages_hasher.finalize().as_bytes() != summary.pages_digest
        || layout_digest != plan.identity.locality_layout_digest
    {
        return Err(corrupt(
            "partition data source semantic readback disagrees with its header",
        ));
    }
    Ok(PartitionDataVerificationReport {
        checked_bytes: offset,
        checked_pages: page_count,
        checked_records: record_ordinal,
        decoded_payload_bytes,
        file_digest: *file_hasher.finalize().as_bytes(),
    })
}

fn source_io(error: std::io::Error) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_DATA_SOURCE_IO", error.to_string())
}
