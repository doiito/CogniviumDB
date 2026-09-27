use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecRuntime};

use super::composite_format::{
    Fp32RouteCompositeSummary, inspect_composite_block_header, inspect_composite_footer,
    inspect_composite_header,
};
use super::derivation::derive_point_route_record;
use super::route_spool::decode_point_route_frames;
use super::{
    FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES, FP32_ROUTE_COMPOSITE_FOOTER_BYTES,
    FP32_ROUTE_COMPOSITE_HEADER_BYTES, Fp32RouteCompositePlan, PARTITION_DATA_FILE_HEADER_BYTES,
    PartitionDataPagePosition, corrupt, decode_partition_data_page,
    inspect_partition_data_file_header,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fp32RouteCompositeVerificationReport {
    pub checked_bytes: u64,
    pub checked_blocks: u64,
    pub checked_records: u64,
    pub summary: Fp32RouteCompositeSummary,
}

pub fn verify_fp32_route_composite_source(
    source: &dyn ArtifactByteSource,
    plan: &Fp32RouteCompositePlan,
    codecs: &PageCodecRuntime,
) -> Result<Fp32RouteCompositeVerificationReport> {
    plan.validate()?;
    plan.fp32.validate_with_runtime(codecs)?;
    if source.len() != plan.composite_bytes {
        return Err(corrupt(
            "FP32/route composite source length disagrees with plan",
        ));
    }
    let header = read_array::<{ FP32_ROUTE_COMPOSITE_HEADER_BYTES as usize }>(source, 0)?;
    inspect_composite_header(&header, plan)?;
    let fp32_header_offset = FP32_ROUTE_COMPOSITE_HEADER_BYTES;
    let fp32_header = read_array::<PARTITION_DATA_FILE_HEADER_BYTES>(source, fp32_header_offset)?;
    if inspect_partition_data_file_header(&fp32_header, plan.fp32.identity)? != plan.fp32.summary {
        return Err(corrupt(
            "FP32/route embedded data header disagrees with plan",
        ));
    }
    let footer_offset = plan
        .composite_bytes
        .checked_sub(FP32_ROUTE_COMPOSITE_FOOTER_BYTES)
        .ok_or_else(|| corrupt("FP32/route footer offset underflows"))?;
    let footer =
        read_array::<{ FP32_ROUTE_COMPOSITE_FOOTER_BYTES as usize }>(source, footer_offset)?;
    let summary = inspect_composite_footer(&footer, plan)?;

    let mut offset = fp32_header_offset + PARTITION_DATA_FILE_HEADER_BYTES as u64;
    let mut expected_page_offset = PARTITION_DATA_FILE_HEADER_BYTES as u64;
    let mut expected_record_ordinal = 0_u64;
    let mut fp32_hasher = blake3::Hasher::new();
    fp32_hasher.update(&fp32_header);
    let mut pages_hasher = blake3::Hasher::new();
    let mut route_hasher = blake3::Hasher::new();
    let mut blocks_hasher = blake3::Hasher::new();
    let mut route_body_bytes = 0_u64;
    let mut decoders = PageCodecDecoderPool::with_runtime(codecs.clone());
    for block_ordinal in 0..plan.block_count {
        let block_header =
            read_array::<{ FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES as usize }>(source, offset)?;
        let block = inspect_composite_block_header(&block_header)?;
        let maximum_route_bytes = u64::from(block.route_count)
            .checked_mul(u64::from(plan.maximum_route_frame_bytes))
            .ok_or_else(|| corrupt("FP32/route block route limit overflows"))?;
        if block.block_ordinal != block_ordinal
            || block.page_offset != expected_page_offset
            || block.first_record_ordinal != expected_record_ordinal
            || block.page_bytes > plan.fp32.config.page.maximum_page_bytes
            || u64::from(block.route_bytes) > maximum_route_bytes
        {
            return Err(corrupt("FP32/route block chain is invalid"));
        }
        let page_offset = offset
            .checked_add(FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES)
            .ok_or_else(|| corrupt("FP32/route page source offset overflows"))?;
        let route_offset = page_offset
            .checked_add(u64::from(block.page_bytes))
            .ok_or_else(|| corrupt("FP32/route route source offset overflows"))?;
        let page = read_vec(source, page_offset, block.page_bytes)?;
        let routes = read_vec(source, route_offset, block.route_bytes)?;
        if checksum::hash(&page) != block.page_crc32 || checksum::hash(&routes) != block.route_crc32
        {
            return Err(corrupt("FP32/route block payload checksum is invalid"));
        }
        let decoded = decode_partition_data_page(
            &page,
            plan.fp32.config.page,
            PartitionDataPagePosition {
                page_offset: expected_page_offset,
                first_record_ordinal: expected_record_ordinal,
            },
            &mut decoders,
        )?;
        if decoded.summary.header_crc32 != block.page_header_crc32
            || decoded.summary.page_bytes != block.page_bytes
            || decoded.summary.record_count != block.route_count
        {
            return Err(corrupt(
                "FP32/route block disagrees with its embedded data page",
            ));
        }
        let route_records = decode_point_route_frames(
            &routes,
            plan.point_route_identity,
            block.route_count,
            plan.maximum_route_key_bytes,
            summary.route.maximum_frame_bytes,
        )?;
        for (ordinal, (actual, data)) in route_records.iter().zip(&decoded.records).enumerate() {
            let expected =
                derive_point_route_record(data, decoded.summary, ordinal, plan.fp32.final_bytes)?;
            if *actual != expected {
                return Err(corrupt(
                    "FP32/route derived locator disagrees with its authority record",
                ));
            }
        }
        for bytes in [&block_header[..], &page, &routes] {
            blocks_hasher.update(bytes);
        }
        fp32_hasher.update(&page);
        pages_hasher.update(&page);
        route_hasher.update(&routes);
        route_body_bytes = route_body_bytes
            .checked_add(u64::from(block.route_bytes))
            .ok_or_else(|| corrupt("FP32/route route bytes overflow"))?;
        expected_page_offset = expected_page_offset
            .checked_add(u64::from(block.page_bytes))
            .ok_or_else(|| corrupt("FP32/route page chain overflows"))?;
        expected_record_ordinal = expected_record_ordinal
            .checked_add(u64::from(block.route_count))
            .ok_or_else(|| corrupt("FP32/route record chain overflows"))?;
        offset = offset
            .checked_add(u64::from(block.block_bytes))
            .ok_or_else(|| corrupt("FP32/route block source offset overflows"))?;
    }
    if offset != footer_offset
        || expected_page_offset != plan.fp32.final_bytes
        || expected_record_ordinal != plan.route_shape.record_count
        || route_body_bytes != plan.route_body_bytes
        || *fp32_hasher.finalize().as_bytes() != summary.fp32_file_digest
        || *pages_hasher.finalize().as_bytes() != summary.pages_digest
        || *route_hasher.finalize().as_bytes() != summary.route.body_digest
        || *blocks_hasher.finalize().as_bytes() != summary.blocks_digest
    {
        return Err(corrupt(
            "FP32/route composite totals or digests are inconsistent",
        ));
    }
    Ok(Fp32RouteCompositeVerificationReport {
        checked_bytes: source.len(),
        checked_blocks: plan.block_count,
        checked_records: plan.route_shape.record_count,
        summary,
    })
}

fn read_vec(source: &dyn ArtifactByteSource, offset: u64, bytes: u32) -> Result<Vec<u8>> {
    let mut output = vec![0_u8; bytes as usize];
    source
        .read_exact_at(offset, &mut output)
        .map_err(source_io)?;
    Ok(output)
}

fn read_array<const N: usize>(source: &dyn ArtifactByteSource, offset: u64) -> Result<[u8; N]> {
    let mut output = [0_u8; N];
    source
        .read_exact_at(offset, &mut output)
        .map_err(source_io)?;
    Ok(output)
}

fn source_io(error: std::io::Error) -> StableError {
    StableError::new(
        "PAGED_VECTOR_FP32_ROUTE_COMPOSITE_SOURCE_IO",
        error.to_string(),
    )
}
