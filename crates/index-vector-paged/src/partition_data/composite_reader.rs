use cognivium_common::{Result, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecRuntime};

use super::composite_format::Fp32RouteCompositeSummary;
use super::composite_source::{
    open_composite_source, read_composite_block_header, read_vec, validate_composite_block_position,
};
use super::derivation::derive_point_route_record;
use super::route_spool::decode_point_route_frames;
use super::{
    FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES, Fp32RouteCompositePlan,
    PARTITION_DATA_FILE_HEADER_BYTES, PartitionDataPagePosition, corrupt,
    decode_partition_data_page,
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
    let opened = open_composite_source(source, plan)?;
    let fp32_header = opened.fp32_header;
    let summary = opened.summary;

    let mut offset = opened.blocks_offset;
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
        let (block_header, block) = read_composite_block_header(source, offset)?;
        validate_composite_block_position(
            block,
            plan,
            block_ordinal,
            expected_page_offset,
            expected_record_ordinal,
        )?;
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
    if offset != opened.footer_offset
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
