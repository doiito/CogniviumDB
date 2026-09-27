use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;

use super::composite_format::{
    Fp32RouteCompositeBlockSummary, Fp32RouteCompositeSummary, inspect_composite_block_header,
    inspect_composite_footer, inspect_composite_header,
};
use super::{
    FP32_ROUTE_COMPOSITE_FOOTER_BYTES, FP32_ROUTE_COMPOSITE_HEADER_BYTES, Fp32RouteCompositePlan,
    PARTITION_DATA_FILE_HEADER_BYTES, corrupt, inspect_partition_data_file_header,
};

#[derive(Debug, Clone, Copy)]
pub(super) struct OpenedFp32RouteComposite {
    pub fp32_header: [u8; PARTITION_DATA_FILE_HEADER_BYTES],
    pub blocks_offset: u64,
    pub footer_offset: u64,
    pub summary: Fp32RouteCompositeSummary,
}

pub(super) fn open_composite_source(
    source: &dyn ArtifactByteSource,
    plan: &Fp32RouteCompositePlan,
) -> Result<OpenedFp32RouteComposite> {
    plan.validate()?;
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
    Ok(OpenedFp32RouteComposite {
        fp32_header,
        blocks_offset: fp32_header_offset + PARTITION_DATA_FILE_HEADER_BYTES as u64,
        footer_offset,
        summary,
    })
}

pub(super) fn read_composite_block_header(
    source: &dyn ArtifactByteSource,
    offset: u64,
) -> Result<(
    [u8; super::FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES as usize],
    Fp32RouteCompositeBlockSummary,
)> {
    let header =
        read_array::<{ super::FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES as usize }>(source, offset)?;
    let summary = inspect_composite_block_header(&header)?;
    Ok((header, summary))
}

pub(super) fn validate_composite_block_position(
    block: Fp32RouteCompositeBlockSummary,
    plan: &Fp32RouteCompositePlan,
    block_ordinal: u64,
    expected_page_offset: u64,
    expected_record_ordinal: u64,
) -> Result<()> {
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
    Ok(())
}

pub(super) fn read_vec(
    source: &dyn ArtifactByteSource,
    offset: u64,
    bytes: u32,
) -> Result<Vec<u8>> {
    let length =
        usize::try_from(bytes).map_err(|_| corrupt("FP32/route source range exceeds usize"))?;
    let mut output = vec![0_u8; length];
    source
        .read_exact_at(offset, &mut output)
        .map_err(source_io)?;
    Ok(output)
}

pub(super) fn read_array<const N: usize>(
    source: &dyn ArtifactByteSource,
    offset: u64,
) -> Result<[u8; N]> {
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
