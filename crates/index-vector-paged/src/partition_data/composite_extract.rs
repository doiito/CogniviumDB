use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};

use super::composite_source::{
    open_composite_source, read_composite_block_header, read_vec, validate_composite_block_position,
};
use super::{
    FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES, Fp32RouteCompositePlan,
    PARTITION_DATA_FILE_HEADER_BYTES, corrupt,
};

/// Consume-once sequential extraction of the canonical FP32 data file from a
/// verified composite scratch. It copies encoded pages without decompression.
#[derive(Debug)]
pub struct Fp32RouteCompositeDataEmitter {
    source: Arc<dyn ArtifactByteSource>,
    plan: Fp32RouteCompositePlan,
    consumed: bool,
}

impl Fp32RouteCompositeDataEmitter {
    pub fn new(source: Arc<dyn ArtifactByteSource>, plan: Fp32RouteCompositePlan) -> Result<Self> {
        open_composite_source(source.as_ref(), &plan)?;
        Ok(Self {
            source,
            plan,
            consumed: false,
        })
    }
}

impl ArtifactFileEmitter for Fp32RouteCompositeDataEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.plan.fp32.final_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.consumed {
            return Err(super::contract(
                "FP32/route data extractor cannot be consumed twice",
            ));
        }
        self.consumed = true;
        let opened = open_composite_source(self.source.as_ref(), &self.plan)?;
        output.write_all(&opened.fp32_header).map_err(stream_io)?;
        let mut fp32_hasher = blake3::Hasher::new();
        fp32_hasher.update(&opened.fp32_header);
        let mut pages_hasher = blake3::Hasher::new();
        let mut offset = opened.blocks_offset;
        let mut expected_page_offset = PARTITION_DATA_FILE_HEADER_BYTES as u64;
        let mut expected_record_ordinal = 0_u64;
        for block_ordinal in 0..self.plan.block_count {
            let (_, block) = read_composite_block_header(self.source.as_ref(), offset)?;
            validate_composite_block_position(
                block,
                &self.plan,
                block_ordinal,
                expected_page_offset,
                expected_record_ordinal,
            )?;
            let page_offset = offset
                .checked_add(FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES)
                .ok_or_else(|| corrupt("FP32/route extraction page offset overflows"))?;
            let page = read_vec(self.source.as_ref(), page_offset, block.page_bytes)?;
            if checksum::hash(&page) != block.page_crc32 {
                return Err(corrupt("FP32/route extraction page checksum is invalid"));
            }
            output.write_all(&page).map_err(stream_io)?;
            fp32_hasher.update(&page);
            pages_hasher.update(&page);
            expected_page_offset = expected_page_offset
                .checked_add(u64::from(block.page_bytes))
                .ok_or_else(|| corrupt("FP32/route extraction page chain overflows"))?;
            expected_record_ordinal = expected_record_ordinal
                .checked_add(u64::from(block.route_count))
                .ok_or_else(|| corrupt("FP32/route extraction record chain overflows"))?;
            offset = offset
                .checked_add(u64::from(block.block_bytes))
                .ok_or_else(|| corrupt("FP32/route extraction block chain overflows"))?;
        }
        if offset != opened.footer_offset
            || expected_page_offset != self.plan.fp32.final_bytes
            || expected_record_ordinal != self.plan.route_shape.record_count
            || *fp32_hasher.finalize().as_bytes() != opened.summary.fp32_file_digest
            || *pages_hasher.finalize().as_bytes() != opened.summary.pages_digest
        {
            return Err(corrupt(
                "FP32/route extracted data totals or digests are inconsistent",
            ));
        }
        Ok(())
    }
}

fn stream_io(error: std::io::Error) -> StableError {
    StableError::new(
        "PAGED_VECTOR_FP32_ROUTE_COMPOSITE_EXTRACT_IO",
        error.to_string(),
    )
}
