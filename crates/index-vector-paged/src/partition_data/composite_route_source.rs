use std::sync::Arc;

use cognivium_common::{Result, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecRuntime};

use crate::point_route::{PointRouteRecord, PointRouteRecordSource};

use super::composite_source::{
    OpenedFp32RouteComposite, open_composite_source, read_composite_block_header, read_vec,
    validate_composite_block_position,
};
use super::derivation::derive_point_route_record;
use super::route_spool::decode_point_route_frames;
use super::{
    FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES, Fp32RouteCompositePlan,
    PARTITION_DATA_FILE_HEADER_BYTES, PartitionDataPagePosition, corrupt,
    decode_partition_data_page,
};

/// Streaming semantic route source over an interleaved composite scratch.
/// One page and its route frames are retained at a time; EOF authenticates all
/// aggregate digests before the source can report successful completion.
#[derive(Debug)]
pub struct Fp32RouteCompositeRouteCursor {
    source: Arc<dyn ArtifactByteSource>,
    plan: Fp32RouteCompositePlan,
    opened: OpenedFp32RouteComposite,
    decoders: PageCodecDecoderPool,
    offset: u64,
    block_ordinal: u64,
    expected_page_offset: u64,
    expected_record_ordinal: u64,
    emitted_records: u64,
    route_body_bytes: u64,
    fp32_hasher: blake3::Hasher,
    pages_hasher: blake3::Hasher,
    route_hasher: blake3::Hasher,
    blocks_hasher: blake3::Hasher,
    current: std::vec::IntoIter<PointRouteRecord>,
    ended: bool,
}

impl Fp32RouteCompositeRouteCursor {
    pub fn open(
        source: Arc<dyn ArtifactByteSource>,
        plan: Fp32RouteCompositePlan,
        codecs: PageCodecRuntime,
    ) -> Result<Self> {
        plan.fp32.validate_with_runtime(&codecs)?;
        plan.validate()?;
        let opened = open_composite_source(source.as_ref(), &plan)?;
        let mut fp32_hasher = blake3::Hasher::new();
        fp32_hasher.update(&opened.fp32_header);
        Ok(Self {
            source,
            plan,
            opened,
            decoders: PageCodecDecoderPool::with_runtime(codecs),
            offset: opened.blocks_offset,
            block_ordinal: 0,
            expected_page_offset: PARTITION_DATA_FILE_HEADER_BYTES as u64,
            expected_record_ordinal: 0,
            emitted_records: 0,
            route_body_bytes: 0,
            fp32_hasher,
            pages_hasher: blake3::Hasher::new(),
            route_hasher: blake3::Hasher::new(),
            blocks_hasher: blake3::Hasher::new(),
            current: Vec::new().into_iter(),
            ended: false,
        })
    }

    fn load_block(&mut self) -> Result<()> {
        let (block_header, block) = read_composite_block_header(self.source.as_ref(), self.offset)?;
        validate_composite_block_position(
            block,
            &self.plan,
            self.block_ordinal,
            self.expected_page_offset,
            self.expected_record_ordinal,
        )?;
        let page_offset = self
            .offset
            .checked_add(FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES)
            .ok_or_else(|| corrupt("FP32/route cursor page offset overflows"))?;
        let route_offset = page_offset
            .checked_add(u64::from(block.page_bytes))
            .ok_or_else(|| corrupt("FP32/route cursor route offset overflows"))?;
        let page = read_vec(self.source.as_ref(), page_offset, block.page_bytes)?;
        let routes = read_vec(self.source.as_ref(), route_offset, block.route_bytes)?;
        if checksum::hash(&page) != block.page_crc32 || checksum::hash(&routes) != block.route_crc32
        {
            return Err(corrupt("FP32/route cursor block checksum is invalid"));
        }
        let decoded = decode_partition_data_page(
            &page,
            self.plan.fp32.config.page,
            PartitionDataPagePosition {
                page_offset: self.expected_page_offset,
                first_record_ordinal: self.expected_record_ordinal,
            },
            &mut self.decoders,
        )?;
        if decoded.summary.header_crc32 != block.page_header_crc32
            || decoded.summary.page_bytes != block.page_bytes
            || decoded.summary.record_count != block.route_count
        {
            return Err(corrupt(
                "FP32/route cursor block disagrees with its data page",
            ));
        }
        let route_records = decode_point_route_frames(
            &routes,
            self.plan.point_route_identity,
            block.route_count,
            self.plan.maximum_route_key_bytes,
            self.plan.maximum_route_frame_bytes,
        )?;
        for (ordinal, (actual, data)) in route_records.iter().zip(&decoded.records).enumerate() {
            let expected = derive_point_route_record(
                data,
                decoded.summary,
                ordinal,
                self.plan.fp32.final_bytes,
            )?;
            if *actual != expected {
                return Err(corrupt(
                    "FP32/route cursor locator disagrees with its authority record",
                ));
            }
        }
        for bytes in [&block_header[..], &page, &routes] {
            self.blocks_hasher.update(bytes);
        }
        self.fp32_hasher.update(&page);
        self.pages_hasher.update(&page);
        self.route_hasher.update(&routes);
        self.route_body_bytes = self
            .route_body_bytes
            .checked_add(u64::from(block.route_bytes))
            .ok_or_else(|| corrupt("FP32/route cursor route bytes overflow"))?;
        self.expected_page_offset = self
            .expected_page_offset
            .checked_add(u64::from(block.page_bytes))
            .ok_or_else(|| corrupt("FP32/route cursor page chain overflows"))?;
        self.expected_record_ordinal = self
            .expected_record_ordinal
            .checked_add(u64::from(block.route_count))
            .ok_or_else(|| corrupt("FP32/route cursor record chain overflows"))?;
        self.offset = self
            .offset
            .checked_add(u64::from(block.block_bytes))
            .ok_or_else(|| corrupt("FP32/route cursor block chain overflows"))?;
        self.block_ordinal = self
            .block_ordinal
            .checked_add(1)
            .ok_or_else(|| corrupt("FP32/route cursor block count overflows"))?;
        self.current = route_records.into_iter();
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        let summary = self.opened.summary;
        if self.offset != self.opened.footer_offset
            || self.block_ordinal != self.plan.block_count
            || self.expected_page_offset != self.plan.fp32.final_bytes
            || self.expected_record_ordinal != self.plan.route_shape.record_count
            || self.emitted_records != self.plan.route_shape.record_count
            || self.route_body_bytes != self.plan.route_body_bytes
            || *self.fp32_hasher.finalize().as_bytes() != summary.fp32_file_digest
            || *self.pages_hasher.finalize().as_bytes() != summary.pages_digest
            || *self.route_hasher.finalize().as_bytes() != summary.route.body_digest
            || *self.blocks_hasher.finalize().as_bytes() != summary.blocks_digest
        {
            return Err(corrupt(
                "FP32/route cursor totals or digests are inconsistent",
            ));
        }
        self.ended = true;
        Ok(())
    }
}

impl PointRouteRecordSource for Fp32RouteCompositeRouteCursor {
    fn next_record(&mut self) -> Result<Option<PointRouteRecord>> {
        if self.ended {
            return Ok(None);
        }
        loop {
            if let Some(record) = self.current.next() {
                self.emitted_records = self
                    .emitted_records
                    .checked_add(1)
                    .ok_or_else(|| corrupt("FP32/route cursor emitted count overflows"))?;
                return Ok(Some(record));
            }
            if self.block_ordinal == self.plan.block_count {
                self.finish()?;
                return Ok(None);
            }
            self.load_block()?;
        }
    }
}
