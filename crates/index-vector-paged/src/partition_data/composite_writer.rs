use std::io::Write;

use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::ArtifactFileEmitter;
use cognivium_page_codec::{PageCodecEncoderPool, PageCodecRuntime};

use super::composite_format::{
    Fp32RouteCompositeBlockSummary, Fp32RouteCompositeSummary, encode_composite_block_header,
    encode_composite_footer, encode_composite_header,
};
use super::derivation::derive_point_route_record;
use super::route_spool::PointRouteFrameEncoder;
use super::stream::stream_partition_data_pages;
use super::{
    Fp32RouteCompositePlan, PartitionDataRecordFactory, corrupt, encode_partition_data_file_header,
};

#[derive(Debug)]
pub struct Fp32RouteCompositeEmitter<'a> {
    factory: &'a dyn PartitionDataRecordFactory,
    plan: Fp32RouteCompositePlan,
    codecs: PageCodecRuntime,
    consumed: bool,
    summary: Option<Fp32RouteCompositeSummary>,
}

impl<'a> Fp32RouteCompositeEmitter<'a> {
    pub fn new(
        factory: &'a dyn PartitionDataRecordFactory,
        plan: Fp32RouteCompositePlan,
        codecs: PageCodecRuntime,
    ) -> Result<Self> {
        plan.validate()?;
        plan.fp32.validate_with_runtime(&codecs)?;
        if factory.transient_memory()? != plan.fp32.source_memory {
            return Err(super::contract(
                "FP32/route source memory disagrees with its frozen plan",
            ));
        }
        Ok(Self {
            factory,
            plan,
            codecs,
            consumed: false,
            summary: None,
        })
    }

    pub fn summary(&self) -> Option<Fp32RouteCompositeSummary> {
        self.summary
    }
}

impl ArtifactFileEmitter for Fp32RouteCompositeEmitter<'_> {
    fn maximum_bytes(&self) -> u64 {
        self.plan.composite_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.consumed {
            return Err(super::contract(
                "FP32/route composite emitter cannot be consumed twice",
            ));
        }
        self.consumed = true;
        self.plan.validate()?;
        let composite_header = encode_composite_header(&self.plan)?;
        let fp32_header =
            encode_partition_data_file_header(self.plan.fp32.identity, self.plan.fp32.summary)?;
        output.write_all(&composite_header).map_err(stream_io)?;
        output.write_all(&fp32_header).map_err(stream_io)?;

        let mut fp32_hasher = blake3::Hasher::new();
        fp32_hasher.update(&fp32_header);
        let mut blocks_hasher = blake3::Hasher::new();
        let mut route_encoder = PointRouteFrameEncoder::new(self.plan.point_route_identity);
        let mut block_count = 0_u64;
        let mut written = (composite_header.len() + fp32_header.len()) as u64;
        let mut source = self.factory.open()?;
        let mut encoders = PageCodecEncoderPool::with_runtime(self.codecs.clone());
        let stream = stream_partition_data_pages(
            source.as_mut(),
            self.plan.fp32.config,
            &mut encoders,
            &mut |records, page, page_summary| {
                let maximum_route_bytes = (records.len() as u64)
                    .checked_mul(u64::from(self.plan.maximum_route_frame_bytes))
                    .ok_or_else(|| corrupt("FP32/route page buffer bytes overflow"))?;
                let mut routes = Vec::new();
                routes
                    .try_reserve_exact(
                        usize::try_from(maximum_route_bytes)
                            .map_err(|_| corrupt("FP32/route page buffer exceeds usize"))?,
                    )
                    .map_err(|_| corrupt("FP32/route page buffer allocation failed"))?;
                for (ordinal, record) in records.iter().enumerate() {
                    let route = derive_point_route_record(
                        record,
                        page_summary,
                        ordinal,
                        self.plan.fp32.final_bytes,
                    )?;
                    route_encoder.push(&mut routes, &route)?;
                }
                let route_bytes = u32::try_from(routes.len())
                    .map_err(|_| corrupt("FP32/route block route bytes exceed u32"))?;
                let route_count = u32::try_from(records.len())
                    .map_err(|_| corrupt("FP32/route block count exceeds u32"))?;
                let block_bytes = u32::try_from(
                    super::FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES as usize
                        + page.len()
                        + routes.len(),
                )
                .map_err(|_| corrupt("FP32/route block bytes exceed u32"))?;
                let block = encode_composite_block_header(Fp32RouteCompositeBlockSummary {
                    block_ordinal: block_count,
                    block_bytes,
                    page_bytes: page_summary.page_bytes,
                    route_bytes,
                    route_count,
                    page_offset: page_summary.page_offset,
                    first_record_ordinal: page_summary.first_record_ordinal,
                    page_header_crc32: page_summary.header_crc32,
                    page_crc32: checksum::hash(page),
                    route_crc32: checksum::hash(&routes),
                })?;
                for bytes in [&block[..], page, &routes] {
                    output.write_all(bytes).map_err(stream_io)?;
                    blocks_hasher.update(bytes);
                    written = written
                        .checked_add(bytes.len() as u64)
                        .ok_or_else(|| corrupt("FP32/route written bytes overflow"))?;
                }
                fp32_hasher.update(page);
                block_count = block_count
                    .checked_add(1)
                    .ok_or_else(|| corrupt("FP32/route block count overflows"))?;
                Ok(())
            },
        )?;
        if stream.record_count != self.plan.fp32.shape.record_count
            || stream.page_count != self.plan.fp32.shape.page_count
            || stream.tenant_count != self.plan.fp32.shape.tenant_count
            || stream.nonempty_partition_count != self.plan.fp32.shape.nonempty_partition_count
            || stream.decoded_payload_bytes != self.plan.fp32.shape.decoded_payload_bytes
            || stream.page_region_bytes != self.plan.fp32.shape.page_region_bytes
            || stream.maximum_page_bytes != self.plan.fp32.shape.maximum_page_bytes
            || stream.maximum_records_per_page != self.plan.fp32.shape.maximum_records_per_page
            || stream.maximum_tenant_bytes != self.plan.fp32.shape.maximum_tenant_bytes
            || stream.maximum_resource_id_bytes != self.plan.fp32.shape.maximum_resource_id_bytes
            || stream.locality_layout_digest != self.plan.fp32.identity.locality_layout_digest
            || stream.pages_digest != self.plan.fp32.summary.pages_digest
            || block_count != self.plan.block_count
        {
            return Err(corrupt(
                "FP32/route composite replay disagrees with its frozen plan",
            ));
        }
        let route = route_encoder.finish()?;
        let summary = Fp32RouteCompositeSummary {
            composite_bytes: self.plan.composite_bytes,
            block_count,
            fp32_file_digest: *fp32_hasher.finalize().as_bytes(),
            pages_digest: stream.pages_digest,
            route,
            blocks_digest: *blocks_hasher.finalize().as_bytes(),
        };
        let footer = encode_composite_footer(&self.plan, summary)?;
        output.write_all(&footer).map_err(stream_io)?;
        written = written
            .checked_add(footer.len() as u64)
            .ok_or_else(|| corrupt("FP32/route final bytes overflow"))?;
        if written != self.plan.composite_bytes {
            return Err(corrupt(
                "FP32/route emitted bytes disagree with the frozen plan",
            ));
        }
        self.summary = Some(summary);
        Ok(())
    }
}

fn stream_io(error: std::io::Error) -> StableError {
    StableError::new("PAGED_VECTOR_FP32_ROUTE_COMPOSITE_IO", error.to_string())
}
