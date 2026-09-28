//! Bounded format 1.3 base-query kernel. Engine/overlay integration remains a
//! separate lifecycle concern; this module owns only immutable six-file data.

mod candidate;
mod overlay;
mod rerank;

use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::ArtifactByteSource;
use cognivium_index_api::VectorMetricSpec;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use cognivium_index_api::partitioning::{VectorPartitionModel, VectorPartitionProbe};
use cognivium_index_api::segmented_quantization::SegmentedVectorQuantizationModel;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_types::{ResourceId, ScoredId, TenantId};

use crate::partition_data::{
    PartitionDataBuildPlan, PartitionDataExtentReader, PartitionDataQueryExtent,
    PartitionDataReadPlan, PartitionDataRepresentation,
};
use crate::partition_directory::{PartitionDirectoryIndex, PartitionDirectoryKey, PartitionRange};
use crate::point_route::{PointRouteIndex, PointRouteKey};

const CANDIDATE_OWNER_BYTES: u64 = 192;

pub use overlay::PartitionOverlayChange;

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionBaseQueryResult {
    pub values: Vec<ScoredId>,
    pub probed_partitions: u32,
    pub located_partitions: u32,
    pub scanned_quantized_records: u64,
    pub scanned_quantized_pages: usize,
    pub scanned_quantized_extents: usize,
    pub scanned_quantized_bytes: u64,
    pub approximate_candidates: u32,
    pub fp32_page_reads: u32,
    pub fp32_page_bytes: u64,
}

#[derive(Debug)]
pub struct PartitionBaseQueryKernel {
    partition_model: Box<dyn VectorPartitionModel>,
    quantization_model: Box<dyn SegmentedVectorQuantizationModel>,
    directory: PartitionDirectoryIndex,
    quantized: PartitionDataExtentReader,
    point_route: PointRouteIndex,
    fp32_source: Arc<dyn ArtifactByteSource>,
    fp32_plan: PartitionDataReadPlan,
    codecs: PageCodecRuntime,
    metric: VectorMetricSpec,
}

impl PartitionBaseQueryKernel {
    pub(crate) fn partition_model_resident_bytes(&self) -> Result<u64> {
        self.partition_model.resident_memory_bytes()
    }

    pub(crate) fn quantization_model_resident_bytes(&self) -> Result<u64> {
        self.quantization_model.resident_memory_bytes()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        partition_model: Box<dyn VectorPartitionModel>,
        quantization_model: Box<dyn SegmentedVectorQuantizationModel>,
        directory: PartitionDirectoryIndex,
        quantized: PartitionDataExtentReader,
        point_route: PointRouteIndex,
        fp32_source: Arc<dyn ArtifactByteSource>,
        fp32_plan: PartitionDataBuildPlan,
        codecs: PageCodecRuntime,
        metric: VectorMetricSpec,
    ) -> Result<Self> {
        fp32_plan.validate_with_runtime(&codecs)?;
        let partition_model_file_digest = fp32_plan.identity.partition_model_digest;
        let read_plan = PartitionDataReadPlan::open(fp32_source.clone(), &codecs)?;
        if read_plan.identity != fp32_plan.identity || read_plan.summary != fp32_plan.summary {
            return Err(contract(
                "partition query FP32 read plan disagrees with its build plan",
            ));
        }
        Self::from_read_plan(
            partition_model,
            partition_model_file_digest,
            quantization_model,
            directory,
            quantized,
            point_route,
            fp32_source,
            read_plan,
            codecs,
            metric,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open_self_describing(
        partition_model: Box<dyn VectorPartitionModel>,
        partition_model_file_digest: [u8; 32],
        quantization_model: Box<dyn SegmentedVectorQuantizationModel>,
        directory: PartitionDirectoryIndex,
        quantized: PartitionDataExtentReader,
        point_route: PointRouteIndex,
        fp32_source: Arc<dyn ArtifactByteSource>,
        codecs: PageCodecRuntime,
        metric: VectorMetricSpec,
    ) -> Result<Self> {
        let fp32_plan = PartitionDataReadPlan::open(fp32_source.clone(), &codecs)?;
        Self::from_read_plan(
            partition_model,
            partition_model_file_digest,
            quantization_model,
            directory,
            quantized,
            point_route,
            fp32_source,
            fp32_plan,
            codecs,
            metric,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn from_read_plan(
        partition_model: Box<dyn VectorPartitionModel>,
        partition_model_file_digest: [u8; 32],
        quantization_model: Box<dyn SegmentedVectorQuantizationModel>,
        directory: PartitionDirectoryIndex,
        quantized: PartitionDataExtentReader,
        point_route: PointRouteIndex,
        fp32_source: Arc<dyn ArtifactByteSource>,
        fp32_plan: PartitionDataReadPlan,
        codecs: PageCodecRuntime,
        metric: VectorMetricSpec,
    ) -> Result<Self> {
        partition_model.verify()?;
        quantization_model.verify()?;
        let fixed = quantization_model.fixed_width_codes().ok_or_else(|| {
            contract("partition query quantization model has no fixed-width code port")
        })?;
        let fixed_shape = fixed.code_shape()?.validate(quantization_model.spec())?;
        let quantized_plan = quantized.plan();
        let quantized_model_digest = digest_bytes(&fixed_shape.model_digest)?;
        let directory_identity = directory.identity();
        let point_route_identity = point_route.identity();
        if partition_model.spec().dimension != quantization_model.spec().dimension
            || partition_model.spec().metric != quantization_model.spec().metric
            || partition_model.spec().dimension != fp32_plan.identity.page.dimension
            || metric.metric != partition_model.spec().metric
            || fp32_plan.identity.page.representation != PartitionDataRepresentation::Fp32Authority
            || quantized_plan.identity.page.representation
                != PartitionDataRepresentation::QuantizedCandidate
            || quantized_plan.identity.page.dimension != fp32_plan.identity.page.dimension
            || quantized_plan.identity.page.partition_count
                != fp32_plan.identity.page.partition_count
            || quantized_plan.identity.page.representation_bytes
                != fixed_shape.code_bytes_per_vector
            || quantized_plan.identity.representation_model_digest != quantized_model_digest
            || quantized_plan.identity.partition_model_digest
                != fp32_plan.identity.partition_model_digest
            || quantized_plan.identity.locality_layout_digest
                != fp32_plan.identity.locality_layout_digest
            || fp32_source.len() != fp32_plan.final_bytes
            || fp32_plan.identity.partition_model_digest != partition_model_file_digest
            || directory_identity.partition_count != fp32_plan.identity.page.partition_count
            || directory_identity.fp32_data_file_bytes != fp32_plan.final_bytes
            || directory_identity.quant_data_file_bytes != quantized_plan.final_bytes
            || directory_identity.partition_model_digest != partition_model_file_digest
            || directory_identity.quantization_model_digest != quantized_model_digest
            || directory_identity.locality_layout_digest
                != fp32_plan.identity.locality_layout_digest
            || point_route_identity.fp32_data_file_bytes != fp32_plan.final_bytes
            || point_route_identity.partition_model_digest != partition_model_file_digest
            || point_route_identity.locality_layout_digest
                != fp32_plan.identity.locality_layout_digest
        {
            return Err(contract("partition query component identities disagree"));
        }
        Ok(Self {
            partition_model,
            quantization_model,
            directory,
            quantized,
            point_route,
            fp32_source,
            fp32_plan,
            codecs,
            metric,
        })
    }

    pub fn memory(&self, nprobe: u32, candidate_limit: usize) -> Result<IndexMemoryEstimate> {
        if nprobe == 0 || nprobe > self.partition_model.spec().partition_count {
            return Err(contract("partition query nprobe is invalid"));
        }
        let directory = self.directory.batch_memory(nprobe as usize)?;
        let route = self.point_route.batch_memory(candidate_limit)?;
        let candidate_owners = checked_mul(candidate_limit as u64, CANDIDATE_OWNER_BYTES)?;
        let partition_query = self.partition_model.prepare_query_memory()?.validate()?;
        let quantization_query = self.quantization_model.prepare_query_memory()?.validate()?;
        let peak = checked_add(
            checked_add(directory.peak_bytes, route.peak_bytes)?,
            checked_add(
                checked_add(
                    self.quantized.scan_memory()?.peak_bytes,
                    self.fp32_plan.memory.peak_bytes,
                )?,
                checked_add(
                    candidate_owners,
                    checked_add(partition_query.peak_bytes, quantization_query.peak_bytes)?,
                )?,
            )?,
        )?;
        IndexMemoryEstimate::new(peak, 0)
    }

    pub fn memory_with_overlay(
        &self,
        nprobe: u32,
        candidate_limit: usize,
        overlay_change_count: usize,
        result_limit: usize,
    ) -> Result<IndexMemoryEstimate> {
        let required_depth = result_limit
            .checked_add(overlay_change_count)
            .ok_or_else(|| limit("partition overlay result depth overflows"))?;
        if result_limit == 0 || required_depth > candidate_limit {
            return Err(limit(
                "partition candidate limit cannot guarantee overlay replacement depth",
            ));
        }
        let base = self.memory(nprobe, candidate_limit)?;
        let overlay = overlay::memory(overlay_change_count, result_limit)?;
        IndexMemoryEstimate::new(checked_add(base.peak_bytes, overlay.peak_bytes)?, 0)
    }

    pub(crate) fn rerank_memory(&self, candidate_count: usize) -> Result<IndexMemoryEstimate> {
        let route = self.point_route.batch_memory(candidate_count)?;
        let owners = checked_mul(candidate_count as u64, CANDIDATE_OWNER_BYTES)?;
        IndexMemoryEstimate::new(
            checked_add(
                checked_add(route.peak_bytes, self.fp32_plan.memory.peak_bytes)?,
                owners,
            )?,
            0,
        )
    }

    pub(crate) fn rerank_candidates(
        &self,
        tenant: &TenantId,
        query: &[f32],
        candidates: &[ResourceId],
        result_limit: usize,
        budget: &mut ResourceBudget,
    ) -> Result<PartitionBaseQueryResult> {
        if query.len() != self.fp32_plan.identity.page.dimension as usize
            || result_limit == 0
            || result_limit > candidates.len()
        {
            return Err(contract("partition rerank shape or limit is invalid"));
        }
        self.rerank_memory(candidates.len())?;
        let approximate = candidates
            .iter()
            .cloned()
            .map(|id| ScoredId { id, score: 0.0 })
            .collect::<Vec<_>>();
        let reranked = rerank::rerank(
            self.fp32_source.clone(),
            &self.fp32_plan,
            &self.codecs,
            &self.point_route,
            self.metric,
            tenant,
            query,
            &approximate,
            result_limit,
            budget,
        )?;
        Ok(PartitionBaseQueryResult {
            values: reranked.values,
            probed_partitions: 0,
            located_partitions: 0,
            scanned_quantized_records: 0,
            scanned_quantized_pages: 0,
            scanned_quantized_extents: 0,
            scanned_quantized_bytes: 0,
            approximate_candidates: u32::try_from(candidates.len())
                .map_err(|_| limit("partition rerank candidate count exceeds u32"))?,
            fp32_page_reads: reranked.page_reads,
            fp32_page_bytes: reranked.page_bytes,
        })
    }

    pub fn search(
        &self,
        tenant: &TenantId,
        query: &[f32],
        nprobe: u32,
        candidate_limit: usize,
        result_limit: usize,
        budget: &mut ResourceBudget,
    ) -> Result<PartitionBaseQueryResult> {
        if query.len() != self.partition_model.spec().dimension as usize
            || nprobe == 0
            || nprobe > self.partition_model.spec().partition_count
            || result_limit == 0
            || candidate_limit < result_limit
        {
            return Err(contract("partition query shape or limits are invalid"));
        }
        self.memory(nprobe, candidate_limit)?;
        let partition_query = self.partition_model.prepare_query(query, budget)?;
        let probes = self
            .partition_model
            .probe(&partition_query, nprobe, budget)?;
        validate_probes(&probes, nprobe, self.partition_model.spec().partition_count)?;
        let mut keys = probes
            .iter()
            .map(|probe| PartitionDirectoryKey::new(tenant.clone(), probe.partition_ordinal))
            .collect::<Vec<_>>();
        keys.sort_unstable();
        let ranges = self.directory.locate(&keys, budget)?;
        let mut selected = keys
            .into_iter()
            .zip(ranges)
            .filter_map(|(key, range)| range.map(|range| (key, range)))
            .collect::<Vec<_>>();
        selected.sort_unstable_by_key(|(_, range)| range.quant_offset);

        let quantized_query = self.quantization_model.prepare_query(query, budget)?;
        let candidate_scan = candidate::scan(
            &self.quantized,
            self.quantization_model.as_ref(),
            &quantized_query,
            tenant,
            &selected,
            candidate_limit,
            budget,
        )?;
        let reranked = rerank::rerank(
            self.fp32_source.clone(),
            &self.fp32_plan,
            &self.codecs,
            &self.point_route,
            self.metric,
            tenant,
            query,
            &candidate_scan.values,
            result_limit,
            budget,
        )?;
        Ok(PartitionBaseQueryResult {
            values: reranked.values,
            probed_partitions: probes.len() as u32,
            located_partitions: selected.len() as u32,
            scanned_quantized_records: candidate_scan.scanned_records,
            scanned_quantized_pages: candidate_scan.scanned_pages,
            scanned_quantized_extents: candidate_scan.scanned_extents,
            scanned_quantized_bytes: candidate_scan.scanned_bytes,
            approximate_candidates: candidate_scan.values.len() as u32,
            fp32_page_reads: reranked.page_reads,
            fp32_page_bytes: reranked.page_bytes,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn search_with_overlay(
        &self,
        tenant: &TenantId,
        query: &[f32],
        nprobe: u32,
        candidate_limit: usize,
        result_limit: usize,
        changes: &[PartitionOverlayChange<'_>],
        budget: &mut ResourceBudget,
    ) -> Result<PartitionBaseQueryResult> {
        let prepared = overlay::prepare(changes)?;
        self.memory_with_overlay(nprobe, candidate_limit, prepared.len(), result_limit)?;
        budget.consume_candidates(prepared.len())?;
        let base_result_limit = result_limit
            .checked_add(prepared.len())
            .ok_or_else(|| limit("partition overlay result depth overflows"))?;
        let base = self.search(
            tenant,
            query,
            nprobe,
            candidate_limit,
            base_result_limit,
            budget,
        )?;
        overlay::merge(self.metric, query, base, &prepared, result_limit)
    }
}

fn validate_probes(
    probes: &[VectorPartitionProbe],
    nprobe: u32,
    partition_count: u32,
) -> Result<()> {
    if probes.len() != nprobe as usize
        || probes.iter().any(|probe| {
            probe.partition_ordinal >= partition_count || !probe.coarse_distance.is_finite()
        })
        || probes
            .windows(2)
            .any(|pair| pair[0].coarse_distance > pair[1].coarse_distance)
        || probes
            .iter()
            .map(|probe| probe.partition_ordinal)
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != probes.len()
    {
        return Err(corrupt("partition probe result is invalid"));
    }
    Ok(())
}

fn quantized_extent(range: PartitionRange) -> PartitionDataQueryExtent {
    PartitionDataQueryExtent {
        record_count: range.record_count,
        data_offset: range.quant_offset,
        data_bytes: range.quant_bytes,
        page_count: range.quant_page_count,
        first_page_crc32: range.quant_first_page_crc32,
    }
}

fn candidate_key(tenant: &TenantId, id: ResourceId) -> PointRouteKey {
    PointRouteKey::new(tenant.clone(), id)
}

fn digest_bytes(digest: &cognivium_common::Digest) -> Result<[u8; 32]> {
    if digest.algorithm != "blake3" || digest.value.len() != 64 {
        return Err(corrupt(
            "partition query model digest is not canonical BLAKE3",
        ));
    }
    blake3::Hash::from_hex(&digest.value)
        .map(|hash| *hash.as_bytes())
        .map_err(|_| corrupt("partition query model digest cannot be decoded"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_QUERY_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_QUERY_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_QUERY_LIMIT", message)
}
