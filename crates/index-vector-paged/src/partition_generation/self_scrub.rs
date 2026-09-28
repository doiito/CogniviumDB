use std::collections::BTreeSet;

use cognivium_common::{Digest, Result};
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use cognivium_index_api::partitioning::VectorPartitionerRegistry;
use cognivium_index_api::quantization::VectorQuantizationSpec;
use cognivium_index_api::segmented_quantization::SegmentedVectorQuantizerRegistry;
use cognivium_index_api::{
    ArtifactManifestSeed, ArtifactRangeFile, ArtifactRangeSnapshot, scrub_range_artifact,
};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_types::ProviderId;

use crate::partition_data::{
    PARTITION_DATA_FILE_HEADER_BYTES, PARTITION_FP32_DATA_FILE_NAME,
    PARTITION_POINT_ROUTE_FILE_NAME, PARTITION_QUANTIZED_DATA_FILE_NAME, PartitionDataReadPlan,
    PartitionDataRepresentation,
};
use crate::partition_directory::{
    PARTITION_DIRECTORY_FILE_HEADER_BYTES, PartitionDirectoryIndex, PartitionDirectoryMetrics,
};
use crate::partition_model::PARTITION_MODEL_FILE_NAME;
use crate::partition_quantization_model::PARTITION_QUANTIZATION_MODEL_FILE_NAME;
use crate::point_route::{POINT_ROUTE_FILE_HEADER_BYTES, PointRouteIndex, PointRouteMetrics};

use super::scrub_model::verify_and_open_model_self_describing;
use super::scrub_quantization_model::verify_and_open_quantization_model_self_describing;
use super::scrub_route::PointRouteDataVerifier;
use super::{
    PARTITION_DIRECTORY_FILE_NAME, PairedPartitionRangeSource, PartitionedFullArtifactScrubReport,
    PartitionedFullScrubBudgets, corrupt, limit,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionedSelfScrubConfig {
    pub expected_manifest_seed: ArtifactManifestSeed,
    pub quantization_provider: ProviderId,
    pub quantization_spec: VectorQuantizationSpec,
    pub hash_buffer_bytes: u32,
    pub route_batch_records: u32,
    pub maximum_partition_model_file_bytes: u64,
    pub maximum_partition_model_resident_bytes: u64,
    pub maximum_quantization_model_file_bytes: u64,
    pub maximum_quantization_model_resident_bytes: u64,
}

impl PartitionedSelfScrubConfig {
    pub fn validate(&self) -> Result<()> {
        self.quantization_spec.validate()?;
        if !(4 * 1024..=4 * 1024 * 1024).contains(&self.hash_buffer_bytes)
            || !(1..=65_536).contains(&self.route_batch_records)
            || self.maximum_partition_model_file_bytes == 0
            || self.maximum_partition_model_resident_bytes == 0
            || self.maximum_quantization_model_file_bytes == 0
            || self.maximum_quantization_model_resident_bytes == 0
        {
            return Err(limit("self-described partition scrub config is invalid"));
        }
        Ok(())
    }

    pub fn memory(
        &self,
        artifact: &ArtifactRangeSnapshot,
        codecs: &PageCodecRuntime,
    ) -> Result<IndexMemoryEstimate> {
        self.validate()?;
        validate_snapshot(artifact, &self.expected_manifest_seed)?;
        let fp32 = PartitionDataReadPlan::open(
            file(artifact, PARTITION_FP32_DATA_FILE_NAME)?
                .source
                .clone(),
            codecs,
        )?;
        let quantized = PartitionDataReadPlan::open(
            file(artifact, PARTITION_QUANTIZED_DATA_FILE_NAME)?
                .source
                .clone(),
            codecs,
        )?;
        let directory = PartitionDirectoryIndex::open_self_describing(
            file(artifact, PARTITION_DIRECTORY_FILE_NAME)?
                .source
                .clone(),
            PartitionDirectoryMetrics::default(),
        )?;
        let route = PointRouteIndex::open_self_describing(
            file(artifact, PARTITION_POINT_ROUTE_FILE_NAME)?
                .source
                .clone(),
            PointRouteMetrics::default(),
        )?;
        let partition_open = checked_add(
            self.maximum_partition_model_file_bytes,
            self.maximum_partition_model_resident_bytes,
        )?;
        let quantization_open = checked_add(
            self.maximum_partition_model_resident_bytes,
            checked_add(
                self.maximum_quantization_model_file_bytes,
                self.maximum_quantization_model_resident_bytes,
            )?,
        )?;
        let data = checked_add(
            self.maximum_partition_model_resident_bytes,
            checked_add(
                checked_add(fp32.memory.peak_bytes, quantized.memory.peak_bytes)?,
                directory.structural_scrub_memory()?.peak_bytes,
            )?,
        )?;
        let route_owner = checked_add(
            128,
            checked_add(
                u64::from(fp32.summary.maximum_tenant_bytes),
                u64::from(fp32.summary.maximum_resource_id_bytes),
            )?,
        )?;
        let route_batch = checked_mul(u64::from(self.route_batch_records), route_owner)?;
        let route_stage = checked_add(
            route.structural_scrub_memory()?.peak_bytes,
            checked_add(route_batch, fp32.memory.peak_bytes)?,
        )?;
        IndexMemoryEstimate::new(
            u64::from(self.hash_buffer_bytes)
                .max(partition_open)
                .max(quantization_open)
                .max(data)
                .max(route_stage),
            0,
        )
    }
}

pub fn scrub_partitioned_full_artifact_self_describing(
    artifact: &ArtifactRangeSnapshot,
    config: &PartitionedSelfScrubConfig,
    registry: &VectorPartitionerRegistry,
    quantization_registry: &SegmentedVectorQuantizerRegistry,
    codecs: &PageCodecRuntime,
    budgets: PartitionedFullScrubBudgets<'_>,
) -> Result<PartitionedFullArtifactScrubReport> {
    config.validate()?;
    validate_snapshot(artifact, &config.expected_manifest_seed)?;
    let PartitionedFullScrubBudgets {
        artifact_hash,
        model: model_budget,
        quantization_model: quantization_model_budget,
        data: data_budget,
        assignment,
        directory: directory_budget,
        point_route: point_route_budget,
    } = budgets;
    let artifact_report =
        scrub_range_artifact(artifact, artifact_hash, config.hash_buffer_bytes as usize)?;

    let model_file = file(artifact, PARTITION_MODEL_FILE_NAME)?;
    let opened_model = verify_and_open_model_self_describing(
        model_file.source.as_ref(),
        registry,
        config.maximum_partition_model_file_bytes,
        config.maximum_partition_model_resident_bytes,
        model_budget,
    )?;
    let quantization_file = file(artifact, PARTITION_QUANTIZATION_MODEL_FILE_NAME)?;
    let opened_quantization = verify_and_open_quantization_model_self_describing(
        quantization_file.source.as_ref(),
        &config.quantization_provider,
        config.quantization_spec,
        quantization_registry,
        config.maximum_quantization_model_file_bytes,
        config.maximum_quantization_model_resident_bytes,
        quantization_model_budget,
    )?;

    let fp32_file = file(artifact, PARTITION_FP32_DATA_FILE_NAME)?;
    let quantized_file = file(artifact, PARTITION_QUANTIZED_DATA_FILE_NAME)?;
    let data_read_bytes = fp32_file
        .metadata
        .bytes
        .checked_add(quantized_file.metadata.bytes)
        .and_then(|value| value.checked_add((2 * PARTITION_DATA_FILE_HEADER_BYTES) as u64))
        .ok_or_else(|| limit("self-described partition data scrub bytes overflow"))?;
    data_budget.ensure_io(data_read_bytes)?;
    data_budget.consume_io(data_read_bytes)?;
    let fp32_plan = PartitionDataReadPlan::open(fp32_file.source.clone(), codecs)?;
    let quantized_plan = PartitionDataReadPlan::open(quantized_file.source.clone(), codecs)?;
    validate_data_bindings(
        &fp32_plan,
        &quantized_plan,
        &opened_model,
        &opened_quantization,
        model_file,
        quantization_file,
    )?;
    let quantization_model = opened_quantization.model.shape().clone();
    let quantization_model_checked_bytes = opened_quantization.checked_bytes;
    drop(opened_quantization.model);
    let mut paired = PairedPartitionRangeSource::open_read_plans(
        fp32_file.source.clone(),
        fp32_plan.clone(),
        quantized_file.source.clone(),
        quantized_plan.clone(),
        codecs.clone(),
    )?;

    directory_budget.consume_io(PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64)?;
    let directory_file = file(artifact, PARTITION_DIRECTORY_FILE_NAME)?;
    let directory = PartitionDirectoryIndex::open_self_describing(
        directory_file.source.clone(),
        PartitionDirectoryMetrics::default(),
    )?;
    validate_directory_binding(&directory, &fp32_plan, &quantized_plan)?;
    let mut checked_assignments = 0_u64;
    let mut assignment_visitor = |record: &crate::partition_data::PartitionDataRecord| {
        let vector = record.fp32_vector(fp32_plan.identity.page)?;
        let actual = opened_model.model.assign(&vector, assignment)?;
        if actual.partition_ordinal != record.key.partition_ordinal
            || actual.locality_key != record.key.locality_key
        {
            return Err(corrupt(
                "partition model assignment disagrees with the FP32 locality record",
            ));
        }
        checked_assignments = checked_assignments
            .checked_add(1)
            .ok_or_else(|| limit("partition assignment scrub count overflows"))?;
        Ok(())
    };
    let directory_report = directory.scrub_structural(directory_budget, |record, _| {
        let data_record = paired
            .next_record_with(&mut assignment_visitor)?
            .ok_or_else(|| corrupt("partition directory has an extra range"))?;
        if &data_record != record {
            return Err(corrupt(
                "partition directory range disagrees with the two data files",
            ));
        }
        Ok(())
    })?;
    if paired.next_record_with(&mut assignment_visitor)?.is_some() {
        return Err(corrupt("partition directory omits a data range"));
    }
    let data_report = paired.verification()?;
    if checked_assignments != data_report.record_count
        || directory_report.entry_count != data_report.partition_count
        || directory_report.total_record_count != data_report.record_count
    {
        return Err(corrupt(
            "partition directory, assignment, and data totals disagree",
        ));
    }
    let model_summary = opened_model.summary.clone();
    let model_checked_bytes = opened_model.checked_bytes;
    drop(opened_model.model);

    point_route_budget.consume_io(POINT_ROUTE_FILE_HEADER_BYTES as u64)?;
    let route_file = file(artifact, PARTITION_POINT_ROUTE_FILE_NAME)?;
    let route = PointRouteIndex::open_self_describing(
        route_file.source.clone(),
        PointRouteMetrics::default(),
    )?;
    validate_route_binding(&route, &fp32_plan)?;
    point_route_budget.consume_io(PARTITION_DATA_FILE_HEADER_BYTES as u64)?;
    let mut route_data = PointRouteDataVerifier::new_self_describing(
        fp32_file.source.clone(),
        codecs.clone(),
        config.route_batch_records as usize,
    )?;
    let point_route_report = route.scrub_structural(point_route_budget, |record, budget| {
        route_data.push(record, budget)
    })?;
    let route_data_report = route_data.finish(point_route_budget)?;
    if point_route_report.entry_count != data_report.record_count
        || route_data_report.checked_routes != data_report.record_count
    {
        return Err(corrupt(
            "point-route and FP32 authority record totals disagree",
        ));
    }

    let checked_bytes = [
        artifact_report.checked_bytes,
        model_checked_bytes,
        quantization_model_checked_bytes,
        data_read_bytes,
        directory_report.checked_bytes,
        point_route_report.checked_bytes,
        route_data_report.fp32_page_bytes,
    ]
    .into_iter()
    .try_fold(0_u64, |total, bytes| {
        total
            .checked_add(bytes)
            .ok_or_else(|| limit("self-described full scrub checked bytes overflow"))
    })?;
    Ok(PartitionedFullArtifactScrubReport {
        full_artifact: true,
        artifact: artifact_report,
        model: model_summary,
        quantization_model,
        data: data_report,
        directory: directory_report,
        point_route: point_route_report,
        route_data: route_data_report,
        checked_assignments,
        checked_bytes,
    })
}

fn validate_data_bindings(
    fp32: &PartitionDataReadPlan,
    quantized: &PartitionDataReadPlan,
    model: &super::scrub_model::OpenedScrubModel,
    quantization: &super::scrub_quantization_model::OpenedScrubQuantizationModel,
    model_file: &ArtifactRangeFile,
    quantization_file: &ArtifactRangeFile,
) -> Result<()> {
    let partition_digest = model.summary.file_digest;
    let quantization_digest = digest_bytes(&quantization_file.metadata.digest)?;
    let code_shape = quantization
        .model
        .fixed_width_codes()
        .ok_or_else(|| corrupt("quantization model lost its fixed-width code port"))?
        .code_shape()?
        .validate(quantization.model.spec())?;
    let code_model_digest = digest_bytes(&code_shape.model_digest)?;
    if model_file.metadata.digest != Digest::from_blake3_bytes(partition_digest)
        || fp32.identity.page.representation != PartitionDataRepresentation::Fp32Authority
        || quantized.identity.page.representation != PartitionDataRepresentation::QuantizedCandidate
        || fp32.identity.page.dimension != model.model.spec().dimension
        || fp32.identity.page.dimension != quantization.model.spec().dimension
        || model.model.spec().metric != quantization.model.spec().metric
        || fp32.identity.page.partition_count != model.model.spec().partition_count
        || fp32.identity.page.dimension != quantized.identity.page.dimension
        || fp32.identity.page.partition_count != quantized.identity.page.partition_count
        || quantized.identity.page.representation_bytes != code_shape.code_bytes_per_vector
        || fp32.identity.partition_model_digest != partition_digest
        || quantized.identity.partition_model_digest != partition_digest
        || quantized.identity.representation_model_digest != quantization_digest
        || code_model_digest != quantization_digest
        || fp32.identity.locality_layout_digest != quantized.identity.locality_layout_digest
        || fp32.summary.record_count != quantized.summary.record_count
        || fp32.summary.tenant_count != quantized.summary.tenant_count
        || fp32.summary.nonempty_partition_count != quantized.summary.nonempty_partition_count
    {
        return Err(corrupt(
            "self-described partition data and model bindings disagree",
        ));
    }
    Ok(())
}

fn validate_directory_binding(
    directory: &PartitionDirectoryIndex,
    fp32: &PartitionDataReadPlan,
    quantized: &PartitionDataReadPlan,
) -> Result<()> {
    let identity = directory.identity();
    let summary = directory.summary();
    if identity.partition_count != fp32.identity.page.partition_count
        || identity.fp32_data_file_bytes != fp32.final_bytes
        || identity.quant_data_file_bytes != quantized.final_bytes
        || identity.partition_model_digest != fp32.identity.partition_model_digest
        || identity.quantization_model_digest != quantized.identity.representation_model_digest
        || identity.locality_layout_digest != fp32.identity.locality_layout_digest
        || summary.total_record_count != fp32.summary.record_count
        || summary.tenant_count != fp32.summary.tenant_count
        || summary.entry_count != fp32.summary.nonempty_partition_count
    {
        return Err(corrupt(
            "self-described partition directory binding disagrees",
        ));
    }
    Ok(())
}

fn validate_route_binding(route: &PointRouteIndex, fp32: &PartitionDataReadPlan) -> Result<()> {
    let identity = route.identity();
    if identity.fp32_data_file_bytes != fp32.final_bytes
        || identity.partition_model_digest != fp32.identity.partition_model_digest
        || identity.locality_layout_digest != fp32.identity.locality_layout_digest
        || route.summary().entry_count != fp32.summary.record_count
    {
        return Err(corrupt("self-described point-route binding disagrees"));
    }
    Ok(())
}

fn validate_snapshot(
    artifact: &ArtifactRangeSnapshot,
    expected_seed: &ArtifactManifestSeed,
) -> Result<()> {
    let names = BTreeSet::from([
        PARTITION_MODEL_FILE_NAME,
        PARTITION_QUANTIZATION_MODEL_FILE_NAME,
        PARTITION_FP32_DATA_FILE_NAME,
        PARTITION_QUANTIZED_DATA_FILE_NAME,
        PARTITION_POINT_ROUTE_FILE_NAME,
        PARTITION_DIRECTORY_FILE_NAME,
    ]);
    if &artifact.manifest.body.seed != expected_seed
        || artifact
            .files
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            != names
        || artifact
            .manifest
            .body
            .files
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            != names
    {
        return Err(corrupt(
            "self-described partition artifact Manifest or file set is invalid",
        ));
    }
    for entry in artifact.files.values() {
        if entry.source.len() != entry.metadata.bytes {
            return Err(corrupt(
                "self-described partition artifact source length changed",
            ));
        }
    }
    Ok(())
}

fn digest_bytes(digest: &Digest) -> Result<[u8; 32]> {
    if digest.algorithm != "blake3" || digest.value.len() != 64 {
        return Err(corrupt("partition artifact digest is not canonical BLAKE3"));
    }
    blake3::Hash::from_hex(&digest.value)
        .map(|value| *value.as_bytes())
        .map_err(|_| corrupt("partition artifact digest cannot be decoded"))
}

fn file<'a>(artifact: &'a ArtifactRangeSnapshot, name: &str) -> Result<&'a ArtifactRangeFile> {
    artifact
        .files
        .get(name)
        .ok_or_else(|| corrupt(format!("partitioned artifact is missing {name}")))
}
