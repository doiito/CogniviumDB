use std::collections::BTreeSet;

use cognivium_common::{ResourceBudget, Result};
use cognivium_index_api::partitioning::VectorPartitionerRegistry;
use cognivium_index_api::segmented_quantization::{
    SegmentedQuantizationModelShape, SegmentedVectorQuantizerRegistry,
};
use cognivium_index_api::{
    ArtifactFile, ArtifactRangeFile, ArtifactRangeSnapshot, ArtifactScrubReport,
    scrub_range_artifact,
};
use cognivium_page_codec::PageCodecRuntime;

use crate::partition_data::{
    PARTITION_FP32_DATA_FILE_NAME, PARTITION_POINT_ROUTE_FILE_NAME,
    PARTITION_QUANTIZED_DATA_FILE_NAME,
};
use crate::partition_directory::{
    PARTITION_DIRECTORY_FILE_HEADER_BYTES, PartitionDirectoryIndex, PartitionDirectoryMetrics,
    PartitionDirectoryStructuralScrubReport,
};
use crate::partition_model::{PARTITION_MODEL_FILE_NAME, PartitionModelFileSummary};
use crate::partition_quantization_model::PARTITION_QUANTIZATION_MODEL_FILE_NAME;
use crate::point_route::{
    POINT_ROUTE_FILE_HEADER_BYTES, PointRouteIndex, PointRouteMetrics,
    PointRouteStructuralScrubReport,
};

use super::scrub_model::verify_and_open_model;
use super::scrub_quantization_model::verify_and_open_quantization_model;
use super::scrub_route::{PointRouteDataScrubReport, PointRouteDataVerifier};
use super::{
    PARTITION_DIRECTORY_FILE_NAME, PairedPartitionRangeSource, PairedPartitionRangeVerification,
    PartitionedFullScrubPlan, corrupt, limit,
};

#[derive(Debug)]
pub struct PartitionedFullScrubBudgets<'a> {
    pub artifact_hash: &'a mut ResourceBudget,
    pub model: &'a mut ResourceBudget,
    pub quantization_model: &'a mut ResourceBudget,
    pub data: &'a mut ResourceBudget,
    pub assignment: &'a mut ResourceBudget,
    pub directory: &'a mut ResourceBudget,
    pub point_route: &'a mut ResourceBudget,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionedFullArtifactScrubReport {
    pub full_artifact: bool,
    pub artifact: ArtifactScrubReport,
    pub model: PartitionModelFileSummary,
    pub quantization_model: SegmentedQuantizationModelShape,
    pub data: PairedPartitionRangeVerification,
    pub directory: PartitionDirectoryStructuralScrubReport,
    pub point_route: PointRouteStructuralScrubReport,
    pub route_data: PointRouteDataScrubReport,
    pub checked_assignments: u64,
    pub checked_bytes: u64,
}

pub fn scrub_partitioned_full_artifact(
    artifact: &ArtifactRangeSnapshot,
    plan: &PartitionedFullScrubPlan,
    registry: &VectorPartitionerRegistry,
    quantization_registry: &SegmentedVectorQuantizerRegistry,
    codecs: &PageCodecRuntime,
    budgets: PartitionedFullScrubBudgets<'_>,
) -> Result<PartitionedFullArtifactScrubReport> {
    plan.validate_with_runtime(codecs)?;
    validate_snapshot(artifact, plan)?;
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
        scrub_range_artifact(artifact, artifact_hash, plan.hash_buffer_bytes as usize)?;

    let model_file = file(artifact, PARTITION_MODEL_FILE_NAME)?;
    let opened_model = verify_and_open_model(
        model_file.source.as_ref(),
        &plan.generation.model,
        registry,
        plan.maximum_model_resident_bytes,
        model_budget,
    )?;
    let quantization_model_file = file(artifact, PARTITION_QUANTIZATION_MODEL_FILE_NAME)?;
    let opened_quantization_model = verify_and_open_quantization_model(
        quantization_model_file.source.as_ref(),
        &plan.generation.quantization_model,
        quantization_registry,
        quantization_model_budget,
    )?;

    data_budget.ensure_io(plan.data_read_bytes)?;
    data_budget.consume_io(plan.data_read_bytes)?;
    let fp32_file = file(artifact, PARTITION_FP32_DATA_FILE_NAME)?;
    let quantized_file = file(artifact, PARTITION_QUANTIZED_DATA_FILE_NAME)?;
    let mut paired = PairedPartitionRangeSource::open(
        fp32_file.source.clone(),
        plan.generation.fp32_route.composite.fp32.clone(),
        quantized_file.source.clone(),
        plan.generation.quantized.clone(),
        codecs.clone(),
    )?;
    let mut checked_assignments = 0_u64;
    let (directory_report, data_report) = {
        let mut assignment_visitor = |record: &crate::partition_data::PartitionDataRecord| {
            let vector =
                record.fp32_vector(plan.generation.fp32_route.composite.fp32.config.page)?;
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

        directory_budget.consume_io(PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64)?;
        let directory_file = file(artifact, PARTITION_DIRECTORY_FILE_NAME)?;
        let directory_index = PartitionDirectoryIndex::open(
            directory_file.source.clone(),
            plan.generation.directory.maximum_node_bytes as usize,
            plan.generation.directory_identity,
            PartitionDirectoryMetrics::default(),
        )?;
        validate_directory_summary(directory_index.summary(), plan)?;
        let directory_report =
            directory_index.scrub_structural(directory_budget, |directory_record, _| {
                let data_record = paired
                    .next_record_with(&mut assignment_visitor)?
                    .ok_or_else(|| corrupt("partition directory has an extra range"))?;
                if &data_record != directory_record {
                    return Err(corrupt(
                        "partition directory range disagrees with the two data files",
                    ));
                }
                Ok(())
            })?;
        if paired.next_record_with(&mut assignment_visitor)?.is_some() {
            return Err(corrupt("partition directory omits a data range"));
        }
        (directory_report, paired.verification()?)
    };
    if checked_assignments != data_report.record_count
        || directory_report.entry_count != data_report.partition_count
        || directory_report.total_record_count != data_report.record_count
    {
        return Err(corrupt(
            "partition directory, assignment, and data totals disagree",
        ));
    }
    let model_checked_bytes = opened_model.checked_bytes;
    let quantization_model_shape = opened_quantization_model.model.shape().clone();
    let quantization_model_checked_bytes = opened_quantization_model.checked_bytes;
    drop(opened_model.model);
    drop(opened_quantization_model.model);

    point_route_budget.consume_io(POINT_ROUTE_FILE_HEADER_BYTES as u64)?;
    let route_file = file(artifact, PARTITION_POINT_ROUTE_FILE_NAME)?;
    let route_index = PointRouteIndex::open(
        route_file.source.clone(),
        plan.generation
            .fp32_route
            .point_route
            .tree
            .maximum_node_bytes as usize,
        plan.generation.fp32_route.composite.point_route_identity,
        PointRouteMetrics::default(),
    )?;
    validate_route_summary(route_index.summary(), plan)?;
    let mut route_data = PointRouteDataVerifier::new(
        fp32_file.source.clone(),
        plan.generation.fp32_route.composite.fp32.clone(),
        codecs.clone(),
        plan.route_batch_records as usize,
    )?;
    let point_route_report = route_index
        .scrub_structural(point_route_budget, |record, budget| {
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
        plan.data_read_bytes,
        directory_report.checked_bytes,
        point_route_report.checked_bytes,
        route_data_report.fp32_page_bytes,
    ]
    .into_iter()
    .try_fold(0_u64, |total, bytes| {
        total
            .checked_add(bytes)
            .ok_or_else(|| limit("partitioned full scrub checked bytes overflow"))
    })?;
    Ok(PartitionedFullArtifactScrubReport {
        full_artifact: true,
        artifact: artifact_report,
        model: plan.generation.model.summary.clone(),
        quantization_model: quantization_model_shape,
        data: data_report,
        directory: directory_report,
        point_route: point_route_report,
        route_data: route_data_report,
        checked_assignments,
        checked_bytes,
    })
}

fn validate_snapshot(
    artifact: &ArtifactRangeSnapshot,
    plan: &PartitionedFullScrubPlan,
) -> Result<()> {
    let expected_names = BTreeSet::from([
        PARTITION_MODEL_FILE_NAME,
        PARTITION_QUANTIZATION_MODEL_FILE_NAME,
        PARTITION_FP32_DATA_FILE_NAME,
        PARTITION_QUANTIZED_DATA_FILE_NAME,
        PARTITION_POINT_ROUTE_FILE_NAME,
        PARTITION_DIRECTORY_FILE_NAME,
    ]);
    if artifact.manifest.body.seed != plan.expected_manifest_seed
        || artifact
            .files
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            != expected_names
        || artifact
            .manifest
            .body
            .files
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            != expected_names
    {
        return Err(corrupt(
            "partitioned artifact Manifest identity or six-file set is invalid",
        ));
    }
    let expected_model = ArtifactFile {
        bytes: plan.generation.model.summary.file_bytes,
        digest: cognivium_common::Digest::from_blake3_bytes(
            plan.generation.model.summary.file_digest,
        ),
    };
    let expected_quantization_model = plan.generation.quantization_model.file.clone();
    if file(artifact, PARTITION_MODEL_FILE_NAME)?.metadata != expected_model
        || file(artifact, PARTITION_QUANTIZATION_MODEL_FILE_NAME)?.metadata
            != expected_quantization_model
        || file(artifact, PARTITION_FP32_DATA_FILE_NAME)?
            .metadata
            .bytes
            != plan.generation.fp32_route.composite.fp32.final_bytes
        || file(artifact, PARTITION_QUANTIZED_DATA_FILE_NAME)?
            .metadata
            .bytes
            != plan.generation.quantized.final_bytes
        || file(artifact, PARTITION_POINT_ROUTE_FILE_NAME)?
            .metadata
            .bytes
            > plan
                .generation
                .fp32_route
                .point_route
                .tree
                .final_bytes_upper_bound
        || file(artifact, PARTITION_DIRECTORY_FILE_NAME)?
            .metadata
            .bytes
            > plan.generation.directory.final_bytes_upper_bound
    {
        return Err(corrupt(
            "partitioned artifact file metadata exceeds its frozen plan",
        ));
    }
    Ok(())
}

fn validate_directory_summary(
    summary: crate::partition_directory::PartitionDirectoryFileSummary,
    plan: &PartitionedFullScrubPlan,
) -> Result<()> {
    let expected = plan.generation.directory.shape;
    if summary.entry_count != expected.entry_count
        || summary.tenant_count != expected.tenant_count
        || summary.total_record_count != expected.total_record_count
        || summary.node_count > plan.generation.directory.node_count_upper_bound
        || summary.leaf_count > plan.generation.directory.leaf_count_upper_bound
        || summary.maximum_height > plan.generation.directory.maximum_height
        || summary.file_bytes > plan.generation.directory.final_bytes_upper_bound
    {
        return Err(corrupt(
            "partition directory header disagrees with its frozen plan",
        ));
    }
    Ok(())
}

fn validate_route_summary(
    summary: crate::point_route::PointRouteFileSummary,
    plan: &PartitionedFullScrubPlan,
) -> Result<()> {
    let expected = plan.generation.fp32_route.point_route.tree;
    if summary.entry_count != expected.shape.record_count
        || summary.node_count > expected.node_count_upper_bound
        || summary.leaf_count > expected.leaf_count_upper_bound
        || summary.maximum_height > expected.maximum_height
        || summary.file_bytes > expected.final_bytes_upper_bound
    {
        return Err(corrupt("point-route header disagrees with its frozen plan"));
    }
    Ok(())
}

fn file<'a>(artifact: &'a ArtifactRangeSnapshot, name: &str) -> Result<&'a ArtifactRangeFile> {
    artifact
        .files
        .get(name)
        .ok_or_else(|| corrupt(format!("partitioned artifact is missing {name}")))
}
