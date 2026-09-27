use std::fmt;

use cognivium_common::{ResourceBudget, Result};
use cognivium_index_api::{ArtifactBuildWorkspace, ArtifactFile, VerifiedArtifactCopyEmitter};
use cognivium_page_codec::PageCodecRuntime;

use crate::partition_data::{
    Fp32RouteFinalNames, Fp32RoutePipelineReceipt, Fp32RouteScrubBudgets, PartitionDataFileEmitter,
    PartitionDataFinalReceipt, PartitionDataRecordFactory, build_fp32_route_finals,
    write_partition_data_final,
};
use crate::partition_directory::{
    PartitionDirectoryFileSummary, PartitionDirectoryIndex, PartitionDirectoryMetrics,
    PartitionDirectoryStructuralScrubReport,
};
use crate::partition_model::{
    PartitionModelFileEmitter, PartitionModelFinalReceipt, write_partition_model_final,
};
use crate::partition_quantization_model::{
    PartitionQuantizationModelFileEmitter, PartitionQuantizationModelFinalReceipt,
    write_partition_quantization_model_final,
};

use super::emitter::PartitionDirectorySeekableEmitter;
use super::{
    PairedPartitionRangeSource, PairedPartitionRangeVerification, PartitionedGenerationPlan,
};

pub const PARTITION_DIRECTORY_FILE_NAME: &str = "vector.partition-directory.bin";

#[derive(Debug, Clone, Copy)]
pub struct PartitionedGenerationFinalNames<'a> {
    pub model: &'a str,
    pub quantization_model: &'a str,
    pub fp32: &'a str,
    pub quantized: &'a str,
    pub point_route: &'a str,
    pub directory: &'a str,
}

#[derive(Debug)]
pub struct PartitionedGenerationBudgets<'a> {
    pub point_route_scratch: &'a mut ResourceBudget,
    pub point_route_final: &'a mut ResourceBudget,
    pub directory_scratch: &'a mut ResourceBudget,
    pub directory_final: &'a mut ResourceBudget,
}

pub struct PartitionedGenerationInputs<'a> {
    pub model: &'a mut PartitionModelFileEmitter,
    pub quantization_model: &'a mut PartitionQuantizationModelFileEmitter,
    pub fp32: &'a dyn PartitionDataRecordFactory,
    pub quantized: &'a dyn PartitionDataRecordFactory,
}

impl fmt::Debug for PartitionedGenerationInputs<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PartitionedGenerationInputs")
            .field("model", &"PartitionModelFileEmitter")
            .field(
                "quantization_model",
                &"PartitionQuantizationModelFileEmitter",
            )
            .field("fp32", &"dyn PartitionDataRecordFactory")
            .field("quantized", &"dyn PartitionDataRecordFactory")
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionedGenerationReceipt {
    pub model: PartitionModelFinalReceipt,
    pub quantization_model: PartitionQuantizationModelFinalReceipt,
    pub fp32_route: Fp32RoutePipelineReceipt,
    pub quantized: PartitionDataFinalReceipt,
    pub range_verification: PairedPartitionRangeVerification,
    pub directory_file: ArtifactFile,
    pub directory_summary: PartitionDirectoryFileSummary,
    pub directory_scratch_scrub: PartitionDirectoryStructuralScrubReport,
    pub directory_final_scrub: PartitionDirectoryStructuralScrubReport,
    pub scratch_peak_bytes: u64,
    pub scratch_peak_entries: u32,
}

pub fn build_partitioned_generation_finals(
    inputs: PartitionedGenerationInputs<'_>,
    workspace: &mut dyn ArtifactBuildWorkspace,
    plan: PartitionedGenerationPlan,
    codecs: PageCodecRuntime,
    names: PartitionedGenerationFinalNames<'_>,
    budgets: PartitionedGenerationBudgets<'_>,
) -> Result<PartitionedGenerationReceipt> {
    let PartitionedGenerationInputs {
        model: model_emitter,
        quantization_model: quantization_model_emitter,
        fp32: fp32_factory,
        quantized: quantized_factory,
    } = inputs;
    plan.validate_with_runtime(&codecs)?;
    validate_names(names)?;
    let PartitionedGenerationBudgets {
        point_route_scratch,
        point_route_final,
        directory_scratch,
        directory_final,
    } = budgets;

    if model_emitter.plan()? != plan.model {
        return Err(super::contract(
            "partition model emitter disagrees with the frozen generation plan",
        ));
    }
    let model = write_partition_model_final(workspace, names.model, model_emitter)?;
    if model.summary != plan.model.summary {
        return Err(super::corrupt(
            "partition model final summary changed during generation build",
        ));
    }

    if quantization_model_emitter.plan() != plan.quantization_model {
        return Err(super::contract(
            "quantization model emitter disagrees with the frozen generation plan",
        ));
    }
    let quantization_model = write_partition_quantization_model_final(
        workspace,
        names.quantization_model,
        quantization_model_emitter,
    )?;
    if quantization_model.file != plan.quantization_model.file {
        return Err(super::corrupt(
            "quantization model final changed during generation build",
        ));
    }

    let fp32_route = build_fp32_route_finals(
        fp32_factory,
        workspace,
        plan.fp32_route.clone(),
        codecs.clone(),
        Fp32RouteFinalNames {
            fp32: names.fp32,
            point_route: names.point_route,
        },
        Fp32RouteScrubBudgets {
            scratch: point_route_scratch,
            final_file: point_route_final,
        },
    )?;

    let mut quantized_emitter =
        PartitionDataFileEmitter::new(quantized_factory, plan.quantized.clone(), codecs.clone())?;
    let quantized = write_partition_data_final(workspace, names.quantized, &mut quantized_emitter)?;

    let reopened_fp32 = workspace.open_final(names.fp32)?;
    let reopened_quantized = workspace.open_final(names.quantized)?;
    if reopened_fp32.metadata != fp32_route.fp32_file
        || reopened_quantized.metadata != quantized.file
    {
        return Err(super::corrupt(
            "partitioned generation data metadata changed before directory build",
        ));
    }
    let paired = PairedPartitionRangeSource::open(
        reopened_fp32.source,
        plan.fp32_route.composite.fp32.clone(),
        reopened_quantized.source,
        plan.quantized.clone(),
        codecs,
    )?;
    let mut directory_emitter = PartitionDirectorySeekableEmitter::new(
        paired,
        plan.directory.maximum_node_bytes as usize,
        plan.directory_identity,
        plan.directory,
    )?;
    let directory_scratch_artifact = workspace.write_seekable_scratch(&mut directory_emitter)?;
    let directory_summary = directory_emitter
        .summary()
        .ok_or_else(|| super::corrupt("partition-directory emitter returned no summary"))?;
    let range_verification = directory_emitter.source().verification()?;
    if range_verification.fp32 != fp32_route.fp32_verification
        || range_verification.quantized != quantized.verification
        || range_verification.partition_count != plan.directory.shape.entry_count
        || range_verification.record_count != plan.directory.shape.total_record_count
        || directory_scratch_artifact.bytes != directory_summary.file_bytes
    {
        return Err(super::corrupt(
            "partition-directory source proof or workspace receipt changed",
        ));
    }
    drop(directory_emitter);

    let scratch_index = PartitionDirectoryIndex::open(
        directory_scratch_artifact.source.clone(),
        plan.directory.maximum_node_bytes as usize,
        plan.directory_identity,
        PartitionDirectoryMetrics::default(),
    )?;
    if scratch_index.summary() != directory_summary {
        return Err(super::corrupt(
            "partition-directory scratch summary changed after reopen",
        ));
    }
    let directory_scratch_scrub =
        scratch_index.scrub_structural(directory_scratch, |_, _| Ok(()))?;
    drop(scratch_index);

    let expected_directory = ArtifactFile {
        bytes: directory_scratch_artifact.bytes,
        digest: directory_scratch_artifact.digest.clone(),
    };
    let mut directory_copy = VerifiedArtifactCopyEmitter::new(
        directory_scratch_artifact.source.clone(),
        expected_directory.clone(),
    )?;
    let directory_file = workspace.write_final(names.directory, &mut directory_copy)?;
    if directory_file != expected_directory {
        return Err(super::corrupt(
            "partition-directory final metadata changed during verified copy",
        ));
    }
    let reopened_directory = workspace.open_final(names.directory)?;
    if reopened_directory.metadata != directory_file {
        return Err(super::corrupt(
            "partition-directory final metadata changed after reopen",
        ));
    }
    let final_index = PartitionDirectoryIndex::open(
        reopened_directory.source,
        plan.directory.maximum_node_bytes as usize,
        plan.directory_identity,
        PartitionDirectoryMetrics::default(),
    )?;
    if final_index.summary() != directory_summary {
        return Err(super::corrupt(
            "partition-directory final summary differs from scratch",
        ));
    }
    let directory_final_scrub = final_index.scrub_structural(directory_final, |_, _| Ok(()))?;
    if directory_final_scrub != directory_scratch_scrub {
        return Err(super::corrupt(
            "partition-directory final scrub differs from scratch scrub",
        ));
    }
    drop(final_index);
    workspace.remove_scratch(directory_scratch_artifact.id)?;

    let scratch_peak_bytes = fp32_route
        .scratch_peak_bytes
        .max(directory_scratch_artifact.bytes);
    let scratch_peak_entries = fp32_route.scratch_peak_entries.max(1);
    if scratch_peak_bytes > plan.workspace.maximum_scratch_bytes
        || scratch_peak_entries > plan.workspace.maximum_scratch_entries
    {
        return Err(super::corrupt(
            "partitioned generation actual scratch peak exceeds its plan",
        ));
    }
    Ok(PartitionedGenerationReceipt {
        model,
        quantization_model,
        fp32_route,
        quantized,
        range_verification,
        directory_file,
        directory_summary,
        directory_scratch_scrub,
        directory_final_scrub,
        scratch_peak_bytes,
        scratch_peak_entries,
    })
}

fn validate_names(names: PartitionedGenerationFinalNames<'_>) -> Result<()> {
    let names = [
        names.model,
        names.quantization_model,
        names.fp32,
        names.quantized,
        names.point_route,
        names.directory,
    ];
    if names.iter().any(|name| {
        name.is_empty() || name.len() > 255 || name.contains('/') || name.contains('\\')
    }) || names
        .iter()
        .enumerate()
        .any(|(index, name)| names[index + 1..].contains(name))
    {
        return Err(super::contract(
            "partitioned generation final names are invalid or collide",
        ));
    }
    Ok(())
}
