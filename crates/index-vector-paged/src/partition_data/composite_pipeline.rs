use cognivium_common::{Digest, ResourceBudget, Result};
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactFile, ArtifactWorkspacePlan, VerifiedArtifactCopyEmitter,
};
use cognivium_page_codec::PageCodecRuntime;

use crate::point_route::{
    PointRouteFileIdentity, PointRouteIndex, PointRouteMetrics, PointRoutePipelinePlan,
    PointRoutePipelineReceipt, PointRouteStructuralScrubReport, build_point_route_scratch,
};

use super::{
    Fp32RouteCompositeDataEmitter, Fp32RouteCompositeEmitter, Fp32RouteCompositePlan,
    Fp32RouteCompositeRouteCursor, Fp32RouteCompositeSummary, PartitionDataRecordFactory,
    PartitionDataVerificationReport, corrupt, verify_partition_data_source,
};

pub const PARTITION_POINT_ROUTE_FILE_NAME: &str = "vector.point-route.bin";

#[derive(Debug, Clone, Copy)]
pub struct Fp32RouteFinalNames<'a> {
    pub fp32: &'a str,
    pub point_route: &'a str,
}

#[derive(Debug)]
pub struct Fp32RouteScrubBudgets<'a> {
    pub scratch: &'a mut ResourceBudget,
    pub final_file: &'a mut ResourceBudget,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fp32RoutePipelinePlan {
    pub composite: Fp32RouteCompositePlan,
    pub point_route: PointRoutePipelinePlan,
    pub workspace: ArtifactWorkspacePlan,
    pub memory: IndexMemoryEstimate,
}

impl Fp32RoutePipelinePlan {
    pub fn validate(&self) -> Result<()> {
        let rebuilt = plan_fp32_route_pipeline(self.composite.clone(), self.point_route)?;
        if *self != rebuilt {
            return Err(super::contract(
                "FP32/route workspace plan is not canonical",
            ));
        }
        Ok(())
    }
}

pub fn plan_fp32_route_pipeline(
    composite: Fp32RouteCompositePlan,
    point_route: PointRoutePipelinePlan,
) -> Result<Fp32RoutePipelinePlan> {
    composite.validate()?;
    let point_route = point_route.validate()?;
    if composite.route_shape != point_route.shape {
        return Err(super::contract(
            "FP32/route composite and point-route pipeline shapes disagree",
        ));
    }
    let maximum_scratch_bytes =
        checked_add(composite.composite_bytes, point_route.maximum_scratch_bytes)?;
    let maximum_scratch_entries = point_route
        .maximum_scratch_entries
        .checked_add(1)
        .ok_or_else(|| super::limit("FP32/route scratch entry count overflows"))?;
    let maximum_final_bytes = checked_add(
        composite.fp32.final_bytes,
        point_route.tree.final_bytes_upper_bound,
    )?;
    let maximum_workspace_bytes = checked_add(
        checked_add(composite.composite_bytes, composite.fp32.final_bytes)?,
        point_route.maximum_workspace_bytes,
    )?;
    let workspace = ArtifactWorkspacePlan {
        maximum_scratch_bytes,
        maximum_workspace_bytes,
        maximum_scratch_entries,
        maximum_final_bytes,
        final_file_count: 2,
    }
    .validate()?;
    let memory = IndexMemoryEstimate::new(
        checked_add(composite.memory.peak_bytes, point_route.memory.peak_bytes)?,
        0,
    )?;
    Ok(Fp32RoutePipelinePlan {
        composite,
        point_route,
        workspace,
        memory,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fp32RoutePipelineReceipt {
    pub fp32_file: ArtifactFile,
    pub fp32_verification: PartitionDataVerificationReport,
    pub point_route_file: ArtifactFile,
    pub point_route_pipeline: PointRoutePipelineReceipt,
    pub point_route_final_scrub: PointRouteStructuralScrubReport,
    pub composite: Fp32RouteCompositeSummary,
    pub scratch_peak_bytes: u64,
    pub scratch_peak_entries: u32,
}

pub fn build_fp32_route_finals(
    factory: &dyn PartitionDataRecordFactory,
    workspace: &mut dyn ArtifactBuildWorkspace,
    plan: Fp32RoutePipelinePlan,
    codecs: PageCodecRuntime,
    names: Fp32RouteFinalNames<'_>,
    budgets: Fp32RouteScrubBudgets<'_>,
) -> Result<Fp32RoutePipelineReceipt> {
    plan.validate()?;
    plan.composite.fp32.validate_with_runtime(&codecs)?;
    if names.fp32.is_empty()
        || names.point_route.is_empty()
        || names.fp32 == names.point_route
        || [names.fp32, names.point_route]
            .iter()
            .any(|name| name.len() > 255 || name.contains('/') || name.contains('\\'))
    {
        return Err(super::contract(
            "FP32/route final file names are invalid or collide",
        ));
    }
    let mut composite_emitter =
        Fp32RouteCompositeEmitter::new(factory, plan.composite.clone(), codecs.clone())?;
    let composite_artifact = workspace.write_scratch(&mut composite_emitter)?;
    let composite_summary = composite_emitter
        .summary()
        .ok_or_else(|| corrupt("FP32/route composite emitter returned no summary"))?;
    if composite_artifact.bytes != plan.composite.composite_bytes {
        return Err(corrupt(
            "FP32/route composite workspace bytes disagree with plan",
        ));
    }

    let mut fp32_emitter = Fp32RouteCompositeDataEmitter::new(
        composite_artifact.source.clone(),
        plan.composite.clone(),
    )?;
    let fp32_file = workspace.write_final(names.fp32, &mut fp32_emitter)?;
    let expected_fp32 = ArtifactFile {
        bytes: plan.composite.fp32.final_bytes,
        digest: Digest::from_blake3_bytes(composite_summary.fp32_file_digest),
    };
    if fp32_file != expected_fp32 {
        return Err(corrupt(
            "FP32/route extracted final metadata disagrees with composite",
        ));
    }
    let reopened_fp32 = workspace.open_final(names.fp32)?;
    if reopened_fp32.metadata != fp32_file {
        return Err(corrupt("FP32/route reopened FP32 metadata changed"));
    }
    let fp32_verification =
        verify_partition_data_source(reopened_fp32.source.as_ref(), &plan.composite.fp32, &codecs)?;
    if fp32_verification.file_digest != composite_summary.fp32_file_digest {
        return Err(corrupt(
            "FP32/route extracted final digest changed after readback",
        ));
    }

    let mut route_source = Fp32RouteCompositeRouteCursor::open(
        composite_artifact.source.clone(),
        plan.composite.clone(),
        codecs,
    )?;
    let built = build_point_route_scratch(
        &mut route_source,
        workspace,
        plan.point_route,
        plan.composite.point_route_identity,
        budgets.scratch,
    )?;
    let point_route_pipeline = built.receipt;
    let point_route_scratch = built.into_artifact();
    let expected_point_route = ArtifactFile {
        bytes: point_route_scratch.bytes,
        digest: point_route_scratch.digest.clone(),
    };
    let mut point_route_copy = VerifiedArtifactCopyEmitter::new(
        point_route_scratch.source.clone(),
        expected_point_route.clone(),
    )?;
    let point_route_file = workspace.write_final(names.point_route, &mut point_route_copy)?;
    if point_route_file != expected_point_route {
        return Err(corrupt(
            "FP32/route final point-route metadata changed during copy",
        ));
    }
    let reopened_point_route = workspace.open_final(names.point_route)?;
    if reopened_point_route.metadata != point_route_file {
        return Err(corrupt("FP32/route reopened point-route metadata changed"));
    }
    let point_route_index = PointRouteIndex::open(
        reopened_point_route.source,
        plan.point_route.tree.maximum_node_bytes as usize,
        PointRouteFileIdentity {
            fp32_data_file_bytes: plan.composite.fp32.final_bytes,
            ..plan.composite.point_route_identity
        },
        PointRouteMetrics::default(),
    )?;
    let point_route_final_scrub =
        point_route_index.scrub_structural(budgets.final_file, |_, _| Ok(()))?;
    if point_route_final_scrub != point_route_pipeline.structural_scrub {
        return Err(corrupt(
            "FP32/route final point-route scrub differs from scratch scrub",
        ));
    }
    drop(point_route_index);

    workspace.remove_scratch(point_route_scratch.id)?;
    workspace.remove_scratch(composite_artifact.id)?;
    let scratch_peak_bytes = checked_add(
        plan.composite.composite_bytes,
        point_route_pipeline.scratch_peak_bytes,
    )?;
    let scratch_peak_entries = point_route_pipeline
        .scratch_peak_entries
        .checked_add(1)
        .ok_or_else(|| super::limit("FP32/route actual scratch entries overflow"))?;
    if scratch_peak_bytes > plan.workspace.maximum_scratch_bytes
        || scratch_peak_entries > plan.workspace.maximum_scratch_entries
    {
        return Err(corrupt(
            "FP32/route actual scratch peak exceeds workspace plan",
        ));
    }
    Ok(Fp32RoutePipelineReceipt {
        fp32_file,
        fp32_verification,
        point_route_file,
        point_route_pipeline,
        point_route_final_scrub,
        composite: composite_summary,
        scratch_peak_bytes,
        scratch_peak_entries,
    })
}
