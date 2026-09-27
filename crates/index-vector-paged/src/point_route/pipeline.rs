use std::fmt::Debug;

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_external_sort::{DuplicatePolicy, RunCompression, SortPlan, SortPolicy};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactWorkspacePlan, ScratchArtifact, ScratchId,
};
use serde::Serialize;

use super::external::{point_route_sort_source_shape, validate_point_route_sort_plan};
use super::scrub::structural_scrub_memory;
use super::{
    PointRouteBuildPlan, PointRouteBuildShape, PointRouteFileIdentity, PointRouteFileSummary,
    PointRouteIndex, PointRouteMetrics, PointRouteRecord, PointRouteRecordSource,
    PointRouteSeekableEmitter, PointRouteSortReceipt, PointRouteSortedCursor,
    plan_point_route_build, sort_point_route_records,
};

const COPY_BUFFER_BYTES: u64 = 64 * 1024;

/// Exact constant-memory source shape shared by the PointRoute sort and tree plans.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PointRoutePipelineShape {
    pub record_count: u64,
    pub tenant_bytes: u64,
    pub resource_id_bytes: u64,
    pub maximum_tenant_bytes: u32,
    pub maximum_resource_id_bytes: u32,
    pub maximum_tuple_bytes: u32,
}

impl PointRoutePipelineShape {
    pub fn from_records(records: &[PointRouteRecord]) -> Result<Self> {
        let mut shape = Self::default();
        for record in records {
            shape.observe(record)?;
        }
        shape.validate()
    }

    pub fn observe(&mut self, record: &PointRouteRecord) -> Result<()> {
        self.observe_key(&record.key)
    }

    pub fn observe_key(&mut self, key: &super::PointRouteKey) -> Result<()> {
        key.validate()?;
        let tenant = u64::try_from(key.tenant.as_str().len())
            .map_err(|_| limit("point-route tenant length exceeds u64"))?;
        let resource = u64::try_from(key.resource_id.as_str().len())
            .map_err(|_| limit("point-route resource ID length exceeds u64"))?;
        let record_count = self
            .record_count
            .checked_add(1)
            .ok_or_else(|| limit("point-route pipeline record count overflows"))?;
        let tenant_bytes = self
            .tenant_bytes
            .checked_add(tenant)
            .ok_or_else(|| limit("point-route pipeline tenant bytes overflow"))?;
        let resource_id_bytes = self
            .resource_id_bytes
            .checked_add(resource)
            .ok_or_else(|| limit("point-route pipeline resource ID bytes overflow"))?;
        let maximum_tenant_bytes = self.maximum_tenant_bytes.max(
            u32::try_from(tenant).map_err(|_| limit("point-route tenant length exceeds u32"))?,
        );
        let maximum_resource_id_bytes = self.maximum_resource_id_bytes.max(
            u32::try_from(resource)
                .map_err(|_| limit("point-route resource ID length exceeds u32"))?,
        );
        let maximum_tuple_bytes = self.maximum_tuple_bytes.max(
            u32::try_from(
                tenant
                    .checked_add(resource)
                    .ok_or_else(|| limit("point-route tuple length overflows"))?,
            )
            .map_err(|_| limit("point-route tuple length exceeds u32"))?,
        );
        *self = Self {
            record_count,
            tenant_bytes,
            resource_id_bytes,
            maximum_tenant_bytes,
            maximum_resource_id_bytes,
            maximum_tuple_bytes,
        }
        .validate()?;
        Ok(())
    }

    pub fn validate(self) -> Result<Self> {
        if self.record_count == 0 {
            if self != Self::default() {
                return Err(limit("empty point-route pipeline shape contains key bytes"));
            }
            return Ok(self);
        }
        let maximum_string = crate::config::MAX_STRING_BYTES as u64;
        let tenant_limit = self
            .record_count
            .checked_mul(maximum_string)
            .ok_or_else(|| limit("point-route tenant shape limit overflows"))?;
        let resource_limit = self
            .record_count
            .checked_mul(maximum_string)
            .ok_or_else(|| limit("point-route resource shape limit overflows"))?;
        if self.tenant_bytes < self.record_count
            || self.resource_id_bytes < self.record_count
            || self.tenant_bytes > tenant_limit
            || self.resource_id_bytes > resource_limit
            || self.maximum_tenant_bytes == 0
            || self.maximum_resource_id_bytes == 0
            || self.maximum_tuple_bytes == 0
            || u64::from(self.maximum_tenant_bytes) > self.tenant_bytes
            || u64::from(self.maximum_resource_id_bytes) > self.resource_id_bytes
            || u64::from(self.maximum_tuple_bytes)
                > self
                    .tenant_bytes
                    .checked_add(self.resource_id_bytes)
                    .ok_or_else(|| limit("point-route tuple total bytes overflow"))?
            || u64::from(self.maximum_tenant_bytes) > maximum_string
            || u64::from(self.maximum_resource_id_bytes) > maximum_string
            || u64::from(self.maximum_tuple_bytes)
                > u64::from(self.maximum_tenant_bytes)
                    .checked_add(u64::from(self.maximum_resource_id_bytes))
                    .ok_or_else(|| limit("point-route tuple maximum bytes overflow"))?
            || self.maximum_tuple_bytes <= self.maximum_tenant_bytes
            || self.maximum_tuple_bytes <= self.maximum_resource_id_bytes
        {
            return Err(limit("point-route pipeline shape is invalid"));
        }
        Ok(self)
    }

    pub const fn tree_shape(self) -> PointRouteBuildShape {
        PointRouteBuildShape {
            record_count: self.record_count,
            maximum_tenant_bytes: self.maximum_tenant_bytes,
            maximum_resource_id_bytes: self.maximum_resource_id_bytes,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct PointRoutePipelinePlan {
    pub shape: PointRoutePipelineShape,
    pub sort: SortPlan,
    pub tree: PointRouteBuildPlan,
    pub maximum_scratch_bytes: u64,
    pub maximum_scratch_entries: u32,
    pub maximum_workspace_bytes: u64,
    pub memory: IndexMemoryEstimate,
}

impl PointRoutePipelinePlan {
    pub fn validate(self) -> Result<Self> {
        let rebuilt = plan_point_route_pipeline(
            self.shape,
            self.sort.policy,
            self.tree.maximum_node_bytes as usize,
        )?;
        if self != rebuilt {
            return Err(contract("point-route pipeline plan is not canonical"));
        }
        Ok(self)
    }

    pub fn workspace_plan(self) -> Result<ArtifactWorkspacePlan> {
        self.validate()?;
        ArtifactWorkspacePlan {
            maximum_scratch_bytes: self.maximum_scratch_bytes,
            maximum_workspace_bytes: self.maximum_workspace_bytes,
            maximum_scratch_entries: self.maximum_scratch_entries,
            maximum_final_bytes: self.tree.final_bytes_upper_bound,
            final_file_count: 1,
        }
        .validate()
    }
}

pub fn plan_point_route_pipeline(
    shape: PointRoutePipelineShape,
    sort_policy: SortPolicy,
    maximum_node_bytes: usize,
) -> Result<PointRoutePipelinePlan> {
    let shape = shape.validate()?;
    if sort_policy.duplicate_policy != DuplicatePolicy::Reject
        || sort_policy.run_compression != RunCompression::Raw
    {
        return Err(contract(
            "point-route pipeline requires reject-duplicate raw sort runs",
        ));
    }
    let sort = validate_point_route_sort_plan(
        SortPlan::build(point_route_sort_source_shape(shape)?, sort_policy)?,
        true,
    )?;
    let tree = plan_point_route_build(shape.tree_shape(), maximum_node_bytes)?;
    let tree_stage_scratch = sort
        .maximum_final_bytes
        .checked_add(tree.final_bytes_upper_bound)
        .ok_or_else(|| limit("point-route tree-stage scratch bytes overflow"))?;
    let maximum_scratch_bytes = sort.maximum_scratch_bytes.max(tree_stage_scratch);
    let tree_stage_entries = if shape.record_count == 0 { 1 } else { 2 };
    let maximum_scratch_entries = sort.maximum_live_files.max(tree_stage_entries);
    let final_stage_workspace = tree
        .final_bytes_upper_bound
        .checked_mul(2)
        .ok_or_else(|| limit("point-route final-stage workspace bytes overflow"))?;
    let maximum_workspace_bytes = maximum_scratch_bytes.max(final_stage_workspace);

    let tree_with_reader = sort
        .maximum_operation_memory_bytes
        .checked_add(tree.memory.peak_bytes)
        .ok_or_else(|| limit("point-route tree-stage memory overflows"))?;
    let scrub_summary = PointRouteFileSummary {
        entry_count: shape.record_count,
        node_count: tree.node_count_upper_bound,
        leaf_count: tree.leaf_count_upper_bound,
        maximum_height: tree.maximum_height,
        file_bytes: tree.final_bytes_upper_bound,
        root_offset: 0,
        root_bytes: 0,
        root_crc32: 0,
        nodes_digest: [0; 32],
    };
    let scrub_memory = structural_scrub_memory(maximum_node_bytes, scrub_summary)?.peak_bytes;
    let memory = IndexMemoryEstimate::new(
        sort.maximum_operation_memory_bytes
            .max(tree_with_reader)
            .max(scrub_memory)
            .max(COPY_BUFFER_BYTES),
        0,
    )?;
    Ok(PointRoutePipelinePlan {
        shape,
        sort,
        tree,
        maximum_scratch_bytes,
        maximum_scratch_entries,
        maximum_workspace_bytes,
        memory,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PointRoutePipelineReceipt {
    pub sort: PointRouteSortReceipt,
    pub tree: PointRouteFileSummary,
    pub structural_scrub: super::PointRouteStructuralScrubReport,
    pub scratch_peak_bytes: u64,
    pub scratch_peak_entries: u32,
}

#[derive(Debug)]
pub struct PointRouteBuiltScratch {
    artifact: ScratchArtifact,
    pub receipt: PointRoutePipelineReceipt,
}

impl PointRouteBuiltScratch {
    pub const fn scratch_id(&self) -> ScratchId {
        self.artifact.id
    }

    pub fn artifact(&self) -> &ScratchArtifact {
        &self.artifact
    }

    pub fn into_artifact(self) -> ScratchArtifact {
        self.artifact
    }
}

pub fn build_point_route_scratch(
    source: &mut dyn PointRouteRecordSource,
    workspace: &mut dyn ArtifactBuildWorkspace,
    plan: PointRoutePipelinePlan,
    identity: PointRouteFileIdentity,
    scrub_budget: &mut ResourceBudget,
) -> Result<PointRouteBuiltScratch> {
    let plan = plan.validate()?;
    let sorted = sort_point_route_records(source, workspace, plan.sort, identity)?;
    let sort_receipt = sorted.receipt;
    let (sort_id, sort_bytes, cursor): (Option<ScratchId>, u64, Box<dyn PointRouteSortedCursor>) =
        match sorted.run {
            Some(run) => {
                let id = run.scratch_id();
                let bytes = run.artifact().bytes;
                (Some(id), bytes, Box::new(run.cursor()?))
            }
            None => (None, 0, Box::new(EmptySortedCursor)),
        };

    let mut emitter = PointRouteSeekableEmitter::new(
        cursor,
        plan.tree.maximum_node_bytes as usize,
        identity,
        plan.tree,
    )?;
    let tree_artifact = workspace.write_seekable_scratch(&mut emitter)?;
    let tree_summary = emitter
        .summary()
        .ok_or_else(|| contract("point-route tree emitter returned no summary"))?;
    drop(emitter);
    if tree_artifact.bytes != tree_summary.file_bytes {
        return Err(contract(
            "point-route tree bytes disagree with the workspace receipt",
        ));
    }
    let tree_stage_bytes = sort_bytes
        .checked_add(tree_artifact.bytes)
        .ok_or_else(|| limit("point-route actual tree-stage bytes overflow"))?;
    let tree_stage_entries = u32::from(sort_id.is_some()) + 1;
    let scratch_peak_bytes = sort_receipt.scratch_peak_bytes.max(tree_stage_bytes);
    let scratch_peak_entries = sort_receipt.scratch_peak_entries.max(tree_stage_entries);
    if scratch_peak_bytes > plan.maximum_scratch_bytes
        || scratch_peak_entries > plan.maximum_scratch_entries
    {
        return Err(contract(
            "point-route actual scratch peak exceeds its pipeline plan",
        ));
    }

    let index = PointRouteIndex::open(
        tree_artifact.source.clone(),
        plan.tree.maximum_node_bytes as usize,
        identity,
        PointRouteMetrics::default(),
    )?;
    if index.summary() != tree_summary {
        return Err(contract(
            "point-route tree summary changed after workspace reopen",
        ));
    }
    let structural_scrub = index.scrub_structural(scrub_budget, |_, _| Ok(()))?;
    if structural_scrub.entry_count != tree_summary.entry_count
        || structural_scrub.node_count != tree_summary.node_count
        || structural_scrub.leaf_count != tree_summary.leaf_count
        || structural_scrub.maximum_height != tree_summary.maximum_height
        || structural_scrub.checked_bytes != tree_summary.file_bytes
    {
        return Err(contract(
            "point-route structural scrub disagrees with its writer summary",
        ));
    }
    drop(index);
    if let Some(id) = sort_id {
        workspace.remove_scratch(id)?;
    }
    Ok(PointRouteBuiltScratch {
        artifact: tree_artifact,
        receipt: PointRoutePipelineReceipt {
            sort: sort_receipt,
            tree: tree_summary,
            structural_scrub,
            scratch_peak_bytes,
            scratch_peak_entries,
        },
    })
}

#[derive(Debug)]
struct EmptySortedCursor;

impl PointRouteSortedCursor for EmptySortedCursor {
    fn advance(&mut self) -> Result<bool> {
        Ok(false)
    }

    fn current(&self) -> Result<(&[u8], &[u8])> {
        Err(contract("empty point-route cursor has no current record"))
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_POINT_ROUTE_PIPELINE_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_POINT_ROUTE_LIMIT", message)
}
