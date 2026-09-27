use std::fmt::Debug;

use cognivium_common::Result;
use cognivium_external_sort::{SortPlan, SortRecord};
use cognivium_index_api::{ArtifactBuildWorkspace, ScratchArtifact, ScratchId};

use crate::artifact_sort::{
    ArtifactSortErrorDomain, ArtifactSortReceipt, EncodedSortRecordSource, sort_artifact_records,
};

use super::external::validate_point_route_sort_plan;
use super::{
    PointRouteExternalRunCursor, PointRouteFileIdentity, PointRouteRecord,
    encode_point_route_sort_record,
};

const ERRORS: ArtifactSortErrorDomain = ArtifactSortErrorDomain {
    contract_code: "PAGED_VECTOR_POINT_ROUTE_SORT_CONTRACT",
    corrupt_code: "PAGED_VECTOR_POINT_ROUTE_CORRUPT",
    limit_code: "PAGED_VECTOR_POINT_ROUTE_LIMIT",
    subject: "point-route",
};

pub trait PointRouteRecordSource: Debug {
    fn next_record(&mut self) -> Result<Option<PointRouteRecord>>;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PointRouteSortReceipt {
    pub source_records: u64,
    pub source_key_bytes: u64,
    pub source_value_bytes: u64,
    pub initial_runs: u32,
    pub merge_passes: u16,
    pub scratch_peak_bytes: u64,
    pub scratch_peak_entries: u32,
    pub final_run_bytes: u64,
}

impl From<ArtifactSortReceipt> for PointRouteSortReceipt {
    fn from(receipt: ArtifactSortReceipt) -> Self {
        Self {
            source_records: receipt.source_records,
            source_key_bytes: receipt.source_key_bytes,
            source_value_bytes: receipt.source_value_bytes,
            initial_runs: receipt.initial_runs,
            merge_passes: receipt.merge_passes,
            scratch_peak_bytes: receipt.scratch_peak_bytes,
            scratch_peak_entries: receipt.scratch_peak_entries,
            final_run_bytes: receipt.final_run_bytes,
        }
    }
}

#[derive(Debug)]
pub struct PointRouteSortedRun {
    artifact: ScratchArtifact,
    plan: SortPlan,
}

impl PointRouteSortedRun {
    pub const fn scratch_id(&self) -> ScratchId {
        self.artifact.id
    }

    pub fn artifact(&self) -> &ScratchArtifact {
        &self.artifact
    }

    pub fn cursor(&self) -> Result<PointRouteExternalRunCursor> {
        PointRouteExternalRunCursor::open(self.artifact.source.clone(), self.plan)
    }
}

#[derive(Debug)]
pub struct PointRouteSortOutput {
    pub run: Option<PointRouteSortedRun>,
    pub receipt: PointRouteSortReceipt,
}

pub fn sort_point_route_records(
    source: &mut dyn PointRouteRecordSource,
    workspace: &mut dyn ArtifactBuildWorkspace,
    plan: SortPlan,
    identity: PointRouteFileIdentity,
) -> Result<PointRouteSortOutput> {
    let plan = validate_point_route_sort_plan(plan, true)?;
    let mut source = PointRouteEncodedSource { source, identity };
    let output = sort_artifact_records(&mut source, workspace, plan, ERRORS)?;
    Ok(PointRouteSortOutput {
        run: output.run.map(|run| {
            let (artifact, plan) = run.into_parts();
            PointRouteSortedRun { artifact, plan }
        }),
        receipt: output.receipt.into(),
    })
}

#[derive(Debug)]
struct PointRouteEncodedSource<'a> {
    source: &'a mut dyn PointRouteRecordSource,
    identity: PointRouteFileIdentity,
}

impl EncodedSortRecordSource for PointRouteEncodedSource<'_> {
    fn next_sort_record(&mut self) -> Result<Option<SortRecord>> {
        self.source
            .next_record()?
            .map(|record| {
                let (key, value) = encode_point_route_sort_record(&record, self.identity)?;
                SortRecord::new(key, value.to_vec())
            })
            .transpose()
    }
}
