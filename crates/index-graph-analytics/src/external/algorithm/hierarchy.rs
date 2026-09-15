use cognivium_common::Result;
use cognivium_graph_analytics_api::{
    CommunityConfig, GraphAccess, GraphOrdinalRange, GraphReadReceipt,
};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ExternalBuildPlan, TrackedArtifactBuildWorkspace,
};
use cognivium_page_codec::PageCodecRuntime;

use super::community::{LocalMoveReceipt, local_move};
use super::refinement::leiden_refine;
use super::weighted::WeightedLevelAccess;
use super::{DiskAlgorithmBudget, limit, remaining_graph_budget};
use crate::external::run::RunSpec;
use crate::external::weighted_aggregate::{MaterializedWeightedLevel, aggregate_weighted_level};
use crate::format_v2::envelope::FileSpec;

#[derive(Debug, Clone)]
pub(crate) struct CommunityHierarchyPlan {
    pub(crate) maximum_batch_vertices: u32,
    pub(crate) algorithm: DiskAlgorithmBudget,
    pub(crate) external: ExternalBuildPlan,
    pub(crate) run_spec: RunSpec,
    pub(crate) weighted_file_spec: FileSpec,
    pub(crate) codecs: PageCodecRuntime,
    pub(crate) maximum_root_bytes: u32,
    pub(crate) extent_bytes: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HierarchicalCommunityResult {
    pub(crate) memberships: Vec<u32>,
    pub(crate) levels: u32,
    pub(crate) local_passes: u64,
    pub(crate) initial_runs: u64,
    pub(crate) merge_passes: u64,
    pub(crate) graph: GraphReadReceipt,
    pub(crate) scratch_peak_bytes: u64,
}

pub(crate) fn hierarchical_louvain(
    initial: &dyn WeightedLevelAccess,
    config: CommunityConfig,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    plan: &CommunityHierarchyPlan,
) -> Result<HierarchicalCommunityResult> {
    let vertices = usize::try_from(initial.vertex_count())
        .map_err(|_| limit("community hierarchy vertex count exceeds address space"))?;
    let mapping_bytes = u64::try_from(vertices)
        .ok()
        .and_then(|count| count.checked_mul(4))
        .ok_or_else(|| limit("community hierarchy mapping bytes overflow"))?;
    let final_scratch = mapping_bytes
        .checked_mul(2)
        .ok_or_else(|| limit("community hierarchy final scratch overflow"))?;
    if final_scratch > plan.algorithm.maximum_scratch_bytes {
        return Err(limit("community hierarchy mapping exceeds scratch budget"));
    }
    let local_scratch = plan
        .algorithm
        .maximum_scratch_bytes
        .checked_sub(mapping_bytes)
        .ok_or_else(|| limit("community hierarchy leaves no local scratch"))?;
    let mut original_to_level = Vec::new();
    original_to_level
        .try_reserve_exact(vertices)
        .map_err(|_| limit("community hierarchy mapping allocation failed"))?;
    for ordinal in 0..vertices {
        original_to_level.push(
            u32::try_from(ordinal).map_err(|_| limit("community hierarchy ordinal exceeds u32"))?,
        );
    }

    let mut current: Option<MaterializedWeightedLevel> = None;
    let mut graph = GraphReadReceipt::default();
    let mut levels = 0_u32;
    let mut local_passes = 0_u64;
    let mut initial_runs = 0_u64;
    let mut merge_passes = 0_u64;
    let mut scratch_peak = final_scratch;

    for level_ordinal in 0..config.max_levels {
        let level: &dyn WeightedLevelAccess = current
            .as_ref()
            .map_or(initial, |materialized| &materialized.access);
        let level_vertices = level.vertex_count();
        let local_budget = DiskAlgorithmBudget {
            graph: remaining_graph_budget(plan.algorithm.graph, graph)?,
            maximum_scratch_bytes: local_scratch,
        };
        let (partition, receipt) = local_move(
            level,
            config,
            u64::from(level_ordinal),
            plan.maximum_batch_vertices,
            local_budget,
        )?;
        graph = graph.checked_add(receipt.read.graph)?;
        levels = levels
            .checked_add(1)
            .ok_or_else(|| limit("community hierarchy level count overflow"))?;
        local_passes = local_passes
            .checked_add(u64::from(receipt.passes))
            .ok_or_else(|| limit("community hierarchy local pass count overflow"))?;
        scratch_peak = scratch_peak.max(add_mapping_scratch(mapping_bytes, receipt)?);
        for mapped in &mut original_to_level {
            *mapped = *partition
                .get(*mapped as usize)
                .ok_or_else(|| limit("community hierarchy mapping exceeds partition"))?;
        }
        let communities = partition
            .iter()
            .copied()
            .max()
            .and_then(|maximum| maximum.checked_add(1))
            .ok_or_else(|| limit("community hierarchy partition is empty or overflows"))?;
        if communities == level_vertices
            || communities <= 1
            || level_ordinal.checked_add(1) == Some(config.max_levels)
        {
            break;
        }
        let next = aggregate_weighted_level(
            level,
            &partition,
            workspace,
            plan.run_spec,
            plan.external,
            remaining_graph_budget(plan.algorithm.graph, graph)?,
            plan.weighted_file_spec,
            plan.codecs.clone(),
            plan.maximum_root_bytes,
            plan.extent_bytes,
        )?;
        graph = graph.checked_add(next.source_read.graph)?;
        initial_runs = initial_runs
            .checked_add(u64::from(next.initial_runs))
            .ok_or_else(|| limit("community hierarchy run count overflow"))?;
        merge_passes = merge_passes
            .checked_add(u64::from(next.merge_passes))
            .ok_or_else(|| limit("community hierarchy merge count overflow"))?;
        if let Some(previous) = current.take() {
            workspace.remove_scratch(previous.artifact.id)?;
        }
        current = Some(next);
    }
    if let Some(materialized) = current {
        workspace.remove_scratch(materialized.artifact.id)?;
    }
    canonicalize_original(&mut original_to_level)?;
    Ok(HierarchicalCommunityResult {
        memberships: original_to_level,
        levels,
        local_passes,
        initial_runs,
        merge_passes,
        graph,
        scratch_peak_bytes: scratch_peak,
    })
}

pub(crate) fn hierarchical_leiden(
    initial: &dyn WeightedLevelAccess,
    original: &dyn GraphAccess,
    range: GraphOrdinalRange,
    config: CommunityConfig,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    plan: &CommunityHierarchyPlan,
) -> Result<HierarchicalCommunityResult> {
    let mut result = hierarchical_louvain(initial, config, workspace, plan)?;
    let (memberships, refinement) = leiden_refine(
        original,
        range,
        &result.memberships,
        plan.maximum_batch_vertices,
        DiskAlgorithmBudget {
            graph: remaining_graph_budget(plan.algorithm.graph, result.graph)?,
            maximum_scratch_bytes: plan.algorithm.maximum_scratch_bytes,
        },
    )?;
    result.memberships = memberships;
    result.graph = result.graph.checked_add(refinement.graph)?;
    result.levels = result
        .levels
        .checked_add(1)
        .ok_or_else(|| limit("Leiden iteration count overflow"))?;
    result.scratch_peak_bytes = result.scratch_peak_bytes.max(refinement.scratch_peak_bytes);
    Ok(result)
}

fn add_mapping_scratch(mapping_bytes: u64, receipt: LocalMoveReceipt) -> Result<u64> {
    mapping_bytes
        .checked_add(receipt.scratch_peak_bytes)
        .ok_or_else(|| limit("community hierarchy scratch peak overflow"))
}

fn canonicalize_original(partition: &mut [u32]) -> Result<()> {
    let mut minima = Vec::new();
    minima
        .try_reserve_exact(partition.len())
        .map_err(|_| limit("community hierarchy minima allocation failed"))?;
    minima.resize(partition.len(), u32::MAX);
    for (vertex, community) in partition.iter().copied().enumerate() {
        let minimum = minima
            .get_mut(community as usize)
            .ok_or_else(|| limit("community hierarchy final label exceeds vertex count"))?;
        *minimum = (*minimum).min(
            u32::try_from(vertex)
                .map_err(|_| limit("community hierarchy final ordinal exceeds u32"))?,
        );
    }
    for community in partition {
        *community = *minima
            .get(*community as usize)
            .filter(|minimum| **minimum != u32::MAX)
            .ok_or_else(|| limit("community hierarchy final label has no member"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;
    use std::sync::Arc;
    use std::time::Duration;

    use cognivium_common::{Deadline, Digest, ResourceBudget};
    use cognivium_graph_analytics_api::{
        AnalyticsOutput, AnalyticsRequest, GraphAnalyticsKernel, GraphOrdinalRange,
        GraphProjection, GraphVertex, ResultSink,
    };
    use cognivium_graph_analytics_native::NativeGraphAnalytics;
    use cognivium_index_api::memory::IndexMemoryEstimate;
    use cognivium_index_api::{
        ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, ScratchArtifact, ScratchId,
    };
    use cognivium_page_codec::PageCodecKey;
    use cognivium_types::{CommitSeq, ResourceId, TenantId};

    use super::super::weighted::OriginalWeightedLevel;
    use super::*;
    use crate::external::algorithm::{DiskCommunityKind, community_memberships};
    use crate::external::result_sink::{StagingResultKind, StagingResultSink};
    use crate::format_v2::envelope::FileKind;

    #[derive(Debug)]
    struct Bytes(Vec<u8>);

    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let end = start + output.len();
            output.copy_from_slice(&self.0[start..end]);
            Ok(())
        }
    }

    #[derive(Debug, Default)]
    struct MemoryWorkspace {
        next: u64,
        values: BTreeMap<ScratchId, Vec<u8>>,
    }

    impl ArtifactBuildWorkspace for MemoryWorkspace {
        fn write_scratch(
            &mut self,
            emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ScratchArtifact> {
            let mut bytes = Vec::new();
            emitter.emit(&mut bytes)?;
            self.next += 1;
            let id = ScratchId::from_workspace(self.next);
            self.values.insert(id, bytes.clone());
            Ok(ScratchArtifact {
                id,
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
                source: Arc::new(Bytes(bytes)),
            })
        }

        fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
            let bytes = self
                .values
                .get(&id)
                .ok_or_else(|| limit("missing hierarchy test scratch"))?;
            Ok(ScratchArtifact {
                id,
                bytes: bytes.len() as u64,
                digest: Digest::blake3(bytes),
                source: Arc::new(Bytes(bytes.clone())),
            })
        }

        fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
            self.values
                .remove(&id)
                .map(|_| ())
                .ok_or_else(|| limit("missing hierarchy test scratch"))
        }

        fn write_final(
            &mut self,
            _name: &str,
            _emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            Err(limit("final output is outside hierarchy test"))
        }
    }

    fn graph() -> GraphProjection {
        let tenant = TenantId::parse("tenant").unwrap();
        let edges = [(0, 1), (1, 2), (2, 0), (3, 4), (4, 5), (5, 3), (2, 3)];
        let mut outgoing = vec![Vec::new(); 6];
        let mut incoming = vec![Vec::new(); 6];
        for (source, destination) in edges {
            outgoing[source].push(destination as u32);
            incoming[destination].push(source as u32);
        }
        for row in outgoing.iter_mut().chain(&mut incoming) {
            row.sort_unstable();
        }
        GraphProjection {
            vertices: (0..6)
                .map(|ordinal| GraphVertex {
                    tenant: tenant.clone(),
                    id: ResourceId::parse(format!("v{ordinal}")).unwrap(),
                })
                .collect(),
            outgoing_offsets: offsets(&outgoing),
            outgoing_neighbors: outgoing.into_iter().flatten().collect(),
            incoming_offsets: offsets(&incoming),
            incoming_neighbors: incoming.into_iter().flatten().collect(),
        }
    }

    fn offsets(rows: &[Vec<u32>]) -> Vec<u64> {
        let mut output = vec![0_u64];
        for row in rows {
            output.push(output.last().copied().unwrap() + row.len() as u64);
        }
        output
    }

    fn config() -> CommunityConfig {
        CommunityConfig {
            resolution: 1.0,
            tolerance: 1.0e-10,
            max_local_passes: 64,
            max_levels: 8,
            seed: 7,
        }
    }

    fn hierarchy_plan() -> CommunityHierarchyPlan {
        let run_spec =
            RunSpec::new(32 * 1024, 32 * 1024, CommitSeq(61), b"community-hierarchy").unwrap();
        CommunityHierarchyPlan {
            maximum_batch_vertices: 2,
            algorithm: DiskAlgorithmBudget {
                graph: cognivium_graph_analytics_api::GraphReadBudget {
                    maximum_io_units: 1_000_000,
                    maximum_decoded_bytes: 64 * 1024 * 1024,
                    maximum_edges: 1_000_000,
                },
                maximum_scratch_bytes: 2 * 1024 * 1024,
            },
            external: ExternalBuildPlan {
                memory: IndexMemoryEstimate::new(2 * 1024 * 1024, 0).unwrap(),
                run_memory_bytes: 4 * 1024,
                maximum_scratch_bytes: 32 * 1024 * 1024,
                maximum_workspace_bytes: 40 * 1024 * 1024,
                maximum_scratch_entries: 64,
                maximum_final_bytes: 8 * 1024 * 1024,
                final_file_count: 6,
                fan_in: 2,
                maximum_runs: 32,
                maximum_merge_passes: 8,
            },
            run_spec,
            weighted_file_spec: FileSpec {
                kind: FileKind::WeightedLevel,
                page_payload_bytes: 32 * 1024,
                default_codec: PageCodecKey::lz4_fast(),
                snapshot: 61,
                config_digest: run_spec.config_digest,
            },
            codecs: PageCodecRuntime::isolated_with_builtins(),
            maximum_root_bytes: 64 * 1024,
            extent_bytes: 256 * 1024,
        }
    }

    #[test]
    fn disk_hierarchy_matches_native_oracle_and_reclaims_all_levels() {
        let _louvain_output_mode = DiskCommunityKind::Louvain;
        let graph = graph();
        graph.verify().unwrap();
        let initial =
            OriginalWeightedLevel::new(&graph, GraphOrdinalRange::new(0, 5).unwrap()).unwrap();
        let plan = hierarchy_plan();
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, plan.external.workspace_plan()).unwrap();
        let result = hierarchical_louvain(&initial, config(), &mut workspace, &plan).unwrap();
        let execution = NativeGraphAnalytics::new()
            .execute(
                &graph,
                &AnalyticsRequest::Louvain(config()),
                &mut ResourceBudget::new(100_000, 0, Deadline::after(Duration::from_secs(10))),
            )
            .unwrap();
        let AnalyticsOutput::Memberships(expected) = execution.output else {
            panic!("native hierarchy returned another output kind");
        };
        assert_eq!(
            result.memberships,
            expected
                .iter()
                .map(|membership| membership.community)
                .collect::<Vec<_>>()
        );
        assert_eq!(result.levels, execution.iterations);
        assert!(result.levels > 1);
        assert!(result.initial_runs > 0);
        assert!(result.graph.backend_reads > 0);
        assert_eq!(workspace.usage().scratch_current_entries, 0);

        let mut leiden_inner = MemoryWorkspace::default();
        let mut leiden_workspace =
            TrackedArtifactBuildWorkspace::new(&mut leiden_inner, plan.external.workspace_plan())
                .unwrap();
        let leiden = hierarchical_leiden(
            &initial,
            &graph,
            GraphOrdinalRange::new(0, 5).unwrap(),
            config(),
            &mut leiden_workspace,
            &plan,
        )
        .unwrap();
        let leiden_execution = NativeGraphAnalytics::new()
            .execute(
                &graph,
                &AnalyticsRequest::Leiden(config()),
                &mut ResourceBudget::new(100_000, 0, Deadline::after(Duration::from_secs(10))),
            )
            .unwrap();
        let AnalyticsOutput::Memberships(leiden_expected) = leiden_execution.output else {
            panic!("native Leiden returned another output kind");
        };
        assert_eq!(
            leiden.memberships,
            leiden_expected
                .iter()
                .map(|membership| membership.community)
                .collect::<Vec<_>>()
        );
        assert_eq!(leiden.levels, leiden_execution.iterations);
        assert_eq!(leiden_workspace.usage().scratch_current_entries, 0);

        let mut staged = Vec::new();
        let mut append = |record| {
            staged.push(record);
            Ok(())
        };
        let mut sink =
            StagingResultSink::new(StagingResultKind::Memberships, 6, &mut append).unwrap();
        let streamed = community_memberships(
            &graph,
            &TenantId::parse("tenant").unwrap(),
            GraphOrdinalRange::new(0, 5).unwrap(),
            "leiden",
            DiskCommunityKind::Leiden,
            config(),
            &mut sink,
            &mut leiden_workspace,
            &plan,
        )
        .unwrap();
        assert_eq!(streamed.algorithm.output_rows, 6);
        assert_eq!(streamed.levels, leiden_execution.iterations);
        assert_eq!(sink.finish().unwrap().rows, 6);
        drop(sink);
        assert_eq!(staged.len(), 6);
    }
}
