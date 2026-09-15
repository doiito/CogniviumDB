use std::fmt;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_graph_analytics_api::GraphReadBudget;
use cognivium_index_api::{
    ArtifactBuildWorkspace, ExternalBuildPlan, ScratchArtifact, TrackedArtifactBuildWorkspace,
};
use cognivium_page_codec::PageCodecRuntime;

use super::algorithm::weighted::{
    DiskWeightedLevel, WeightedEdge, WeightedEdgeVisitor, WeightedLevelAccess, WeightedReadReceipt,
};
use super::chunk::SpillRun;
use super::record::RunRecord;
use super::run::{RunEmitter, RunSpec, maximum_run_bytes};
use super::weighted_level::{
    WeightedRecordSource, WeightedRecordSourceFactory, create_weighted_level_emitter,
    weighted_run_factory,
};
use super::weighted_merge::{WeightedSpillRun, merge_weighted_runs};
use crate::format_v2::envelope::{FILE_FOOTER_BYTES, FILE_HEADER_BYTES, FileKind, FileSpec};
use crate::format_v2::page::PAGE_HEADER_BYTES;
use crate::format_v2::weighted::WeightedLevelRecord;
use crate::range::weighted::WeightedRangeReader;

const RECORD_MEMORY_CHARGE: u64 = 256;

#[derive(Debug)]
pub(crate) struct MaterializedWeightedLevel {
    pub(crate) artifact: ScratchArtifact,
    pub(crate) access: DiskWeightedLevel,
    pub(crate) source_read: WeightedReadReceipt,
    pub(crate) initial_runs: u32,
    pub(crate) merge_passes: u16,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn aggregate_weighted_level(
    level: &dyn WeightedLevelAccess,
    partition: &[u32],
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    run_spec: RunSpec,
    plan: ExternalBuildPlan,
    graph_budget: GraphReadBudget,
    file_spec: FileSpec,
    codecs: PageCodecRuntime,
    maximum_root_bytes: u32,
    extent_bytes: u32,
) -> Result<MaterializedWeightedLevel> {
    if file_spec.kind != FileKind::WeightedLevel
        || file_spec.snapshot != run_spec.snapshot.0
        || file_spec.config_digest != run_spec.config_digest
    {
        return Err(contract(
            "weighted aggregation file and run identity differ",
        ));
    }
    let (communities, label_bytes) = validate_partition(level.vertex_count(), partition)?;
    let chunk_bytes = plan
        .run_memory_bytes
        .checked_sub(label_bytes)
        .ok_or_else(|| limit("weighted partition labels exhaust run memory"))?;
    let chunk_capacity = chunk_bytes / RECORD_MEMORY_CHARGE;
    if chunk_capacity == 0 {
        return Err(limit("weighted run memory cannot hold one mapped record"));
    }
    let maximum_runs = level.maximum_records().div_ceil(chunk_capacity);
    if maximum_runs > u64::from(plan.maximum_runs) {
        return Err(limit("weighted aggregation exceeds initial run bound"));
    }
    let required_passes = merge_depth(maximum_runs, plan.fan_in)?;
    if required_passes > plan.maximum_merge_passes {
        return Err(limit("weighted aggregation exceeds merge pass bound"));
    }
    preflight_workspace(
        level.maximum_records(),
        chunk_capacity,
        maximum_runs,
        workspace,
        plan,
        file_spec,
        &codecs,
        maximum_root_bytes,
    )?;
    let chunk_capacity = usize::try_from(chunk_capacity)
        .map_err(|_| limit("weighted chunk capacity exceeds address space"))?;
    let mut collector = AggregateCollector {
        partition,
        communities,
        workspace,
        run_spec,
        plan,
        chunk_capacity,
        chunk: Vec::new(),
        runs: Vec::new(),
        input_records: 0,
        input_weight: 0,
    };
    collector
        .chunk
        .try_reserve_exact(chunk_capacity)
        .map_err(|_| limit("weighted chunk allocation failed"))?;
    let source_read = level.scan(graph_budget, &mut collector)?;
    collector.finish()?;
    if collector.input_records != source_read.records
        || collector.input_weight != source_read.total_weight
    {
        return Err(corrupt("weighted aggregation source receipt differs"));
    }
    let initial_runs = u32::try_from(collector.runs.len())
        .map_err(|_| limit("weighted initial run count exceeds u32"))?;
    let merged = merge_weighted_runs(
        std::mem::take(&mut collector.runs),
        collector.workspace,
        run_spec,
        plan,
    )?;
    let merge_passes = merged.as_ref().map_or(0, |result| result.passes);
    let (expected_records, expected_weight, records, merged_id) = match merged {
        Some(result) => {
            let opened = collector
                .workspace
                .open_scratch(result.run.run.artifact.id)?;
            if opened.digest != result.run.run.artifact.digest
                || opened.bytes != result.run.run.artifact.bytes
            {
                return Err(corrupt("weighted final run identity changed"));
            }
            (
                result.run.run.summary.records,
                result.run.total_weight,
                weighted_run_factory(opened.source, run_spec, result.run.run.summary),
                Some(result.run.run.artifact.id),
            )
        }
        None => (
            0,
            0,
            Arc::new(EmptyFactory) as Arc<dyn WeightedRecordSourceFactory>,
            None,
        ),
    };
    if expected_weight != source_read.total_weight {
        return Err(corrupt(
            "weighted aggregation did not conserve total weight",
        ));
    }
    let mut emitter = create_weighted_level_emitter(
        file_spec,
        communities,
        expected_records,
        expected_weight,
        maximum_root_bytes,
        codecs.clone(),
        records,
    )?;
    let artifact = collector.workspace.write_scratch(&mut emitter)?;
    let (reader, _) = WeightedRangeReader::open_verified(
        artifact.source.clone(),
        file_spec,
        codecs,
        extent_bytes,
        maximum_root_bytes,
    )?;
    if reader.root().records != expected_records
        || reader.root().total_weight != expected_weight
        || reader.root().vertices != communities
    {
        return Err(corrupt("materialized weighted level summary differs"));
    }
    if let Some(id) = merged_id {
        collector.workspace.remove_scratch(id)?;
    }
    Ok(MaterializedWeightedLevel {
        artifact,
        access: DiskWeightedLevel::new(reader),
        source_read,
        initial_runs,
        merge_passes,
    })
}

struct AggregateCollector<'a, 'w> {
    partition: &'a [u32],
    communities: u32,
    workspace: &'a mut TrackedArtifactBuildWorkspace<'w>,
    run_spec: RunSpec,
    plan: ExternalBuildPlan,
    chunk_capacity: usize,
    chunk: Vec<WeightedLevelRecord>,
    runs: Vec<WeightedSpillRun>,
    input_records: u64,
    input_weight: u64,
}

impl fmt::Debug for AggregateCollector<'_, '_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AggregateCollector")
            .field("communities", &self.communities)
            .field("chunk_capacity", &self.chunk_capacity)
            .field("chunk_records", &self.chunk.len())
            .field("runs", &self.runs.len())
            .field("input_records", &self.input_records)
            .field("input_weight", &self.input_weight)
            .finish()
    }
}

impl WeightedEdgeVisitor for AggregateCollector<'_, '_> {
    fn visit(&mut self, edge: WeightedEdge) -> Result<()> {
        let source = *self
            .partition
            .get(edge.source as usize)
            .ok_or_else(|| corrupt("weighted aggregation source exceeds partition"))?;
        let destination = *self
            .partition
            .get(edge.destination as usize)
            .ok_or_else(|| corrupt("weighted aggregation destination exceeds partition"))?;
        if source >= self.communities || destination >= self.communities || edge.weight == 0 {
            return Err(corrupt("weighted aggregation mapped edge is invalid"));
        }
        self.chunk.push(WeightedLevelRecord {
            source,
            destination,
            weight: edge.weight,
        });
        self.input_records = add(self.input_records, 1)?;
        self.input_weight = add(self.input_weight, edge.weight)?;
        if self.chunk.len() == self.chunk_capacity {
            self.spill()?;
        }
        Ok(())
    }
}

impl AggregateCollector<'_, '_> {
    fn finish(&mut self) -> Result<()> {
        if !self.chunk.is_empty() {
            self.spill()?;
        }
        Ok(())
    }

    fn spill(&mut self) -> Result<()> {
        if self.runs.len() >= self.plan.maximum_runs as usize {
            return Err(limit("weighted aggregation exceeded initial run count"));
        }
        self.chunk
            .sort_unstable_by_key(|record| (record.source, record.destination));
        let mut output = 0_usize;
        for input in 0..self.chunk.len() {
            if output > 0
                && (
                    self.chunk[output - 1].source,
                    self.chunk[output - 1].destination,
                ) == (self.chunk[input].source, self.chunk[input].destination)
            {
                self.chunk[output - 1].weight = self.chunk[output - 1]
                    .weight
                    .checked_add(self.chunk[input].weight)
                    .ok_or_else(|| limit("weighted chunk aggregation overflow"))?;
            } else {
                self.chunk[output] = self.chunk[input];
                output += 1;
            }
        }
        self.chunk.truncate(output);
        let total_weight = self
            .chunk
            .iter()
            .try_fold(0_u64, |sum, record| add(sum, record.weight))?;
        let mut records = Vec::new();
        records
            .try_reserve_exact(self.chunk.len())
            .map_err(|_| limit("weighted spill record allocation failed"))?;
        for record in &self.chunk {
            records.push(RunRecord::weighted_edge(
                record.source,
                record.destination,
                record.weight,
            )?);
        }
        let mut emitter = RunEmitter::from_records(self.run_spec, records)?;
        let artifact = self.workspace.write_scratch(&mut emitter)?;
        let summary = emitter
            .summary()
            .cloned()
            .ok_or_else(|| contract("weighted spill emitter returned no summary"))?;
        if artifact.bytes != summary.file_bytes {
            return Err(contract("weighted spill workspace receipt differs"));
        }
        self.runs.push(WeightedSpillRun {
            run: SpillRun { artifact, summary },
            total_weight,
        });
        self.chunk.clear();
        Ok(())
    }
}

#[derive(Debug)]
struct EmptyFactory;

#[derive(Debug)]
struct EmptySource;

impl WeightedRecordSourceFactory for EmptyFactory {
    fn open(&self) -> Result<Box<dyn WeightedRecordSource>> {
        Ok(Box::new(EmptySource))
    }
}

impl WeightedRecordSource for EmptySource {
    fn next_record(&mut self) -> Result<Option<WeightedLevelRecord>> {
        Ok(None)
    }
}

fn validate_partition(vertices: u32, partition: &[u32]) -> Result<(u32, u64)> {
    if vertices == 0 || partition.len() != vertices as usize {
        return Err(contract("weighted partition length differs from level"));
    }
    let maximum = partition
        .iter()
        .copied()
        .max()
        .ok_or_else(|| contract("weighted partition is empty"))?;
    let communities = maximum
        .checked_add(1)
        .ok_or_else(|| limit("weighted community count overflow"))?;
    let mut seen = Vec::new();
    seen.try_reserve_exact(communities as usize)
        .map_err(|_| limit("weighted partition validation allocation failed"))?;
    seen.resize(communities as usize, false);
    for community in partition {
        seen[*community as usize] = true;
    }
    if seen.iter().any(|present| !present) {
        return Err(contract("weighted partition labels are not dense"));
    }
    Ok((communities, seen.capacity() as u64))
}

fn merge_depth(mut runs: u64, fan_in: u16) -> Result<u16> {
    if !(2..=64).contains(&fan_in) {
        return Err(contract("weighted aggregation fan-in is invalid"));
    }
    let mut passes = 0_u16;
    while runs > 1 {
        runs = runs.div_ceil(u64::from(fan_in));
        passes = passes
            .checked_add(1)
            .ok_or_else(|| limit("weighted aggregation merge depth overflow"))?;
    }
    Ok(passes)
}

#[allow(clippy::too_many_arguments)]
fn preflight_workspace(
    maximum_records: u64,
    chunk_capacity: u64,
    maximum_runs: u64,
    workspace: &TrackedArtifactBuildWorkspace<'_>,
    plan: ExternalBuildPlan,
    file_spec: FileSpec,
    codecs: &PageCodecRuntime,
    maximum_root_bytes: u32,
) -> Result<()> {
    let encoded_record = RunRecord::weighted_edge(0, 0, 1)?.encoded_bytes()? as u64;
    let run_payload = multiply(chunk_capacity, encoded_record)?;
    let one_initial = maximum_run_bytes(chunk_capacity, run_payload)?;
    let initial_bytes = multiply(maximum_runs, one_initial)?;
    let merge_peak = multiply(initial_bytes, 2)?;
    let final_run = maximum_run_bytes(maximum_records, multiply(maximum_records, encoded_record)?)?;

    let page_bytes = u64::from(file_spec.page_payload_bytes);
    let records_per_page = page_bytes
        .checked_sub(64)
        .map(|bytes| bytes / 16)
        .filter(|records| *records > 0)
        .ok_or_else(|| limit("weighted page cannot contain one record"))?;
    let data_pages = maximum_records.div_ceil(records_per_page);
    let root_decoded = add(64, multiply(data_pages, 48)?)?;
    if root_decoded > u64::from(maximum_root_bytes) {
        return Err(limit("weighted root upper bound exceeds resident limit"));
    }
    let root_pages = root_decoded.div_ceil(page_bytes).max(1);
    let total_pages = add(data_pages, root_pages)?;
    let maximum_encoded = u64::try_from(
        codecs
            .registry()
            .require(file_spec.default_codec)?
            .maximum_encoded_bytes(file_spec.page_payload_bytes as usize)?,
    )
    .map_err(|_| limit("weighted codec bound exceeds u64"))?;
    let weighted_file = add(
        add(FILE_HEADER_BYTES as u64, FILE_FOOTER_BYTES as u64)?,
        multiply(total_pages, add(PAGE_HEADER_BYTES as u64, maximum_encoded)?)?,
    )?;
    let publication_peak = add(final_run, weighted_file)?;
    let required_increment = merge_peak.max(publication_peak);
    let usage = workspace.usage();
    if add(usage.scratch_current_bytes, required_increment)? > plan.maximum_scratch_bytes {
        return Err(limit(
            "weighted aggregation exceeds scratch byte bound before graph read",
        ));
    }
    let transient_entries = if maximum_runs == 0 {
        1
    } else {
        maximum_runs
            .checked_add(1)
            .ok_or_else(|| limit("weighted aggregation scratch entry projection overflow"))?
    };
    if add(u64::from(usage.scratch_current_entries), transient_entries)?
        > u64::from(plan.maximum_scratch_entries)
    {
        return Err(limit(
            "weighted aggregation exceeds scratch entry bound before graph read",
        ));
    }
    Ok(())
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("weighted aggregation integer overflow"))
}

fn multiply(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right)
        .ok_or_else(|| limit("weighted aggregation byte projection overflow"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_WEIGHTED_AGGREGATION", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;
    use std::sync::atomic::{AtomicU64, Ordering};

    use cognivium_common::Digest;
    use cognivium_graph_analytics_api::GraphReadReceipt;
    use cognivium_index_api::memory::IndexMemoryEstimate;
    use cognivium_index_api::{ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, ScratchId};
    use cognivium_page_codec::PageCodecKey;
    use cognivium_types::CommitSeq;

    use super::*;

    #[derive(Debug)]
    struct VecLevel {
        vertices: u32,
        edges: Vec<WeightedEdge>,
        scans: AtomicU64,
    }

    impl WeightedLevelAccess for VecLevel {
        fn vertex_count(&self) -> u32 {
            self.vertices
        }

        fn maximum_records(&self) -> u64 {
            self.edges.len() as u64
        }

        fn scan(
            &self,
            budget: GraphReadBudget,
            visitor: &mut dyn WeightedEdgeVisitor,
        ) -> Result<WeightedReadReceipt> {
            budget.validate()?;
            self.scans.fetch_add(1, Ordering::Relaxed);
            let mut weight = 0_u64;
            for edge in &self.edges {
                visitor.visit(*edge)?;
                weight += edge.weight;
            }
            Ok(WeightedReadReceipt {
                graph: GraphReadReceipt {
                    adjacency_slices: self.vertices as u64,
                    decoded_edges: self.edges.len() as u64,
                    matched_edges: self.edges.len() as u64,
                    decoded_bytes: (self.edges.len() * 16) as u64,
                    checked_io_units: 1,
                    backend_reads: 1,
                    backend_bytes: (self.edges.len() * 16) as u64,
                },
                records: self.edges.len() as u64,
                total_weight: weight,
            })
        }

        fn scan_vertices(
            &self,
            _sorted_local_ordinals: &[u32],
            _budget: GraphReadBudget,
            _visitor: &mut dyn WeightedEdgeVisitor,
        ) -> Result<WeightedReadReceipt> {
            Err(contract("sparse scan is outside aggregation test"))
        }
    }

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

    impl cognivium_index_api::ArtifactBuildWorkspace for MemoryWorkspace {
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
                .ok_or_else(|| contract("missing aggregate test scratch"))?;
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
                .ok_or_else(|| contract("missing aggregate test scratch"))
        }

        fn write_final(
            &mut self,
            _name: &str,
            _emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            Err(contract("final output is outside aggregate test"))
        }
    }

    #[derive(Debug, Default)]
    struct Collect(Vec<WeightedEdge>);

    impl WeightedEdgeVisitor for Collect {
        fn visit(&mut self, edge: WeightedEdge) -> Result<()> {
            self.0.push(edge);
            Ok(())
        }
    }

    fn level() -> VecLevel {
        VecLevel {
            vertices: 4,
            edges: vec![
                WeightedEdge {
                    source: 0,
                    destination: 1,
                    weight: 2,
                },
                WeightedEdge {
                    source: 1,
                    destination: 0,
                    weight: 2,
                },
                WeightedEdge {
                    source: 1,
                    destination: 2,
                    weight: 1,
                },
                WeightedEdge {
                    source: 2,
                    destination: 1,
                    weight: 1,
                },
                WeightedEdge {
                    source: 2,
                    destination: 3,
                    weight: 1,
                },
                WeightedEdge {
                    source: 3,
                    destination: 2,
                    weight: 1,
                },
                WeightedEdge {
                    source: 3,
                    destination: 3,
                    weight: 2,
                },
            ],
            scans: AtomicU64::new(0),
        }
    }

    fn plan(maximum_runs: u32) -> ExternalBuildPlan {
        ExternalBuildPlan {
            memory: IndexMemoryEstimate::new(64 * 1024, 0).unwrap(),
            run_memory_bytes: 258,
            maximum_scratch_bytes: 16 * 1024 * 1024,
            maximum_workspace_bytes: 24 * 1024 * 1024,
            maximum_scratch_entries: 64,
            maximum_final_bytes: 8 * 1024 * 1024,
            final_file_count: 6,
            fan_in: 2,
            maximum_runs,
            maximum_merge_passes: 8,
        }
    }

    fn run_spec() -> RunSpec {
        RunSpec::new(32 * 1024, 32 * 1024, CommitSeq(53), b"weighted-aggregate").unwrap()
    }

    fn file_spec() -> FileSpec {
        FileSpec {
            kind: FileKind::WeightedLevel,
            page_payload_bytes: 32 * 1024,
            default_codec: PageCodecKey::lz4_fast(),
            snapshot: 53,
            config_digest: run_spec().config_digest,
        }
    }

    fn graph_budget() -> GraphReadBudget {
        GraphReadBudget {
            maximum_io_units: 100,
            maximum_decoded_bytes: 100_000,
            maximum_edges: 100,
        }
    }

    #[test]
    fn partition_spills_merges_materializes_and_reopens_one_level() {
        let level = level();
        let plan = plan(8);
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, plan.workspace_plan()).unwrap();
        let output = aggregate_weighted_level(
            &level,
            &[0, 0, 1, 1],
            &mut workspace,
            run_spec(),
            plan,
            graph_budget(),
            file_spec(),
            PageCodecRuntime::isolated_with_builtins(),
            64 * 1024,
            256 * 1024,
        )
        .unwrap();
        assert_eq!(output.initial_runs, 7);
        assert_eq!(output.merge_passes, 3);
        assert_eq!(output.source_read.records, 7);
        assert_eq!(workspace.usage().scratch_current_entries, 1);
        assert_eq!(
            workspace.open_scratch(output.artifact.id).unwrap().digest,
            output.artifact.digest
        );
        let mut collect = Collect::default();
        let receipt = output.access.scan(graph_budget(), &mut collect).unwrap();
        assert_eq!(
            collect.0,
            vec![
                WeightedEdge {
                    source: 0,
                    destination: 0,
                    weight: 4,
                },
                WeightedEdge {
                    source: 0,
                    destination: 1,
                    weight: 1,
                },
                WeightedEdge {
                    source: 1,
                    destination: 0,
                    weight: 1,
                },
                WeightedEdge {
                    source: 1,
                    destination: 1,
                    weight: 4,
                },
            ]
        );
        assert_eq!(receipt.total_weight, 10);
    }

    #[test]
    fn run_bound_fails_before_reading_the_source() {
        let level = level();
        let plan = plan(6);
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, plan.workspace_plan()).unwrap();
        assert!(
            aggregate_weighted_level(
                &level,
                &[0, 0, 1, 1],
                &mut workspace,
                run_spec(),
                plan,
                graph_budget(),
                file_spec(),
                PageCodecRuntime::isolated_with_builtins(),
                64 * 1024,
                256 * 1024,
            )
            .is_err()
        );
        assert_eq!(level.scans.load(Ordering::Relaxed), 0);
        assert_eq!(workspace.usage().scratch_current_entries, 0);
    }
}
