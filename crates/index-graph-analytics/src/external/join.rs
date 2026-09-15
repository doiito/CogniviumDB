use std::cmp::Ordering;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ExternalBuildPlan, TrackedArtifactBuildWorkspace,
};

use super::chunk::SpillRun;
use super::merge::merge_runs;
use super::ordinal::VertexOrdinalRun;
use super::record::{RecordKind, RunRecord};
use super::run::{RunReader, RunRecordSource, RunSpec};
use super::transform::spill_record_source;

const JOIN_CHAIN_DOMAIN: &[u8] = b"cognivium.graph-analytics.ordinal-join.v2\0";

#[derive(Debug)]
pub(crate) struct OrdinalEdgeRuns {
    pub(crate) forward: Option<SpillRun>,
    pub(crate) reverse: Option<SpillRun>,
    pub(crate) edges: u64,
    pub(crate) merge_passes: u16,
    pub(crate) proof_digest: Digest,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct OrdinalJoinPlan {
    pub(crate) run: RunSpec,
    pub(crate) build: ExternalBuildPlan,
    pub(crate) maximum_edges: u64,
    pub(crate) maximum_auxiliary_records: u64,
    pub(crate) maximum_auxiliary_payload_bytes: u64,
}

pub(crate) fn build_ordinal_edges(
    primary: &SpillRun,
    vertices: &VertexOrdinalRun,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    join: OrdinalJoinPlan,
) -> Result<OrdinalEdgeRuns> {
    let spec = join.run;
    let plan = join.build;
    let maximum_edges = join.maximum_edges;
    let maximum_auxiliary_records = join.maximum_auxiliary_records;
    let maximum_auxiliary_payload_bytes = join.maximum_auxiliary_payload_bytes;
    let primary_reader = open(primary, workspace, spec)?;
    let vertex_reader = open(&vertices.run, workspace, spec)?;
    let mut source_join = SourceJoin::new(primary_reader, vertex_reader);
    let destination_spill = spill_record_source(
        &mut source_join,
        workspace,
        spec,
        plan,
        maximum_edges.min(maximum_auxiliary_records),
        maximum_auxiliary_payload_bytes,
    )?;
    let edges = destination_spill.records;
    if edges > maximum_edges {
        return Err(limit("source join exceeds maximum graph edges"));
    }
    let _destination_payload_bytes = destination_spill.payload_bytes;
    let Some(destination) = merge_runs(destination_spill.runs, workspace, spec, plan)? else {
        return Ok(OrdinalEdgeRuns {
            forward: None,
            reverse: None,
            edges: 0,
            merge_passes: 0,
            proof_digest: empty_proof(spec),
        });
    };

    let forward = build_direction(
        &destination.run,
        vertices,
        workspace,
        join,
        RecordKind::ForwardOrdinal,
    )?;
    let reverse = build_direction(
        &destination.run,
        vertices,
        workspace,
        join,
        RecordKind::ReverseOrdinal,
    )?;
    if forward.0 != edges || reverse.0 != edges {
        return Err(corrupt(
            "forward and reverse ordinal joins have different edge counts",
        ));
    }
    workspace.remove_scratch(destination.run.artifact.id)?;
    let passes = destination
        .passes
        .checked_add(forward.2)
        .and_then(|value| value.checked_add(reverse.2))
        .filter(|value| *value <= plan.maximum_merge_passes)
        .ok_or_else(|| limit("ordinal join merge passes exceed frozen plan"))?;
    let mut proof = blake3::Hasher::new();
    proof.update(JOIN_CHAIN_DOMAIN);
    proof.update(&spec.snapshot.0.to_le_bytes());
    proof.update(&spec.config_digest);
    proof.update(&edges.to_le_bytes());
    update_optional_run(&mut proof, forward.1.as_ref());
    update_optional_run(&mut proof, reverse.1.as_ref());
    Ok(OrdinalEdgeRuns {
        forward: forward.1,
        reverse: reverse.1,
        edges,
        merge_passes: passes,
        proof_digest: Digest::from_blake3_bytes(*proof.finalize().as_bytes()),
    })
}

fn build_direction(
    destination: &SpillRun,
    vertices: &VertexOrdinalRun,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    join_plan: OrdinalJoinPlan,
    direction: RecordKind,
) -> Result<(u64, Option<SpillRun>, u16)> {
    let spec = join_plan.run;
    let plan = join_plan.build;
    let destination_reader = open(destination, workspace, spec)?;
    let vertex_reader = open(&vertices.run, workspace, spec)?;
    let mut join = DestinationJoin::new(destination_reader, vertex_reader, direction)?;
    let spilled = spill_record_source(
        &mut join,
        workspace,
        spec,
        plan,
        join_plan.maximum_edges,
        join_plan.maximum_auxiliary_payload_bytes,
    )?;
    let records = spilled.records;
    let _payload_bytes = spilled.payload_bytes;
    let merged = merge_runs(spilled.runs, workspace, spec, plan)?;
    Ok(match merged {
        Some(merged) => (records, Some(merged.run), merged.passes),
        None => (0, None, 0),
    })
}

fn open(
    run: &SpillRun,
    workspace: &TrackedArtifactBuildWorkspace<'_>,
    spec: RunSpec,
) -> Result<RunReader> {
    let artifact = workspace.open_scratch(run.artifact.id)?;
    if artifact.digest != run.artifact.digest || artifact.bytes != run.artifact.bytes {
        return Err(corrupt("graph run identity changed before ordinal join"));
    }
    RunReader::open(artifact.source, spec, &run.summary)
}

#[derive(Debug)]
struct VertexValue {
    tenant: Vec<u8>,
    vertex: Vec<u8>,
    ordinal: u32,
}

#[derive(Debug)]
struct VertexStream {
    reader: RunReader,
    next_ordinal: u64,
}

impl VertexStream {
    fn new(reader: RunReader) -> Self {
        Self {
            reader,
            next_ordinal: 0,
        }
    }

    fn next(&mut self) -> Result<Option<VertexValue>> {
        let Some(record) = self.reader.next_record()? else {
            return Ok(None);
        };
        if record.kind() != RecordKind::VertexOrdinal {
            return Err(corrupt("vertex ordinal run contains another record kind"));
        }
        let key = record.key_fields()?;
        let value = record.value_fields()?;
        let ([tenant, vertex], [ordinal]) = (key.as_slice(), value.as_slice()) else {
            return Err(corrupt("vertex ordinal record field count differs"));
        };
        if ordinal.len() != 4 {
            return Err(corrupt("vertex ordinal width differs"));
        }
        let ordinal = u32::from_be_bytes(
            ordinal
                .as_ref()
                .try_into()
                .map_err(|_| corrupt("vertex ordinal width differs"))?,
        );
        if u64::from(ordinal) != self.next_ordinal {
            return Err(corrupt("vertex ordinal sequence is not contiguous"));
        }
        self.next_ordinal = self
            .next_ordinal
            .checked_add(1)
            .ok_or_else(|| limit("vertex ordinal sequence overflow"))?;
        if tenant.is_empty() || vertex.is_empty() {
            return Err(corrupt("vertex ordinal identity is empty"));
        }
        Ok(Some(VertexValue {
            tenant: tenant.to_vec(),
            vertex: vertex.to_vec(),
            ordinal,
        }))
    }
}

#[derive(Debug)]
struct SourceJoin {
    edges: RunReader,
    vertices: VertexStream,
    current_vertex: Option<VertexValue>,
}

impl SourceJoin {
    fn new(edges: RunReader, vertices: RunReader) -> Self {
        Self {
            edges,
            vertices: VertexStream::new(vertices),
            current_vertex: None,
        }
    }

    fn match_vertex(&mut self, tenant: &[u8], vertex: &[u8]) -> Result<u32> {
        loop {
            if self.current_vertex.is_none() {
                self.current_vertex = self.vertices.next()?;
            }
            let current = self
                .current_vertex
                .as_ref()
                .ok_or_else(|| corrupt("edge source has no vertex ordinal"))?;
            match compare_identity(&current.tenant, &current.vertex, tenant, vertex) {
                Ordering::Less => self.current_vertex = self.vertices.next()?,
                Ordering::Equal => return Ok(current.ordinal),
                Ordering::Greater => {
                    return Err(corrupt("edge source is missing from vertex ordinal run"));
                }
            }
        }
    }
}

impl RunRecordSource for SourceJoin {
    fn next_record(&mut self) -> Result<Option<RunRecord>> {
        while let Some(record) = self.edges.next_record()? {
            match record.kind() {
                RecordKind::Endpoint => continue,
                RecordKind::EdgeBySource => {}
                _ => {
                    return Err(corrupt(
                        "primary graph run contains an unexpected record kind",
                    ));
                }
            }
            let key = record.key_fields()?;
            let value = record.value_fields()?;
            let ([tenant, source, destination, claim], [relationship]) =
                (key.as_slice(), value.as_slice())
            else {
                return Err(corrupt("source edge record field count differs"));
            };
            let source_ordinal = self.match_vertex(tenant, source)?;
            return RunRecord::destination_join(
                text(tenant)?,
                text(source)?,
                text(destination)?,
                text(claim)?,
                text(relationship)?,
                source_ordinal,
            )
            .map(Some);
        }
        while self.vertices.next()?.is_some() {}
        Ok(None)
    }
}

#[derive(Debug)]
struct DestinationJoin {
    edges: RunReader,
    vertices: VertexStream,
    current_vertex: Option<VertexValue>,
    direction: RecordKind,
}

impl DestinationJoin {
    fn new(edges: RunReader, vertices: RunReader, direction: RecordKind) -> Result<Self> {
        if !matches!(
            direction,
            RecordKind::ForwardOrdinal | RecordKind::ReverseOrdinal
        ) {
            return Err(contract("ordinal join direction is invalid"));
        }
        Ok(Self {
            edges,
            vertices: VertexStream::new(vertices),
            current_vertex: None,
            direction,
        })
    }

    fn match_vertex(&mut self, tenant: &[u8], vertex: &[u8]) -> Result<u32> {
        loop {
            if self.current_vertex.is_none() {
                self.current_vertex = self.vertices.next()?;
            }
            let current = self
                .current_vertex
                .as_ref()
                .ok_or_else(|| corrupt("edge destination has no vertex ordinal"))?;
            match compare_identity(&current.tenant, &current.vertex, tenant, vertex) {
                Ordering::Less => self.current_vertex = self.vertices.next()?,
                Ordering::Equal => return Ok(current.ordinal),
                Ordering::Greater => {
                    return Err(corrupt(
                        "edge destination is missing from vertex ordinal run",
                    ));
                }
            }
        }
    }
}

impl RunRecordSource for DestinationJoin {
    fn next_record(&mut self) -> Result<Option<RunRecord>> {
        let Some(record) = self.edges.next_record()? else {
            while self.vertices.next()?.is_some() {}
            return Ok(None);
        };
        if record.kind() != RecordKind::DestinationJoin {
            return Err(corrupt("destination join run contains another record kind"));
        }
        let key = record.key_fields()?;
        let value = record.value_fields()?;
        let ([tenant, destination, _source, claim], [_relationship, source_ordinal]) =
            (key.as_slice(), value.as_slice())
        else {
            return Err(corrupt("destination join record field count differs"));
        };
        if source_ordinal.len() != 4 {
            return Err(corrupt("source ordinal width differs"));
        }
        let source_ordinal = u32::from_be_bytes(
            source_ordinal
                .as_ref()
                .try_into()
                .map_err(|_| corrupt("source ordinal width differs"))?,
        );
        let destination_ordinal = self.match_vertex(tenant, destination)?;
        RunRecord::ordinal_edge(
            self.direction,
            text(tenant)?,
            source_ordinal,
            destination_ordinal,
            text(claim)?,
        )
        .map(Some)
    }
}

fn compare_identity(
    left_tenant: &[u8],
    left_vertex: &[u8],
    right_tenant: &[u8],
    right_vertex: &[u8],
) -> Ordering {
    compare_field(left_tenant, right_tenant).then_with(|| compare_field(left_vertex, right_vertex))
}

fn compare_field(left: &[u8], right: &[u8]) -> Ordering {
    left.len().cmp(&right.len()).then_with(|| left.cmp(right))
}

fn text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| corrupt("graph join identity is not valid UTF-8"))
}

fn update_optional_run(hasher: &mut blake3::Hasher, run: Option<&SpillRun>) {
    match run {
        Some(run) => {
            hasher.update(&[1]);
            update_text(hasher, &run.artifact.digest.algorithm);
            update_text(hasher, &run.artifact.digest.value);
            hasher.update(&run.summary.records.to_le_bytes());
            hasher.update(&run.summary.payload_digest);
        }
        None => {
            hasher.update(&[0]);
        }
    }
}

fn empty_proof(spec: RunSpec) -> Digest {
    let mut proof = blake3::Hasher::new();
    proof.update(JOIN_CHAIN_DOMAIN);
    proof.update(&spec.snapshot.0.to_le_bytes());
    proof.update(&spec.config_digest);
    proof.update(&0_u64.to_le_bytes());
    proof.update(&[0, 0]);
    Digest::from_blake3_bytes(*proof.finalize().as_bytes())
}

fn update_text(hasher: &mut blake3::Hasher, value: &str) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value.as_bytes());
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_ORDINAL_JOIN", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;
    use std::sync::Arc;

    use cognivium_index_api::memory::IndexMemoryEstimate;
    use cognivium_index_api::{
        ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, ArtifactWorkspacePlan,
        ExternalBuildSourceShape, ScratchArtifact, ScratchId,
    };
    use cognivium_types::CommitSeq;

    use super::super::ordinal::build_vertex_ordinals;
    use super::super::run::RunEmitter;
    use super::*;

    #[derive(Debug)]
    struct Bytes(Vec<u8>);

    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let end = start + output.len();
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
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
                .ok_or_else(|| contract("missing test scratch"))?;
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
                .ok_or_else(|| contract("missing test scratch"))
        }

        fn write_final(
            &mut self,
            _name: &str,
            _emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            Err(contract("final output is outside join test"))
        }
    }

    fn spec() -> RunSpec {
        RunSpec::new(32 * 1024, 32 * 1024, CommitSeq(4), b"config").unwrap()
    }

    fn plan() -> ExternalBuildPlan {
        ExternalBuildPlan {
            memory: IndexMemoryEstimate::new(96 * 1024, 0).unwrap(),
            run_memory_bytes: 8 * 1024,
            maximum_scratch_bytes: 64 * 1024 * 1024,
            maximum_workspace_bytes: 80 * 1024 * 1024,
            maximum_scratch_entries: 128,
            maximum_final_bytes: 16 * 1024 * 1024,
            final_file_count: 6,
            fan_in: 2,
            maximum_runs: 64,
            maximum_merge_passes: 16,
        }
        .validate(ExternalBuildSourceShape {
            snapshot: CommitSeq(4),
            maximum_records: 1,
            maximum_input_bytes: 1,
            maximum_record_bytes: 1,
            maximum_text_bytes: 0,
        })
        .unwrap()
    }

    fn workspace_plan() -> ArtifactWorkspacePlan {
        plan().workspace_plan()
    }

    fn join_plan() -> OrdinalJoinPlan {
        OrdinalJoinPlan {
            run: spec(),
            build: plan(),
            maximum_edges: 10,
            maximum_auxiliary_records: 40,
            maximum_auxiliary_payload_bytes: 64 * 1024,
        }
    }

    fn primary(
        workspace: &mut TrackedArtifactBuildWorkspace<'_>,
        mut records: Vec<RunRecord>,
    ) -> SpillRun {
        records.sort_unstable();
        let mut emitter = RunEmitter::from_records(spec(), records).unwrap();
        let artifact = workspace.write_scratch(&mut emitter).unwrap();
        SpillRun {
            artifact,
            summary: emitter.summary().unwrap().clone(),
        }
    }

    fn read(run: &SpillRun, workspace: &TrackedArtifactBuildWorkspace<'_>) -> Vec<RunRecord> {
        let mut reader = open(run, workspace, spec()).unwrap();
        let mut records = Vec::new();
        while let Some(record) = reader.next_record().unwrap() {
            records.push(record);
        }
        records
    }

    #[test]
    fn source_and_destination_joins_produce_symmetric_sorted_edges() {
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, workspace_plan()).unwrap();
        let primary = primary(
            &mut workspace,
            vec![
                RunRecord::endpoint("tenant", "a").unwrap(),
                RunRecord::endpoint("tenant", "b").unwrap(),
                RunRecord::endpoint("tenant", "c").unwrap(),
                RunRecord::edge(
                    RecordKind::EdgeBySource,
                    "tenant",
                    "b",
                    "c",
                    "claim-2",
                    "rel",
                )
                .unwrap(),
                RunRecord::edge(
                    RecordKind::EdgeBySource,
                    "tenant",
                    "a",
                    "b",
                    "claim-1",
                    "rel",
                )
                .unwrap(),
            ],
        );
        let vertices = build_vertex_ordinals(&primary, &mut workspace, spec(), 10).unwrap();
        let output = build_ordinal_edges(&primary, &vertices, &mut workspace, join_plan()).unwrap();
        assert_eq!(output.edges, 2);
        assert!(output.merge_passes <= plan().maximum_merge_passes);
        assert!(output.forward.is_some());
        assert!(output.reverse.is_some());
        assert_ne!(output.proof_digest, Digest::blake3(b""));
        let forward = read(output.forward.as_ref().unwrap(), &workspace);
        let reverse = read(output.reverse.as_ref().unwrap(), &workspace);
        assert_eq!(forward.len(), reverse.len());
        assert!(
            forward
                .iter()
                .all(|record| record.kind() == RecordKind::ForwardOrdinal)
        );
        assert!(
            reverse
                .iter()
                .all(|record| record.kind() == RecordKind::ReverseOrdinal)
        );
        let pairs = |records: &[RunRecord]| {
            records
                .iter()
                .map(|record| {
                    let value = record.value_fields().unwrap();
                    (
                        u32::from_be_bytes(value[0].try_into().unwrap()),
                        u32::from_be_bytes(value[1].try_into().unwrap()),
                    )
                })
                .collect::<Vec<_>>()
        };
        let mut forward_pairs = pairs(&forward);
        let mut reverse_pairs = pairs(&reverse);
        forward_pairs.sort_unstable();
        reverse_pairs.sort_unstable();
        assert_eq!(forward_pairs, vec![(0, 1), (1, 2)]);
        assert_eq!(reverse_pairs, forward_pairs);
    }

    #[test]
    fn missing_endpoint_fails_closed_during_source_join() {
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, workspace_plan()).unwrap();
        let primary = primary(
            &mut workspace,
            vec![
                RunRecord::endpoint("tenant", "b").unwrap(),
                RunRecord::edge(RecordKind::EdgeBySource, "tenant", "a", "b", "claim", "rel")
                    .unwrap(),
            ],
        );
        let vertices = build_vertex_ordinals(&primary, &mut workspace, spec(), 10).unwrap();
        let error =
            build_ordinal_edges(&primary, &vertices, &mut workspace, join_plan()).unwrap_err();
        assert_eq!(error.code, "GRAPH_ANALYTICS_ORDINAL_JOIN");
    }
}
