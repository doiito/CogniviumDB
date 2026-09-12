use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::memory::{IndexMemoryEstimate, index_delta_memory_bytes};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, DeltaOperation,
    ExternalBuildPlan, ExternalBuildSourceShape, IndexDelta, IndexDeltaSource, ScratchArtifact,
    ScratchId, VectorMetric,
};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use super::chunk::spill_chunks;
use super::merge::merge_runs;
use super::run::{RunReader, RunSpec, maximum_record_bytes};
use super::workspace::TrackedWorkspace;
use crate::PagedVectorConfig;

#[derive(Debug)]
struct BytesSource(Vec<u8>);

impl ArtifactByteSource for BytesSource {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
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
    scratch: BTreeMap<ScratchId, Vec<u8>>,
}

impl ArtifactBuildWorkspace for MemoryWorkspace {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes)?;
        if bytes.len() as u64 > emitter.maximum_bytes() {
            return Err(StableError::new("TEST_LIMIT", "emitter exceeded maximum"));
        }
        self.next += 1;
        let id = ScratchId::from_workspace(self.next);
        let digest = Digest::blake3(&bytes);
        self.scratch.insert(id, bytes.clone());
        Ok(ScratchArtifact {
            id,
            bytes: bytes.len() as u64,
            digest,
            source: Arc::new(BytesSource(bytes)),
        })
    }

    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
        let bytes = self
            .scratch
            .get(&id)
            .cloned()
            .ok_or_else(|| StableError::new("TEST_MISSING", "scratch is missing"))?;
        Ok(ScratchArtifact {
            id,
            bytes: bytes.len() as u64,
            digest: Digest::blake3(&bytes),
            source: Arc::new(BytesSource(bytes)),
        })
    }

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        self.scratch
            .remove(&id)
            .map(|_| ())
            .ok_or_else(|| StableError::new("TEST_MISSING", "scratch is missing"))
    }

    fn write_final(&mut self, _: &str, _: &mut dyn ArtifactFileEmitter) -> Result<ArtifactFile> {
        unreachable!("merge tests do not write final artifacts")
    }
}

#[derive(Debug)]
struct VecDeltaSource {
    shape: ExternalBuildSourceShape,
    records: std::vec::IntoIter<IndexDelta>,
}

impl IndexDeltaSource for VecDeltaSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        Ok(self.records.next())
    }
}

fn delta(sequence: u64, resource: &str, operation: DeltaOperation, vector: bool) -> IndexDelta {
    IndexDelta {
        commit_seq: CommitSeq(sequence),
        tenant: TenantId::parse("tenant").unwrap(),
        resource_id: ResourceId::parse(resource).unwrap(),
        operation,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: None,
        vector: vector.then(|| vec![sequence as f32 + 1.0, 2.0, 3.0, 4.0]),
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    }
}

fn config() -> PagedVectorConfig {
    PagedVectorConfig {
        dimension: 4,
        metric: VectorMetric::Cosine,
        ..PagedVectorConfig::default()
    }
}

fn spec() -> RunSpec {
    RunSpec {
        dimension: 4,
        metric: VectorMetric::Cosine,
        page_payload_bytes: maximum_record_bytes(4).unwrap(),
        snapshot: CommitSeq(9),
        config_digest: *blake3::hash(b"config").as_bytes(),
    }
}

fn plan(run_memory_bytes: u64, fan_in: u16) -> ExternalBuildPlan {
    ExternalBuildPlan {
        memory: IndexMemoryEstimate::new(run_memory_bytes * 3, 0).unwrap(),
        run_memory_bytes,
        maximum_scratch_bytes: 100_000_000,
        maximum_scratch_entries: 128,
        maximum_final_bytes: 10_000_000,
        final_file_count: 3,
        fan_in,
        maximum_runs: 64,
        maximum_merge_passes: 16,
    }
}

fn source(records: Vec<IndexDelta>) -> VecDeltaSource {
    let bytes = records
        .iter()
        .map(index_delta_memory_bytes)
        .try_fold(0_u64, |total, value| {
            total
                .checked_add(value?)
                .ok_or_else(|| StableError::new("TEST_LIMIT", "source bytes overflow"))
        })
        .unwrap();
    VecDeltaSource {
        shape: ExternalBuildSourceShape {
            snapshot: CommitSeq(9),
            maximum_records: records.len() as u64,
            maximum_input_bytes: bytes,
        },
        records: records.into_iter(),
    }
}

fn build(records: Vec<IndexDelta>, run_memory_bytes: u64, fan_in: u16) -> (Vec<u8>, u16, u64) {
    let mut inner = MemoryWorkspace::default();
    let mut workspace = TrackedWorkspace::new(&mut inner);
    let mut source = source(records);
    let plan = plan(run_memory_bytes, fan_in);
    let spilled = spill_chunks(&mut source, &mut workspace, &config(), spec(), plan).unwrap();
    let source_records = spilled.source_records;
    assert_eq!(spilled.source_bytes, source.shape.maximum_input_bytes);
    let merged = merge_runs(spilled.runs, &mut workspace, spec(), plan)
        .unwrap()
        .unwrap();
    let mut bytes = vec![0; merged.run.artifact.bytes as usize];
    merged
        .run
        .artifact
        .source
        .read_exact_at(0, &mut bytes)
        .unwrap();
    assert!(workspace.has_scratch());
    let usage = workspace.usage();
    assert_eq!(usage.scratch_current_entries, 1);
    (bytes, merged.passes, source_records)
}

#[test]
fn chunks_and_multiround_merge_choose_exact_winners_and_drop_tombstones() {
    let records = vec![
        delta(1, "a", DeltaOperation::Upsert, true),
        delta(2, "b", DeltaOperation::Upsert, true),
        delta(3, "a", DeltaOperation::Upsert, true),
        delta(4, "c", DeltaOperation::Delete, false),
        delta(5, "d", DeltaOperation::Upsert, true),
        delta(6, "d", DeltaOperation::Delete, false),
        delta(7, "noop", DeltaOperation::Noop, false),
    ];
    let one_record_memory = index_delta_memory_bytes(&records[0]).unwrap() + 168;
    let (bytes, passes, source_records) = build(records, one_record_memory, 2);
    assert!(passes >= 2);
    assert_eq!(source_records, 7);
    let mut reader = RunReader::open(Arc::new(BytesSource(bytes)), spec()).unwrap();
    let mut output = Vec::new();
    while let Some(record) = reader.next_record().unwrap() {
        output.push(record);
    }
    assert_eq!(output.len(), 2);
    assert_eq!(output[0].key.id, "a");
    assert_eq!(output[0].commit, CommitSeq(3));
    assert_eq!(output[1].key.id, "b");
    assert_eq!(output[1].commit, CommitSeq(2));
}

#[test]
fn final_run_is_identical_across_chunk_boundaries_and_fan_in() {
    let records = vec![
        delta(1, "a", DeltaOperation::Upsert, true),
        delta(2, "b", DeltaOperation::Upsert, true),
        delta(3, "a", DeltaOperation::Delete, false),
        delta(4, "c", DeltaOperation::Upsert, true),
        delta(4, "c", DeltaOperation::Delete, false),
        delta(5, "d", DeltaOperation::Upsert, true),
    ];
    let one = index_delta_memory_bytes(&records[0]).unwrap() + 168;
    let (small, _, _) = build(records.clone(), one, 2);
    let (large, _, _) = build(records, one * 64, 16);
    assert_eq!(small, large);
    assert_eq!(Digest::blake3(&small), Digest::blake3(&large));
}

#[test]
fn empty_source_creates_no_scratch_run() {
    let mut inner = MemoryWorkspace::default();
    let mut workspace = TrackedWorkspace::new(&mut inner);
    let mut source = source(Vec::new());
    let plan = plan(1024, 4);
    let spilled = spill_chunks(&mut source, &mut workspace, &config(), spec(), plan).unwrap();
    assert!(spilled.runs.is_empty());
    assert!(
        merge_runs(spilled.runs, &mut workspace, spec(), plan)
            .unwrap()
            .is_none()
    );
    assert_eq!(workspace.usage(), Default::default());
}
