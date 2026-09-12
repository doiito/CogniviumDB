use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use cognivium_analyzer_unicode::UnicodeAnalyzer;
use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::memory::{IndexMemoryEstimate, index_delta_memory_bytes};
use cognivium_index_api::{
    AnalyzerLimits, ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter,
    DeltaOperation, ExternalBuildPlan, ExternalBuildSourceShape, IndexDelta, IndexDeltaSource,
    ScratchArtifact, ScratchId,
};
use cognivium_types::{CommitSeq, ProviderId, ResourceId, TenantId};

use super::chunk::spill_chunks;
use super::layout::DirectorySpiller;
use super::merge::merge_runs;
use super::plan::run_spec;
use super::record::RunValue;
use super::run::RunReader;
use super::workspace::TrackedWorkspace;
use crate::PagedFullTextConfig;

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
        self.scratch.insert(id, bytes.clone());
        Ok(ScratchArtifact {
            id,
            bytes: bytes.len() as u64,
            digest: Digest::blake3(&bytes),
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

    fn write_final(
        &mut self,
        _name: &str,
        _emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile> {
        Err(StableError::new("TEST_UNEXPECTED", "no final expected"))
    }
}

#[derive(Debug)]
struct VecSource {
    shape: ExternalBuildSourceShape,
    records: std::vec::IntoIter<IndexDelta>,
}

impl IndexDeltaSource for VecSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        Ok(self.records.next())
    }
}

fn analyzer() -> UnicodeAnalyzer {
    UnicodeAnalyzer::new(
        ProviderId::parse("builtin.analyzer.unicode").unwrap(),
        AnalyzerLimits {
            max_input_bytes: 1024 * 1024,
            max_tokens: 100_000,
            max_term_bytes: 4_096,
        },
    )
    .unwrap()
}

fn delta(sequence: u64, id: &str, text: &str) -> IndexDelta {
    IndexDelta {
        commit_seq: CommitSeq(sequence),
        tenant: TenantId::parse("tenant").unwrap(),
        resource_id: ResourceId::parse(id).unwrap(),
        operation: DeltaOperation::Upsert,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: Some(text.to_owned()),
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    }
}

fn source(records: Vec<IndexDelta>, snapshot: CommitSeq) -> VecSource {
    let bytes = records
        .iter()
        .map(index_delta_memory_bytes)
        .try_fold(0_u64, |total, value| {
            total
                .checked_add(value?)
                .ok_or_else(|| StableError::new("TEST_LIMIT", "source bytes overflow"))
        })
        .unwrap();
    let maximum_record_bytes = records
        .iter()
        .map(index_delta_memory_bytes)
        .map(|value| value.unwrap())
        .max()
        .unwrap_or(0);
    let maximum_text_bytes = records
        .iter()
        .map(|delta| delta.text.as_ref().map_or(0_u64, |text| text.len() as u64))
        .max()
        .unwrap_or(0);
    VecSource {
        shape: ExternalBuildSourceShape {
            snapshot,
            maximum_records: records.len() as u64,
            maximum_input_bytes: bytes,
            maximum_record_bytes,
            maximum_text_bytes,
        },
        records: records.into_iter(),
    }
}

fn plan(run_memory_bytes: u64, fan_in: u16) -> ExternalBuildPlan {
    ExternalBuildPlan {
        memory: IndexMemoryEstimate::new(128 * 1024 * 1024, 0).unwrap(),
        run_memory_bytes,
        maximum_scratch_bytes: 1024 * 1024 * 1024,
        maximum_workspace_bytes: 2 * 1024 * 1024 * 1024,
        maximum_scratch_entries: 256,
        maximum_final_bytes: 1024 * 1024 * 1024,
        final_file_count: 3,
        fan_in,
        maximum_runs: 128,
        maximum_merge_passes: 16,
    }
}

#[test]
fn chunks_and_multi_pass_merge_are_sorted_verified_and_scratch_bounded() {
    let config = PagedFullTextConfig {
        data_page_bytes: 16 * 1024,
        ..PagedFullTextConfig::default()
    };
    let canonical = serde_json::to_vec(&config).unwrap();
    let spec = run_spec(&config, &canonical, CommitSeq(40)).unwrap();
    let records: Vec<_> = (1..=40)
        .map(|index| {
            delta(
                index,
                &format!("doc-{index:03}"),
                "database agent memory 数据库",
            )
        })
        .collect();
    let mut source = source(records, spec.snapshot);
    let mut inner = MemoryWorkspace::default();
    let build_plan = plan(4 * 1024, 2);
    let mut workspace = TrackedWorkspace::new(
        &mut inner,
        build_plan.maximum_scratch_bytes,
        build_plan.maximum_scratch_entries,
        build_plan.maximum_final_bytes,
        build_plan.final_file_count,
    )
    .unwrap();
    let spilled = spill_chunks(
        &mut source,
        &mut workspace,
        &analyzer(),
        &config,
        spec,
        build_plan,
    )
    .unwrap();
    assert!(spilled.runs.len() > 2);
    assert_eq!(spilled.source_records, 40);
    assert_eq!(spilled.source_bytes, source.shape.maximum_input_bytes);
    let merged = merge_runs(spilled.runs, &mut workspace, spec, build_plan)
        .unwrap()
        .unwrap();
    assert!(merged.passes > 1);
    let mut reader = RunReader::open(merged.run.artifact.source.clone(), spec).unwrap();
    let mut count = 0_u64;
    while reader.next_record().unwrap().is_some() {
        count += 1;
    }
    assert_eq!(count, merged.run.summary.records);
    assert_eq!(workspace.usage().scratch_current_entries, 1);
    assert!(workspace.has_scratch());
    assert!(workspace.usage().scratch_peak_entries <= build_plan.maximum_scratch_entries);

    let mut final_reader = RunReader::open(merged.run.artifact.source.clone(), spec).unwrap();
    let mut directory_spiller = DirectorySpiller::new(&mut workspace, spec, build_plan);
    let data = crate::format::plan_data(
        &mut final_reader,
        &config,
        &cognivium_page_codec::PageCodecRuntime::isolated_with_builtins(),
        |entry| directory_spiller.push(entry),
    )
    .unwrap();
    let (directory_runs, directory_entries, directory_payload_bytes) =
        directory_spiller.finish().unwrap();
    assert_eq!(directory_entries, data.directory_entry_count);
    assert!(directory_payload_bytes > 0);
    let directory = merge_runs(directory_runs, &mut workspace, spec, build_plan)
        .unwrap()
        .unwrap();
    let directory_source = directory.run.artifact.source.clone();
    let mut directory_reader = RunReader::open(directory_source.clone(), spec).unwrap();
    let mut observed_entries = 0_u64;
    let mut decoded_entries = Vec::new();
    while let Some(record) = directory_reader.next_record().unwrap() {
        let RunValue::Directory(entry) = record.value else {
            panic!("directory run contains another record kind");
        };
        decoded_entries.push(entry);
        observed_entries += 1;
    }
    assert_eq!(observed_entries, directory_entries);
    let directory_plan =
        crate::format::plan_directory(directory_source.clone(), spec, &config).unwrap();
    let mut emitter = crate::format::DirectoryStreamEmitter::new(
        Some(directory_source),
        spec,
        config.clone(),
        directory_plan,
    );
    let mut streamed_directory = Vec::new();
    emitter.emit(&mut streamed_directory).unwrap();
    let buffered_directory = crate::format::build_directory(decoded_entries, &config).unwrap();
    assert_eq!(streamed_directory, buffered_directory);
}

#[test]
fn duplicate_document_across_chunks_fails_during_merge() {
    let config = PagedFullTextConfig {
        data_page_bytes: 16 * 1024,
        ..PagedFullTextConfig::default()
    };
    let canonical = serde_json::to_vec(&config).unwrap();
    let spec = run_spec(&config, &canonical, CommitSeq(3)).unwrap();
    let records = vec![
        delta(1, "duplicate", "first alpha"),
        delta(2, "other", "padding beta gamma delta epsilon"),
        delta(3, "duplicate", "second omega"),
    ];
    let mut source = source(records, spec.snapshot);
    let mut inner = MemoryWorkspace::default();
    let build_plan = plan(4 * 1024, 2);
    let mut workspace = TrackedWorkspace::new(
        &mut inner,
        build_plan.maximum_scratch_bytes,
        build_plan.maximum_scratch_entries,
        build_plan.maximum_final_bytes,
        build_plan.final_file_count,
    )
    .unwrap();
    let spilled = spill_chunks(
        &mut source,
        &mut workspace,
        &analyzer(),
        &config,
        spec,
        build_plan,
    )
    .unwrap();
    assert!(spilled.runs.len() >= 2);
    assert_eq!(
        merge_runs(spilled.runs, &mut workspace, spec, build_plan)
            .unwrap_err()
            .code,
        "PAGED_FULLTEXT_EXTERNAL_CORRUPT"
    );
}
