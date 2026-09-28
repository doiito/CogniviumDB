use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::memory::{IndexMemoryEstimate, index_delta_memory_bytes};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, DeltaOperation,
    ExternalBuildPlan, ExternalBuildSourceShape, ExternalIndexBuilder, FormatVersion, IndexDelta,
    IndexDeltaSource, ScratchArtifact, ScratchId, VectorMetric,
};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_types::{CommitSeq, ResourceId, TenantId};
use cognivium_vector_rabitq::SegmentedRaBitQ4;

use super::branches::{BranchEmitter, BranchReader};
use super::chunk::spill_chunks;
use super::final_data::{VerifiedFinalDataEmitter, plan_final_data};
use super::final_directory::{DirectFinalDirectoryEmitter, HierarchicalFinalDirectoryEmitter};
use super::layout::{LayoutEmitter, LayoutReader};
use super::merge::merge_runs;
use super::producer::{PagedExternalBuilder, plan_for};
use super::run::{RunReader, RunSpec, maximum_record_bytes, maximum_run_bytes};
use super::workspace::TrackedWorkspace;
use crate::config::{PagedVectorCandidateQuantization, PagedVectorCompression};
use crate::format::{build_page_routes, write_data, write_directory, write_routed_directory};
use crate::model::{DocumentKey, VectorRecord};
use crate::{
    ArtifactMetadata, DATA_FILE, DIRECTORY_FILE, META_FILE, PAGE_ROUTE_FILE, PagedVectorConfig,
    PagedVectorResources, QUANT_DATA_FILE, QUANT_DIRECTORY_FILE, QUANT_MODEL_FILE,
    QUANT_ROUTE_FILE,
};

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
    finals: BTreeMap<String, Vec<u8>>,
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

    fn write_final(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile> {
        if self.finals.contains_key(name) {
            return Err(StableError::new("TEST_DUPLICATE", "final already exists"));
        }
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes)?;
        if bytes.len() as u64 > emitter.maximum_bytes() {
            return Err(StableError::new("TEST_LIMIT", "emitter exceeded maximum"));
        }
        let file = ArtifactFile {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(&bytes),
        };
        self.finals.insert(name.to_owned(), bytes);
        Ok(file)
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
        curvature: 1.0,
        ..PagedVectorConfig::default()
    }
}

fn spec() -> RunSpec {
    RunSpec {
        dimension: 4,
        metric: VectorMetric::Cosine,
        curvature_bits: 1.0_f64.to_bits(),
        normalization: cognivium_index_api::VectorNormalization::None,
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
        maximum_workspace_bytes: 110_000_000,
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
    let maximum_record_bytes = records
        .iter()
        .map(index_delta_memory_bytes)
        .map(|value| value.unwrap())
        .max()
        .unwrap_or(0);
    VecDeltaSource {
        shape: ExternalBuildSourceShape {
            snapshot: CommitSeq(9),
            maximum_records: records.len() as u64,
            maximum_input_bytes: bytes,
            maximum_record_bytes,
            maximum_text_bytes: 0,
        },
        records: records.into_iter(),
    }
}

fn build(
    records: Vec<IndexDelta>,
    run_memory_bytes: u64,
    fan_in: u16,
) -> (Vec<u8>, u16, u64, crate::format::DataPlan) {
    let plan = plan(run_memory_bytes, fan_in);
    let mut inner = MemoryWorkspace::default();
    let mut workspace = TrackedWorkspace::new(&mut inner, plan.workspace_plan()).unwrap();
    let mut source = source(records);
    let maximum_run = maximum_run_bytes(spec(), source.shape.maximum_records).unwrap();
    let spilled = spill_chunks(
        &mut source,
        &mut workspace,
        &config(),
        spec(),
        plan,
        maximum_run,
        None,
    )
    .unwrap();
    let source_records = spilled.source_records;
    assert_eq!(spilled.source_bytes, source.shape.maximum_input_bytes);
    let merged = merge_runs(
        spilled.runs,
        &mut workspace,
        &config(),
        spec(),
        plan,
        maximum_run,
    )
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
    (bytes, merged.passes, source_records, merged.data_plan)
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
    let (bytes, passes, source_records, data_plan) = build(records, one_record_memory, 2);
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
    assert_eq!(data_plan.record_count, 2);
    assert_eq!(data_plan.tenant_count, 1);
    assert_eq!(data_plan.page_count, 1);
    assert_eq!(data_plan.payload_bytes, 54);
    assert_eq!(data_plan.page_header_bytes, 162);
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
    let (small, _, _, small_plan) = build(records.clone(), one, 2);
    let (large, _, _, large_plan) = build(records, one * 64, 16);
    assert_eq!(small, large);
    assert_eq!(small_plan, large_plan);
    assert_eq!(Digest::blake3(&small), Digest::blake3(&large));
}

#[test]
fn final_run_cursor_emits_the_buffered_data_artifact_byte_for_byte() {
    let records = vec![
        delta(1, "a", DeltaOperation::Upsert, true),
        delta(2, "b", DeltaOperation::Upsert, true),
        delta(3, "a", DeltaOperation::Upsert, true),
        delta(4, "deleted", DeltaOperation::Delete, false),
    ];
    let one = index_delta_memory_bytes(&records[0]).unwrap() + 168;
    let (run, _, _, plan) = build(records, one, 2);
    let expected_records = BTreeMap::from([
        (
            DocumentKey::new("tenant", "a"),
            VectorRecord {
                vector: vec![4.0, 2.0, 3.0, 4.0],
                source_commit: CommitSeq(3),
            },
        ),
        (
            DocumentKey::new("tenant", "b"),
            VectorRecord {
                vector: vec![3.0, 2.0, 3.0, 4.0],
                source_commit: CommitSeq(2),
            },
        ),
    ]);

    for compression in [
        PagedVectorCompression::Raw,
        PagedVectorCompression::AdaptiveLz4Fast,
        PagedVectorCompression::AdaptiveZstdLevel1,
    ] {
        let mut config = config();
        config.compression = compression;
        let codecs = PageCodecRuntime::isolated_with_builtins();
        let mut expected = Vec::new();
        let expected_summary =
            write_data(&expected_records, &config, &codecs, &mut expected).unwrap();

        let layout_source: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource(run.clone()));
        let mut locations = Vec::new();
        let layout = plan_final_data(
            layout_source,
            spec(),
            plan,
            &config,
            &codecs,
            &mut |tenant, location| {
                locations.push((tenant.to_owned(), location));
                Ok(())
            },
        )
        .unwrap();
        let layout_run: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource(run.clone()));
        let mut layout_emitter =
            LayoutEmitter::new(layout_run, spec(), plan, &config, &codecs, false).unwrap();
        let mut layout_bytes = Vec::new();
        layout_emitter.emit(&mut layout_bytes).unwrap();
        let layout_summary = layout_emitter.summary().unwrap();
        assert_eq!(layout_summary.data, layout);
        assert_eq!(layout_summary.file_bytes, layout_bytes.len() as u64);
        let layout_source: Arc<dyn ArtifactByteSource> =
            Arc::new(BytesSource(layout_bytes.clone()));
        let mut layout_reader = LayoutReader::open(layout_source, spec(), plan, &config).unwrap();
        assert_eq!(layout_reader.summary(), layout_summary);
        let mut read_leaves = 0_u64;
        while layout_reader.next_leaf().unwrap().is_some() {
            read_leaves += 1;
        }
        assert_eq!(read_leaves, layout_summary.leaf_count);

        let branch_layout_source: Arc<dyn ArtifactByteSource> =
            Arc::new(BytesSource(layout_bytes.clone()));
        let mut branch_emitter =
            BranchEmitter::new(branch_layout_source, layout_summary, spec(), plan, &config)
                .unwrap();
        let mut branch_bytes = Vec::new();
        branch_emitter.emit(&mut branch_bytes).unwrap();
        let branch_summary = branch_emitter.summary().unwrap();
        assert_eq!(branch_summary.file_bytes, branch_bytes.len() as u64);
        let branch_source: Arc<dyn ArtifactByteSource> =
            Arc::new(BytesSource(branch_bytes.clone()));
        let mut branch_reader =
            BranchReader::open(branch_source, spec(), branch_summary, &config).unwrap();
        let mut read_branches = 0_u64;
        while branch_reader.next_branch().unwrap().is_some() {
            read_branches += 1;
        }
        assert_eq!(read_branches, branch_summary.branch_count);

        let hierarchical_layout: Arc<dyn ArtifactByteSource> =
            Arc::new(BytesSource(layout_bytes.clone()));
        let hierarchical_branches: Arc<dyn ArtifactByteSource> =
            Arc::new(BytesSource(branch_bytes));
        let mut hierarchical = HierarchicalFinalDirectoryEmitter::new(
            hierarchical_layout,
            hierarchical_branches,
            spec(),
            plan,
            &config,
            layout_summary,
            branch_summary,
        )
        .unwrap();
        let mut hierarchical_bytes = Vec::new();
        hierarchical.emit(&mut hierarchical_bytes).unwrap();
        assert_eq!(
            u16::from_le_bytes(hierarchical_bytes[10..12].try_into().unwrap()),
            1
        );
        assert_eq!(
            hierarchical.summary().unwrap().file_bytes,
            hierarchical_bytes.len() as u64
        );

        let directory_source: Arc<dyn ArtifactByteSource> =
            Arc::new(BytesSource(layout_bytes.clone()));
        let mut directory_emitter = DirectFinalDirectoryEmitter::new(
            directory_source,
            spec(),
            plan,
            &config,
            layout_summary,
        )
        .unwrap();
        let mut actual_directory = Vec::new();
        directory_emitter.emit(&mut actual_directory).unwrap();
        let mut expected_directory = Vec::new();
        write_directory(
            &expected_summary.locations,
            &config,
            plan.record_count,
            &mut expected_directory,
        )
        .unwrap();
        assert_eq!(actual_directory, expected_directory);
        assert_eq!(
            directory_emitter.summary().unwrap().file_bytes,
            actual_directory.len() as u64
        );

        let mut damaged_layout = layout_bytes;
        damaged_layout[96 + 96] ^= 1;
        let damaged_source: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource(damaged_layout));
        let mut damaged = LayoutReader::open(damaged_source, spec(), plan, &config).unwrap();
        assert!(damaged.next_leaf().is_err());

        let final_source: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource(run.clone()));
        let mut emitter =
            VerifiedFinalDataEmitter::new(final_source, spec(), &config, &codecs, layout).unwrap();
        let mut actual = Vec::new();
        emitter.emit(&mut actual).unwrap();
        let summary = emitter.summary().unwrap();

        assert_eq!(actual, expected, "codec {compression:?}");
        assert_eq!(locations, expected_summary.locations);
        assert_eq!(summary.file_bytes, expected_summary.file_bytes);
        assert_eq!(summary.page_count, expected_summary.page_count);

        let mut forged_layout = layout;
        forged_layout.location_digest[0] ^= 1;
        let forged_source: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource(run.clone()));
        let mut forged =
            VerifiedFinalDataEmitter::new(forged_source, spec(), &config, &codecs, forged_layout)
                .unwrap();
        let error = forged.emit(&mut Vec::new()).unwrap_err();
        assert_eq!(error.code, "PAGED_VECTOR_EXTERNAL_CORRUPT");
        assert!(forged.summary().is_none());
    }
}

#[test]
fn empty_source_creates_no_scratch_run() {
    let plan = plan(1024, 4);
    let mut inner = MemoryWorkspace::default();
    let mut workspace = TrackedWorkspace::new(&mut inner, plan.workspace_plan()).unwrap();
    let mut source = source(Vec::new());
    let maximum_run = maximum_run_bytes(spec(), source.shape.maximum_records).unwrap();
    let spilled = spill_chunks(
        &mut source,
        &mut workspace,
        &config(),
        spec(),
        plan,
        maximum_run,
        None,
    )
    .unwrap();
    assert!(spilled.runs.is_empty());
    assert!(
        merge_runs(
            spilled.runs,
            &mut workspace,
            &config(),
            spec(),
            plan,
            maximum_run,
        )
        .unwrap()
        .is_none()
    );
    assert_eq!(workspace.usage(), Default::default());
}

#[test]
fn complete_external_builder_matches_canonical_artifacts_and_cleans_scratch() {
    let records = vec![
        delta(1, "a", DeltaOperation::Upsert, true),
        delta(2, "b", DeltaOperation::Upsert, true),
        delta(3, "a", DeltaOperation::Upsert, true),
        delta(4, "deleted", DeltaOperation::Delete, false),
    ];
    let expected_records = BTreeMap::from([
        (
            DocumentKey::new("tenant", "a"),
            VectorRecord {
                vector: vec![4.0, 2.0, 3.0, 4.0],
                source_commit: CommitSeq(3),
            },
        ),
        (
            DocumentKey::new("tenant", "b"),
            VectorRecord {
                vector: vec![3.0, 2.0, 3.0, 4.0],
                source_commit: CommitSeq(2),
            },
        ),
    ]);
    let config = config();
    let canonical = serde_json::to_vec(&config).unwrap();
    let mut source = source(records);
    let frozen_plan = plan_for(
        &config,
        &canonical,
        source.shape(),
        FormatVersion { major: 1, minor: 0 },
    )
    .unwrap();
    let builder = PagedExternalBuilder::new(
        config.clone(),
        PagedVectorResources::isolated(1024 * 1024),
        FormatVersion { major: 1, minor: 0 },
        frozen_plan,
        &canonical,
    );
    let mut workspace = MemoryWorkspace::default();
    let output = Box::new(builder)
        .build(&mut source, &mut workspace)
        .unwrap();

    assert!(workspace.scratch.is_empty());
    assert_eq!(workspace.finals.len(), 3);
    assert_eq!(output.receipt.source_records, 4);
    assert_eq!(output.receipt.output_records, 2);
    assert_eq!(output.receipt.final_file_count, 3);
    assert_eq!(output.verification.checked_entries, 2);

    let codecs = PageCodecRuntime::isolated_with_builtins();
    let mut expected_data = Vec::new();
    let data_summary = write_data(&expected_records, &config, &codecs, &mut expected_data).unwrap();
    let mut expected_directory = Vec::new();
    write_directory(
        &data_summary.locations,
        &config,
        expected_records.len() as u64,
        &mut expected_directory,
    )
    .unwrap();
    assert_eq!(&workspace.finals[DATA_FILE], &expected_data);
    assert_eq!(&workspace.finals[DIRECTORY_FILE], &expected_directory);
    let metadata: ArtifactMetadata = serde_json::from_slice(&workspace.finals[META_FILE]).unwrap();
    assert_eq!(metadata.vector_count, 2);
    assert_eq!(metadata.tenant_count, 1);
    assert_eq!(metadata.data_bytes, expected_data.len() as u64);
    assert_eq!(metadata.directory_bytes, expected_directory.len() as u64);
}

#[test]
fn routed_external_builder_matches_buffered_canonical_four_files() {
    let records = (0..700_u64)
        .map(|row| {
            delta(
                1,
                &format!("resource-{row:05}"),
                DeltaOperation::Upsert,
                true,
            )
        })
        .collect::<Vec<_>>();
    let expected_records = records
        .iter()
        .map(|record| {
            (
                DocumentKey::new("tenant", record.resource_id.as_str()),
                VectorRecord {
                    vector: record.vector.clone().unwrap(),
                    source_commit: record.commit_seq,
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    let mut config = config();
    config.data_page_bytes = 16 * 1024;
    config.directory_leaf_bytes = 16 * 1024;
    let canonical = serde_json::to_vec(&config).unwrap();
    let mut source = source(records);
    let format = FormatVersion { major: 1, minor: 1 };
    let frozen_plan = plan_for(&config, &canonical, source.shape(), format).unwrap();
    assert_eq!(frozen_plan.final_file_count, 4);
    let builder = PagedExternalBuilder::new(
        config.clone(),
        PagedVectorResources::isolated(8 * 1024 * 1024),
        format,
        frozen_plan,
        &canonical,
    );
    let mut workspace = MemoryWorkspace::default();
    let output = Box::new(builder)
        .build(&mut source, &mut workspace)
        .unwrap();

    assert!(workspace.scratch.is_empty());
    assert_eq!(workspace.finals.len(), 4);
    assert_eq!(output.receipt.final_file_count, 4);
    let codecs = PageCodecRuntime::isolated_with_builtins();
    let mut expected_data = Vec::new();
    let data = write_data(&expected_records, &config, &codecs, &mut expected_data).unwrap();
    let route = build_page_routes(&data.page_fences, config.directory_leaf_bytes).unwrap();
    let mut locations = data.locations.clone();
    assert_eq!(locations.len(), route.locations.len());
    for ((tenant, location), (route_tenant, route_location)) in
        locations.iter_mut().zip(&route.locations)
    {
        assert_eq!(tenant, route_tenant);
        location.route = Some(*route_location);
    }
    let mut expected_directory = Vec::new();
    write_routed_directory(
        &locations,
        &config,
        expected_records.len() as u64,
        &mut expected_directory,
    )
    .unwrap();
    assert_eq!(&workspace.finals[DATA_FILE], &expected_data);
    assert_eq!(&workspace.finals[PAGE_ROUTE_FILE], &route.bytes);
    assert_eq!(&workspace.finals[DIRECTORY_FILE], &expected_directory);
    let metadata: ArtifactMetadata = serde_json::from_slice(&workspace.finals[META_FILE]).unwrap();
    let route_metadata = metadata.page_route.unwrap();
    assert_eq!(route_metadata.bytes, route.summary.file_bytes);
    assert_eq!(route_metadata.entries, data.page_count);
}

#[test]
fn routed_external_empty_path_writes_four_valid_files() {
    let config = config();
    let canonical = serde_json::to_vec(&config).unwrap();
    let mut source = source(Vec::new());
    let format = FormatVersion { major: 1, minor: 1 };
    let frozen_plan = plan_for(&config, &canonical, source.shape(), format).unwrap();
    let builder = PagedExternalBuilder::new(
        config,
        PagedVectorResources::isolated(1024 * 1024),
        format,
        frozen_plan,
        &canonical,
    );
    let mut workspace = MemoryWorkspace::default();
    let output = Box::new(builder)
        .build(&mut source, &mut workspace)
        .unwrap();
    assert_eq!(workspace.finals.len(), 4);
    assert_eq!(workspace.finals[PAGE_ROUTE_FILE].len(), 128);
    assert_eq!(output.receipt.final_file_count, 4);
    let metadata: ArtifactMetadata = serde_json::from_slice(&workspace.finals[META_FILE]).unwrap();
    assert_eq!(metadata.page_route.unwrap().bytes, 128);
}

#[test]
fn complete_external_builder_empty_path_writes_three_files_without_scratch() {
    let config = config();
    let canonical = serde_json::to_vec(&config).unwrap();
    let mut source = source(Vec::new());
    let frozen_plan = plan_for(
        &config,
        &canonical,
        source.shape(),
        FormatVersion { major: 1, minor: 0 },
    )
    .unwrap();
    let builder = PagedExternalBuilder::new(
        config,
        PagedVectorResources::isolated(1024 * 1024),
        FormatVersion { major: 1, minor: 0 },
        frozen_plan,
        &canonical,
    );
    let mut workspace = MemoryWorkspace::default();
    let output = Box::new(builder)
        .build(&mut source, &mut workspace)
        .unwrap();

    assert!(workspace.scratch.is_empty());
    assert_eq!(workspace.finals.len(), 3);
    assert_eq!(output.receipt.scratch_peak_bytes, 0);
    assert_eq!(output.receipt.scratch_peak_entries, 0);
    assert_eq!(output.receipt.spill_runs, 0);
    assert_eq!(output.receipt.merge_passes, 0);
    assert_eq!(output.receipt.output_records, 0);
}

#[test]
fn complete_external_builder_rejects_tampered_plan_before_io_or_source_consumption() {
    let config = config();
    let canonical = serde_json::to_vec(&config).unwrap();
    let mut source = source(vec![delta(1, "a", DeltaOperation::Upsert, true)]);
    let mut frozen_plan = plan_for(
        &config,
        &canonical,
        source.shape(),
        FormatVersion { major: 1, minor: 0 },
    )
    .unwrap();
    frozen_plan.fan_in = 8;
    let builder = PagedExternalBuilder::new(
        config,
        PagedVectorResources::isolated(1024 * 1024),
        FormatVersion { major: 1, minor: 0 },
        frozen_plan,
        &canonical,
    );
    let mut workspace = MemoryWorkspace::default();
    let error = Box::new(builder)
        .build(&mut source, &mut workspace)
        .unwrap_err();

    assert_eq!(error.code, "PAGED_VECTOR_EXTERNAL_CONTRACT");
    assert_eq!(source.records.len(), 1);
    assert!(workspace.scratch.is_empty());
    assert!(workspace.finals.is_empty());
}

#[test]
fn quantized_external_builder_emits_all_eight_frozen_artifacts() {
    let mut config = config();
    config.dimension = 64;
    config.data_page_bytes = 16 * 1024;
    config.directory_leaf_bytes = 16 * 1024;
    config.candidate_quantization = Some(PagedVectorCandidateQuantization {
        exact_scan_threshold: 1,
        ..PagedVectorCandidateQuantization::default()
    });
    let records = (0..96)
        .map(|row| {
            let mut record = delta(
                1,
                &format!("resource-{row:05}"),
                DeltaOperation::Upsert,
                false,
            );
            record.vector = Some(
                (0..64)
                    .map(|column| ((row * 17 + column * 31) % 101) as f32 / 101.0)
                    .collect(),
            );
            record
        })
        .collect::<Vec<_>>();
    let canonical = serde_json::to_vec(&config).unwrap();
    let mut source = source(records);
    let format = FormatVersion { major: 1, minor: 2 };
    let frozen_plan = plan_for(&config, &canonical, source.shape(), format).unwrap();
    assert_eq!(frozen_plan.final_file_count, 8);
    let resources = PagedVectorResources::isolated(32 * 1024 * 1024);
    resources
        .segmented_quantizers
        .register(Arc::new(SegmentedRaBitQ4::new()))
        .unwrap();
    let builder = PagedExternalBuilder::new(config, resources, format, frozen_plan, &canonical);
    let mut workspace = MemoryWorkspace::default();
    let output = Box::new(builder)
        .build(&mut source, &mut workspace)
        .unwrap();
    assert!(workspace.scratch.is_empty());
    assert_eq!(workspace.finals.len(), 8);
    assert_eq!(output.receipt.final_file_count, 8);
    for name in [
        DATA_FILE,
        DIRECTORY_FILE,
        PAGE_ROUTE_FILE,
        QUANT_MODEL_FILE,
        QUANT_DIRECTORY_FILE,
        QUANT_ROUTE_FILE,
        QUANT_DATA_FILE,
        META_FILE,
    ] {
        assert!(workspace.finals.contains_key(name), "missing {name}");
    }
    let metadata: ArtifactMetadata = serde_json::from_slice(&workspace.finals[META_FILE]).unwrap();
    let quantized = metadata.candidate_quantization.unwrap();
    assert_eq!(quantized.page_count, metadata.page_count);
    assert_eq!(quantized.route.entries, metadata.page_count);
}

#[test]
fn quantized_external_empty_path_emits_canonical_eight_files() {
    let mut config = config();
    config.dimension = 64;
    config.candidate_quantization = Some(PagedVectorCandidateQuantization::default());
    let canonical = serde_json::to_vec(&config).unwrap();
    let mut source = source(Vec::new());
    let format = FormatVersion { major: 1, minor: 2 };
    let frozen_plan = plan_for(&config, &canonical, source.shape(), format).unwrap();
    let resources = PagedVectorResources::isolated(8 * 1024 * 1024);
    resources
        .segmented_quantizers
        .register(Arc::new(SegmentedRaBitQ4::new()))
        .unwrap();
    let builder = PagedExternalBuilder::new(config, resources, format, frozen_plan, &canonical);
    let mut workspace = MemoryWorkspace::default();
    let output = Box::new(builder)
        .build(&mut source, &mut workspace)
        .unwrap();
    assert!(workspace.scratch.is_empty());
    assert_eq!(workspace.finals.len(), 8);
    assert_eq!(output.receipt.final_file_count, 8);
    assert_eq!(workspace.finals[PAGE_ROUTE_FILE].len(), 128);
    assert_eq!(workspace.finals[QUANT_ROUTE_FILE].len(), 128);
    let metadata: ArtifactMetadata = serde_json::from_slice(&workspace.finals[META_FILE]).unwrap();
    assert_eq!(metadata.vector_count, 0);
    assert_eq!(metadata.candidate_quantization.unwrap().page_count, 0);
}
