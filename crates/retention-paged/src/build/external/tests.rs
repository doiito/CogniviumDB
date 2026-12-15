use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, SharedMemoryBudget, StableError};
use cognivium_external_sort::{
    DuplicatePolicy, RunCodecKey, RunCompression, ScratchLimits, ScratchRoot, ScratchRunDurability,
    SortPolicy,
};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, ScratchArtifact,
    ScratchId,
};
use cognivium_page_codec::{CompressionProbeKey, PageCodecKey, PageCodecRuntime};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

use super::*;
use crate::build::{
    LocatorScratchConfig, LocatorScratchReadLimits, RetentionBuildResources,
    RetentionGenerationBuildConfig, RetentionTableBuildConfig,
};
use crate::format::{
    ChunkValue, ClaimValue, DataConfig, DataReadLimits, EvidenceValue, NodeLimits, PageLimits,
    RetentionKey, RetentionRecord, RetentionScrubConfig, RetentionTable, ScheduleValue, TreeConfig,
    TreeReadLimits, scrub_retention_files,
};

#[path = "resident_tests.rs"]
mod resident_tests;

#[path = "encrypted_tests.rs"]
mod encrypted_tests;

#[derive(Debug)]
struct RecordSource {
    records: Vec<RetentionRecord>,
    opens: Arc<AtomicUsize>,
}

impl RetentionExternalRecordSource for RecordSource {
    fn scan(&self, deadline: Deadline, sink: &mut RetentionExternalRecordSink<'_>) -> Result<()> {
        self.opens.fetch_add(1, Ordering::Relaxed);
        for record in self.records.iter().cloned() {
            deadline.check()?;
            if !sink(record)? {
                break;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct BytesSource(Arc<Vec<u8>>);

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
                .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "short source"))?,
        );
        Ok(())
    }
}

#[derive(Debug, Default)]
struct MemoryWorkspace {
    next: u64,
    scratch: BTreeMap<ScratchId, ScratchArtifact>,
    finals: BTreeMap<String, (ArtifactFile, Arc<Vec<u8>>)>,
}

impl MemoryWorkspace {
    fn emit(emitter: &mut dyn ArtifactFileEmitter) -> Result<Arc<Vec<u8>>> {
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes)?;
        if bytes.len() as u64 > emitter.maximum_bytes() {
            return Err(test_error("emitter exceeded maximum"));
        }
        Ok(Arc::new(bytes))
    }

    fn source(&self, name: &str) -> Arc<dyn ArtifactByteSource> {
        Arc::new(BytesSource(self.finals[name].1.clone()))
    }
}

impl ArtifactBuildWorkspace for MemoryWorkspace {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        let bytes = Self::emit(emitter)?;
        self.next += 1;
        let artifact = ScratchArtifact {
            id: ScratchId::from_workspace(self.next),
            bytes: bytes.len() as u64,
            digest: Digest::blake3(bytes.as_slice()),
            source: Arc::new(BytesSource(bytes)),
        };
        self.scratch.insert(artifact.id, artifact.clone());
        Ok(artifact)
    }

    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
        self.scratch
            .get(&id)
            .cloned()
            .ok_or_else(|| test_error("missing scratch"))
    }

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        self.scratch
            .remove(&id)
            .map(|_| ())
            .ok_or_else(|| test_error("missing scratch"))
    }

    fn write_final(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile> {
        let bytes = Self::emit(emitter)?;
        let file = ArtifactFile {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(bytes.as_slice()),
        };
        if self
            .finals
            .insert(name.to_owned(), (file.clone(), bytes))
            .is_some()
        {
            return Err(test_error("duplicate final"));
        }
        Ok(file)
    }
}

fn record(index: usize) -> RetentionRecord {
    RetentionRecord::Claim {
        key: RetentionKey::Claim {
            tenant: "tenant".into(),
            evidence_id: format!("evidence-{:02}", index % 3),
            claim_id: format!("claim-{index:04}"),
        },
        value: ClaimValue {
            claim_system_from: index as u64 + 1,
            eligible_for_expiry: true,
        },
    }
}

fn table_config(table: RetentionTable) -> RetentionTableBuildConfig {
    let data = DataConfig {
        table,
        generation: 101,
        base_seq: 103,
        delta_seq: 103,
        target_decoded_page_bytes: 96,
        codec: PageCodecKey::raw(),
        page_limits: PageLimits {
            maximum_records: 8,
            maximum_decoded_bytes: 2_048,
            maximum_encoded_bytes: 4_096,
            maximum_expansion_ratio: 256,
        },
        maximum_pages: 128,
        maximum_records: 256,
        maximum_file_bytes: 2 * 1024 * 1024,
    };
    RetentionTableBuildConfig {
        data,
        tree: TreeConfig {
            table: data.table,
            generation: data.generation,
            base_seq: data.base_seq,
            delta_seq: data.delta_seq,
            node_limits: NodeLimits {
                maximum_entries: 3,
                maximum_node_bytes: 2_048,
            },
            maximum_levels: 16,
            maximum_nodes: 2_048,
            maximum_file_bytes: 2 * 1024 * 1024,
        },
        scratch: LocatorScratchConfig {
            table: data.table,
            generation: data.generation,
            base_seq: data.base_seq,
            delta_seq: data.delta_seq,
            target_block_bytes: 512,
            maximum_block_bytes: 2_048,
            maximum_locators_per_block: 8,
            maximum_file_bytes: 16 * 1024 * 1024,
        },
    }
}

fn config() -> RetentionTableBuildConfig {
    table_config(RetentionTable::Claim)
}

fn generation_config() -> RetentionGenerationBuildConfig {
    RetentionGenerationBuildConfig {
        schedule: table_config(RetentionTable::Schedule),
        chunk: table_config(RetentionTable::Chunk),
        evidence: table_config(RetentionTable::Evidence),
        claim: table_config(RetentionTable::Claim),
    }
}

fn table_record(table: RetentionTable, index: usize) -> RetentionRecord {
    match table {
        RetentionTable::Schedule => RetentionRecord::Schedule {
            key: RetentionKey::Schedule {
                tenant: "tenant".into(),
                retention_until: 1_000 + index as i64,
                artifact_id: format!("artifact-{index:04}"),
            },
            value: ScheduleValue {
                artifact_version: index as u64 + 1,
                artifact_system_from: index as u64 + 1,
                retention_class: "standard".into(),
                legal_hold: index.is_multiple_of(3),
            },
        },
        RetentionTable::Chunk => RetentionRecord::Chunk {
            key: RetentionKey::Chunk {
                tenant: "tenant".into(),
                artifact_id: "artifact".into(),
                chunk_id: format!("chunk-{index:04}"),
            },
            value: ChunkValue {
                chunk_version: index as u64 + 1,
                chunk_system_from: index as u64 + 1,
            },
        },
        RetentionTable::Evidence => RetentionRecord::Evidence {
            key: RetentionKey::Evidence {
                tenant: "tenant".into(),
                artifact_id: "artifact".into(),
                evidence_id: format!("evidence-{index:04}"),
            },
            value: EvidenceValue {
                artifact_version: 1,
                artifact_system_from: 1,
                evidence_system_from: index as u64 + 1,
            },
        },
        RetentionTable::Claim => record(index),
    }
}

fn policy() -> SortPolicy {
    SortPolicy {
        run_memory_bytes: 64 * 1024,
        maximum_records_per_run: 2,
        fan_in: 2,
        maximum_initial_runs: 128,
        maximum_merge_passes: 16,
        duplicate_policy: DuplicatePolicy::Reject,
        ..SortPolicy::default()
    }
}

fn persistent_root() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(".cognivium-retention-external-test-")
        .tempdir_in(std::env::current_dir().unwrap())
        .unwrap()
}

fn profiled(
    records: Vec<RetentionRecord>,
    opens: Arc<AtomicUsize>,
) -> RetentionExternalTableSource {
    profile_external_retention_source(
        RetentionTable::Claim,
        103,
        Arc::new(RecordSource { records, opens }),
        Deadline::after(Duration::from_secs(10)),
    )
    .unwrap()
}

fn profiled_table(
    table: RetentionTable,
    records: Vec<RetentionRecord>,
    opens: Arc<AtomicUsize>,
) -> RetentionExternalTableSource {
    profile_external_retention_source(
        table,
        103,
        Arc::new(RecordSource { records, opens }),
        Deadline::after(Duration::from_secs(10)),
    )
    .unwrap()
}

#[test]
fn unordered_multi_run_source_builds_and_reopens_without_a_second_spool() {
    let _physical_build_permit = crate::test_load_admission::physical_build_permit();
    let opens = Arc::new(AtomicUsize::new(0));
    let source = profiled((0..17).rev().map(record).collect(), opens.clone());
    assert_eq!(opens.load(Ordering::Relaxed), 1);
    let mut config = config();
    config.data.codec = PageCodecKey::lz4_fast();
    let mut adaptive = policy();
    adaptive.run_compression = RunCompression::Adaptive {
        codec: RunCodecKey::lz4_fast(),
        probe: CompressionProbeKey::sampled_correlation(),
        minimum_savings_bps: 1,
    };
    let planning = PageCodecRuntime::isolated_with_builtins();
    let plan = plan_external_retention_table(source.shape(), adaptive, config, &planning).unwrap();
    let memory = SharedMemoryBudget::new(plan.maximum_combined_memory_bytes as usize);
    let codecs = PageCodecRuntime::with_builtins(memory.clone()).unwrap();
    let resources = RetentionBuildResources::new(
        memory.clone(),
        codecs,
        LocatorScratchReadLimits {
            maximum_read_calls: 10_000,
            maximum_read_bytes: config.scratch.maximum_file_bytes,
        },
    )
    .unwrap();
    let directory = persistent_root();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let scratch = ScratchRoot::open(directory.path(), governor, ScratchLimits::default()).unwrap();
    let mut workspace = MemoryWorkspace::default();
    let receipt = build_external_retention_table(
        RetentionExternalTableBuildRequest {
            source,
            policy: adaptive,
            config,
            expected: plan,
            emergency_reserve_bytes: 0,
            deadline: Deadline::after(Duration::from_secs(20)),
        },
        &resources,
        &scratch,
        &mut workspace,
    )
    .unwrap();
    assert_eq!(receipt.source_records, 17);
    assert_eq!(receipt.table.records, 17);
    assert!(receipt.sort_io.runs_created > 1);
    assert!(receipt.sort_io.codec.codec_encode_calls > 0);
    assert!(receipt.sort_io.data_read_bytes > 0);
    assert_eq!(opens.load(Ordering::Relaxed), 2);
    assert!(workspace.scratch.is_empty());
    assert_eq!(workspace.finals.len(), 2);
    assert_eq!(memory.usage().used, 0);
    assert!(
        std::fs::read_dir(directory.path())
            .unwrap()
            .next()
            .is_none()
    );

    let mut budget = ResourceBudget::new(
        10_000,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(10)),
    );
    let report = scrub_retention_files(
        workspace.source("claim.tree"),
        workspace.source("claim.data"),
        PageCodecRuntime::isolated_with_builtins(),
        RetentionScrubConfig {
            tree: config.tree,
            data: config.data,
            tree_reads: TreeReadLimits {
                maximum_read_calls: 10_000,
                maximum_read_bytes: 64 * 1024 * 1024,
            },
            data_reads: DataReadLimits {
                maximum_read_calls: 10_000,
                maximum_read_bytes: 64 * 1024 * 1024,
            },
        },
        &mut budget,
    )
    .unwrap();
    assert!(report.full_file_pair);
    assert_eq!(report.checked_records, 17);
}

#[test]
fn recomputable_and_durable_runs_emit_identical_artifacts_with_exact_sync_receipts() {
    let _physical_build_permit = crate::test_load_admission::physical_build_permit();
    let build = |durability| {
        let opens = Arc::new(AtomicUsize::new(0));
        let source = profiled((0..5).rev().map(record).collect(), opens.clone());
        let config = config();
        let mut selected = policy();
        selected.scratch_run_durability = durability;
        let plan = plan_external_retention_table(
            source.shape(),
            selected,
            config,
            &PageCodecRuntime::isolated_with_builtins(),
        )
        .unwrap();
        let memory = SharedMemoryBudget::new(plan.maximum_combined_memory_bytes as usize);
        let resources = RetentionBuildResources::new(
            memory.clone(),
            PageCodecRuntime::with_builtins(memory.clone()).unwrap(),
            LocatorScratchReadLimits {
                maximum_read_calls: 10_000,
                maximum_read_bytes: config.scratch.maximum_file_bytes,
            },
        )
        .unwrap();
        let directory = persistent_root();
        let scratch = ScratchRoot::open(
            directory.path(),
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            ScratchLimits::default(),
        )
        .unwrap();
        let mut workspace = MemoryWorkspace::default();
        let receipt = build_external_retention_table(
            RetentionExternalTableBuildRequest {
                source,
                policy: selected,
                config,
                expected: plan,
                emergency_reserve_bytes: 0,
                deadline: Deadline::after(Duration::from_secs(60)),
            },
            &resources,
            &scratch,
            &mut workspace,
        )
        .unwrap();
        assert_eq!(opens.load(Ordering::Relaxed), 2);
        assert_eq!(memory.usage().used, 0);
        assert!(
            std::fs::read_dir(directory.path())
                .unwrap()
                .next()
                .is_none()
        );
        (receipt, workspace, plan)
    };

    let (durable, durable_workspace, durable_plan) = build(ScratchRunDurability::Durable);
    let (recomputable, recomputable_workspace, recomputable_plan) =
        build(ScratchRunDurability::Recomputable);
    assert_eq!(durable.table, recomputable.table);
    assert_eq!(
        durable.sort_io.runs_created,
        recomputable.sort_io.runs_created
    );
    assert!(durable.sort_io.runs_created > 1);
    assert_eq!(
        durable.sort_io.file_sync_calls,
        durable.sort_io.runs_created + 1
    );
    assert_eq!(durable.sort_io.recomputable_run_sync_skips, 0);
    assert_eq!(recomputable.sort_io.file_sync_calls, 1);
    assert_eq!(
        recomputable.sort_io.recomputable_run_sync_skips,
        recomputable.sort_io.runs_created
    );
    validate_sort_io(durable_plan, durable.sort_io).unwrap();
    validate_sort_io(recomputable_plan, recomputable.sort_io).unwrap();
    for mutation in 0..5 {
        let mut forged = durable.sort_io;
        match mutation {
            0 => forged.workspaces_removed = 0,
            1 => forged.runs_removed += 1,
            2 => forged.directory_sync_calls -= 1,
            3 => forged.peak_live_run_files = durable_plan.sort.maximum_live_files + 1,
            4 => forged.peak_live_run_bytes = durable_plan.sort.maximum_scratch_bytes + 1,
            _ => unreachable!(),
        }
        assert!(validate_sort_io(durable_plan, forged).is_err());
    }
    let forged_resident = cognivium_external_sort::ExternalSortIoStats {
        directory_sync_calls: 1,
        ..Default::default()
    };
    assert!(validate_sort_io(durable_plan, forged_resident).is_err());
    assert_eq!(
        durable_workspace.finals.keys().collect::<Vec<_>>(),
        recomputable_workspace.finals.keys().collect::<Vec<_>>()
    );
    for (name, (durable_file, durable_bytes)) in &durable_workspace.finals {
        let (recomputable_file, recomputable_bytes) = &recomputable_workspace.finals[name];
        assert_eq!(durable_file, recomputable_file);
        assert_eq!(durable_bytes.as_slice(), recomputable_bytes.as_slice());
    }
}

#[test]
fn duplicate_and_insufficient_combined_memory_fail_before_final_output() {
    let _physical_build_permit = crate::test_load_admission::physical_build_permit();
    let opens = Arc::new(AtomicUsize::new(0));
    let source = profiled(vec![record(1), record(1)], opens.clone());
    let config = config();
    let planning = PageCodecRuntime::isolated_with_builtins();
    let plan = plan_external_retention_table(source.shape(), policy(), config, &planning).unwrap();
    let directory = persistent_root();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let scratch = ScratchRoot::open(directory.path(), governor, ScratchLimits::default()).unwrap();

    let insufficient = SharedMemoryBudget::new(plan.maximum_combined_memory_bytes as usize - 1);
    let codecs = PageCodecRuntime::with_builtins(insufficient.clone()).unwrap();
    let resources = RetentionBuildResources::new(
        insufficient.clone(),
        codecs,
        LocatorScratchReadLimits {
            maximum_read_calls: 100,
            maximum_read_bytes: config.scratch.maximum_file_bytes,
        },
    )
    .unwrap();
    let mut workspace = MemoryWorkspace::default();
    assert!(
        build_external_retention_table(
            RetentionExternalTableBuildRequest {
                source: source.clone(),
                policy: policy(),
                config,
                expected: plan,
                emergency_reserve_bytes: 0,
                deadline: Deadline::after(Duration::from_secs(10)),
            },
            &resources,
            &scratch,
            &mut workspace,
        )
        .is_err()
    );
    assert_eq!(opens.load(Ordering::Relaxed), 1);
    assert!(workspace.finals.is_empty());

    let exact = SharedMemoryBudget::new(plan.maximum_combined_memory_bytes as usize);
    let codecs = PageCodecRuntime::with_builtins(exact.clone()).unwrap();
    let resources = RetentionBuildResources::new(
        exact.clone(),
        codecs,
        LocatorScratchReadLimits {
            maximum_read_calls: 100,
            maximum_read_bytes: config.scratch.maximum_file_bytes,
        },
    )
    .unwrap();
    let mut mismatched = config;
    mismatched.data.base_seq += 1;
    mismatched.data.delta_seq += 1;
    mismatched.tree.base_seq += 1;
    mismatched.tree.delta_seq += 1;
    mismatched.scratch.base_seq += 1;
    mismatched.scratch.delta_seq += 1;
    assert!(
        build_external_retention_table(
            RetentionExternalTableBuildRequest {
                source: source.clone(),
                policy: policy(),
                config: mismatched,
                expected: plan,
                emergency_reserve_bytes: 0,
                deadline: Deadline::after(Duration::from_secs(10)),
            },
            &resources,
            &scratch,
            &mut workspace,
        )
        .is_err()
    );
    assert_eq!(opens.load(Ordering::Relaxed), 1);
    let error = build_external_retention_table(
        RetentionExternalTableBuildRequest {
            source,
            policy: policy(),
            config,
            expected: plan,
            emergency_reserve_bytes: 0,
            deadline: Deadline::after(Duration::from_secs(10)),
        },
        &resources,
        &scratch,
        &mut workspace,
    )
    .unwrap_err();
    assert_eq!(error.code, "EXTERNAL_SORT_CORRUPT");
    assert!(workspace.finals.is_empty());
    assert!(workspace.scratch.is_empty());
    assert_eq!(exact.usage().used, 0);
    assert!(
        std::fs::read_dir(directory.path())
            .unwrap()
            .next()
            .is_none()
    );
}

#[test]
fn four_table_external_generation_is_sequential_and_tracker_complete() {
    let _physical_build_permit = crate::test_load_admission::physical_build_permit();
    let opens = Arc::new(AtomicUsize::new(0));
    let source = |table| {
        profiled_table(
            table,
            (0..7)
                .rev()
                .map(|index| table_record(table, index))
                .collect(),
            opens.clone(),
        )
    };
    let sources = RetentionExternalGenerationSources {
        schedule: source(RetentionTable::Schedule),
        chunk: source(RetentionTable::Chunk),
        evidence: source(RetentionTable::Evidence),
        claim: source(RetentionTable::Claim),
    };
    assert_eq!(opens.load(Ordering::Relaxed), 4);
    let policies = RetentionExternalGenerationPolicies {
        schedule: policy(),
        chunk: policy(),
        evidence: policy(),
        claim: policy(),
    };
    let config = generation_config();
    let planning_memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let planning_codecs = PageCodecRuntime::with_builtins(planning_memory.clone()).unwrap();
    let planning_resources = RetentionBuildResources::new(
        planning_memory,
        planning_codecs,
        LocatorScratchReadLimits {
            maximum_read_calls: 10_000,
            maximum_read_bytes: 16 * 1024 * 1024,
        },
    )
    .unwrap();
    let plan = plan_external_retention_generation(&sources, policies, config, &planning_resources)
        .unwrap();
    assert_eq!(plan.maximum_active_sorters, 1);
    assert_eq!(
        plan.maximum_combined_device_bytes,
        plan.generation.maximum_workspace_bytes + plan.maximum_external_scratch_bytes
    );
    let memory = SharedMemoryBudget::new(plan.maximum_combined_memory_bytes as usize);
    let codecs = PageCodecRuntime::with_builtins(memory.clone()).unwrap();
    let resources = RetentionBuildResources::new(
        memory.clone(),
        codecs,
        LocatorScratchReadLimits {
            maximum_read_calls: 10_000,
            maximum_read_bytes: 16 * 1024 * 1024,
        },
    )
    .unwrap();
    let directory = persistent_root();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let scratch = ScratchRoot::open(directory.path(), governor, ScratchLimits::default()).unwrap();
    let mut workspace = MemoryWorkspace::default();
    let trace = crate::test_stage_trace::TestStageTrace::new(
        "build::external::tests::four_table_external_generation_is_sequential_and_tracker_complete",
        "external",
        directory.path(),
    );
    let deadline = Deadline::after(Duration::from_secs(30));
    trace.event(
        "build_start",
        Some(deadline),
        opens.load(Ordering::Relaxed),
        None,
    );
    let result = build_external_retention_generation(
        RetentionExternalGenerationBuildRequest {
            sources,
            policies,
            config,
            expected: plan,
            emergency_reserve_bytes: 0,
            deadline,
        },
        &resources,
        &scratch,
        &mut workspace,
    );
    trace.event(
        "build_return",
        Some(deadline),
        opens.load(Ordering::Relaxed),
        result.as_ref().err().map(|error| error.code.as_str()),
    );
    let receipt = result.unwrap();
    assert_eq!(
        receipt.run_chain_digest,
        super::generation::legacy_external_digest_for_test(
            &plan,
            &receipt.generation,
            &receipt.tables,
        )
    );
    let mut recomputable_plan = plan;
    recomputable_plan.tables[0]
        .sort
        .policy
        .scratch_run_durability = ScratchRunDurability::Recomputable;
    let mut recomputable_tables = receipt.tables.clone();
    recomputable_tables[0].sort_io.recomputable_run_sync_skips =
        recomputable_tables[0].sort_io.runs_created;
    let recomputable_digest = super::generation::external_digest_for_test(
        &recomputable_plan,
        &receipt.generation,
        &recomputable_tables,
    );
    assert_ne!(recomputable_digest, receipt.run_chain_digest);
    recomputable_tables[0].sort_io.recomputable_run_sync_skips += 1;
    assert_ne!(
        super::generation::external_digest_for_test(
            &recomputable_plan,
            &receipt.generation,
            &recomputable_tables,
        ),
        recomputable_digest
    );
    let reserved = plan.publication_workspace;
    let observed = receipt.generation.workspace;
    assert!(observed.final_bytes <= reserved.maximum_final_bytes);
    assert!(observed.scratch_peak_bytes <= reserved.maximum_scratch_bytes);
    assert!(observed.workspace_peak_bytes <= reserved.maximum_workspace_bytes);
    assert_eq!(receipt.generation.records, 28);
    assert_eq!(receipt.generation.workspace.final_write_calls, 8);
    assert_eq!(receipt.generation.workspace.scratch_write_calls, 4);
    assert_eq!(
        receipt
            .tables
            .iter()
            .map(|table| table.source_records)
            .collect::<Vec<_>>(),
        [7; 4]
    );
    assert!(
        receipt
            .tables
            .iter()
            .all(|table| table.sort_io.runs_created > 1)
    );
    assert_eq!(workspace.finals.len(), 8);
    assert!(workspace.scratch.is_empty());
    assert_eq!(opens.load(Ordering::Relaxed), 8);
    assert_eq!(memory.usage().used, 0);
    assert!(
        std::fs::read_dir(directory.path())
            .unwrap()
            .next()
            .is_none()
    );
}

fn test_error(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_EXTERNAL_TEST", message)
}
