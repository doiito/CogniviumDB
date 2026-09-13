use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, SharedMemoryBudget, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, ArtifactKey,
    ArtifactManifest, ArtifactManifestBody, ArtifactManifestSeed, ArtifactRangeFile,
    ArtifactRangeSnapshot, FormatVersion, IndexWatermark, ScratchArtifact, ScratchId,
};
use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};
use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId};

use crate::format::{
    ChunkValue, ClaimValue, DataConfig, DataReadLimits, EvidenceValue, NodeLimits, PageLimits,
    RetentionKey, RetentionRecord, RetentionScrubConfig, RetentionTable, ScheduleValue, TreeConfig,
    TreeReadLimits, scrub_retention_files,
};
use crate::generation::{
    RetentionGenerationScrubConfig, RetentionRelationshipScrubConfig, RetentionScrubResources,
    scrub_retention_generation, scrub_retention_workspace,
};
use crate::query::RetentionRangeLimits;
use crate::{RetentionRecordCursor, RetentionRecordSource};

use super::*;

#[derive(Debug)]
struct RecordCursor(std::vec::IntoIter<RetentionRecord>);

impl RetentionRecordCursor for RecordCursor {
    fn next_record(&mut self) -> Result<Option<RetentionRecord>> {
        Ok(self.0.next())
    }
}

#[derive(Debug)]
struct RecordSource {
    label: &'static str,
    records: Vec<RetentionRecord>,
    opens: Arc<Mutex<Vec<&'static str>>>,
}

impl RetentionRecordSource for RecordSource {
    fn open(&self) -> Result<Box<dyn RetentionRecordCursor>> {
        self.opens
            .lock()
            .map_err(|_| test_error("source event lock poisoned"))?
            .push(self.label);
        Ok(Box::new(RecordCursor(self.records.clone().into_iter())))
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
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset overflow"))?;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range overflow"))?;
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
    final_order: Vec<String>,
    fail_final: Option<String>,
    reported_scratch_bytes: Option<u64>,
}

impl MemoryWorkspace {
    fn emit(emitter: &mut dyn ArtifactFileEmitter) -> Result<Arc<Vec<u8>>> {
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes)?;
        if bytes.len() as u64 > emitter.maximum_bytes() {
            return Err(test_error("emitter exceeded declared maximum"));
        }
        Ok(Arc::new(bytes))
    }

    fn source(&self, name: &str) -> Arc<dyn ArtifactByteSource> {
        Arc::new(BytesSource(self.finals[name].1.clone()))
    }

    fn snapshot(&self, generation: RetentionGenerationBuildConfig) -> ArtifactRangeSnapshot {
        let files = self
            .finals
            .iter()
            .map(|(name, (metadata, bytes))| {
                (
                    name.clone(),
                    ArtifactRangeFile::new(metadata.clone(), Arc::new(BytesSource(bytes.clone()))),
                )
            })
            .collect();
        let metadata = self
            .finals
            .iter()
            .map(|(name, (metadata, _))| (name.clone(), metadata.clone()))
            .collect::<BTreeMap<_, _>>();
        let total_bytes = metadata.values().map(|file| file.bytes).sum();
        let body = ArtifactManifestBody {
            seed: ArtifactManifestSeed {
                format: FormatVersion { major: 1, minor: 0 },
                key: ArtifactKey {
                    index_id: IndexId::parse("retention").unwrap(),
                    generation: Generation(generation.generation()),
                },
                provider: ProviderId::parse("retention.paged").unwrap(),
                descriptor_digest: Digest::blake3(b"descriptor"),
                config_digest: Digest::blake3(b"config"),
                watermark: IndexWatermark {
                    base_seq: CommitSeq(generation.base_seq()),
                    delta_seq: CommitSeq(generation.base_seq()),
                    schema_generation: Generation(1),
                    policy_generation: Generation(1),
                },
            },
            files: metadata,
            total_bytes,
        };
        ArtifactRangeSnapshot::new(
            ArtifactManifest {
                manifest_digest: Digest::blake3(&serde_json::to_vec(&body).unwrap()),
                body,
            },
            files,
        )
    }
}

impl ArtifactBuildWorkspace for MemoryWorkspace {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        let bytes = Self::emit(emitter)?;
        self.next += 1;
        let artifact = ScratchArtifact {
            id: ScratchId::from_workspace(self.next),
            bytes: self.reported_scratch_bytes.unwrap_or(bytes.len() as u64),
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
            .ok_or_else(|| test_error("scratch is not owned"))
    }

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        self.scratch
            .remove(&id)
            .map(|_| ())
            .ok_or_else(|| test_error("scratch is not owned"))
    }

    fn write_final(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile> {
        if self.fail_final.as_deref() == Some(name) {
            return Err(test_error("injected final failure"));
        }
        if self.finals.contains_key(name) {
            return Err(test_error("duplicate final"));
        }
        let bytes = Self::emit(emitter)?;
        let file = ArtifactFile {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(bytes.as_slice()),
        };
        self.final_order.push(name.to_owned());
        self.finals.insert(name.to_owned(), (file.clone(), bytes));
        Ok(file)
    }

    fn open_final(&self, name: &str) -> Result<ArtifactRangeFile> {
        let (metadata, bytes) = self
            .finals
            .get(name)
            .ok_or_else(|| test_error("final is not owned"))?;
        Ok(ArtifactRangeFile::new(
            metadata.clone(),
            Arc::new(BytesSource(bytes.clone())),
        ))
    }
}

fn records(table: RetentionTable) -> Vec<RetentionRecord> {
    (0..5)
        .map(|index| match table {
            RetentionTable::Schedule => RetentionRecord::Schedule {
                key: RetentionKey::Schedule {
                    tenant: "tenant".into(),
                    retention_until: 1_000 + index as i64,
                    artifact_id: format!("artifact-{index:04}"),
                },
                value: ScheduleValue {
                    artifact_version: index as u64 + 1,
                    artifact_system_from: index as u64 + 11,
                    retention_class: "standard".into(),
                    legal_hold: false,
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
                    chunk_system_from: index as u64 + 11,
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
                    artifact_system_from: 11,
                    evidence_system_from: index as u64 + 21,
                },
            },
            RetentionTable::Claim => RetentionRecord::Claim {
                key: RetentionKey::Claim {
                    tenant: "tenant".into(),
                    evidence_id: "evidence".into(),
                    claim_id: format!("claim-{index:04}"),
                },
                value: ClaimValue {
                    claim_system_from: index as u64 + 31,
                    eligible_for_expiry: true,
                },
            },
        })
        .collect()
}

fn table_config(table: RetentionTable, codec: PageCodecKey) -> RetentionTableBuildConfig {
    let data = DataConfig {
        table,
        generation: 91,
        base_seq: 97,
        delta_seq: 97,
        target_decoded_page_bytes: 96,
        codec,
        page_limits: PageLimits {
            maximum_records: 8,
            maximum_decoded_bytes: 2_048,
            maximum_encoded_bytes: 4_096,
            maximum_expansion_ratio: 256,
        },
        maximum_pages: 64,
        maximum_records: 128,
        maximum_file_bytes: 1024 * 1024,
    };
    RetentionTableBuildConfig {
        data,
        tree: TreeConfig {
            table,
            generation: data.generation,
            base_seq: data.base_seq,
            delta_seq: data.delta_seq,
            node_limits: NodeLimits {
                maximum_entries: 2,
                maximum_node_bytes: 2_048,
            },
            maximum_levels: 16,
            maximum_nodes: 1_024,
            maximum_file_bytes: 1024 * 1024,
        },
        scratch: LocatorScratchConfig {
            table,
            generation: data.generation,
            base_seq: data.base_seq,
            delta_seq: data.delta_seq,
            target_block_bytes: 512,
            maximum_block_bytes: 2_048,
            maximum_locators_per_block: 8,
            maximum_file_bytes: 8 * 1024 * 1024,
        },
    }
}

fn config(codec: PageCodecKey) -> RetentionGenerationBuildConfig {
    RetentionGenerationBuildConfig {
        schedule: table_config(RetentionTable::Schedule, codec),
        chunk: table_config(RetentionTable::Chunk, codec),
        evidence: table_config(RetentionTable::Evidence, codec),
        claim: table_config(RetentionTable::Claim, codec),
    }
}

fn sources(events: Arc<Mutex<Vec<&'static str>>>) -> RetentionSortedGenerationSources {
    let source = |table, label| {
        Arc::new(RecordSource {
            label,
            records: records(table),
            opens: events.clone(),
        }) as Arc<dyn RetentionRecordSource>
    };
    RetentionSortedGenerationSources {
        schedule: source(RetentionTable::Schedule, "schedule"),
        chunk: source(RetentionTable::Chunk, "chunk"),
        evidence: source(RetentionTable::Evidence, "evidence"),
        claim: source(RetentionTable::Claim, "claim"),
    }
}

fn linked_sources(
    events: Arc<Mutex<Vec<&'static str>>>,
    claim_system_from: u64,
) -> RetentionSortedGenerationSources {
    let source = |label, records| {
        Arc::new(RecordSource {
            label,
            records,
            opens: events.clone(),
        }) as Arc<dyn RetentionRecordSource>
    };
    RetentionSortedGenerationSources {
        schedule: source(
            "schedule",
            vec![RetentionRecord::Schedule {
                key: RetentionKey::Schedule {
                    tenant: "tenant".into(),
                    retention_until: 1_000,
                    artifact_id: "artifact".into(),
                },
                value: ScheduleValue {
                    artifact_version: 2,
                    artifact_system_from: 20,
                    retention_class: "standard".into(),
                    legal_hold: false,
                },
            }],
        ),
        chunk: source(
            "chunk",
            vec![RetentionRecord::Chunk {
                key: RetentionKey::Chunk {
                    tenant: "tenant".into(),
                    artifact_id: "artifact".into(),
                    chunk_id: "chunk".into(),
                },
                value: ChunkValue {
                    chunk_version: 1,
                    chunk_system_from: 11,
                },
            }],
        ),
        evidence: source(
            "evidence",
            vec![RetentionRecord::Evidence {
                key: RetentionKey::Evidence {
                    tenant: "tenant".into(),
                    artifact_id: "artifact".into(),
                    evidence_id: "evidence".into(),
                },
                value: EvidenceValue {
                    artifact_version: 1,
                    artifact_system_from: 10,
                    evidence_system_from: 30,
                },
            }],
        ),
        claim: source(
            "claim",
            vec![RetentionRecord::Claim {
                key: RetentionKey::Claim {
                    tenant: "tenant".into(),
                    evidence_id: "evidence".into(),
                    claim_id: "claim".into(),
                },
                value: ClaimValue {
                    claim_system_from,
                    eligible_for_expiry: true,
                },
            }],
        ),
    }
}

fn generation_scrub_config(
    generation: RetentionGenerationBuildConfig,
) -> RetentionGenerationScrubConfig {
    let tree_reads = TreeReadLimits {
        maximum_read_calls: 100_000,
        maximum_read_bytes: 256 * 1024 * 1024,
    };
    let data_reads = DataReadLimits {
        maximum_read_calls: 100_000,
        maximum_read_bytes: 256 * 1024 * 1024,
    };
    RetentionGenerationScrubConfig {
        generation,
        tree_reads,
        data_reads,
        artifact_hash_buffer_bytes: 64 * 1024,
        relationships: RetentionRelationshipScrubConfig {
            tree_reads,
            data_reads,
            range: RetentionRangeLimits {
                maximum_pages: 128,
                maximum_records: 128,
                maximum_coalesced_pages: 16,
                maximum_coalesced_bytes: 1024 * 1024,
            },
        },
    }
}

fn scrub_resources() -> RetentionScrubResources {
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let codecs = PageCodecRuntime::with_builtins(memory.clone()).unwrap();
    RetentionScrubResources::new(memory, codecs).unwrap()
}

fn planned(
    config: RetentionGenerationBuildConfig,
    limit: Option<usize>,
) -> (
    RetentionGenerationBuildPlan,
    RetentionBuildResources,
    SharedMemoryBudget,
) {
    let planning = PageCodecRuntime::isolated_with_builtins();
    let plan = plan_retention_generation(config, &planning).unwrap();
    let memory = SharedMemoryBudget::new(limit.unwrap_or(plan.maximum_operation_memory_bytes));
    let codecs = PageCodecRuntime::with_builtins(memory.clone()).unwrap();
    let resources = RetentionBuildResources::new(
        memory.clone(),
        codecs,
        LocatorScratchReadLimits {
            maximum_read_calls: 1_000,
            maximum_read_bytes: 8 * 1024 * 1024,
        },
    )
    .unwrap();
    (plan, resources, memory)
}

#[test]
fn four_tables_are_fixed_order_bounded_and_each_pair_scrubs() {
    let config = config(PageCodecKey::lz4_fast());
    let (plan, resources, memory) = planned(config, None);
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut workspace = MemoryWorkspace::default();
    let receipt = build_retention_generation(
        sources(events.clone()),
        config,
        plan,
        &resources,
        &mut workspace,
    )
    .unwrap();

    assert_eq!(receipt.generation, 91);
    assert_eq!(receipt.base_seq, 97);
    assert_eq!(
        receipt.verification,
        RetentionVerificationDepth::EmittedStructural
    );
    assert_eq!(
        receipt.tables.map(|table| table.table),
        [
            RetentionTable::Schedule,
            RetentionTable::Chunk,
            RetentionTable::Evidence,
            RetentionTable::Claim,
        ]
    );
    assert_eq!(receipt.records, 20);
    assert_eq!(receipt.workspace.final_write_calls, 8);
    assert_eq!(receipt.workspace.scratch_write_calls, 4);
    assert_eq!(receipt.workspace.scratch_open_calls, 4);
    assert_eq!(receipt.workspace.scratch_remove_calls, 4);
    assert!(receipt.workspace.workspace_peak_bytes <= plan.maximum_workspace_bytes);
    assert!(receipt.scratch_read_calls > 8);
    assert!(receipt.scratch_completed_cursors > 4);
    assert!(workspace.scratch.is_empty());
    assert_eq!(memory.usage().used, 0);
    assert_eq!(
        workspace.final_order,
        [
            "schedule.data",
            "schedule.tree",
            "chunk.data",
            "chunk.tree",
            "evidence.data",
            "evidence.tree",
            "claim.data",
            "claim.tree",
        ]
    );
    assert_eq!(
        *events.lock().unwrap(),
        [
            "schedule", "schedule", "schedule", "chunk", "chunk", "chunk", "evidence", "evidence",
            "evidence", "claim", "claim", "claim",
        ]
    );

    for (table, table_config) in config.tables() {
        let stem = match table {
            RetentionTable::Schedule => "schedule",
            RetentionTable::Chunk => "chunk",
            RetentionTable::Evidence => "evidence",
            RetentionTable::Claim => "claim",
        };
        let mut budget = ResourceBudget::new(
            100_000,
            128 * 1024 * 1024,
            Deadline::after(Duration::from_secs(10)),
        );
        let report = scrub_retention_files(
            workspace.source(&format!("{stem}.tree")),
            workspace.source(&format!("{stem}.data")),
            PageCodecRuntime::isolated_with_builtins(),
            RetentionScrubConfig {
                tree: table_config.tree,
                data: table_config.data,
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
        assert_eq!(report.checked_records, 5);
    }

    let mut budget = ResourceBudget::new(
        100_000,
        512 * 1024 * 1024,
        Deadline::after(Duration::from_secs(10)),
    );
    let report = scrub_retention_workspace(
        &workspace,
        &scrub_resources(),
        generation_scrub_config(config),
        &mut budget,
    )
    .unwrap();
    assert!(report.full_artifact);
    assert!(report.authority_cross_check_required);
    assert_eq!(report.checked_files, 8);
    assert_eq!(report.checked_artifacts, 5);
    assert_eq!(report.checked_dependencies, 0);
    assert_eq!(report.checked_records, 20);
    assert!(report.sequential_read_bytes > 0);
    assert!(report.relationship_read_bytes > 0);
}

#[test]
fn generation_scrub_proves_reachable_relationships_and_rejects_invalid_temporal_links() {
    for (claim_system_from, succeeds) in [(40, true), (29, false)] {
        let config = config(PageCodecKey::raw());
        let (plan, resources, _) = planned(config, None);
        let mut workspace = MemoryWorkspace::default();
        build_retention_generation(
            linked_sources(Arc::new(Mutex::new(Vec::new())), claim_system_from),
            config,
            plan,
            &resources,
            &mut workspace,
        )
        .unwrap();
        let mut budget = ResourceBudget::new(
            100_000,
            512 * 1024 * 1024,
            Deadline::after(Duration::from_secs(10)),
        );
        let result = scrub_retention_workspace(
            &workspace,
            &scrub_resources(),
            generation_scrub_config(config),
            &mut budget,
        );
        if succeeds {
            let report = result.unwrap();
            assert_eq!(report.checked_artifacts, 1);
            assert_eq!(report.checked_dependencies, 2);
            assert_eq!(report.checked_records, 4);
        } else {
            assert_eq!(
                result.unwrap_err().code,
                "PAGED_RETENTION_GENERATION_CORRUPT"
            );
        }
    }
}

#[test]
fn range_snapshot_scrub_binds_manifest_and_hashes_every_final_file() {
    let config = config(PageCodecKey::lz4_fast());
    let (plan, resources, _) = planned(config, None);
    let mut workspace = MemoryWorkspace::default();
    build_retention_generation(
        linked_sources(Arc::new(Mutex::new(Vec::new())), 40),
        config,
        plan,
        &resources,
        &mut workspace,
    )
    .unwrap();
    let snapshot = workspace.snapshot(config);
    let mut budget = ResourceBudget::new(
        100_000,
        512 * 1024 * 1024,
        Deadline::after(Duration::from_secs(10)),
    );
    let report = scrub_retention_generation(
        &snapshot,
        &scrub_resources(),
        generation_scrub_config(config),
        &mut budget,
    )
    .unwrap();
    assert_eq!(
        report.manifest_digest_read_bytes,
        snapshot.manifest.body.total_bytes
    );
    assert!(report.full_artifact);

    let mut forged = snapshot;
    forged.manifest.manifest_digest = Digest::blake3(b"forged");
    let mut budget = ResourceBudget::new(
        100_000,
        512 * 1024 * 1024,
        Deadline::after(Duration::from_secs(10)),
    );
    assert_eq!(
        scrub_retention_generation(
            &forged,
            &scrub_resources(),
            generation_scrub_config(config),
            &mut budget,
        )
        .unwrap_err()
        .code,
        "ARTIFACT_SCRUB_CORRUPT"
    );
}

#[test]
fn late_failure_returns_no_generation_and_leaves_no_scratch() {
    let config = config(PageCodecKey::raw());
    let (plan, resources, memory) = planned(config, None);
    let mut workspace = MemoryWorkspace {
        fail_final: Some("claim.tree".into()),
        ..MemoryWorkspace::default()
    };
    let error = build_retention_generation(
        sources(Arc::new(Mutex::new(Vec::new()))),
        config,
        plan,
        &resources,
        &mut workspace,
    )
    .unwrap_err();
    assert_eq!(error.code, "TEST_RETENTION_GENERATION");
    assert_eq!(workspace.finals.len(), 7);
    assert!(workspace.scratch.is_empty());
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn forged_plan_and_short_parent_reject_all_sources() {
    let config = config(PageCodecKey::raw());
    let (mut plan, resources, _) = planned(config, None);
    plan.final_file_count = 7;
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut workspace = MemoryWorkspace::default();
    assert!(
        build_retention_generation(
            sources(events.clone()),
            config,
            plan,
            &resources,
            &mut workspace,
        )
        .is_err()
    );
    assert!(events.lock().unwrap().is_empty());
    assert!(workspace.finals.is_empty() && workspace.scratch.is_empty());

    let (plan, _, _) = planned(config, None);
    let (_, short, memory) = planned(config, Some(plan.maximum_operation_memory_bytes - 1));
    assert!(
        build_retention_generation(
            sources(events.clone()),
            config,
            plan,
            &short,
            &mut workspace,
        )
        .is_err()
    );
    assert!(events.lock().unwrap().is_empty());
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn oversized_workspace_scratch_is_immediately_removed() {
    let config = config(PageCodecKey::raw());
    let (plan, resources, memory) = planned(config, None);
    let mut workspace = MemoryWorkspace {
        reported_scratch_bytes: Some(plan.maximum_scratch_bytes + 1),
        ..MemoryWorkspace::default()
    };
    let error = build_retention_generation(
        sources(Arc::new(Mutex::new(Vec::new()))),
        config,
        plan,
        &resources,
        &mut workspace,
    )
    .unwrap_err();
    assert_eq!(error.code, "PAGED_RETENTION_WORKSPACE_LIMIT");
    assert!(workspace.scratch.is_empty());
    assert!(workspace.finals.is_empty());
    assert_eq!(memory.usage().used, 0);
}

fn test_error(message: impl Into<String>) -> StableError {
    StableError::new("TEST_RETENTION_GENERATION", message)
}
