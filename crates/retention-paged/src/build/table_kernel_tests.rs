use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, SharedMemoryBudget, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, ScratchArtifact,
    ScratchId,
};
use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};

use crate::format::{
    ClaimValue, DataConfig, DataReadLimits, NodeLimits, PageLimits, RetentionKey, RetentionRecord,
    RetentionScrubConfig, RetentionTable, TreeConfig, TreeReadLimits, scrub_retention_files,
};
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
    records: Vec<RetentionRecord>,
    opens: Arc<AtomicUsize>,
}

impl RetentionRecordSource for RecordSource {
    fn open(&self) -> Result<Box<dyn RetentionRecordCursor>> {
        self.opens.fetch_add(1, Ordering::Relaxed);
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
    scratch_opens: AtomicUsize,
    scratch_removes: usize,
    fail_final: Option<String>,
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

    fn final_source(&self, name: &str) -> Arc<dyn ArtifactByteSource> {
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
        self.scratch_opens.fetch_add(1, Ordering::Relaxed);
        self.scratch
            .get(&id)
            .cloned()
            .ok_or_else(|| test_error("scratch is not owned"))
    }

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        self.scratch_removes += 1;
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
            return Err(test_error("injected final write failure"));
        }
        if self.finals.contains_key(name) {
            return Err(test_error("duplicate final name"));
        }
        let bytes = Self::emit(emitter)?;
        let file = ArtifactFile {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(bytes.as_slice()),
        };
        self.finals.insert(name.to_owned(), (file.clone(), bytes));
        Ok(file)
    }
}

fn record(index: usize) -> RetentionRecord {
    RetentionRecord::Claim {
        key: RetentionKey::Claim {
            tenant: "tenant".into(),
            evidence_id: "evidence".into(),
            claim_id: format!("claim-{index:04}"),
        },
        value: ClaimValue {
            claim_system_from: index as u64 + 1,
            eligible_for_expiry: true,
        },
    }
}

fn config(codec: PageCodecKey) -> RetentionTableBuildConfig {
    let data = DataConfig {
        table: RetentionTable::Claim,
        generation: 41,
        base_seq: 43,
        delta_seq: 43,
        target_decoded_page_bytes: 64,
        codec,
        page_limits: PageLimits {
            maximum_records: 4,
            maximum_decoded_bytes: 1_024,
            maximum_encoded_bytes: 2_048,
            maximum_expansion_ratio: 256,
        },
        maximum_pages: 64,
        maximum_records: 128,
        maximum_file_bytes: 1024 * 1024,
    };
    RetentionTableBuildConfig {
        data,
        tree: TreeConfig {
            table: data.table,
            generation: data.generation,
            base_seq: data.base_seq,
            delta_seq: data.delta_seq,
            node_limits: NodeLimits {
                maximum_entries: 2,
                maximum_node_bytes: 1_024,
            },
            maximum_levels: 16,
            maximum_nodes: 1_024,
            maximum_file_bytes: 1024 * 1024,
        },
        scratch: LocatorScratchConfig {
            table: data.table,
            generation: data.generation,
            base_seq: data.base_seq,
            delta_seq: data.delta_seq,
            target_block_bytes: 512,
            maximum_block_bytes: 1_024,
            maximum_locators_per_block: 8,
            maximum_file_bytes: 8 * 1024 * 1024,
        },
    }
}

fn source(opens: Arc<AtomicUsize>) -> Arc<dyn RetentionRecordSource> {
    Arc::new(RecordSource {
        records: (0..9).map(record).collect(),
        opens,
    })
}

fn resources(
    config: RetentionTableBuildConfig,
    memory_bytes: Option<usize>,
) -> (
    RetentionTableBuildPlan,
    RetentionBuildResources,
    SharedMemoryBudget,
) {
    let planning_runtime = PageCodecRuntime::isolated_with_builtins();
    let plan = plan_retention_table(RetentionTable::Claim, config, &planning_runtime).unwrap();
    let root = SharedMemoryBudget::new(memory_bytes.unwrap_or(plan.maximum_operation_memory_bytes));
    let runtime = PageCodecRuntime::with_builtins(root.clone()).unwrap();
    let resources = RetentionBuildResources::new(
        root.clone(),
        runtime,
        LocatorScratchReadLimits {
            maximum_read_calls: 1_000,
            maximum_read_bytes: config.scratch.maximum_file_bytes,
        },
    )
    .unwrap();
    (plan, resources, root)
}

#[test]
fn raw_and_lz4_builds_cleanup_and_full_scrub() {
    for codec in [PageCodecKey::raw(), PageCodecKey::lz4_fast()] {
        let config = config(codec);
        let (plan, resources, root) = resources(config, None);
        let opens = Arc::new(AtomicUsize::new(0));
        let mut workspace = MemoryWorkspace::default();
        let receipt = build_retention_table(
            source(opens.clone()),
            config,
            plan,
            &resources,
            &mut workspace,
        )
        .unwrap();

        assert_eq!(
            receipt.verification,
            RetentionVerificationDepth::EmittedStructural
        );
        assert_eq!(receipt.records, 9);
        assert!(receipt.pages > 1);
        assert!(receipt.nodes > receipt.leaves);
        assert!(receipt.scratch_read_calls > 2);
        assert!(receipt.scratch_read_bytes > 256);
        assert!(receipt.scratch_completed_cursors > 1);
        assert_eq!(workspace.finals.len(), 2);
        assert!(workspace.finals.contains_key("claim.data"));
        assert!(workspace.finals.contains_key("claim.tree"));
        assert!(workspace.scratch.is_empty());
        assert_eq!(workspace.scratch_opens.load(Ordering::Relaxed), 1);
        assert_eq!(workspace.scratch_removes, 1);
        assert_eq!(opens.load(Ordering::Relaxed), 3);
        assert_eq!(root.usage().used, 0);

        let mut budget = ResourceBudget::new(
            10_000,
            128 * 1024 * 1024,
            Deadline::after(Duration::from_secs(10)),
        );
        let report = scrub_retention_files(
            workspace.final_source("claim.tree"),
            workspace.final_source("claim.data"),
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
        assert_eq!(report.checked_records, 9);
    }
}

#[test]
fn final_failure_removes_scratch_and_releases_memory() {
    let config = config(PageCodecKey::raw());
    let (plan, resources, root) = resources(config, None);
    let mut workspace = MemoryWorkspace {
        fail_final: Some("claim.tree".into()),
        ..MemoryWorkspace::default()
    };
    let error = build_retention_table(
        source(Arc::new(AtomicUsize::new(0))),
        config,
        plan,
        &resources,
        &mut workspace,
    )
    .unwrap_err();
    assert_eq!(error.code, "TEST_RETENTION_BUILD");
    assert!(workspace.scratch.is_empty());
    assert_eq!(workspace.scratch_removes, 1);
    assert!(workspace.finals.contains_key("claim.data"));
    assert!(!workspace.finals.contains_key("claim.tree"));
    assert_eq!(root.usage().used, 0);
}

#[test]
fn frozen_plan_and_parent_memory_reject_before_source_open() {
    let config = config(PageCodecKey::raw());
    let (mut plan, admitted, _) = resources(config, None);
    plan.maximum_final_bytes += 1;
    let opens = Arc::new(AtomicUsize::new(0));
    let mut workspace = MemoryWorkspace::default();
    assert!(
        build_retention_table(
            source(opens.clone()),
            config,
            plan,
            &admitted,
            &mut workspace,
        )
        .is_err()
    );
    assert_eq!(opens.load(Ordering::Relaxed), 0);
    assert!(workspace.scratch.is_empty() && workspace.finals.is_empty());

    let (plan, _, _) = resources(config, None);
    let (_, short, root) = resources(config, Some(plan.maximum_operation_memory_bytes - 1));
    assert!(
        build_retention_table(source(opens.clone()), config, plan, &short, &mut workspace,)
            .is_err()
    );
    assert_eq!(opens.load(Ordering::Relaxed), 0);
    assert_eq!(root.usage().used, 0);
}

#[test]
fn split_codec_memory_account_is_rejected() {
    let root = SharedMemoryBudget::new(1024 * 1024);
    let runtime = PageCodecRuntime::with_builtins(SharedMemoryBudget::new(1024 * 1024)).unwrap();
    let error = RetentionBuildResources::new(
        root,
        runtime,
        LocatorScratchReadLimits {
            maximum_read_calls: 2,
            maximum_read_bytes: 256,
        },
    )
    .unwrap_err();
    assert_eq!(error.code, "PAGED_RETENTION_BUILD_CONTRACT");
}

fn test_error(message: impl Into<String>) -> StableError {
    StableError::new("TEST_RETENTION_BUILD", message)
}
