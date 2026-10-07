use std::collections::BTreeMap;
use std::io::{SeekFrom, Write};

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::memory::{IndexMemoryEstimate, index_delta_memory_bytes};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactFileEmitter, ArtifactKey, ArtifactManifestSeed,
    ArtifactReadWriteSeek, ArtifactSeekableFileEmitter, ArtifactStore,
    ArtifactWorkspaceBuildOutput, ArtifactWorkspacePlan, ArtifactWorkspaceProducer,
    ArtifactWorkspaceVerification, DeltaOperation, ExternalBuildPlan, ExternalBuildReceipt,
    ExternalBuildSourceShape, ExternalIndexBuildOutput, ExternalIndexBuilder, FormatVersion,
    IndexDelta, IndexDeltaSource, IndexVerificationReport, IndexWatermark,
};
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId, ResourceId, TenantId};

use super::*;

#[derive(Debug)]
struct BytesEmitter {
    bytes: Vec<u8>,
    maximum: u64,
}

#[derive(Debug)]
struct PartialFailureEmitter {
    prefix: Vec<u8>,
    maximum: u64,
}

impl ArtifactFileEmitter for PartialFailureEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.maximum
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        output
            .write_all(&self.prefix)
            .map_err(|error| StableError::new("TEST_EMIT", error.to_string()))?;
        Err(StableError {
            code: "TEST_ENOSPC".into(),
            message: "injected device full after a committed write prefix".into(),
            retryable: true,
        })
    }
}

impl ArtifactFileEmitter for BytesEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.maximum
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        output
            .write_all(&self.bytes)
            .map_err(|error| StableError::new("TEST_EMIT", error.to_string()))
    }
}

#[derive(Debug)]
struct VecSource {
    shape: ExternalBuildSourceShape,
    values: std::vec::IntoIter<IndexDelta>,
}

impl IndexDeltaSource for VecSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        Ok(self.values.next())
    }
}

#[derive(Debug, Clone, Copy)]
enum BuilderMode {
    Success,
    ScratchPartialFailure,
    FinalPartialFailure,
    LeaveScratch,
    StopEarly,
    BadReceipt,
    EmitterOverrun,
    Panic,
}

#[derive(Debug)]
struct TestBuilder(BuilderMode);

#[derive(Debug)]
struct TestWorkspaceProducer;

#[derive(Debug)]
struct RewritingEmitter;

#[derive(Debug, Clone, Copy)]
enum SeekableFailureMode {
    Error,
    Overrun,
    Panic,
    Exit,
}

#[derive(Debug)]
struct FailingSeekableProducer(SeekableFailureMode);

#[derive(Debug)]
struct FailingSeekableEmitter(SeekableFailureMode);

impl ArtifactSeekableFileEmitter for RewritingEmitter {
    fn maximum_bytes(&self) -> u64 {
        8
    }

    fn emit(&mut self, output: &mut dyn ArtifactReadWriteSeek) -> Result<()> {
        output
            .write_all(b"bad")
            .and_then(|()| output.seek(SeekFrom::Start(0)).map(|_| ()))
            .and_then(|()| output.write_all(b"run"))
            .and_then(|()| output.seek(SeekFrom::Start(0)).map(|_| ()))
            .map_err(|error| StableError::new("TEST_SEEKABLE", error.to_string()))?;
        let mut verified = [0_u8; 3];
        output
            .read_exact(&mut verified)
            .map_err(|error| StableError::new("TEST_SEEKABLE", error.to_string()))?;
        if verified != *b"run" {
            return Err(StableError::new(
                "TEST_SEEKABLE",
                "seekable rewrite was not visible to readback",
            ));
        }
        Ok(())
    }
}

impl ArtifactSeekableFileEmitter for FailingSeekableEmitter {
    fn maximum_bytes(&self) -> u64 {
        8
    }

    fn emit(&mut self, output: &mut dyn ArtifactReadWriteSeek) -> Result<()> {
        output
            .write_all(b"partial")
            .map_err(|error| StableError::new("TEST_SEEKABLE", error.to_string()))?;
        match self.0 {
            SeekableFailureMode::Error => Err(StableError {
                code: "TEST_SEEKABLE_FAILURE".into(),
                message: "injected seekable emitter failure".into(),
                retryable: true,
            }),
            SeekableFailureMode::Overrun => output
                .write_all(b"xx")
                .map_err(|error| StableError::new("TEST_SEEKABLE_OVERRUN", error.to_string())),
            SeekableFailureMode::Panic => panic!("injected seekable emitter panic"),
            SeekableFailureMode::Exit => std::process::exit(86),
        }
    }
}

impl ArtifactWorkspaceProducer for FailingSeekableProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        ArtifactWorkspacePlan {
            maximum_scratch_bytes: 8,
            maximum_workspace_bytes: 9,
            maximum_scratch_entries: 1,
            maximum_final_bytes: 1,
            final_file_count: 1,
        }
    }

    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        workspace.write_seekable_scratch(&mut FailingSeekableEmitter(self.0))?;
        Err(StableError::new(
            "TEST_SEEKABLE_FAILURE",
            "failing seekable emitter unexpectedly completed",
        ))
    }
}

impl ArtifactWorkspaceProducer for TestWorkspaceProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        ArtifactWorkspacePlan {
            maximum_scratch_bytes: 16,
            maximum_workspace_bytes: 32,
            maximum_scratch_entries: 1,
            maximum_final_bytes: 16,
            final_file_count: 2,
        }
    }

    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        let scratch = workspace.write_seekable_scratch(&mut RewritingEmitter)?;
        workspace.remove_scratch(scratch.id)?;
        workspace.write_final(
            "data.bin",
            &mut BytesEmitter {
                bytes: b"data".to_vec(),
                maximum: 8,
            },
        )?;
        workspace.write_final(
            "meta.json",
            &mut BytesEmitter {
                bytes: b"{}".to_vec(),
                maximum: 8,
            },
        )?;
        for name in ["data.bin", "meta.json"] {
            let _ = workspace.open_final(name)?;
        }
        Ok(ArtifactWorkspaceBuildOutput::new(
            ArtifactWorkspaceVerification {
                checked_files: 2,
                checked_entries: 7,
                checked_pages: 3,
                checked_bytes: 12,
                full_artifact: true,
                verification_digest: Digest::blake3(b"verified"),
            },
            String::from("typed-receipt"),
        ))
    }
}

impl ExternalIndexBuilder for TestBuilder {
    fn build(
        self: Box<Self>,
        source: &mut dyn IndexDeltaSource,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ExternalIndexBuildOutput> {
        if matches!(self.0, BuilderMode::Panic) {
            panic!("injected external builder panic");
        }
        let shape = source.shape();
        if matches!(self.0, BuilderMode::ScratchPartialFailure) {
            workspace.write_scratch(&mut PartialFailureEmitter {
                prefix: b"partial-run".to_vec(),
                maximum: 16,
            })?;
            unreachable!("partial scratch failure must stop the builder");
        }
        let run = workspace.write_scratch(&mut BytesEmitter {
            bytes: b"sorted-run".to_vec(),
            maximum: 16,
        })?;
        let mut reopened = vec![0; run.bytes as usize];
        run.source.read_exact_at(0, &mut reopened).unwrap();
        assert_eq!(reopened, b"sorted-run");
        if !matches!(self.0, BuilderMode::LeaveScratch) {
            workspace.remove_scratch(run.id)?;
            let mut still_open = vec![0; run.bytes as usize];
            run.source.read_exact_at(0, &mut still_open).unwrap();
            assert_eq!(still_open, b"sorted-run");
        }

        let mut records = 0_u64;
        let mut bytes = 0_u64;
        while let Some(delta) = source.next()? {
            records += 1;
            bytes += index_delta_memory_bytes(&delta)?;
            if matches!(self.0, BuilderMode::StopEarly) {
                break;
            }
        }
        if matches!(self.0, BuilderMode::EmitterOverrun) {
            workspace.write_final(
                "data.bin",
                &mut BytesEmitter {
                    bytes: vec![7; 17],
                    maximum: 16,
                },
            )?;
            unreachable!("bounded writer must reject an emitter overrun");
        }
        if matches!(self.0, BuilderMode::FinalPartialFailure) {
            workspace.write_final(
                "data.bin",
                &mut PartialFailureEmitter {
                    prefix: b"partial".to_vec(),
                    maximum: 16,
                },
            )?;
            unreachable!("partial final failure must stop the builder");
        }
        let data = workspace.write_final(
            "data.bin",
            &mut BytesEmitter {
                bytes: b"data".to_vec(),
                maximum: 8,
            },
        )?;
        let metadata = workspace.write_final(
            "meta.json",
            &mut BytesEmitter {
                bytes: b"{}".to_vec(),
                maximum: 8,
            },
        )?;
        for (name, expected) in [
            ("data.bin", b"data".as_slice()),
            ("meta.json", b"{}".as_slice()),
        ] {
            let reopened = workspace.open_final(name)?;
            assert_eq!(reopened.metadata.bytes, expected.len() as u64);
            let mut bytes = vec![0_u8; expected.len()];
            reopened.source.read_exact_at(0, &mut bytes).unwrap();
            assert_eq!(bytes, expected);
        }
        let mut receipt = ExternalBuildReceipt {
            source_snapshot: shape.snapshot,
            source_records: records,
            source_bytes: bytes,
            output_records: records,
            spill_runs: 1,
            merge_passes: 1,
            scratch_peak_bytes: run.bytes,
            scratch_peak_entries: 1,
            final_bytes: data.bytes + metadata.bytes,
            final_file_count: 2,
            run_chain_digest: run.digest,
        };
        if matches!(self.0, BuilderMode::BadReceipt) {
            receipt.scratch_peak_bytes += 1;
        }
        let watermark = IndexWatermark {
            base_seq: shape.snapshot,
            delta_seq: shape.snapshot,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        Ok(ExternalIndexBuildOutput {
            watermark,
            verification: IndexVerificationReport {
                checked_files: 2,
                checked_entries: records,
                exact_samples: records as u32,
                recall_at_k: Some(1.0),
                recall_k: Some(1),
            },
            receipt,
        })
    }
}

fn delta(sequence: u64, id: &str) -> IndexDelta {
    IndexDelta {
        commit_seq: CommitSeq(sequence),
        tenant: TenantId::parse("tenant").unwrap(),
        resource_id: ResourceId::parse(id).unwrap(),
        operation: DeltaOperation::Upsert,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: None,
        vector: Some(vec![1.0, 2.0]),
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    }
}

fn source(values: Vec<IndexDelta>) -> VecSource {
    let bytes = values
        .iter()
        .map(index_delta_memory_bytes)
        .try_fold(0_u64, |total, bytes| {
            total
                .checked_add(bytes?)
                .ok_or_else(|| StableError::new("TEST_OVERFLOW", "source byte count overflow"))
        })
        .unwrap();
    let maximum_record_bytes = values
        .iter()
        .map(index_delta_memory_bytes)
        .map(|value| value.unwrap())
        .max()
        .unwrap_or(0);
    VecSource {
        shape: ExternalBuildSourceShape {
            snapshot: CommitSeq(7),
            maximum_records: values.len() as u64,
            maximum_input_bytes: bytes,
            maximum_record_bytes,
            maximum_text_bytes: 0,
        },
        values: values.into_iter(),
    }
}

fn plan() -> ExternalBuildPlan {
    ExternalBuildPlan {
        memory: IndexMemoryEstimate::new(1_024, 0).unwrap(),
        run_memory_bytes: 512,
        maximum_scratch_bytes: 1_024,
        maximum_workspace_bytes: 1_536,
        maximum_scratch_entries: 2,
        maximum_final_bytes: 1_024,
        final_file_count: 2,
        fan_in: 2,
        maximum_runs: 2,
        maximum_merge_passes: 2,
    }
}

fn seed(generation: u64) -> ArtifactManifestSeed {
    let watermark = IndexWatermark {
        base_seq: CommitSeq(7),
        delta_seq: CommitSeq(7),
        schema_generation: Generation(0),
        policy_generation: Generation(0),
    };
    ArtifactManifestSeed {
        format: FormatVersion { major: 1, minor: 0 },
        key: ArtifactKey {
            index_id: IndexId::parse("external-index").unwrap(),
            generation: Generation(generation),
        },
        provider: ProviderId::parse("test.external").unwrap(),
        descriptor_digest: Digest::blake3(b"descriptor"),
        config_digest: Digest::blake3(b"config"),
        watermark,
    }
}

#[test]
fn external_workspace_publishes_exact_files_and_owned_scratch_is_unlinked() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let seed = seed(1);
    let mut source = source(vec![delta(7, "a"), delta(7, "b")]);
    let published = store
        .publish_external(
            seed.clone(),
            &mut source,
            plan(),
            Box::new(TestBuilder(BuilderMode::Success)),
        )
        .unwrap();
    assert_eq!(published.output.receipt.source_records, 2);
    assert_eq!(published.manifest.body.total_bytes, 6);
    assert_eq!(published.workspace.scratch_write_calls, 1);
    assert_eq!(published.workspace.scratch_written_bytes, 10);
    assert_eq!(published.workspace.scratch_open_calls, 1);
    assert_eq!(published.workspace.scratch_read_calls, 3);
    assert_eq!(published.workspace.scratch_read_bytes, 30);
    assert_eq!(published.workspace.scratch_read_errors, 0);
    assert_eq!(published.workspace.scratch_remove_calls, 1);
    assert_eq!(published.workspace.final_write_calls, 2);
    assert_eq!(published.workspace.final_written_bytes, 6);
    assert_eq!(published.workspace.final_open_calls, 2);
    assert_eq!(published.workspace.final_read_calls, 4);
    assert_eq!(published.workspace.final_read_bytes, 12);
    assert_eq!(published.workspace.final_read_errors, 0);
    assert_eq!(store.load_memory_snapshot().verification_admissions, 2);
    assert_eq!(store.load_memory_snapshot().memory.used, 0);
    let capacity = store.device_io.snapshot().unwrap().capacity;
    let filesystem = cognivium_resource_governor::filesystem_capacity(root.path()).unwrap();
    let live_file_count =
        u64::from(plan().maximum_scratch_entries) + u64::from(plan().final_file_count);
    let expected = crate::ArtifactCapacityPlan::external(
        plan().maximum_workspace_bytes,
        live_file_count,
        filesystem.allocation_unit_bytes,
    )
    .unwrap();
    assert_eq!(capacity.last_required_bytes, expected.requested_bytes);
    assert_eq!(capacity.reserved_bytes, 0);
    let artifact_capacity = store.capacity_snapshot();
    assert_eq!(artifact_capacity.external_admissions, 1);
    assert_eq!(artifact_capacity.rejections, 0);
    assert_eq!(
        artifact_capacity.last_required_bytes,
        expected.requested_bytes
    );
    let snapshot = store
        .open(&seed.key, &published.manifest.manifest_digest)
        .unwrap();
    assert_eq!(snapshot.files.len(), 2);
    assert_eq!(snapshot.files["data.bin"], b"data");
    assert_eq!(snapshot.files["meta.json"], b"{}");
    let directory = store.generation_path(&seed.key).unwrap();
    assert!(fs::read_dir(directory).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".scratch-")
    }));
}

#[test]
fn generic_workspace_publication_is_atomic_verified_and_typed() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let seed = seed(32);
    let published = store
        .publish_workspace(seed.clone(), Box::new(TestWorkspaceProducer))
        .unwrap();
    assert_eq!(published.manifest.body.total_bytes, 6);
    assert!(published.output.verification.full_artifact);
    assert_eq!(published.workspace.scratch_peak_bytes, 3);
    assert_eq!(published.workspace.scratch_peak_entries, 1);
    assert_eq!(published.workspace.final_open_calls, 2);
    assert_eq!(
        published.output.into_receipt::<String>().unwrap(),
        "typed-receipt"
    );
    let snapshot = store
        .open_range(&seed.key, &published.manifest.manifest_digest)
        .unwrap();
    assert_eq!(snapshot.files.len(), 2);
    assert_eq!(snapshot.files["data.bin"].metadata.bytes, 4);
}

#[test]
fn seekable_scratch_error_and_overrun_never_publish_or_leak_capacity() {
    for (offset, mode, expected) in [
        (0, SeekableFailureMode::Error, "TEST_SEEKABLE_FAILURE"),
        (1, SeekableFailureMode::Overrun, "TEST_SEEKABLE_OVERRUN"),
    ] {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let seed = seed(700 + offset);
        let error = store
            .publish_workspace(seed.clone(), Box::new(FailingSeekableProducer(mode)))
            .unwrap_err();
        assert_eq!(error.code, expected);
        assert!(!store.contains(&seed.key).unwrap());
        assert_eq!(
            store.device_io.snapshot().unwrap().capacity.reserved_bytes,
            0
        );
        assert!(
            fs::read_dir(root.path().join(crate::staging::DIRECTORY))
                .unwrap()
                .all(|entry| entry.unwrap().file_name() == ".layout-v1")
        );
    }
}

#[test]
fn seekable_scratch_panic_cleans_staging_and_allows_retry() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let failed_seed = seed(710);
    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = store.publish_workspace(
            failed_seed.clone(),
            Box::new(FailingSeekableProducer(SeekableFailureMode::Panic)),
        );
    }));
    assert!(unwind.is_err());
    assert!(!store.contains(&failed_seed.key).unwrap());
    assert_eq!(
        store.device_io.snapshot().unwrap().capacity.reserved_bytes,
        0
    );
    assert!(
        fs::read_dir(root.path().join(crate::staging::DIRECTORY))
            .unwrap()
            .all(|entry| entry.unwrap().file_name() == ".layout-v1")
    );
    store
        .publish_workspace(seed(711), Box::new(TestWorkspaceProducer))
        .unwrap();
}

#[test]
fn seekable_scratch_process_exit_is_reconciled_before_retry() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("external_workspace::tests::seekable_scratch_emitter_process_exit_probe")
        .arg("--nocapture")
        .env("COGNIVIUM_SEEKABLE_EXIT_ROOT", root.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(86));

    let store = LocalArtifactStore::open(root.path()).unwrap();
    assert!(!store.contains(&seed(720).key).unwrap());
    assert!(
        fs::read_dir(root.path().join(crate::staging::DIRECTORY))
            .unwrap()
            .all(|entry| entry.unwrap().file_name() == ".layout-v1")
    );
    store
        .publish_workspace(seed(721), Box::new(TestWorkspaceProducer))
        .unwrap();
}

#[test]
fn seekable_scratch_emitter_process_exit_probe() {
    let Some(root) = std::env::var_os("COGNIVIUM_SEEKABLE_EXIT_ROOT") else {
        return;
    };
    let store = LocalArtifactStore::open(root).unwrap();
    let _ = store.publish_workspace(
        seed(720),
        Box::new(FailingSeekableProducer(SeekableFailureMode::Exit)),
    );
    panic!("seekable emitter process-exit hook was not reached");
}

#[test]
fn every_generic_seekable_workspace_io_phase_fails_without_visibility() {
    for (offset, point) in [
        crate::PublishFailurePoint::ScratchWrite,
        crate::PublishFailurePoint::ScratchOpen,
        crate::PublishFailurePoint::ScratchRemove,
        crate::PublishFailurePoint::FileSync,
        crate::PublishFailurePoint::TemporaryDirectorySync,
        crate::PublishFailurePoint::Rename,
        crate::PublishFailurePoint::ParentDirectorySync,
        crate::PublishFailurePoint::StagingDirectorySync,
    ]
    .into_iter()
    .enumerate()
    {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        store.inject_once(point);
        let seed = seed(730 + offset as u64);
        assert_eq!(
            store
                .publish_workspace(seed.clone(), Box::new(TestWorkspaceProducer))
                .unwrap_err()
                .code,
            "ARTIFACT_INJECTED_FAILURE"
        );
        assert!(!store.contains(&seed.key).unwrap());
        assert_eq!(
            store.device_io.snapshot().unwrap().capacity.reserved_bytes,
            0
        );
        assert!(
            fs::read_dir(root.path().join(crate::staging::DIRECTORY))
                .unwrap()
                .all(|entry| entry.unwrap().file_name() == ".layout-v1"),
            "fault point {point:?} left private staging"
        );
    }
}

#[test]
fn lifetime_workspace_bound_rejects_coexisting_scratch_and_final() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let seed = seed(2);
    let mut source = source(vec![delta(7, "a")]);
    let constrained = ExternalBuildPlan {
        memory: IndexMemoryEstimate::new(32, 0).unwrap(),
        run_memory_bytes: 16,
        maximum_scratch_bytes: 16,
        maximum_workspace_bytes: 16,
        maximum_scratch_entries: 2,
        maximum_final_bytes: 16,
        final_file_count: 2,
        fan_in: 2,
        maximum_runs: 2,
        maximum_merge_passes: 2,
    };
    let error = store
        .publish_external(
            seed.clone(),
            &mut source,
            constrained,
            Box::new(TestBuilder(BuilderMode::LeaveScratch)),
        )
        .unwrap_err();
    assert_eq!(error.code, "ARTIFACT_LIMIT");
    assert!(!store.contains(&seed.key).unwrap());
    assert_eq!(
        fs::read_dir(root.path().join("generations"))
            .unwrap()
            .count(),
        0
    );
    assert_eq!(
        store.device_io.snapshot().unwrap().capacity.reserved_bytes,
        0
    );
}

#[test]
fn builder_contract_failures_never_publish_or_leave_staging() {
    for (generation, mode) in [
        (10, BuilderMode::LeaveScratch),
        (11, BuilderMode::StopEarly),
        (12, BuilderMode::BadReceipt),
        (13, BuilderMode::EmitterOverrun),
        (15, BuilderMode::ScratchPartialFailure),
        (16, BuilderMode::FinalPartialFailure),
    ] {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let seed = seed(generation);
        let mut source = source(vec![delta(7, "a"), delta(7, "b")]);
        assert!(
            store
                .publish_external(
                    seed.clone(),
                    &mut source,
                    plan(),
                    Box::new(TestBuilder(mode))
                )
                .is_err()
        );
        assert!(!store.contains(&seed.key).unwrap());
        assert_eq!(
            fs::read_dir(root.path().join("generations"))
                .unwrap()
                .count(),
            0
        );
    }
}

#[test]
fn partial_scratch_and_final_enospc_never_publish_or_leak_capacity() {
    for (generation, mode) in [
        (40, BuilderMode::ScratchPartialFailure),
        (41, BuilderMode::FinalPartialFailure),
    ] {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let seed = seed(generation);
        let mut source = source(vec![delta(7, "a"), delta(7, "b")]);
        let error = store
            .publish_external(
                seed.clone(),
                &mut source,
                plan(),
                Box::new(TestBuilder(mode)),
            )
            .unwrap_err();
        assert_eq!(error.code, "TEST_ENOSPC");
        assert!(error.retryable);
        assert!(!store.contains(&seed.key).unwrap());
        assert_eq!(
            std::fs::read_dir(root.path().join("generations"))
                .unwrap()
                .count(),
            0
        );
        assert_eq!(
            store.device_io.snapshot().unwrap().capacity.reserved_bytes,
            0
        );
    }
}

#[test]
fn builder_unwind_removes_owned_staging_without_publishing() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let seed = seed(14);
    let mut source = source(vec![delta(7, "a")]);
    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = store.publish_external(
            seed.clone(),
            &mut source,
            plan(),
            Box::new(TestBuilder(BuilderMode::Panic)),
        );
    }));
    assert!(unwind.is_err());
    assert!(!store.contains(&seed.key).unwrap());
    assert_eq!(
        fs::read_dir(root.path().join("generations"))
            .unwrap()
            .count(),
        0
    );
}

#[test]
fn source_and_plan_limits_reject_before_publication() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let mut descending = source(vec![delta(7, "a"), delta(6, "b")]);
    let bad_source_seed = seed(20);
    assert_eq!(
        store
            .publish_external(
                bad_source_seed.clone(),
                &mut descending,
                plan(),
                Box::new(TestBuilder(BuilderMode::Success)),
            )
            .unwrap_err()
            .code,
        "ARTIFACT_EXTERNAL_SOURCE"
    );
    assert!(!store.contains(&bad_source_seed.key).unwrap());

    let mut understated_record = source(vec![delta(7, "record-bound")]);
    understated_record.shape.maximum_record_bytes = 1;
    let record_seed = seed(22);
    assert_eq!(
        store
            .publish_external(
                record_seed.clone(),
                &mut understated_record,
                plan(),
                Box::new(TestBuilder(BuilderMode::Success)),
            )
            .unwrap_err()
            .code,
        "ARTIFACT_EXTERNAL_SOURCE"
    );
    assert!(!store.contains(&record_seed.key).unwrap());

    let mut valid = source(vec![delta(7, "a")]);
    let mut invalid_plan = plan();
    invalid_plan.maximum_scratch_entries = MAX_ARTIFACT_FILES as u32;
    invalid_plan.maximum_runs = invalid_plan.maximum_scratch_entries;
    assert_eq!(
        store
            .publish_external(
                seed(21),
                &mut valid,
                invalid_plan,
                Box::new(TestBuilder(BuilderMode::Success)),
            )
            .unwrap_err()
            .code,
        "ARTIFACT_LIMIT"
    );
    assert_eq!(
        fs::read_dir(root.path().join("generations"))
            .unwrap()
            .count(),
        0
    );
}

#[test]
fn device_capacity_rejects_before_staging_or_source_consumption_and_releases() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let store = LocalArtifactStore::open_with_resources(
        root.path(),
        governor.clone(),
        crate::ArtifactLoadMemory::isolated(1024 * 1024),
    )
    .unwrap()
    .with_capacity_emergency_reserve_bytes(u64::MAX);
    let seed = seed(30);
    let mut source = source(vec![delta(7, "a")]);
    let error = store
        .publish_external(
            seed.clone(),
            &mut source,
            plan(),
            Box::new(TestBuilder(BuilderMode::Success)),
        )
        .unwrap_err();

    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable);
    assert_eq!(source.values.len(), 1);
    assert!(!store.contains(&seed.key).unwrap());
    assert_eq!(
        std::fs::read_dir(root.path().join("generations"))
            .unwrap()
            .count(),
        0
    );
    let capacity = governor.snapshot().unwrap().capacity;
    assert_eq!(capacity.admissions, 0);
    assert_eq!(capacity.rejections, 1);
    assert_eq!(capacity.reserved_bytes, 0);
    let artifact_capacity = store.capacity_snapshot();
    assert_eq!(artifact_capacity.external_admissions, 0);
    assert_eq!(artifact_capacity.rejections, 1);
}

#[test]
fn final_readback_memory_rejects_without_publishing_and_releases_staging() {
    let root = tempfile::tempdir().unwrap();
    let memory = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
    let store = LocalArtifactStore::open_with_resources(
        root.path(),
        DeviceIoGovernor::new(Default::default()).unwrap(),
        crate::ArtifactLoadMemory::new(memory.clone()),
    )
    .unwrap();
    // The live staging owner holds prepaid cleanup memory throughout readback.
    let available = crate::file_source::VERIFY_WORKING_MEMORY_BYTES - 1
        + cognivium_resource_governor::directory_cleanup::FLAT_CLEANUP_MEMORY_BYTES;
    let pressure = memory.reserve(memory.usage().limit - available).unwrap();
    assert_eq!(memory.usage().limit - memory.usage().used, available);
    let seed = seed(31);
    let mut source = source(vec![delta(7, "a")]);
    let error = store
        .publish_external(
            seed.clone(),
            &mut source,
            plan(),
            Box::new(TestBuilder(BuilderMode::Success)),
        )
        .unwrap_err();
    assert_eq!(error.code, "ARTIFACT_MEMORY");
    assert!(!store.contains(&seed.key).unwrap());
    assert_eq!(
        fs::read_dir(root.path().join("generations"))
            .unwrap()
            .count(),
        0
    );
    drop(pressure);
    assert_eq!(store.load_memory_snapshot().memory.used, 0);
    assert_eq!(store.load_memory_snapshot().verification_admissions, 0);
}

#[test]
fn every_external_workspace_io_phase_fails_without_visibility() {
    for (offset, point) in [
        crate::PublishFailurePoint::ScratchWrite,
        crate::PublishFailurePoint::ScratchOpen,
        crate::PublishFailurePoint::ScratchRemove,
        crate::PublishFailurePoint::FileSync,
        crate::PublishFailurePoint::TemporaryDirectorySync,
        crate::PublishFailurePoint::Rename,
        crate::PublishFailurePoint::ParentDirectorySync,
        crate::PublishFailurePoint::StagingDirectorySync,
    ]
    .into_iter()
    .enumerate()
    {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        store.inject_once(point);
        let seed = seed(100 + offset as u64);
        let mut source = source(vec![delta(7, "a"), delta(7, "b")]);
        assert_eq!(
            store
                .publish_external(
                    seed.clone(),
                    &mut source,
                    plan(),
                    Box::new(TestBuilder(BuilderMode::Success)),
                )
                .unwrap_err()
                .code,
            "ARTIFACT_INJECTED_FAILURE"
        );
        assert!(!store.contains(&seed.key).unwrap());
        assert_eq!(
            fs::read_dir(root.path().join("generations"))
                .unwrap()
                .count(),
            0
        );
    }
}

#[test]
fn every_external_workspace_publication_phase_process_exit_recovers() {
    for point in [
        crate::PublishFailurePoint::ScratchWrite,
        crate::PublishFailurePoint::ScratchOpen,
        crate::PublishFailurePoint::ScratchRemove,
        crate::PublishFailurePoint::FileSync,
        crate::PublishFailurePoint::TemporaryDirectorySync,
        crate::PublishFailurePoint::Rename,
        crate::PublishFailurePoint::ParentDirectorySync,
        crate::PublishFailurePoint::StagingDirectorySync,
    ] {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("external_workspace::tests::external_workspace_publication_process_exit_probe")
            .arg("--nocapture")
            .env("COGNIVIUM_ARTIFACT_EXIT_ROOT", root.path())
            .env(
                "COGNIVIUM_ARTIFACT_EXIT_POINT",
                serde_json::to_string(&point).unwrap(),
            )
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(86), "fault point {point:?}");

        let store = LocalArtifactStore::open(root.path()).unwrap();
        assert!(
            fs::read_dir(root.path().join(crate::staging::DIRECTORY))
                .unwrap()
                .all(|entry| entry.unwrap().file_name() == ".layout-v1"),
            "fault point {point:?} left private staging after reopen"
        );
        let failed_seed = seed(500);
        if store.contains(&failed_seed.key).unwrap() {
            let manifest_bytes = fs::read(
                store
                    .generation_path(&failed_seed.key)
                    .unwrap()
                    .join(MANIFEST_FILE),
            )
            .unwrap();
            let manifest: ArtifactManifest = serde_json::from_slice(&manifest_bytes).unwrap();
            store
                .open(&failed_seed.key, &manifest.manifest_digest)
                .unwrap();
        } else {
            let mut source = source(vec![delta(7, "a"), delta(7, "b")]);
            store
                .publish_external(
                    failed_seed,
                    &mut source,
                    plan(),
                    Box::new(TestBuilder(BuilderMode::Success)),
                )
                .unwrap();
        }
        let mut source = source(vec![delta(7, "a"), delta(7, "b")]);
        store
            .publish_external(
                seed(501),
                &mut source,
                plan(),
                Box::new(TestBuilder(BuilderMode::Success)),
            )
            .unwrap();
    }
}

#[test]
fn external_workspace_publication_process_exit_probe() {
    let Some(root) = std::env::var_os("COGNIVIUM_ARTIFACT_EXIT_ROOT") else {
        return;
    };
    let point: crate::PublishFailurePoint =
        serde_json::from_str(&std::env::var("COGNIVIUM_ARTIFACT_EXIT_POINT").unwrap()).unwrap();
    let store = LocalArtifactStore::open(root).unwrap();
    store.inject(point, 1, crate::PublishFailureAction::Exit);
    let mut source = source(vec![delta(7, "a"), delta(7, "b")]);
    let _ = store.publish_external(
        seed(500),
        &mut source,
        plan(),
        Box::new(TestBuilder(BuilderMode::Success)),
    );
    panic!("process-exit fault point {point:?} was not reached");
}

#[test]
fn external_workspace_publication_panics_cleanup_and_retry() {
    for (offset, point) in [
        crate::PublishFailurePoint::ScratchWrite,
        crate::PublishFailurePoint::ScratchOpen,
        crate::PublishFailurePoint::ScratchRemove,
        crate::PublishFailurePoint::FileSync,
        crate::PublishFailurePoint::TemporaryDirectorySync,
        crate::PublishFailurePoint::Rename,
        crate::PublishFailurePoint::ParentDirectorySync,
        crate::PublishFailurePoint::StagingDirectorySync,
    ]
    .into_iter()
    .enumerate()
    {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        store.inject(point, 1, crate::PublishFailureAction::Panic);
        let failed_seed = seed(600 + offset as u64);
        let mut failed_source = source(vec![delta(7, "a"), delta(7, "b")]);
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = store.publish_external(
                failed_seed.clone(),
                &mut failed_source,
                plan(),
                Box::new(TestBuilder(BuilderMode::Success)),
            );
        }));
        assert!(unwind.is_err(), "fault point {point:?}");
        if store.contains(&failed_seed.key).unwrap() {
            let manifest_bytes = fs::read(
                store
                    .generation_path(&failed_seed.key)
                    .unwrap()
                    .join(MANIFEST_FILE),
            )
            .unwrap();
            let manifest: ArtifactManifest = serde_json::from_slice(&manifest_bytes).unwrap();
            store
                .open(&failed_seed.key, &manifest.manifest_digest)
                .unwrap();
        }
        assert!(
            fs::read_dir(root.path().join(crate::staging::DIRECTORY))
                .unwrap()
                .all(|entry| entry.unwrap().file_name() == ".layout-v1")
        );
        assert_eq!(
            store.device_io.snapshot().unwrap().capacity.reserved_bytes,
            0
        );
        let mut retry_source = source(vec![delta(7, "a"), delta(7, "b")]);
        store
            .publish_external(
                seed(700 + offset as u64),
                &mut retry_source,
                plan(),
                Box::new(TestBuilder(BuilderMode::Success)),
            )
            .unwrap();
    }
}
