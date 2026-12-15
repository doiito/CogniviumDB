use std::io::{SeekFrom, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactFileEmitter, ArtifactReadWriteSeek,
    ArtifactSeekableFileEmitter, ArtifactWorkspaceBuildOutput, ArtifactWorkspacePlan,
    ArtifactWorkspaceProducer, ArtifactWorkspaceVerification,
};
use cognivium_resource_governor::DeviceIoOperationLimits;

use super::*;

#[path = "workspace_resource_tests.rs"]
mod resource_tests;

#[derive(Debug)]
struct WorkspaceBytesEmitter(Vec<u8>);

impl ArtifactFileEmitter for WorkspaceBytesEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.0.len() as u64
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        for chunk in self.0.chunks(7_919) {
            output
                .write_all(chunk)
                .map_err(|error| StableError::new("TEST_WORKSPACE_IO", error.to_string()))?;
        }
        Ok(())
    }
}

#[derive(Debug)]
struct TailRewriteEmitter {
    initial: Vec<u8>,
    offset: usize,
    replacement: Vec<u8>,
}

impl ArtifactSeekableFileEmitter for TailRewriteEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.initial.len() as u64
    }

    fn maximum_rewrite_lag_bytes(&self) -> Option<u64> {
        Some((2 * CHUNK_BYTES) as u64)
    }

    fn emit(&mut self, output: &mut dyn ArtifactReadWriteSeek) -> Result<()> {
        output
            .write_all(&self.initial)
            .and_then(|()| output.seek(SeekFrom::Start(self.offset as u64)).map(|_| ()))
            .and_then(|()| output.write_all(&self.replacement))
            .and_then(|()| output.seek(SeekFrom::Start(self.offset as u64)).map(|_| ()))
            .map_err(|error| StableError::new("TEST_WORKSPACE_IO", error.to_string()))?;
        let mut observed = vec![0; self.replacement.len()];
        output
            .read_exact(&mut observed)
            .map_err(|error| StableError::new("TEST_WORKSPACE_IO", error.to_string()))?;
        if observed != self.replacement {
            return Err(StableError::new(
                "TEST_WORKSPACE_IO",
                "encrypted seekable rewrite did not survive readback",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct WorkspaceProducer {
    sequential: Vec<u8>,
    initial: Vec<u8>,
    expected: Vec<u8>,
    rewrite_offset: usize,
    replacement: Vec<u8>,
}

impl WorkspaceProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        let scratch = self.initial.len().max(self.sequential.len()) as u64;
        ArtifactWorkspacePlan {
            maximum_scratch_bytes: scratch,
            maximum_workspace_bytes: scratch + self.expected.len() as u64,
            maximum_scratch_entries: 1,
            maximum_final_bytes: self.expected.len() as u64,
            final_file_count: 1,
        }
    }
}

impl ArtifactWorkspaceProducer for WorkspaceProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        self.plan()
    }

    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        let mut sequential = WorkspaceBytesEmitter(self.sequential.clone());
        let first = workspace.write_scratch(&mut sequential)?;
        let mut first_bytes = vec![0; self.sequential.len()];
        first
            .source
            .read_exact_at(0, &mut first_bytes)
            .map_err(|error| StableError::new("TEST_WORKSPACE_IO", error.to_string()))?;
        if first_bytes != self.sequential {
            return Err(StableError::new(
                "TEST_WORKSPACE_IO",
                "encrypted sequential scratch changed",
            ));
        }
        workspace.remove_scratch(first.id)?;

        let mut seekable = TailRewriteEmitter {
            initial: self.initial.clone(),
            offset: self.rewrite_offset,
            replacement: self.replacement.clone(),
        };
        let scratch = workspace.write_seekable_scratch(&mut seekable)?;
        let mut scratch_bytes = vec![0; self.expected.len()];
        scratch
            .source
            .read_exact_at(0, &mut scratch_bytes)
            .map_err(|error| StableError::new("TEST_WORKSPACE_IO", error.to_string()))?;
        if scratch_bytes != self.expected {
            return Err(StableError::new(
                "TEST_WORKSPACE_IO",
                "encrypted seekable scratch changed",
            ));
        }
        let mut final_emitter = WorkspaceBytesEmitter(scratch_bytes);
        let final_file = workspace.write_final("workspace.bin", &mut final_emitter)?;
        let reopened = workspace.open_final("workspace.bin")?;
        let mut final_bytes = vec![0; self.expected.len()];
        reopened
            .source
            .read_exact_at(0, &mut final_bytes)
            .map_err(|error| StableError::new("TEST_WORKSPACE_IO", error.to_string()))?;
        if final_bytes != self.expected || reopened.metadata != final_file {
            return Err(StableError::new(
                "TEST_WORKSPACE_IO",
                "encrypted final readback changed",
            ));
        }
        workspace.remove_scratch(scratch.id)?;
        Ok(ArtifactWorkspaceBuildOutput::new(
            ArtifactWorkspaceVerification {
                checked_files: 1,
                checked_entries: 1,
                checked_pages: 1,
                checked_bytes: final_file.bytes,
                full_artifact: true,
                verification_digest: Digest::blake3(&self.expected),
            },
            (),
        ))
    }
}

#[derive(Debug)]
struct UnknownSeekableEmitter;

impl ArtifactSeekableFileEmitter for UnknownSeekableEmitter {
    fn maximum_bytes(&self) -> u64 {
        8
    }

    fn emit(&mut self, _output: &mut dyn ArtifactReadWriteSeek) -> Result<()> {
        panic!("unknown seekable emitter must be rejected before invocation")
    }
}

#[derive(Debug)]
struct UnknownSeekableProducer;

impl ArtifactWorkspaceProducer for UnknownSeekableProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        ArtifactWorkspacePlan {
            maximum_scratch_bytes: 8,
            maximum_workspace_bytes: 16,
            maximum_scratch_entries: 1,
            maximum_final_bytes: 8,
            final_file_count: 1,
        }
    }

    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        workspace.write_seekable_scratch(&mut UnknownSeekableEmitter)?;
        unreachable!("unknown seekable emitter must fail")
    }
}

#[derive(Debug)]
struct UncalledWorkspaceProducer(Arc<AtomicUsize>);

impl ArtifactWorkspaceProducer for UncalledWorkspaceProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        ArtifactWorkspacePlan {
            maximum_scratch_bytes: 8,
            maximum_workspace_bytes: 16,
            maximum_scratch_entries: 1,
            maximum_final_bytes: 8,
            final_file_count: 1,
        }
    }

    fn produce(
        self: Box<Self>,
        _workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        self.0.fetch_add(1, Ordering::Relaxed);
        panic!("capacity refusal must happen before workspace producer invocation")
    }
}

fn workspace_producer(marker: &[u8]) -> (WorkspaceProducer, Vec<u8>) {
    let sequential = marker.repeat(3_719);
    let initial = marker.repeat(19_731);
    assert!(initial.len() > 4 * CHUNK_BYTES);
    let rewrite_offset = initial.len() - 2 * CHUNK_BYTES;
    let replacement = vec![0xA7; CHUNK_BYTES + 37];
    let mut expected = initial.clone();
    expected[rewrite_offset..rewrite_offset + replacement.len()].copy_from_slice(&replacement);
    (
        WorkspaceProducer {
            sequential,
            initial,
            expected: expected.clone(),
            rewrite_offset,
            replacement,
        },
        expected,
    )
}

#[test]
fn encrypted_workspace_keeps_scratch_and_final_plaintext_off_disk() {
    let directory = tempfile::tempdir().unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let provider = Arc::new(Provider::default());
    let load_memory = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
    let encryption_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        load_memory.clone(),
        encryption_memory.clone(),
        provider.clone(),
        root_config(),
    )
    .unwrap();
    let marker = b"encrypted-workspace-plaintext-marker";
    let (producer, expected) = workspace_producer(marker);
    let expected_plan = producer.plan();
    let prepared = store
        .publish_workspace_for_catalog(seed(), Box::new(producer))
        .unwrap();
    assert_eq!(prepared.output().verification.checked_files, 1);
    assert_eq!(prepared.workspace().scratch_write_calls, 2);
    assert_eq!(prepared.workspace().scratch_remove_calls, 2);
    assert_eq!(prepared.workspace().final_write_calls, 1);
    assert!(prepared.workspace().workspace_peak_bytes <= expected_plan.maximum_workspace_bytes);
    assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 3);
    let outer = prepared.receipt().encrypted_manifest_digest().clone();
    let logical = prepared.receipt().logical_manifest_digest().clone();
    let generation = store.store.generation_path(&key()).unwrap();
    let physical = std::fs::read(generation.join("workspace.bin")).unwrap();
    assert!(!physical.windows(marker.len()).any(|part| part == marker));
    let (_output, usage) = prepared.begin_catalog_commit();
    assert_eq!(usage.final_written_bytes, expected.len() as u64);

    let snapshot = store.open_range(&key(), &outer).unwrap();
    assert_eq!(snapshot.manifest.manifest_digest, logical);
    let mut actual = vec![0; expected.len()];
    snapshot.files["workspace.bin"]
        .source
        .read_exact_at(0, &mut actual)
        .unwrap();
    assert_eq!(actual, expected);
    drop(snapshot);
    assert_eq!(load_memory.snapshot().memory.used, 0);
    assert_eq!(encryption_memory.usage().used, 0);
}

#[test]
fn encrypted_workspace_rejects_unknown_seekability_before_kms() {
    let directory = tempfile::tempdir().unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let provider = Arc::new(Provider::default());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor.clone(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        SharedMemoryBudget::new(2 * 1024 * 1024),
        provider.clone(),
        root_config(),
    )
    .unwrap();
    let error = store
        .publish_workspace(seed(), Box::new(UnknownSeekableProducer))
        .unwrap_err();
    assert_eq!(error.code, "ARTIFACT_SEEKABLE_SCRATCH_UNSUPPORTED");
    assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 0);
    assert!(!store.store.generation_path(&key()).unwrap().exists());
    assert!(
        std::fs::read_dir(artifact_root.join(staging::DIRECTORY))
            .unwrap()
            .all(|entry| !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("build-"))
    );
}

#[test]
fn encrypted_workspace_capacity_refusal_precedes_producer_and_kms() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let provider = Arc::new(Provider::default());
    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor.clone(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        SharedMemoryBudget::new(2 * 1024 * 1024),
        provider.clone(),
        root_config(),
    )
    .unwrap()
    .with_capacity_emergency_reserve_bytes(1);
    let calls = Arc::new(AtomicUsize::new(0));
    let held = governor
        .reserve_capacity(u64::MAX, u64::MAX - 1, 0)
        .unwrap();
    let error = store
        .publish_workspace(seed(), Box::new(UncalledWorkspaceProducer(calls.clone())))
        .unwrap_err();
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 0);
    assert!(!store.store.generation_path(&key()).unwrap().exists());
    drop(held);
}

#[test]
fn encrypted_workspace_joined_sync_failure_cleans_staging() {
    let directory = tempfile::tempdir().unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let provider = Arc::new(Provider::default());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor.clone(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        SharedMemoryBudget::new(16 * 1024 * 1024),
        provider,
        root_config(),
    )
    .unwrap();
    let (producer, _) = workspace_producer(b"joined-sync-private-marker");
    let plan = producer.plan();
    let participants = 2;
    let sync_memory = SharedMemoryBudget::new(
        store
            .workspace_sync_memory_bytes(plan, participants)
            .unwrap(),
    );
    let operation_memory = SharedMemoryBudget::new(1024 * 1024);
    let operation = governor
        .observe_scoped_operation(
            &operation_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 8 * 1024 * 1024,
                maximum_metadata_operations: 1_000,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    store
        .store
        .inject_once(crate::PublishFailurePoint::FileSync);
    let error = operation
        .run(|| {
            store.publish_workspace_with_sync(
                seed(),
                Box::new(producer),
                &sync_memory,
                participants,
            )
        })
        .unwrap_err();
    assert_eq!(error.code, "ARTIFACT_INJECTED_FAILURE");
    assert!(!store.store.generation_path(&key()).unwrap().exists());
    assert!(
        std::fs::read_dir(artifact_root.join(staging::DIRECTORY))
            .unwrap()
            .all(|entry| !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("build-"))
    );
    assert_eq!(sync_memory.usage().used, 0);
}

fn guarded_case(run: impl FnOnce(&std::path::Path)) {
    let directory = tempfile::tempdir().unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(directory.path())));
    if let Err(payload) = result {
        let path = directory.keep();
        eprintln!("retained guarded workspace fixture: {}", path.display());
        std::panic::resume_unwind(payload);
    }
}

#[test]
fn guarded_batched_workspace_validates_original_sync_fee_and_retains_compensation() {
    for participants in [0, 1, 8, 9] {
        // Retain the original larger input under its original 8MiB cap. The
        // existing reference payload is an additional independent request.
        for large in [true, false] {
            if !large && matches!(participants, 0 | 9) {
                continue;
            }
            guarded_case(|directory| {
                let provider = Arc::new(Provider::default());
                let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
                let store = EncryptedLocalArtifactStore::open_writable_with_resources(
                    directory.join("artifacts"),
                    governor.clone(),
                    ArtifactLoadMemory::isolated(128 * 1024 * 1024),
                    SharedMemoryBudget::new(16 * 1024 * 1024),
                    provider.clone(),
                    root_config(),
                )
                .unwrap();
                let operation = governor
                    .observe_scoped_operation(
                        &SharedMemoryBudget::new(1024 * 1024),
                        DeviceIoOperationLimits {
                            maximum_admitted_data_bytes: 8 * 1024 * 1024,
                            maximum_metadata_operations: 1_000,
                        },
                        Deadline::after(std::time::Duration::from_secs(30)),
                    )
                    .unwrap();
                if matches!(participants, 0 | 9) {
                    let calls = Arc::new(AtomicUsize::new(0));
                    assert!(
                        operation
                            .run(|| store.publish_workspace_for_catalog_with_sync(
                                seed(),
                                Box::new(UncalledWorkspaceProducer(calls.clone())),
                                &SharedMemoryBudget::new(1024 * 1024),
                                participants,
                            ))
                            .is_err()
                    );
                    assert_eq!(calls.load(Ordering::Relaxed), 0);
                    assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 0);
                } else {
                    let marker: &[u8] = if large {
                        b"guarded-batched-private-marker"
                    } else {
                        b"joined-sync-private-marker"
                    };
                    let (producer, _) = workspace_producer(marker);
                    let bytes = store
                        .workspace_sync_memory_bytes(producer.plan(), participants)
                        .unwrap();
                    let short = SharedMemoryBudget::new(bytes - 1);
                    let error = operation
                        .run(|| {
                            store.publish_workspace_for_catalog_with_sync(
                                seed(),
                                Box::new(producer),
                                &short,
                                participants,
                            )
                        })
                        .unwrap_err();
                    assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
                    assert_eq!(short.usage().used, 0);
                    assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 0);
                    let (producer, _) = workspace_producer(marker);
                    let memory = SharedMemoryBudget::new(bytes);
                    let result = operation.run(|| {
                        store.publish_workspace_for_catalog_with_sync(
                            seed(),
                            Box::new(producer),
                            &memory,
                            participants,
                        )
                    });
                    let receipt = operation.receipt().unwrap();
                    eprintln!(
                        "GUARDED_BATCH_REFERENCE participants={participants} large={large} receipt={receipt:?}"
                    );
                    assert!(receipt.admitted_data_bytes <= 8 * 1024 * 1024);
                    assert_eq!(memory.usage().used, 0);
                    if large {
                        let error = result.unwrap_err();
                        assert!(
                            matches!(
                                error.code.as_str(),
                                "ARTIFACT_ENCRYPTION_RETRY" | "TEST_WORKSPACE_IO"
                            ),
                            "{error:?}"
                        );
                        assert!(receipt.admitted_data_bytes > 7 * 1024 * 1024);
                    } else {
                        let prepared = result.unwrap();
                        assert_eq!(prepared.output().verification.checked_files, 1);
                        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 3);
                        let (publication, _output, _usage) = prepared.into_catalog_parts();
                        publication.require_original_store(&store).unwrap();
                        assert!(
                            publication
                                .quarantine("native guarded batch rejection")
                                .unwrap()
                                .moved_bytes
                                > 0
                        );
                    }
                }
                assert!(!store.store.generation_path(&key()).unwrap().exists());
            });
        }
    }
}

#[test]
fn guarded_batched_workspace_actual_joined_sync_failure_never_returns_an_armed_generation() {
    for large in [true, false] {
        guarded_case(|directory| {
            let root = directory.join("artifacts");
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let provider = Arc::new(Provider::default());
            let store = EncryptedLocalArtifactStore::open_writable_with_resources(
                &root,
                governor.clone(),
                ArtifactLoadMemory::isolated(128 * 1024 * 1024),
                SharedMemoryBudget::new(16 * 1024 * 1024),
                provider.clone(),
                root_config(),
            )
            .unwrap();
            let marker: &[u8] = if large {
                b"guarded-joined-sync-private-marker"
            } else {
                b"joined-sync-private-marker"
            };
            let (producer, _) = workspace_producer(marker);
            let memory = SharedMemoryBudget::new(
                store
                    .workspace_sync_memory_bytes(producer.plan(), 2)
                    .unwrap(),
            );
            let operation = governor
                .observe_scoped_operation(
                    &SharedMemoryBudget::new(1024 * 1024),
                    DeviceIoOperationLimits {
                        maximum_admitted_data_bytes: 8 * 1024 * 1024,
                        maximum_metadata_operations: 1_000,
                    },
                    Deadline::after(std::time::Duration::from_secs(30)),
                )
                .unwrap();
            store
                .store
                .inject_once(crate::PublishFailurePoint::FileSync);
            let error = operation
                .run(|| {
                    store.publish_workspace_for_catalog_with_sync(
                        seed(),
                        Box::new(producer),
                        &memory,
                        2,
                    )
                })
                .unwrap_err();
            let receipt = operation.receipt().unwrap();
            eprintln!("GUARDED_SYNC_ERROR large={large} {error:?} receipt={receipt:?}");
            if large {
                assert_eq!(error.code, "TEST_WORKSPACE_IO");
                assert!(error.message.contains("IO_OPERATION_LIMIT"));
                assert!(receipt.admitted_data_bytes > 7 * 1024 * 1024);
                assert_eq!(
                    store
                        .store
                        .maybe_fail(crate::PublishFailurePoint::FileSync)
                        .unwrap_err()
                        .code,
                    "ARTIFACT_INJECTED_FAILURE"
                );
            } else {
                assert_eq!(error.code, "ARTIFACT_INJECTED_FAILURE", "{error:?}");
                assert!(
                    store
                        .store
                        .maybe_fail(crate::PublishFailurePoint::FileSync)
                        .is_ok()
                );
            }
            assert!(receipt.admitted_data_bytes <= 8 * 1024 * 1024);
            assert!(provider.generate_calls.load(Ordering::Relaxed) > 0);
            assert!(!store.store.generation_path(&key()).unwrap().exists());
            assert!(
                std::fs::read_dir(root.join(staging::DIRECTORY))
                    .unwrap()
                    .all(|entry| !entry
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .starts_with("build-"))
            );
            assert_eq!(memory.usage().used, 0);
        });
    }
}
