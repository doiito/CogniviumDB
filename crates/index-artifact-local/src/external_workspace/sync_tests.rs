use super::*;
use cognivium_common::{Deadline, SharedMemoryBudget, StableError};
use cognivium_index_api::{
    ArtifactStore, ArtifactWorkspaceVerification, FormatVersion, IndexWatermark,
};
use cognivium_resource_governor::{
    DeviceIoGovernor, DeviceIoOperationLimits, DeviceIoScopedOperation,
};
use cognivium_types::{Generation, IndexId, ProviderId};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};

mod failures;

#[derive(Debug)]
struct Fixture {
    root: tempfile::TempDir,
    memory: SharedMemoryBudget,
    store: LocalArtifactStore,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let store = LocalArtifactStore::open_with_resources(
            root.path(),
            DeviceIoGovernor::new(Default::default()).unwrap(),
            crate::ArtifactLoadMemory::new(memory.clone()),
        )
        .unwrap();
        Self {
            root,
            memory,
            store,
        }
    }

    fn operation(&self, metadata: u64, deadline: Deadline) -> DeviceIoScopedOperation {
        self.store
            .device_io
            .observe_scoped_operation(
                &self.memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1024 * 1024,
                    maximum_metadata_operations: metadata,
                },
                deadline,
            )
            .unwrap()
    }

    fn clean(&self) {
        assert!(!self.store.generation_path(&seed().key).unwrap().exists());
        let staging = self.root.path().join("staging");
        assert!(
            fs::read_dir(staging)
                .unwrap()
                .all(|entry| { entry.unwrap().file_name() == ".layout-v1" })
        );
        let snapshot = self.store.device_io.snapshot().unwrap();
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
        assert_eq!(snapshot.capacity.reserved_bytes, 0);
    }
}

fn seed() -> ArtifactManifestSeed {
    ArtifactManifestSeed {
        format: FormatVersion { major: 1, minor: 3 },
        key: cognivium_index_api::ArtifactKey {
            index_id: IndexId::parse("sync-test").unwrap(),
            generation: Generation(1),
        },
        provider: ProviderId::parse("sync-test").unwrap(),
        descriptor_digest: Digest::blake3(b"descriptor"),
        config_digest: Digest::blake3(b"config"),
        watermark: IndexWatermark {
            base_seq: CommitSeq(1),
            delta_seq: CommitSeq(1),
            schema_generation: Generation(1),
            policy_generation: Generation(1),
        },
    }
}

fn plan() -> ArtifactWorkspacePlan {
    ArtifactWorkspacePlan {
        maximum_scratch_bytes: 0,
        maximum_scratch_entries: 0,
        maximum_workspace_bytes: 16,
        maximum_final_bytes: 16,
        final_file_count: 2,
    }
}

#[derive(Debug)]
struct Emitter(&'static [u8]);
impl ArtifactFileEmitter for Emitter {
    fn maximum_bytes(&self) -> u64 {
        8
    }
    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        output.write_all(self.0).map_err(crate::io_error)
    }
}

#[derive(Debug, Clone, Copy)]
enum Mode {
    Success,
    BadReceipt,
    Error,
    Panic,
}

#[derive(Debug)]
struct Producer {
    mode: Mode,
    observations: Arc<Observations>,
}

#[derive(Debug, Default)]
struct Observations {
    produced: AtomicUsize,
    readback: AtomicUsize,
    syncs: AtomicUsize,
    exhaust_metadata: Mutex<Option<DeviceIoGovernor>>,
}

fn producer(mode: Mode, observations: &Arc<Observations>) -> Box<dyn ArtifactWorkspaceProducer> {
    Box::new(Producer {
        mode,
        observations: observations.clone(),
    })
}

impl ArtifactWorkspaceProducer for Producer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        plan()
    }
    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        self.observations.produced.fetch_add(1, Ordering::SeqCst);
        workspace.write_final("a.data", &mut Emitter(b"alpha"))?;
        workspace.write_final("b.data", &mut Emitter(b"beta"))?;
        for (name, expected) in [
            ("a.data", b"alpha".as_slice()),
            ("b.data", b"beta".as_slice()),
        ] {
            let reopened = workspace.open_final(name)?;
            assert_eq!(reopened.metadata.digest, Digest::blake3(expected));
        }
        self.observations.readback.store(1, Ordering::SeqCst);
        assert_eq!(self.observations.syncs.load(Ordering::SeqCst), 0);
        if let Some(governor) = self.observations.exhaust_metadata.lock().unwrap().take() {
            let mut exhausted = false;
            for _ in 0..=100 {
                match crate::io::metadata(&governor, IoContext::maintenance(), || Ok(())) {
                    Ok(()) => {}
                    Err(error) => {
                        assert_eq!(error.code, "IO_OPERATION_LIMIT");
                        exhausted = true;
                        break;
                    }
                }
            }
            assert!(
                exhausted,
                "test must not loop forever if accounting regresses"
            );
        }
        match self.mode {
            Mode::Error => return Err(StableError::new("PRODUCER_ORIGINAL", "original failure")),
            Mode::Panic => panic!("producer unwind"),
            Mode::Success | Mode::BadReceipt => {}
        }
        Ok(ArtifactWorkspaceBuildOutput::new(
            ArtifactWorkspaceVerification {
                checked_files: if matches!(self.mode, Mode::BadReceipt) {
                    1
                } else {
                    2
                },
                checked_entries: 2,
                checked_pages: 0,
                checked_bytes: 9,
                full_artifact: true,
                verification_digest: Digest::blake3(b"verified"),
            },
            476_u64,
        ))
    }
}

#[derive(Debug)]
struct Audit<'a> {
    fixture: &'a Fixture,
    observations: Arc<Observations>,
    used_during_producer: usize,
    identities: Mutex<Vec<(u64, u64)>>,
    fail: bool,
}

#[cfg(unix)]
impl FileSyncBackend for Audit<'_> {
    fn sync_all(&self, file: &File) -> std::io::Result<()> {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(self.observations.readback.load(Ordering::SeqCst), 1);
        assert_eq!(self.fixture.memory.usage().used, self.used_during_producer);
        let entries: Vec<_> = fs::read_dir(self.fixture.root.path().join("staging"))?
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.file_name().unwrap() != ".layout-v1")
            .collect();
        assert_eq!(entries.len(), 1);
        assert!(!entries[0].join(MANIFEST_FILE).exists());
        let metadata = file.metadata()?;
        let id = (metadata.dev(), metadata.ino());
        assert!(["a.data", "b.data"].into_iter().any(|name| {
            let original = fs::metadata(entries[0].join(name)).unwrap();
            (original.dev(), original.ino()) == id
        }));
        let mut identities = self.identities.lock().unwrap();
        assert!(!identities.contains(&id));
        identities.push(id);
        drop(identities);
        self.observations.syncs.fetch_add(1, Ordering::SeqCst);
        file.sync_all()?;
        if self.fail {
            Err(std::io::Error::other(StableError {
                code: "SYNC_ORIGINAL".into(),
                message: "original backend failure".into(),
                retryable: true,
            }))
        } else {
            Ok(())
        }
    }
}

#[test]
fn planning_is_bounded_and_uses_the_common_barrier_cost() {
    let fixture = Fixture::new();
    for participants in [1, 4, 8] {
        let bytes = fixture
            .store
            .workspace_sync_memory_bytes(plan(), participants)
            .unwrap();
        let common = cognivium_resource_governor::durability::DurabilityBarrier::new(participants)
            .unwrap()
            .required_memory_bytes(2)
            .unwrap();
        assert_eq!(bytes, 4096 + 2 * 1024 + common);
    }
    for participants in [0, 9, usize::MAX] {
        assert_eq!(
            fixture
                .store
                .workspace_sync_memory_bytes(plan(), participants)
                .unwrap_err()
                .code,
            "DURABILITY_CONFIG"
        );
    }
    for count in [0, 4096, 4097, u32::MAX] {
        assert!(
            fixture
                .store
                .workspace_sync_memory_bytes(
                    ArtifactWorkspacePlan {
                        final_file_count: count,
                        ..plan()
                    },
                    4
                )
                .is_err()
        );
    }
    assert_eq!(fixture.memory.usage().used, 0);
    fixture.clean();
}

#[test]
fn strict_entry_refuses_without_io_or_producer_and_does_not_change_maintenance_default() {
    let fixture = Fixture::new();
    let observations = Arc::new(Observations::default());
    assert_eq!(
        fixture
            .store
            .publish_workspace_with_sync(
                seed(),
                producer(Mode::Success, &observations),
                &fixture.memory,
                4
            )
            .unwrap_err()
            .code,
        "IO_OPERATION_REQUIRED"
    );
    assert_eq!(observations.produced.load(Ordering::SeqCst), 0);
    fixture.clean();
    let result = fixture
        .store
        .publish_workspace(seed(), producer(Mode::Success, &observations))
        .unwrap();
    assert_eq!(result.manifest.body.total_bytes, 9);
    assert_eq!(fixture.memory.usage().used, 0);
}

#[test]
fn parent_fee_refusal_is_before_capacity_staging_and_producer() {
    let fixture = Fixture::new();
    let operation = fixture.operation(100, Deadline::unbounded());
    let observations = Arc::new(Observations::default());
    let required = fixture
        .store
        .workspace_sync_memory_bytes(plan(), 4)
        .unwrap();
    let original_used = fixture.memory.usage().used;
    let hold = fixture
        .memory
        .reserve(fixture.memory.usage().limit - original_used - required + 1)
        .unwrap();
    let error = operation
        .run(|| {
            fixture.store.publish_workspace_with_sync(
                seed(),
                producer(Mode::Success, &observations),
                &fixture.memory,
                4,
            )
        })
        .unwrap_err();
    assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
    assert_eq!(operation.receipt().unwrap(), Default::default());
    assert_eq!(observations.produced.load(Ordering::SeqCst), 0);
    fixture.clean();
    drop(hold);
    drop(operation);
    assert_eq!(fixture.memory.usage().used, 0);
}

#[test]
fn sealed_readonly_expired_and_wrong_domain_refuse_before_publication() {
    let fixture = Fixture::new();
    let observations = Arc::new(Observations::default());
    let sealed = fixture.operation(100, Deadline::unbounded());
    sealed.seal().unwrap();
    let expiry = Deadline::after(std::time::Duration::from_millis(10));
    let expired = fixture.operation(100, expiry);
    std::thread::sleep(expiry.remaining() + std::time::Duration::from_millis(1));
    let readonly = fixture
        .store
        .device_io
        .observe_scoped_read_operation(
            &fixture.memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1024,
                maximum_metadata_operations: 100,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    let other = DeviceIoGovernor::new(Default::default())
        .unwrap()
        .observe_scoped_operation(
            &fixture.memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1024,
                maximum_metadata_operations: 100,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    for (operation, code) in [
        (&sealed, "IO_OPERATION_SEALED"),
        (&expired, "IO_OPERATION_DEADLINE"),
        (&readonly, "IO_OPERATION_READ_ONLY"),
        (&other, "IO_OPERATION_DOMAIN"),
    ] {
        let error = operation
            .run(|| {
                fixture.store.publish_workspace_with_sync(
                    seed(),
                    producer(Mode::Success, &observations),
                    &fixture.memory,
                    4,
                )
            })
            .unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(operation.receipt().unwrap(), Default::default());
        fixture.clean();
    }
    assert_eq!(observations.produced.load(Ordering::SeqCst), 0);
}

#[cfg(unix)]
#[test]
fn all_original_fds_are_synced_after_readback_before_manifest_and_release_parent_fee() {
    for participants in [1, 4, 8] {
        let fixture = Fixture::new();
        let operation = fixture.operation(100, Deadline::unbounded());
        let observations = Arc::new(Observations::default());
        let required = fixture
            .store
            .workspace_sync_memory_bytes(plan(), participants)
            .unwrap();
        let baseline = fixture.memory.usage().used;
        // OwnedStaging's existing cleanup reservation is held during the producer.
        let audit = Audit {
            fixture: &fixture,
            observations: observations.clone(),
            used_during_producer: baseline
                + required
                + cognivium_resource_governor::directory_cleanup::FLAT_CLEANUP_MEMORY_BYTES,
            identities: Mutex::new(Vec::new()),
            fail: false,
        };
        let published = operation
            .run(|| {
                fixture.store.publish_workspace_core(
                    seed(),
                    producer(Mode::Success, &observations),
                    Some((&fixture.memory, participants)),
                    &audit,
                )
            })
            .unwrap();
        assert_eq!(observations.syncs.load(Ordering::SeqCst), 2);
        assert_eq!(audit.identities.lock().unwrap().len(), 2);
        assert_eq!(fixture.memory.usage().used, baseline);
        let snapshot = fixture
            .store
            .open(&seed().key, &published.manifest.manifest_digest)
            .unwrap();
        assert_eq!(snapshot.files["a.data"], b"alpha");
        assert_eq!(snapshot.files["b.data"], b"beta");
        drop(snapshot);
        assert!(operation.seal().unwrap().metadata_operations >= 2);
        assert_eq!(
            fixture
                .store
                .device_io
                .snapshot()
                .unwrap()
                .inflight_operations,
            0
        );
    }
}

#[test]
fn public_optin_uses_real_sync_and_reopen_matches_default_manifest() {
    let first = Fixture::new();
    let second = Fixture::new();
    let observations = Arc::new(Observations::default());
    let default = first
        .store
        .publish_workspace(seed(), producer(Mode::Success, &observations))
        .unwrap();
    let operation = second.operation(100, Deadline::unbounded());
    let published = operation
        .run(|| {
            second.store.publish_workspace_with_sync(
                seed(),
                producer(Mode::Success, &Arc::new(Observations::default())),
                &second.memory,
                4,
            )
        })
        .unwrap();
    assert_eq!(published.manifest, default.manifest);
    let snapshot = second
        .store
        .open(&seed().key, &published.manifest.manifest_digest)
        .unwrap();
    assert_eq!(snapshot.files["a.data"], b"alpha");
    drop(snapshot);
    drop(operation);
    assert_eq!(second.memory.usage().used, 0);
}

#[cfg(unix)]
#[test]
fn invalid_receipt_and_producer_failure_or_unwind_never_start_barrier() {
    for mode in [Mode::BadReceipt, Mode::Error, Mode::Panic] {
        let fixture = Fixture::new();
        let operation = fixture.operation(100, Deadline::unbounded());
        let observations = Arc::new(Observations::default());
        let baseline = fixture.memory.usage().used;
        let audit = Audit {
            fixture: &fixture,
            observations: observations.clone(),
            used_during_producer: 0,
            identities: Mutex::new(Vec::new()),
            fail: false,
        };
        let result = catch_unwind(AssertUnwindSafe(|| {
            operation.run(|| {
                fixture.store.publish_workspace_core(
                    seed(),
                    producer(mode, &observations),
                    Some((&fixture.memory, 4)),
                    &audit,
                )
            })
        }));
        match mode {
            Mode::Panic => assert!(result.is_err()),
            Mode::BadReceipt => assert_eq!(
                result.unwrap().unwrap_err().code,
                "ARTIFACT_WORKSPACE_CONTRACT"
            ),
            Mode::Error => assert_eq!(result.unwrap().unwrap_err().code, "PRODUCER_ORIGINAL"),
            Mode::Success => unreachable!(),
        }
        assert_eq!(observations.syncs.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.memory.usage().used, baseline);
        fixture.clean();
    }
}

#[cfg(unix)]
#[test]
fn original_sync_error_and_existing_file_faults_are_not_published_or_swallowed() {
    for fault in [
        None,
        Some(crate::PublishFailureAction::Error),
        Some(crate::PublishFailureAction::Panic),
    ] {
        let fixture = Fixture::new();
        let operation = fixture.operation(100, Deadline::unbounded());
        let observations = Arc::new(Observations::default());
        let baseline = fixture.memory.usage().used;
        let audit = Audit {
            fixture: &fixture,
            observations: observations.clone(),
            used_during_producer: baseline
                + fixture
                    .store
                    .workspace_sync_memory_bytes(plan(), 4)
                    .unwrap()
                + cognivium_resource_governor::directory_cleanup::FLAT_CLEANUP_MEMORY_BYTES,
            identities: Mutex::new(Vec::new()),
            fail: true,
        };
        if let Some(action) = fault {
            fixture
                .store
                .inject(crate::PublishFailurePoint::FileSync, 1, action);
        }
        let result = catch_unwind(AssertUnwindSafe(|| {
            operation.run(|| {
                if fault.is_some() {
                    fixture.store.publish_workspace_with_sync(
                        seed(),
                        producer(Mode::Success, &observations),
                        &fixture.memory,
                        4,
                    )
                } else {
                    fixture.store.publish_workspace_core(
                        seed(),
                        producer(Mode::Success, &observations),
                        Some((&fixture.memory, 4)),
                        &audit,
                    )
                }
            })
        }));
        match fault {
            Some(crate::PublishFailureAction::Panic) => assert!(result.is_err()),
            Some(_) => assert_eq!(
                result.unwrap().unwrap_err().code,
                "ARTIFACT_INJECTED_FAILURE"
            ),
            None => {
                let error = result.unwrap().unwrap_err();
                assert_eq!(error.code, "SYNC_ORIGINAL");
                assert!(error.retryable);
            }
        }
        assert_eq!(fixture.memory.usage().used, baseline);
        fixture.clean();
        operation.seal().unwrap();
        drop(operation);
        assert_eq!(fixture.memory.usage().used, 0);
        drop(fixture.store);
        drop(LocalArtifactStore::open(fixture.root.path()).unwrap());
    }
}
