//! Actual Paged producer, encrypted sort/workspace, and authenticated loader.
use super::*;
use crate::encrypted_test_support::{KEY, Keys, protection};
use cognivium_index_artifact_local::{
    ArtifactLoadMemory, EncryptedArtifactPhysicalBinding, EncryptedArtifactRootConfig,
    EncryptedLocalArtifactStore, PreparedEncryptedArtifactPublication,
};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};

#[path = "crypto_publication/resource_tests.rs"]
mod resource_tests;

#[derive(Default)]
struct Audit {
    roots: Vec<PathBuf>,
    sort: AtomicUsize,
    locator: AtomicUsize,
    finals: AtomicUsize,
}
impl Audit {
    fn inspect(&self) {
        for path in &self.roots {
            self.visit(path);
        }
    }
    fn visit(&self, path: &Path) {
        if !path.exists() {
            return;
        }
        for entry in std::fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                self.visit(&path);
                continue;
            }
            let bytes = std::fs::read(&path).unwrap();
            assert!(
                !bytes.windows(b"tenant".len()).any(|part| part == b"tenant"),
                "plaintext in {}",
                path.display()
            );
            let name = path.file_name().unwrap().to_str().unwrap();
            let counter = if name.ends_with(".cgs") {
                Some(&self.sort)
            } else if name.ends_with(".run.enc") {
                Some(&self.locator)
            } else if name.ends_with(".data") || name.ends_with(".tree") {
                Some(&self.finals)
            } else {
                None
            };
            if let Some(counter) = counter
                && !bytes.is_empty()
            {
                assert!(
                    bytes.starts_with(b"CGVIMM01"),
                    "clear data header in {}",
                    path.display()
                );
                counter.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

struct EncryptedFixture {
    fixture: Fixture,
    registry: RetentionFactoryRegistry,
    store: EncryptedLocalArtifactStore,
    root: PathBuf,
    keys: Arc<Keys>,
    audit: Arc<Audit>,
    loads: AtomicUsize,
}

type Owner<'a> = RetentionPublicationOwner<PreparedEncryptedArtifactPublication<'a>>;

impl EncryptedFixture {
    fn new(key_mode: u8) -> Self {
        Self::with_source_mode(key_mode, false)
    }

    fn with_source_mode(key_mode: u8, empty: bool) -> Self {
        let fixture =
            Fixture::with_sort_mode_in(empty, 64 * 1024 * 1024, true, &std::env::temp_dir());
        let root = fixture._root.path().join("encrypted-artifacts");
        let audit = Arc::new(Audit {
            roots: vec![root.clone(), fixture._root.path().join("scratch")],
            ..Default::default()
        });
        let callback = audit.clone();
        let keys = Arc::new(Keys {
            generation: fixture.seed.key.generation.0,
            allow_index: true,
            deny_index: key_mode == 1,
            panic_index: key_mode == 2,
            audit: Some(Arc::new(move || callback.inspect())),
            ..Default::default()
        });
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &root,
            fixture.governor.clone(),
            ArtifactLoadMemory::new(fixture.memory.clone()),
            fixture.memory.clone(),
            keys.clone(),
            EncryptedArtifactRootConfig {
                database_id: [1; 16],
                security_domain: [2; 16],
                active_key_id: KEY.into(),
                historical_key_ids: vec![],
            },
        )
        .unwrap()
        .with_capacity_emergency_reserve_bytes(0);
        let factory = PagedRetentionFactory::new(fixture.factory.resources.clone())
            .unwrap()
            .with_build_services(fixture.factory.build.clone().unwrap())
            .unwrap()
            .with_scratch_encryption(protection(keys.clone(), 999));
        let mut registry = RetentionFactoryRegistryBuilder::new(&fixture.memory).unwrap();
        registry.register(Arc::new(factory)).unwrap();
        Self {
            fixture,
            registry: registry.freeze(),
            store,
            root,
            keys,
            audit,
            loads: AtomicUsize::new(0),
        }
    }

    fn build<'a>(
        &'a self,
        owner: &mut Option<Owner<'a>>,
        participants: Option<usize>,
        mode: u8,
    ) -> Result<VerifiedRetentionBuild> {
        let f = &self.fixture;
        let store: &'a EncryptedLocalArtifactStore = &self.store;
        let prepared = self
            .registry
            .prepare_build(f.request(), f.verification.clone())?;
        if let Some(participants) = participants {
            assert!(
                store.workspace_sync_memory_bytes(prepared.plan().workspace, participants)? > 0
            );
        }
        let io = f.governor.observe_scoped_operation(
            &f.memory,
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 512 * 1024 * 1024,
                maximum_metadata_operations: 100_000,
            },
            f.deadline,
        )?;
        let result = io.run(|| {
            prepared.publish_and_open_with_publication(
                owner,
                |seed, producer| {
                    let publication = match participants {
                        None => store.publish_workspace_for_catalog(seed.clone(), producer)?,
                        Some(participants) => store.publish_workspace_for_catalog_with_sync(
                            seed.clone(),
                            producer,
                            &f.memory,
                            participants,
                        )?,
                    };
                    let (publication, output, workspace) = publication.into_catalog_parts();
                    let mut artifacts = ArtifactWorkspacePublishedArtifacts {
                        manifest: ArtifactManifest {
                            body: publication.receipt().logical_body().clone(),
                            manifest_digest: publication
                                .receipt()
                                .logical_manifest_digest()
                                .clone(),
                        },
                        output,
                        workspace,
                    };
                    if mode == 1 {
                        artifacts.manifest.body.seed.watermark.policy_generation.0 += 1;
                    }
                    if mode == 2 {
                        artifacts.output.verification.verification_digest =
                            Digest::blake3(b"changed-staging-proof");
                    }
                    Ok(RetentionWorkspacePublication::new(publication, artifacts))
                },
                |publication, key, digest, work| {
                    self.loads.fetch_add(1, Ordering::Relaxed);
                    publication.require_original_store(store)?;
                    assert_eq!(digest, publication.receipt().logical_manifest_digest());
                    let binding = EncryptedArtifactPhysicalBinding::new(
                        1,
                        publication.receipt().encrypted_manifest_digest().clone(),
                    )?;
                    let mut artifact =
                        store.open_range_bound_until(key, &binding, work.deadline())?;
                    if mode == 3 {
                        artifact.manifest.body.seed.watermark.policy_generation.0 += 1;
                    }
                    assert!(mode != 4, "test encrypted final loader unwind");
                    Ok(artifact)
                },
            )
        });
        eprintln!(
            "OWNED_ENCRYPTED_RETENTION_IO {:?} index_attempts={} scratch_attempts={}",
            io.receipt(),
            self.keys.index_generates.load(Ordering::Relaxed),
            self.keys.scratch_generates.load(Ordering::Relaxed)
        );
        result
    }

    fn generations(&self) -> usize {
        std::fs::read_dir(self.root.join("generations"))
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_str()
                    .unwrap()
                    .starts_with("i-")
            })
            .count()
    }
    fn assert_staging_clean(&self) {
        assert!(
            std::fs::read_dir(self.root.join("staging"))
                .unwrap()
                .all(|e| !e
                    .unwrap()
                    .file_name()
                    .to_str()
                    .unwrap()
                    .starts_with("build-"))
        );
        assert!(
            std::fs::read_dir(self.fixture._root.path().join("scratch"))
                .unwrap()
                .next()
                .is_none()
        );
    }
}

fn with_fixture(mode: u8, run: impl FnOnce(&EncryptedFixture)) {
    let fixture = EncryptedFixture::new(mode);
    run_fixture(fixture, run);
}

fn run_fixture(fixture: EncryptedFixture, run: impl FnOnce(&EncryptedFixture)) {
    let outcome = catch_unwind(AssertUnwindSafe(|| run(&fixture)));
    if let Err(payload) = outcome {
        let path = fixture.fixture._root.keep();
        eprintln!(
            "retained owned encrypted publication fixture: {}",
            path.display()
        );
        resume_unwind(payload);
    }
}

#[test]
fn owned_encrypted_four_table_stream_and_batched_guard_reopen_without_persisting_plaintext() {
    for participants in [None, Some(4)] {
        with_fixture(0, |case| {
            let f = &case.fixture;
            let baseline = f.memory.usage().used;
            let before = f.verification.snapshot().unwrap();
            let mut owner = None;
            let verified = case.build(&mut owner, participants, 0).unwrap();
            assert!(verified.opened().verification.full_artifact);
            assert_eq!(verified.manifest().body.files.len(), 8);
            assert_eq!(verified.proof().authority, f.source.authority);
            assert!(
                f.verification
                    .with_budget(|work| verified.opened().provider.verify(work))
                    .unwrap()
                    .full_artifact
            );
            assert!(
                f.verification.snapshot().unwrap().remaining_io_bytes < before.remaining_io_bytes
            );
            assert_eq!(
                owner
                    .as_ref()
                    .unwrap()
                    .publication()
                    .receipt()
                    .logical_body(),
                &verified.manifest().body
            );
            case.audit.inspect();
            assert!(case.audit.sort.load(Ordering::Relaxed) > 0);
            assert!(case.audit.locator.load(Ordering::Relaxed) > 0);
            assert!(case.audit.finals.load(Ordering::Relaxed) > 0);
            assert!(case.keys.scratch_generates.load(Ordering::Relaxed) > 4);
            assert_eq!(case.keys.index_generates.load(Ordering::Relaxed), 12);
            assert!(
                f.memory.usage().peak <= f.request().limits.maximum_operation_memory_bytes as usize
            );
            drop(verified);
            let (publication, planning) = owner.take().unwrap().into_parts();
            assert!(
                publication
                    .quarantine("native test: verified before Catalog handoff")
                    .unwrap()
                    .moved_bytes
                    > 0
            );
            drop(planning);
            assert_eq!(case.generations(), 0);
            case.assert_staging_clean();
            assert_eq!(f.memory.usage().used, baseline);
        });
    }
}

#[test]
fn owned_encrypted_validation_errors_and_loader_unwind_retain_the_real_guard_until_compensation() {
    for mode in 1..=4 {
        with_fixture(0, |case| {
            let baseline = case.fixture.memory.usage().used;
            let mut owner = None;
            let result = catch_unwind(AssertUnwindSafe(|| case.build(&mut owner, Some(4), mode)));
            if mode == 4 {
                assert!(result.is_err());
            } else {
                assert!(result.unwrap().is_err());
            }
            assert!(owner.is_some());
            assert_eq!(
                case.generations(),
                1,
                "validation must retain responsibility for actual cleanup"
            );
            assert_eq!(case.loads.load(Ordering::Relaxed), usize::from(mode >= 3));
            let (publication, planning) = owner.take().unwrap().into_parts();
            publication.require_original_store(&case.store).unwrap();
            assert!(
                publication
                    .quarantine("native test: rejected final validation")
                    .unwrap()
                    .moved_bytes
                    > 0
            );
            drop(planning);
            assert_eq!(case.generations(), 0);
            case.assert_staging_clean();
            assert_eq!(case.fixture.memory.usage().used, baseline);
        });
    }
}

#[test]
fn owned_encrypted_locator_kms_refusal_and_unwind_never_fall_back_to_plaintext() {
    for mode in 1..=2 {
        with_fixture(mode, |case| {
            let baseline = case.fixture.memory.usage().used;
            let mut owner = None;
            let result = catch_unwind(AssertUnwindSafe(|| case.build(&mut owner, None, 0)));
            if mode == 2 {
                assert!(result.is_err());
            } else {
                assert!(result.unwrap().is_err());
            }
            assert!(owner.is_none());
            assert!(case.keys.scratch_generates.load(Ordering::Relaxed) > 0);
            assert_eq!(case.keys.index_generates.load(Ordering::Relaxed), 1);
            assert!(case.audit.sort.load(Ordering::Relaxed) > 0);
            assert_eq!(case.generations(), 0);
            case.assert_staging_clean();
            assert_eq!(case.fixture.memory.usage().used, baseline);
        });
    }
}
