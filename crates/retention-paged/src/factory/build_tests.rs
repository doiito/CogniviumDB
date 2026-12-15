use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use std::time::Duration;

use cognivium_common::{
    Deadline, Digest, MemoryReservation, ResourceBudget, Result, SharedMemoryBudget,
    SharedResourceBudget, StableError,
};
use cognivium_external_sort::{ScratchLimits, ScratchRoot};
use cognivium_index_api::*;
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cognivium_retention_api::source::{RetentionExternalRecordSink, RetentionGenerationSource};
use cognivium_retention_api::{RetentionAuthorityBinding, RetentionDescriptor, RetentionTable};
use cognivium_retention_runtime::*;

use super::{PagedRetentionBuildServices, PagedRetentionFactory};
use crate::build::LocatorScratchReadLimits;
use crate::provider::PagedRetentionResources;
use crate::publication::tests::{
    generation_config, linked_records, policies, provider_config, provider_descriptor, seed,
};

mod crypto_publication;
mod encrypted;
mod frozen;
mod interrupted;
mod preflight;
mod publication_adapter;
mod publication_policy;
mod recovery;
mod scoped_io;

#[derive(Debug)]
struct Source {
    authority: RetentionAuthorityBinding,
    memory: SharedMemoryBudget,
    empty: bool,
    copies: usize,
    calls: AtomicUsize,
    _reservation: MemoryReservation,
}
impl RetentionGenerationSource for Source {
    fn authority(&self) -> &RetentionAuthorityBinding {
        &self.authority
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.memory.shares_account(memory)
    }
    fn scan_table(
        &self,
        table: RetentionTable,
        deadline: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> Result<()> {
        deadline.check()?;
        self.calls.fetch_add(1, Ordering::Relaxed);
        if !self.empty {
            for copy in 0..self.copies {
                for mut record in linked_records(table) {
                    if copy != 0 {
                        use crate::format::{RetentionKey, RetentionRecord};
                        let (RetentionRecord::Schedule { key, .. }
                        | RetentionRecord::Chunk { key, .. }
                        | RetentionRecord::Evidence { key, .. }
                        | RetentionRecord::Claim { key, .. }) = &mut record;
                        let (RetentionKey::Schedule { tenant, .. }
                        | RetentionKey::Chunk { tenant, .. }
                        | RetentionKey::Evidence { tenant, .. }
                        | RetentionKey::Claim { tenant, .. }) = key;
                        *tenant = format!("tenant-{copy}");
                    }
                    if !sink(record)? {
                        return Ok(());
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
struct Store {
    inner: LocalArtifactStore,
    verification: SharedResourceBudget,
    published: AtomicUsize,
    opened: AtomicUsize,
    staging_remaining: AtomicU64,
    fail_publish: bool,
    fail_open: bool,
    tamper: u8,
}
impl ArtifactStore for Store {
    fn publish(
        &self,
        _: ArtifactManifestSeed,
        _: BTreeMap<String, Vec<u8>>,
    ) -> Result<ArtifactManifest> {
        panic!("buffered publish")
    }
    fn publish_workspace(
        &self,
        seed: ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
    ) -> Result<ArtifactWorkspacePublishedArtifacts> {
        if self.fail_publish {
            return Err(StableError::new(
                "TEST_PUBLISH_FAILED",
                "injected publication error",
            ));
        }
        let mut result = self.inner.publish_workspace(seed, producer)?;
        if self.tamper == 1 {
            result.manifest.body.seed.watermark.policy_generation.0 += 1;
        }
        if self.tamper == 2 {
            result.output.verification.verification_digest =
                Digest::blake3(b"tampered-staging-proof");
        }
        self.published.fetch_add(1, Ordering::Relaxed);
        self.staging_remaining.store(
            self.verification.snapshot()?.remaining_io_bytes,
            Ordering::Relaxed,
        );
        Ok(result)
    }
    fn open(&self, _: &ArtifactKey, _: &Digest) -> Result<ArtifactSnapshot> {
        panic!("buffered open")
    }
    fn open_range(&self, key: &ArtifactKey, digest: &Digest) -> Result<ArtifactRangeSnapshot> {
        self.opened.fetch_add(1, Ordering::Relaxed);
        if self.fail_open {
            return Err(StableError::new(
                "TEST_FINAL_OPEN_FAILED",
                "injected final open error",
            ));
        }
        let mut result = self.inner.open_range(key, digest)?;
        if self.tamper == 3 {
            result.manifest.body.seed.watermark.policy_generation.0 += 1;
        }
        Ok(result)
    }
    fn contains(&self, key: &ArtifactKey) -> Result<bool> {
        self.inner.contains(key)
    }
    fn quarantine(&self, _: &ArtifactKey, _: &str) -> Result<ArtifactQuarantineReceipt> {
        panic!("build must not quarantine existing generations")
    }
    fn sweep_quarantine(&self, _: u64, _: u32) -> Result<ArtifactSweepReport> {
        panic!("build must not sweep")
    }
}

struct Fixture {
    governor: DeviceIoGovernor,
    factory: Arc<PagedRetentionFactory>,
    registry: RetentionFactoryRegistry,
    memory: SharedMemoryBudget,
    source: Arc<Source>,
    verification: SharedResourceBudget,
    store: Store,
    seed: ArtifactManifestSeed,
    descriptor: RetentionDescriptor,
    wire: Vec<u8>,
    deadline: Deadline,
    _root: tempfile::TempDir,
    _physical_build_permit: crate::test_load_admission::PhysicalBuildPermit,
}
impl Fixture {
    fn new(empty: bool, io_bytes: u64) -> Self {
        Self::with_sort_mode(empty, io_bytes, false)
    }
    fn with_sort_mode(empty: bool, io_bytes: u64, external: bool) -> Self {
        Self::with_sort_mode_in(empty, io_bytes, external, &std::env::current_dir().unwrap())
    }
    fn with_sort_mode_in(
        empty: bool,
        io_bytes: u64,
        external: bool,
        parent: &std::path::Path,
    ) -> Self {
        let physical_build_permit = crate::test_load_admission::physical_build_permit();
        let root = tempfile::Builder::new()
            .prefix(".retention-factory-")
            .tempdir_in(parent)
            .unwrap();
        let scratch_path = root.path().join("scratch");
        std::fs::create_dir(&scratch_path).unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let scratch =
            ScratchRoot::open(&scratch_path, governor.clone(), ScratchLimits::default()).unwrap();
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let codecs = PageCodecRuntime::with_builtins(memory.child(16 * 1024 * 1024)).unwrap();
        let mut policies = policies();
        if external {
            for policy in [
                &mut policies.schedule,
                &mut policies.chunk,
                &mut policies.evidence,
                &mut policies.claim,
            ] {
                policy.maximum_records_per_run = 1;
            }
        }
        let factory = PagedRetentionFactory::new(
            PagedRetentionResources::new(memory.clone(), codecs).unwrap(),
        )
        .unwrap()
        .with_build_services(PagedRetentionBuildServices {
            scratch,
            policies,
            locator_reads: LocatorScratchReadLimits {
                maximum_read_calls: 100_000,
                maximum_read_bytes: 64 * 1024 * 1024,
            },
            emergency_reserve_bytes: 0,
            source_recovery: super::RetentionBuildSourceRecovery::FixedAuthorityRestart,
        })
        .unwrap();
        let mut registry = RetentionFactoryRegistryBuilder::new(&memory).unwrap();
        let factory = Arc::new(factory);
        registry.register(factory.clone()).unwrap();
        let deadline = Deadline::after(Duration::from_secs(30));
        let verification =
            SharedResourceBudget::new(ResourceBudget::new(100_000, io_bytes, deadline), &memory)
                .unwrap();
        let wire = provider_config(generation_config())
            .encode_canonical()
            .unwrap();
        let mut descriptor = provider_descriptor();
        descriptor.config_digest = Digest::blake3(&wire);
        let mut seed = seed();
        seed.config_digest = descriptor.config_digest.clone();
        seed.descriptor_digest = descriptor.canonical_digest();
        Self {
            governor: governor.clone(),
            factory,
            registry: registry.freeze(),
            source: Arc::new(Source {
                authority: RetentionAuthorityBinding {
                    head: 103,
                    source_digest: Digest::blake3(b"fixture-authority"),
                },
                memory: memory.clone(),
                empty,
                copies: if external { 2 } else { 1 },
                calls: AtomicUsize::new(0),
                _reservation: memory.reserve(4096).unwrap(),
            }),
            store: Store {
                inner: LocalArtifactStore::open_with_resources(
                    root.path().join("artifacts"),
                    governor,
                    cognivium_index_artifact_local::ArtifactLoadMemory::new(memory.clone()),
                )
                .unwrap()
                .with_capacity_emergency_reserve_bytes(0),
                verification: verification.clone(),
                published: AtomicUsize::new(0),
                opened: AtomicUsize::new(0),
                staging_remaining: AtomicU64::new(io_bytes),
                fail_publish: false,
                fail_open: false,
                tamper: 0,
            },
            memory,
            verification,
            seed,
            descriptor,
            wire,
            deadline,
            _root: root,
            _physical_build_permit: physical_build_permit,
        }
    }
    fn request(&self) -> RetentionBuildRequest<'_> {
        RetentionBuildRequest {
            descriptor: &self.descriptor,
            provider_config: &self.wire,
            seed: &self.seed,
            source: self.source.clone(),
            delta: super::tests::delta(),
            deadline: self.deadline,
            limits: RetentionBuildLimits {
                maximum_workspace_bytes: 32 * 1024 * 1024,
                maximum_external_scratch_bytes: 32 * 1024 * 1024,
                maximum_combined_device_bytes: 64 * 1024 * 1024,
                maximum_operation_memory_bytes: 128 * 1024 * 1024,
            },
        }
    }
    fn prepare(&self) -> Result<PreparedRetentionBuild> {
        self.registry
            .prepare_build(self.request(), self.verification.clone())
    }
}

#[test]
fn recomputable_runs_require_an_explicit_fixed_authority_restart_contract() {
    let _physical_build_permit = crate::test_load_admission::physical_build_permit();
    let root = tempfile::Builder::new()
        .prefix(".retention-recomputable-capability-")
        .tempdir_in(std::env::current_dir().unwrap())
        .unwrap();
    let scratch_path = root.path().join("scratch");
    std::fs::create_dir(&scratch_path).unwrap();
    let scratch = ScratchRoot::open(
        &scratch_path,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        ScratchLimits::default(),
    )
    .unwrap();
    let mut policies = policies();
    policies.claim.scratch_run_durability =
        cognivium_external_sort::ScratchRunDurability::Recomputable;
    let services = |source_recovery| PagedRetentionBuildServices {
        scratch: scratch.clone(),
        policies,
        locator_reads: LocatorScratchReadLimits {
            maximum_read_calls: 100,
            maximum_read_bytes: 1024 * 1024,
        },
        emergency_reserve_bytes: 0,
        source_recovery,
    };

    let error = services(super::RetentionBuildSourceRecovery::Unproven)
        .validate()
        .unwrap_err();
    assert_eq!(error.code, "PAGED_RETENTION_BUILD_FACTORY_CONTRACT");
    services(super::RetentionBuildSourceRecovery::FixedAuthorityRestart)
        .validate()
        .unwrap();
}

#[test]
fn registry_build_publishes_and_reads_back_real_four_table_artifacts() {
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    let memory = fixture.memory.clone();
    let weak = Arc::downgrade(&fixture.source);
    let candidate = fixture
        .prepare()
        .unwrap()
        .publish_and_open(&fixture.store)
        .unwrap();
    assert_eq!(candidate.manifest().body.files.len(), 8);
    assert_eq!(candidate.proof().authority, fixture.source.authority);
    assert!(candidate.opened().verification.full_artifact);
    assert_eq!(fixture.store.opened.load(Ordering::Relaxed), 1);
    assert!(
        fixture.verification.snapshot().unwrap().remaining_io_bytes
            < fixture.store.staging_remaining.load(Ordering::Relaxed)
    );
    drop(fixture);
    assert!(weak.upgrade().is_none());
    assert!(memory.usage().used > 0);
    drop(candidate);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn empty_generation_requires_real_header_verification_without_fabricated_pages() {
    let fixture = Fixture::new(true, 64 * 1024 * 1024);
    let prepared = fixture.prepare().unwrap();
    let workspace = prepared.plan().workspace;
    // Eight v1 header-only files, and one header/footer locator file at a time.
    assert_eq!(workspace.maximum_final_bytes, 8 * 128);
    assert_eq!(workspace.maximum_scratch_bytes, 2 * 128);
    assert_eq!(workspace.maximum_workspace_bytes, 10 * 128);
    let candidate = prepared.publish_and_open(&fixture.store).unwrap();
    assert_eq!(candidate.manifest().body.files.len(), 8);
    assert_eq!(candidate.proof().verification.checked_pages, 0);
    assert!(candidate.opened().verification.checked_bytes > 0);
    assert!(candidate.opened().verification.full_artifact);
    assert_eq!(fixture.store.opened.load(Ordering::Relaxed), 1);
}

#[test]
fn prepared_build_pins_source_after_the_callers_owner_is_released() {
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    let weak = Arc::downgrade(&fixture.source);
    let prepared = fixture.prepare().unwrap();
    drop(fixture.source);
    assert!(weak.upgrade().is_some());
    let candidate = prepared.publish_and_open(&fixture.store).unwrap();
    assert!(candidate.opened().verification.full_artifact);
    assert!(weak.upgrade().is_none());
}

#[test]
fn open_only_factory_refuses_build_before_source_but_verifies_existing_artifacts() {
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    let mut registry = RetentionFactoryRegistryBuilder::new(&fixture.memory).unwrap();
    registry
        .register(Arc::new(
            PagedRetentionFactory::new(fixture.factory.resources.clone()).unwrap(),
        ))
        .unwrap();
    let registry = registry.freeze();
    assert_eq!(
        registry
            .prepare_build(fixture.request(), fixture.verification.clone())
            .unwrap_err()
            .code,
        "RETENTION_BUILD_UNAVAILABLE"
    );
    assert_eq!(fixture.source.calls.load(Ordering::Relaxed), 0);
    assert_eq!(fixture.store.published.load(Ordering::Relaxed), 0);
    assert_eq!(fixture.store.opened.load(Ordering::Relaxed), 0);
    let candidate = fixture
        .prepare()
        .unwrap()
        .publish_and_open(&fixture.store)
        .unwrap();
    let opener = registry
        .prepare_open(RetentionOpenRequest {
            descriptor: &fixture.descriptor,
            provider_config: &fixture.wire,
            base_seq: fixture.seed.watermark.base_seq,
            delta: super::tests::delta(),
            deadline: fixture.deadline,
        })
        .unwrap();
    let opened = fixture
        .verification
        .with_budget(|budget| {
            opener.open(
                &fixture.store,
                RetentionArtifactOpenBinding {
                    manifest_digest: &candidate.manifest().manifest_digest,
                    total_bytes: candidate.manifest().body.total_bytes,
                    authority: &candidate.proof().authority,
                    verification: &candidate.proof().verification,
                },
                budget,
            )
        })
        .unwrap();
    assert!(opened.verification.full_artifact);
    assert_eq!(fixture.store.opened.load(Ordering::Relaxed), 2);
    let memory = fixture.memory.clone();
    drop((candidate, opened, fixture, registry));
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn staging_and_final_open_cannot_each_spend_a_fresh_verification_budget() {
    let full = 64 * 1024 * 1024;
    let fixture = Fixture::new(false, full);
    let candidate = fixture
        .prepare()
        .unwrap()
        .publish_and_open(&fixture.store)
        .unwrap();
    let spent = full - fixture.store.staging_remaining.load(Ordering::Relaxed);
    assert!(spent > 0);
    drop((candidate, fixture));
    let fixture = Fixture::new(false, spent);
    let error = fixture
        .prepare()
        .unwrap()
        .publish_and_open(&fixture.store)
        .unwrap_err();
    assert_eq!(error.code, "BUDGET_EXCEEDED");
    assert_eq!(fixture.store.published.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.store.opened.load(Ordering::Relaxed), 1);
    assert_eq!(
        fixture.verification.snapshot().unwrap().remaining_io_bytes,
        0
    );
    assert!(fixture.store.contains(&fixture.seed.key).unwrap());
}

#[test]
fn failed_publication_or_final_open_never_returns_a_verified_candidate() {
    for fail_publish in [true, false] {
        let mut fixture = Fixture::new(false, 64 * 1024 * 1024);
        fixture.store.fail_publish = fail_publish;
        fixture.store.fail_open = !fail_publish;
        let error = fixture
            .prepare()
            .unwrap()
            .publish_and_open(&fixture.store)
            .unwrap_err();
        assert_eq!(
            error.code,
            if fail_publish {
                "TEST_PUBLISH_FAILED"
            } else {
                "TEST_FINAL_OPEN_FAILED"
            }
        );
        assert_eq!(
            fixture.store.contains(&fixture.seed.key).unwrap(),
            !fail_publish
        );
        assert_eq!(
            fixture.store.opened.load(Ordering::Relaxed),
            usize::from(!fail_publish)
        );
        let memory = fixture.memory.clone();
        drop(fixture);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn invalid_seed_limits_and_budget_identity_refuse_before_source_scans() {
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    let baseline = fixture.memory.usage().used;
    for case in 0..5 {
        let mut request = fixture.request();
        let mut seed = fixture.seed.clone();
        let verification = if case == 4 {
            SharedResourceBudget::new(
                ResourceBudget::new(100_000, 64 * 1024 * 1024, fixture.deadline),
                &SharedMemoryBudget::new(4096),
            )
            .unwrap()
        } else {
            fixture.verification.clone()
        };
        match case {
            0 => {
                seed.watermark.base_seq.0 += 1;
                request.seed = &seed;
            }
            1 => request.limits.maximum_operation_memory_bytes = 1,
            2 => request.limits.maximum_workspace_bytes = 1,
            3 => request.deadline = Deadline::after(Duration::ZERO),
            _ => {}
        }
        let error = fixture
            .registry
            .prepare_build(request, verification)
            .unwrap_err();
        if matches!(case, 1 | 2) {
            assert_eq!(error.code, "RETENTION_OPEN_LIMIT", "case {case}");
            assert!(error.retryable, "case {case}");
        }
        assert_eq!(fixture.source.calls.load(Ordering::Relaxed), 0);
        assert_eq!(fixture.memory.usage().used, baseline);
    }
}
