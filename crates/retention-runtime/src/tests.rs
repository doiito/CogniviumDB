use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, SharedMemoryBudget, StableError};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifest, ArtifactManifestBody, ArtifactManifestSeed,
    ArtifactQuarantineReceipt, ArtifactRangeSnapshot, ArtifactSnapshot, ArtifactStore,
    ArtifactSweepReport, FormatVersion, IndexWatermark,
};
use cognivium_retention_api::delta::RetentionDeltaLimits;
use cognivium_retention_api::{
    RetentionAuthorityBinding, RetentionCapability, RetentionCapabilitySet, RetentionDescriptor,
    RetentionFormatVersion, RetentionVerificationReport,
};
use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId};

use super::*;

mod bind;
mod options;
mod range_loader;
mod returned;

const CONFIG: &[u8] = b"canonical-test-config";

#[derive(Debug, Clone, Copy)]
enum Mode {
    Normal,
    Opened(returned::Case),
    WrongDescriptor,
    WrongBase,
    MemoryOverflow,
}

#[derive(Debug)]
struct ProbeFactory {
    id: ProviderId,
    memory: SharedMemoryBudget,
    calls: Arc<AtomicUsize>,
    mode: Mode,
}

impl RetentionGenerationFactory for ProbeFactory {
    fn prepare_build(
        &self,
        _: &RetentionBuildRequest<'_>,
    ) -> Result<Box<dyn RetentionBuildAlgorithm>> {
        Err(contract("open-only test probe cannot build"))
    }
    fn provider_id(&self) -> &ProviderId {
        &self.id
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.memory.shares_account(memory)
    }
    fn bind_configuration(
        &self,
        request: &RetentionBindRequest<'_>,
    ) -> Result<RetentionConfiguration> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let mut descriptor = descriptor(self.id.as_str());
        descriptor.generation = request.generation;
        Ok(RetentionConfiguration {
            descriptor,
            provider_config: CONFIG.to_vec(),
        })
    }
    fn prepare_open(
        &self,
        request: &RetentionOpenRequest<'_>,
    ) -> Result<Box<dyn RetentionOpenAlgorithm>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if request.provider_config != CONFIG
            || request.descriptor.format != (RetentionFormatVersion { major: 1, minor: 0 })
        {
            return Err(contract("test adapter config or version rejected"));
        }
        let mut plan = RetentionOpenPlan {
            descriptor: request.descriptor.clone(),
            base_seq: request.base_seq,
            memory: RetentionOpenMemoryPlan {
                retained_base_bytes: 128,
                open_peak_bytes: 256,
                operation_peak_bytes: 128,
            },
        };
        match self.mode {
            Mode::Normal | Mode::Opened(_) => {}
            Mode::WrongDescriptor => plan.descriptor.generation = Generation(99),
            Mode::WrongBase => plan.base_seq = CommitSeq(99),
            Mode::MemoryOverflow => plan.memory.operation_peak_bytes = u64::MAX,
        }
        Ok(Box::new(ProbePlan {
            plan,
            calls: self.calls.clone(),
            memory: self.memory.clone(),
            delta: request.delta,
            mode: self.mode,
        }))
    }
}

#[derive(Debug)]
struct ProbePlan {
    plan: RetentionOpenPlan,
    calls: Arc<AtomicUsize>,
    memory: SharedMemoryBudget,
    delta: RetentionDeltaLimits,
    mode: Mode,
}
impl RetentionOpenAlgorithm for ProbePlan {
    fn plan(&self) -> &RetentionOpenPlan {
        &self.plan
    }
    fn open(
        self: Box<Self>,
        _: ArtifactRangeSnapshot,
        _: &mut ResourceBudget,
    ) -> Result<OpenedRetentionProvider> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if let Mode::Opened(case) = self.mode {
            return returned::opened(self.plan, self.memory, self.delta, case);
        }
        Err(StableError::new(
            "TEST_OPEN_REACHED",
            "injected adapter failure",
        ))
    }
}

fn factory(memory: &SharedMemoryBudget, id: &str, mode: Mode) -> Arc<ProbeFactory> {
    Arc::new(ProbeFactory {
        id: ProviderId::parse(id).unwrap(),
        memory: memory.clone(),
        calls: Arc::new(AtomicUsize::new(0)),
        mode,
    })
}

fn registry(memory: &SharedMemoryBudget, factory: Arc<ProbeFactory>) -> RetentionFactoryRegistry {
    let mut builder = RetentionFactoryRegistryBuilder::new(memory).unwrap();
    builder.register(factory).unwrap();
    builder.freeze()
}

fn descriptor(id: &str) -> RetentionDescriptor {
    let mut capabilities = RetentionCapabilitySet::memory_oracle();
    capabilities
        .capabilities
        .insert(RetentionCapability::PersistentGeneration);
    capabilities
        .capabilities
        .insert(RetentionCapability::FullArtifactScrub);
    RetentionDescriptor {
        provider: ProviderId::parse(id).unwrap(),
        format: RetentionFormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        capabilities,
        config_digest: Digest::blake3(CONFIG),
    }
}

fn request(descriptor: &RetentionDescriptor) -> RetentionOpenRequest<'_> {
    RetentionOpenRequest {
        descriptor,
        provider_config: CONFIG,
        base_seq: CommitSeq(3),
        delta: RetentionDeltaLimits {
            maximum_entries: 8,
            maximum_batch_mutations: 4,
            maximum_overlay_bytes: 4096,
        },
        deadline: Deadline::unbounded(),
    }
}

#[derive(Debug)]
struct ProbeStore {
    manifest: ArtifactManifest,
    calls: AtomicUsize,
}

impl ArtifactStore for ProbeStore {
    fn publish(
        &self,
        _: ArtifactManifestSeed,
        _: BTreeMap<String, Vec<u8>>,
    ) -> Result<ArtifactManifest> {
        panic!("unexpected publish")
    }
    fn open(&self, _: &ArtifactKey, _: &Digest) -> Result<ArtifactSnapshot> {
        panic!("unexpected buffered open")
    }
    fn open_range(&self, _: &ArtifactKey, _: &Digest) -> Result<ArtifactRangeSnapshot> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(ArtifactRangeSnapshot::new(
            self.manifest.clone(),
            BTreeMap::new(),
        ))
    }
    fn contains(&self, _: &ArtifactKey) -> Result<bool> {
        panic!("unexpected contains")
    }
    fn quarantine(&self, _: &ArtifactKey, _: &str) -> Result<ArtifactQuarantineReceipt> {
        panic!("unexpected quarantine")
    }
    fn sweep_quarantine(&self, _: u64, _: u32) -> Result<ArtifactSweepReport> {
        panic!("unexpected sweep")
    }
}

fn store(descriptor: &RetentionDescriptor) -> ProbeStore {
    ProbeStore {
        manifest: ArtifactManifest {
            manifest_digest: Digest::blake3(b"manifest"),
            body: ArtifactManifestBody {
                seed: ArtifactManifestSeed {
                    format: FormatVersion { major: 1, minor: 0 },
                    key: ArtifactKey {
                        index_id: IndexId::parse(RETENTION_ARTIFACT_INDEX_ID).unwrap(),
                        generation: descriptor.generation,
                    },
                    provider: descriptor.provider.clone(),
                    descriptor_digest: descriptor.canonical_digest(),
                    config_digest: descriptor.config_digest.clone(),
                    watermark: IndexWatermark {
                        base_seq: CommitSeq(3),
                        delta_seq: CommitSeq(3),
                        schema_generation: Generation(1),
                        policy_generation: Generation(1),
                    },
                },
                files: BTreeMap::new(),
                total_bytes: 32,
            },
        },
        calls: AtomicUsize::new(0),
    }
}

fn proof() -> RetentionVerificationReport {
    RetentionVerificationReport {
        checked_artifacts: 0,
        checked_dependencies: 0,
        checked_pages: 1,
        checked_bytes: 32,
        full_artifact: true,
    }
}

#[test]
fn registry_bounds_duplicate_rejection_parent_binding_and_release() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let empty = RetentionFactoryRegistryBuilder::new(&memory)
        .unwrap()
        .freeze();
    assert!(empty.is_empty());
    drop(empty);
    assert_eq!(memory.usage().used, 0);
    assert!(RetentionFactoryRegistryBuilder::new(&SharedMemoryBudget::new(1)).is_err());
    let original = factory(&memory, "p00", Mode::Normal);
    let mut builder = RetentionFactoryRegistryBuilder::new(&memory).unwrap();
    builder.register(original.clone()).unwrap();
    assert!(
        builder
            .register(factory(&memory, "p00", Mode::WrongBase))
            .is_err()
    );
    assert!(
        builder
            .register(factory(
                &SharedMemoryBudget::new(4 * 1024 * 1024),
                "foreign",
                Mode::Normal
            ))
            .is_err()
    );
    for i in 1..64 {
        builder
            .register(factory(&memory, &format!("p{i:02}"), Mode::Normal))
            .unwrap();
    }
    assert!(
        builder
            .register(factory(&memory, "overflow", Mode::Normal))
            .is_err()
    );
    let registry = builder.freeze();
    assert_eq!(registry.len(), 64);
    let plan = registry.prepare_open(request(&descriptor("p00"))).unwrap();
    assert_eq!(original.calls.load(Ordering::Relaxed), 1);
    assert_eq!(plan.plan().base_seq, CommitSeq(3));
    drop(plan);
    drop(registry);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn unknown_invalid_and_noncanonical_requests_never_reach_artifact_io() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let factory = factory(&memory, "p", Mode::Normal);
    let registry = registry(&memory, factory.clone());
    let baseline = memory.usage().used;
    for variant in 0..8 {
        let mut descriptor = descriptor("p");
        match variant {
            0 => descriptor.provider = ProviderId::parse("unknown").unwrap(),
            1 => {
                descriptor
                    .capabilities
                    .capabilities
                    .remove(&RetentionCapability::FullArtifactScrub);
            }
            2 => descriptor.generation = Generation(0),
            3 => descriptor.config_digest = Digest::blake3(b"wrong"),
            4 => descriptor.format.minor = 9,
            _ => {}
        }
        let mut request = request(&descriptor);
        let bad = b"noncanonical";
        if variant == 5 {
            request.base_seq = CommitSeq(0);
        }
        if variant == 6 {
            request.deadline = Deadline::after(Duration::ZERO);
        }
        if variant == 7 {
            descriptor.config_digest = Digest::blake3(bad);
            request = self::request(&descriptor);
            request.provider_config = bad;
        }
        assert!(registry.prepare_open(request).is_err(), "variant {variant}");
        assert_eq!(memory.usage().used, baseline);
    }
    assert_eq!(factory.calls.load(Ordering::Relaxed), 2);
}

#[test]
fn wrong_algorithm_identity_memory_and_availability_release_preparation() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    for mode in [Mode::WrongDescriptor, Mode::WrongBase, Mode::MemoryOverflow] {
        let registry = registry(&memory, factory(&memory, "p", mode));
        let baseline = memory.usage().used;
        assert!(registry.prepare_open(request(&descriptor("p"))).is_err());
        assert_eq!(memory.usage().used, baseline);
    }
    let registry = registry(&memory, factory(&memory, "p", Mode::Normal));
    let held = memory
        .reserve(memory.usage().limit - memory.usage().used - 8)
        .unwrap();
    assert!(registry.prepare_open(request(&descriptor("p"))).is_err());
    drop(held);
    let plan = registry.prepare_open(request(&descriptor("p"))).unwrap();
    drop(registry);
    assert!(memory.usage().used > 0);
    drop(plan);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn invalid_published_binding_and_deadline_extension_do_not_open_store() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let registry = registry(&memory, factory(&memory, "p", Mode::Normal));
    let descriptor = descriptor("p");
    let store = store(&descriptor);
    let digest = Digest::blake3(b"manifest");
    let authority = RetentionAuthorityBinding {
        head: 3,
        source_digest: Digest::blake3(b"authority"),
    };
    for variant in 0..5 {
        let mut request = request(&descriptor);
        if variant == 0 {
            request.deadline = Deadline::after(Duration::from_secs(60));
        }
        let plan = registry.prepare_open(request).unwrap();
        let mut verification = proof();
        if variant == 1 {
            verification.full_artifact = false;
        }
        if variant == 2 {
            verification.checked_pages = 0;
            verification.checked_artifacts = 1;
        }
        let bad_authority = RetentionAuthorityBinding {
            head: 4,
            source_digest: authority.source_digest.clone(),
        };
        let binding = RetentionArtifactOpenBinding {
            manifest_digest: &digest,
            total_bytes: if variant == 3 { 0 } else { 32 },
            authority: if variant == 4 {
                &bad_authority
            } else {
                &authority
            },
            verification: &verification,
        };
        assert!(
            plan.open(
                &store,
                binding,
                &mut ResourceBudget::new(100, 100, Deadline::unbounded())
            )
            .is_err()
        );
    }
    assert_eq!(store.calls.load(Ordering::Relaxed), 0);
}

#[test]
fn memory_pressure_after_prepare_is_rechecked_before_artifact_io() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let registry = registry(&memory, factory(&memory, "p", Mode::Normal));
    let descriptor = descriptor("p");
    let store = store(&descriptor);
    let prepared = registry.prepare_open(request(&descriptor)).unwrap();
    let held = memory
        .reserve(memory.usage().limit - memory.usage().used - 8)
        .unwrap();
    let digest = Digest::blake3(b"manifest");
    let authority = RetentionAuthorityBinding {
        head: 3,
        source_digest: Digest::blake3(b"authority"),
    };
    let verification = proof();
    assert!(
        prepared
            .open(
                &store,
                RetentionArtifactOpenBinding {
                    manifest_digest: &digest,
                    total_bytes: 32,
                    authority: &authority,
                    verification: &verification
                },
                &mut ResourceBudget::new(100, 100, Deadline::unbounded())
            )
            .is_err()
    );
    assert_eq!(store.calls.load(Ordering::Relaxed), 0);
    drop(held);
    drop(registry);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn manifest_drift_is_rejected_before_adapter_open_and_valid_binding_reaches_it_once() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let factory = factory(&memory, "p", Mode::Normal);
    let registry = registry(&memory, factory.clone());
    let baseline = memory.usage().used;
    let descriptor = descriptor("p");
    let digest = Digest::blake3(b"manifest");
    let authority = RetentionAuthorityBinding {
        head: 3,
        source_digest: Digest::blake3(b"authority"),
    };
    let verification = proof();
    for variant in 0..9 {
        let mut store = store(&descriptor);
        let seed = &mut store.manifest.body.seed;
        match variant {
            0 => seed.key.generation = Generation(2),
            1 => seed.provider = ProviderId::parse("other").unwrap(),
            2 => seed.format.minor = 1,
            3 => seed.descriptor_digest = Digest::blake3(b"bad"),
            4 => seed.config_digest = Digest::blake3(b"bad"),
            5 => seed.watermark.delta_seq = CommitSeq(4),
            6 => store.manifest.body.total_bytes = 33,
            7 => store.manifest.manifest_digest = Digest::blake3(b"bad"),
            _ => {}
        }
        let plan = registry.prepare_open(request(&descriptor)).unwrap();
        let before = factory.calls.load(Ordering::Relaxed);
        let error = plan
            .open(
                &store,
                RetentionArtifactOpenBinding {
                    manifest_digest: &digest,
                    total_bytes: 32,
                    authority: &authority,
                    verification: &verification,
                },
                &mut ResourceBudget::new(100, 100, Deadline::unbounded()),
            )
            .unwrap_err();
        assert_eq!(store.calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            factory.calls.load(Ordering::Relaxed),
            before + usize::from(variant == 8)
        );
        assert_eq!(
            error.code,
            if variant == 8 {
                "TEST_OPEN_REACHED"
            } else {
                "RETENTION_OPEN_CONTRACT"
            }
        );
        assert_eq!(memory.usage().used, baseline);
    }
}
