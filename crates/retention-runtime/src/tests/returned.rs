//! Fault injection for returned metadata, not a second query/storage algorithm.

use cognivium_common::MemoryReservation;
use cognivium_retention_api::delta::{
    PreparedRetentionDeltaBatch, RetentionDeltaLineage, RetentionDeltaTarget,
    RetentionMutableProvider,
};
use cognivium_retention_api::{
    ArtifactRetentionCandidate, ArtifactRetentionCursor, RetentionDependencyLimits,
    RetentionDependencySink, RetentionDependencySummary, RetentionMemoryEstimate,
    RetentionProvider, RetentionWatermark,
};
use cognivium_types::{ResourceId, TenantId};

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Case {
    Valid,
    Descriptor,
    BaseWatermark,
    DeltaWatermark,
    TargetBase,
    TargetWatermark,
    ForeignParent,
    BatchLimit,
    Lineage,
    RetainedMemory,
    OperationMemory,
    FullScrub,
    Artifacts,
    Dependencies,
    Pages,
    Bytes,
}

#[derive(Debug)]
struct ReturnedProvider {
    descriptor: RetentionDescriptor,
    memory: SharedMemoryBudget,
    delta: RetentionDeltaLimits,
    case: Case,
    _reservation: MemoryReservation,
}

fn published_proof() -> RetentionVerificationReport {
    RetentionVerificationReport {
        checked_artifacts: 2,
        checked_dependencies: 3,
        checked_pages: 5,
        checked_bytes: 64,
        full_artifact: true,
    }
}

pub(super) fn opened(
    plan: RetentionOpenPlan,
    memory: SharedMemoryBudget,
    delta: RetentionDeltaLimits,
    case: Case,
) -> Result<OpenedRetentionProvider> {
    let reservation = memory.reserve(128)?;
    let mut descriptor = plan.descriptor;
    if case == Case::Descriptor {
        descriptor.generation = Generation(99);
    }
    let mut verification = published_proof();
    match case {
        Case::FullScrub => verification.full_artifact = false,
        Case::Artifacts => verification.checked_artifacts -= 1,
        Case::Dependencies => verification.checked_dependencies -= 1,
        Case::Pages => verification.checked_pages -= 1,
        Case::Bytes => verification.checked_bytes -= 1,
        _ => {}
    }
    Ok(OpenedRetentionProvider {
        provider: Arc::new(ReturnedProvider {
            descriptor,
            memory,
            delta,
            case,
            _reservation: reservation,
        }),
        verification,
    })
}

impl RetentionProvider for ReturnedProvider {
    fn descriptor(&self) -> &RetentionDescriptor {
        &self.descriptor
    }
    fn watermark(&self) -> RetentionWatermark {
        RetentionWatermark {
            base_seq: CommitSeq(if self.case == Case::BaseWatermark {
                4
            } else {
                3
            }),
            delta_seq: CommitSeq(if self.case == Case::DeltaWatermark {
                4
            } else {
                3
            }),
        }
    }
    fn memory_estimate(&self) -> Result<RetentionMemoryEstimate> {
        Ok(RetentionMemoryEstimate {
            retained_bytes: 128 + u64::from(self.case == Case::RetainedMemory),
            operation_peak_bytes: 128 + u64::from(self.case == Case::OperationMemory),
        })
    }
    fn due_artifacts(
        &self,
        _: &TenantId,
        _: i64,
        _: Option<&ArtifactRetentionCursor>,
        _: usize,
        _: &mut ResourceBudget,
    ) -> Result<Vec<ArtifactRetentionCandidate>> {
        panic!("open contract must not issue queries")
    }
    fn dependencies(
        &self,
        _: &TenantId,
        _: &ResourceId,
        _: CommitSeq,
        _: RetentionDependencyLimits,
        _: &mut ResourceBudget,
        _: &mut dyn RetentionDependencySink,
    ) -> Result<RetentionDependencySummary> {
        panic!("open contract must not issue queries")
    }
    fn verify(&self, _: &mut ResourceBudget) -> Result<RetentionVerificationReport> {
        panic!("runtime must not repeat adapter full scrub")
    }
}

impl RetentionMutableProvider for ReturnedProvider {
    fn delta_target(&self) -> &dyn RetentionDeltaTarget {
        self
    }
}

impl RetentionDeltaTarget for ReturnedProvider {
    fn base_seq(&self) -> CommitSeq {
        CommitSeq(if self.case == Case::TargetBase { 4 } else { 3 })
    }
    fn watermark(&self) -> CommitSeq {
        CommitSeq(if self.case == Case::TargetWatermark {
            4
        } else {
            3
        })
    }
    fn lineage(&self) -> Result<RetentionDeltaLineage> {
        Ok(RetentionDeltaLineage::initial(CommitSeq(
            if self.case == Case::Lineage { 4 } else { 3 },
        )))
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.case != Case::ForeignParent && self.memory.shares_account(memory)
    }
    fn maximum_batch_mutations(&self) -> usize {
        self.delta.maximum_batch_mutations + usize::from(self.case == Case::BatchLimit)
    }
    fn apply_prepared(&self, _: PreparedRetentionDeltaBatch, _: Deadline) -> Result<CommitSeq> {
        panic!("open contract must not mutate delta")
    }
    fn verify_delta(&self, _: &mut ResourceBudget) -> Result<()> {
        panic!("runtime must not repeat adapter delta verification")
    }
}

fn open_case(case: Case) -> (Result<OpenedRetentionProvider>, SharedMemoryBudget) {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let factory = factory(&memory, "p", Mode::Opened(case));
    let registry = registry(&memory, factory.clone());
    let descriptor = descriptor("p");
    let store = store(&descriptor);
    let plan = registry.prepare_open(request(&descriptor)).unwrap();
    // Consuming a plan does not require the registry to remain alive.
    drop(registry);
    let digest = Digest::blake3(b"manifest");
    let authority = RetentionAuthorityBinding {
        head: 3,
        source_digest: Digest::blake3(b"authority"),
    };
    let verification = published_proof();
    let result = plan.open(
        &store,
        RetentionArtifactOpenBinding {
            manifest_digest: &digest,
            total_bytes: 32,
            authority: &authority,
            verification: &verification,
        },
        &mut ResourceBudget::new(100, 100, Deadline::unbounded()),
    );
    assert_eq!(store.calls.load(Ordering::Relaxed), 1);
    assert_eq!(factory.calls.load(Ordering::Relaxed), 2);
    (result, memory)
}

#[test]
fn returned_operation_peak_cannot_exceed_frozen_plan() {
    let (result, memory) = open_case(Case::OperationMemory);
    assert_eq!(result.unwrap_err().code, "RETENTION_OPEN_CONTRACT");
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn returned_identity_delta_memory_and_proof_drift_release_all_candidate_charges() {
    for case in [
        Case::Descriptor,
        Case::BaseWatermark,
        Case::DeltaWatermark,
        Case::TargetBase,
        Case::TargetWatermark,
        Case::ForeignParent,
        Case::BatchLimit,
        Case::Lineage,
        Case::RetainedMemory,
        Case::FullScrub,
        Case::Artifacts,
        Case::Dependencies,
        Case::Pages,
        Case::Bytes,
    ] {
        let (result, memory) = open_case(case);
        assert_eq!(
            result.unwrap_err().code,
            "RETENTION_OPEN_CONTRACT",
            "{case:?}"
        );
        assert_eq!(memory.usage().used, 0, "{case:?}");
    }
}

#[test]
fn accepted_instance_releases_preparation_and_retains_charge_until_last_owner() {
    let (result, memory) = open_case(Case::Valid);
    let opened = result.unwrap();
    assert_eq!(opened.verification, published_proof());
    assert_eq!(memory.usage().used, 128);
    let reader = opened.provider.clone();
    drop(opened);
    assert_eq!(memory.usage().used, 128);
    drop(reader);
    assert_eq!(memory.usage().used, 0);
}
