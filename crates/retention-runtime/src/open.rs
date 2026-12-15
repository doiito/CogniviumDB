use cognivium_common::{
    Deadline, Digest, MemoryReservation, ResourceBudget, Result, SharedMemoryBudget,
};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactRangeSnapshot, ArtifactStore,
};
use cognivium_retention_api::delta::{RetentionDeltaLimits, RetentionDeltaLineage};
use cognivium_retention_api::{RetentionAuthorityBinding, RetentionVerificationReport};
use cognivium_types::IndexId;

use crate::{OpenedRetentionProvider, RetentionOpenAlgorithm, RetentionOpenPlan, contract};

pub const RETENTION_ARTIFACT_INDEX_ID: &str = "retention";

#[derive(Debug, Clone, Copy)]
pub struct RetentionArtifactOpenBinding<'a> {
    pub manifest_digest: &'a Digest,
    pub total_bytes: u64,
    pub authority: &'a RetentionAuthorityBinding,
    pub verification: &'a RetentionVerificationReport,
}

pub struct PreparedRetentionOpen {
    algorithm: Box<dyn RetentionOpenAlgorithm>,
    plan: RetentionOpenPlan,
    delta: RetentionDeltaLimits,
    deadline: Deadline,
    memory: SharedMemoryBudget,
    _reservation: MemoryReservation,
}

impl std::fmt::Debug for PreparedRetentionOpen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedRetentionOpen")
            .field("plan", &self.plan)
            .finish_non_exhaustive()
    }
}

impl PreparedRetentionOpen {
    pub(crate) fn new(
        algorithm: Box<dyn RetentionOpenAlgorithm>,
        plan: RetentionOpenPlan,
        delta: RetentionDeltaLimits,
        deadline: Deadline,
        memory: SharedMemoryBudget,
        reservation: MemoryReservation,
    ) -> Self {
        Self {
            algorithm,
            plan,
            delta,
            deadline,
            memory,
            _reservation: reservation,
        }
    }

    pub fn plan(&self) -> &RetentionOpenPlan {
        &self.plan
    }

    pub fn open(
        self,
        store: &dyn ArtifactStore,
        binding: RetentionArtifactOpenBinding<'_>,
        budget: &mut ResourceBudget,
    ) -> Result<OpenedRetentionProvider> {
        self.open_with_seed(store, binding, budget, None)
    }

    pub(crate) fn open_with_seed(
        self,
        store: &dyn ArtifactStore,
        binding: RetentionArtifactOpenBinding<'_>,
        budget: &mut ResourceBudget,
        seed: Option<&ArtifactManifestSeed>,
    ) -> Result<OpenedRetentionProvider> {
        self.open_with_seed_loader(binding, budget, seed, |key, digest, _| {
            store.open_range(key, digest)
        })
    }

    /// Invokes a read-only physical loader only after the original frozen plan,
    /// deadline, binding and parent memory checks. The caller authenticates its
    /// physical selection; the common path still verifies the complete logical
    /// manifest and returned provider. No buffered or write fallback exists.
    pub fn open_with_range_loader(
        self,
        binding: RetentionArtifactOpenBinding<'_>,
        budget: &mut ResourceBudget,
        loader: impl FnOnce(&ArtifactKey, &Digest, &mut ResourceBudget) -> Result<ArtifactRangeSnapshot>,
    ) -> Result<OpenedRetentionProvider> {
        self.open_with_seed_loader(binding, budget, None, loader)
    }

    pub(crate) fn open_with_seed_loader(
        self,
        binding: RetentionArtifactOpenBinding<'_>,
        budget: &mut ResourceBudget,
        seed: Option<&ArtifactManifestSeed>,
        loader: impl FnOnce(&ArtifactKey, &Digest, &mut ResourceBudget) -> Result<ArtifactRangeSnapshot>,
    ) -> Result<OpenedRetentionProvider> {
        budget.check_deadline()?;
        self.deadline.check()?;
        if budget.deadline() > self.deadline || self.algorithm.plan() != &self.plan {
            return Err(contract("retention frozen plan or deadline changed"));
        }
        binding.authority.validate()?;
        if binding.authority.head != self.plan.base_seq.0
            || binding.total_bytes == 0
            || !valid_digest(binding.manifest_digest)
            || !binding.verification.is_publishable()
        {
            return Err(contract("retention published artifact binding is invalid"));
        }
        let key = ArtifactKey {
            index_id: IndexId::parse(RETENTION_ARTIFACT_INDEX_ID)?,
            generation: self.plan.descriptor.generation,
        };
        // A prepared plan may have waited while other users consumed memory.
        // Recheck before metadata I/O; adapters still reserve actual ownership.
        drop(self.memory.reserve(self.plan.memory.aggregate_peak()?)?);
        let before_loader = budget_state(budget);
        let artifact = loader(&key, binding.manifest_digest, budget);
        check_budget_consumption(budget, before_loader)?;
        let artifact = artifact?;
        budget.check_deadline()?;
        let manifest = &artifact.manifest;
        if seed.is_some_and(|expected| expected != &manifest.body.seed) {
            return Err(contract(
                "retention final artifact seed differs from frozen build",
            ));
        }
        let seed = &manifest.body.seed;
        let expected = &self.plan.descriptor;
        if manifest.manifest_digest != *binding.manifest_digest
            || manifest.body.total_bytes != binding.total_bytes
            || seed.key != key
            || seed.provider != expected.provider
            || seed.format.major != expected.format.major
            || seed.format.minor != expected.format.minor
            || seed.descriptor_digest != expected.canonical_digest()
            || seed.config_digest != expected.config_digest
            || seed.watermark.base_seq != self.plan.base_seq
            || seed.watermark.delta_seq != self.plan.base_seq
        {
            return Err(contract(
                "retention artifact manifest disagrees with frozen identity",
            ));
        }
        let before_algorithm = budget_state(budget);
        let opened = self.algorithm.open(artifact, budget);
        check_budget_consumption(budget, before_algorithm)?;
        let opened = opened?;
        budget.check_deadline()?;
        let provider = &opened.provider;
        let delta = provider.delta_target();
        let watermark = provider.watermark();
        let memory_estimate = provider.memory_estimate()?;
        if provider.descriptor() != expected
            || watermark.base_seq != self.plan.base_seq
            || watermark.delta_seq != self.plan.base_seq
            || delta.base_seq() != self.plan.base_seq
            || delta.watermark() != self.plan.base_seq
            || !delta.shares_parent_memory(&self.memory)
            || delta.maximum_batch_mutations() != self.delta.maximum_batch_mutations
            || delta.lineage()? != RetentionDeltaLineage::initial(self.plan.base_seq)
            || memory_estimate.retained_bytes > self.plan.memory.retained_base_bytes
            || memory_estimate.operation_peak_bytes > self.plan.memory.operation_peak_bytes
            || !verification_dominates(&opened.verification, binding.verification)
        {
            return Err(contract(
                "retention opened provider violates its frozen plan or proof",
            ));
        }
        Ok(opened)
    }
}

fn valid_digest(digest: &Digest) -> bool {
    digest.algorithm == "blake3"
        && digest.value.len() == 64
        && digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn verification_dominates(
    actual: &RetentionVerificationReport,
    published: &RetentionVerificationReport,
) -> bool {
    actual.full_artifact
        && published.full_artifact
        && actual.checked_artifacts >= published.checked_artifacts
        && actual.checked_dependencies >= published.checked_dependencies
        && actual.checked_pages >= published.checked_pages
        && actual.checked_bytes >= published.checked_bytes
}

fn budget_state(budget: &ResourceBudget) -> (usize, u64, Deadline) {
    (
        budget.remaining_candidates(),
        budget.remaining_io_bytes(),
        budget.deadline(),
    )
}

fn check_budget_consumption(
    budget: &mut ResourceBudget,
    before: (usize, u64, Deadline),
) -> Result<()> {
    if budget.deadline() != before.2
        || budget.remaining_candidates() > before.0
        || budget.remaining_io_bytes() > before.1
    {
        // A broken extension cannot hand an enlarged ledger back to its caller.
        *budget = ResourceBudget::new(0, 0, before.2);
        return Err(contract(
            "retention loader or algorithm replaced the original work ledger",
        ));
    }
    Ok(())
}
