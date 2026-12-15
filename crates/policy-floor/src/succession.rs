//! Shared native security-chain calculation and bounded ancestry receipts.
//! These data proofs authenticate history relative to an independently trusted
//! head. They do not authenticate a user or establish which head is current.
use cognivium_common::{MemoryReservation, ResourceBudget, SharedMemoryBudget, StableError};

pub const MAXIMUM_SUCCESSION_STEPS: usize = 256;
pub const SUCCESSION_OWNER_BYTES: usize = 64 * 1024;
pub const ENCODED_STEP_BYTES: u64 = 8 + 3 * 32;

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SecurityChainState {
    pub generation: u64,
    pub digest: [u8; 32],
    pub labels_root: [u8; 32],
    pub commit_seq: u64,
}
impl std::fmt::Debug for SecurityChainState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecurityChainState")
            .field("generation", &self.generation)
            .field("commit_seq", &self.commit_seq)
            .finish_non_exhaustive()
    }
}
impl SecurityChainState {
    fn valid(self) -> bool {
        self.generation != 0
            && self.digest != [0; 32]
            && self.labels_root != [0; 32]
            && self.commit_seq != 0
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SecurityChainStep {
    pub commit_seq: u64,
    pub policy_digest: [u8; 32],
    pub labels_root: [u8; 32],
    pub record_fingerprint: [u8; 32],
}
impl std::fmt::Debug for SecurityChainStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecurityChainStep")
            .field("commit_seq", &self.commit_seq)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SuccessionError {
    InvalidIdentity,
    InvalidStep,
    InvalidProof,
    GenerationExhausted,
    MemoryBudgetExceeded,
    WorkBudgetExceeded,
    DeadlineExceeded,
}

impl std::fmt::Display for SuccessionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidIdentity => "security succession identity is invalid",
            Self::InvalidStep => "security succession step is invalid",
            Self::InvalidProof => "security succession proof does not match",
            Self::GenerationExhausted => "security succession generation exhausted",
            Self::MemoryBudgetExceeded => "security succession shared memory exhausted",
            Self::WorkBudgetExceeded => "security succession work budget exhausted",
            Self::DeadlineExceeded => "security succession absolute deadline exceeded",
        })
    }
}
impl std::error::Error for SuccessionError {}

// Reserve covers the largest owned Vec plus its receipt and allocator envelope.
const _: () = assert!(
    MAXIMUM_SUCCESSION_STEPS * std::mem::size_of::<SecurityChainStep>()
        + std::mem::size_of::<VerifiedSecuritySuccession>()
        + 4096
        <= SUCCESSION_OWNER_BYTES
);

/// Byte-for-byte ADR-0526 chain v1. All working state has fixed stack size.
pub fn advance_security_chain(
    previous: Option<SecurityChainState>,
    tenant: &str,
    step: SecurityChainStep,
) -> Result<SecurityChainState, SuccessionError> {
    if !crate::valid_identity(tenant) {
        return Err(SuccessionError::InvalidIdentity);
    }
    if step.commit_seq == 0
        || step.policy_digest == [0; 32]
        || step.labels_root == [0; 32]
        || step.record_fingerprint == [0; 32]
        || previous.is_some_and(|p| !p.valid() || step.commit_seq <= p.commit_seq)
    {
        return Err(SuccessionError::InvalidStep);
    }
    let generation = previous
        .map_or(0, |p| p.generation)
        .checked_add(1)
        .ok_or(SuccessionError::GenerationExhausted)?;
    let mut initial = blake3::Hasher::new();
    initial.update(b"cognivium.object-security.empty.v1\0");
    initial.update(&(tenant.len() as u64).to_le_bytes());
    initial.update(tenant.as_bytes());
    let predecessor = previous.map_or_else(|| *initial.finalize().as_bytes(), |p| p.digest);
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.object-security.chain.v1\0");
    hash.update(&(tenant.len() as u64).to_le_bytes());
    hash.update(tenant.as_bytes());
    hash.update(&predecessor);
    hash.update(&generation.to_le_bytes());
    hash.update(&step.commit_seq.to_le_bytes());
    hash.update(&step.policy_digest);
    hash.update(&step.labels_root);
    hash.update(&step.record_fingerprint);
    Ok(SecurityChainState {
        generation,
        digest: *hash.finalize().as_bytes(),
        labels_root: step.labels_root,
        commit_seq: step.commit_seq,
    })
}

/// An immutable owned ancestry receipt. No Deserialize or public constructor.
/// A trusted publisher must additionally bind its actual independent authority,
/// tenant, expected CAS head and native target; this is never a user capability.
pub struct VerifiedSecuritySuccession {
    tenant_key: [u8; 32],
    base: Option<SecurityChainState>,
    target: SecurityChainState,
    steps: Vec<SecurityChainStep>,
    memory: SharedMemoryBudget,
    _ownership: MemoryReservation,
}
impl std::fmt::Debug for VerifiedSecuritySuccession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VerifiedSecuritySuccession")
            .field("steps", &self.steps.len())
            .finish_non_exhaustive()
    }
}
impl VerifiedSecuritySuccession {
    pub fn base(&self) -> Option<SecurityChainState> {
        self.base
    }
    pub fn target(&self) -> SecurityChainState {
        self.target
    }
    pub fn steps(&self) -> &[SecurityChainStep] {
        &self.steps
    }
    pub fn matches_tenant(&self, tenant: &str) -> bool {
        crate::valid_identity(tenant) && self.tenant_key == tenant_key(tenant)
    }
    pub fn shares_memory_account(&self, memory: &SharedMemoryBudget) -> bool {
        self.memory.shares_account(memory)
    }
}
fn tenant_key(tenant: &str) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.security-succession.tenant.v1\0");
    hash.update(&(tenant.len() as u64).to_le_bytes());
    hash.update(tenant.as_bytes());
    *hash.finalize().as_bytes()
}
fn budget_error(error: StableError) -> SuccessionError {
    if error.code == "DEADLINE_EXCEEDED" {
        SuccessionError::DeadlineExceeded
    } else {
        SuccessionError::WorkBudgetExceeded
    }
}

/// Copies a caller-bounded proof only after shared-parent admission. The caller
/// separately owns decoding/source memory and source I/O. This ledger charges
/// fixed encoded proof bytes and hash work without renewing its absolute deadline.
pub fn verify_security_succession(
    tenant: &str,
    base: Option<SecurityChainState>,
    target: SecurityChainState,
    steps: &[SecurityChainStep],
    memory: &SharedMemoryBudget,
    work: &mut ResourceBudget,
) -> Result<VerifiedSecuritySuccession, SuccessionError> {
    work.check_deadline().map_err(budget_error)?;
    if !crate::valid_identity(tenant) {
        return Err(SuccessionError::InvalidIdentity);
    }
    if !target.valid() || base.is_some_and(|b| !b.valid()) || steps.len() > MAXIMUM_SUCCESSION_STEPS
    {
        return Err(SuccessionError::InvalidProof);
    }
    work.ensure_candidates(steps.len()).map_err(budget_error)?;
    work.ensure_io(steps.len() as u64 * ENCODED_STEP_BYTES)
        .map_err(budget_error)?;
    let ownership = memory
        .reserve(SUCCESSION_OWNER_BYTES)
        .map_err(|_| SuccessionError::MemoryBudgetExceeded)?;
    let mut current = base;
    for step in steps {
        work.consume_candidates(1).map_err(budget_error)?;
        work.consume_io(ENCODED_STEP_BYTES).map_err(budget_error)?;
        current = Some(advance_security_chain(current, tenant, *step)?);
    }
    if current != Some(target) {
        return Err(SuccessionError::InvalidProof);
    }
    let mut owned = Vec::new();
    owned
        .try_reserve_exact(steps.len())
        .map_err(|_| SuccessionError::MemoryBudgetExceeded)?;
    owned.extend_from_slice(steps);
    work.check_deadline().map_err(budget_error)?;
    Ok(VerifiedSecuritySuccession {
        tenant_key: tenant_key(tenant),
        base,
        target,
        steps: owned,
        memory: memory.clone(),
        _ownership: ownership,
    })
}

#[cfg(test)]
mod tests;
