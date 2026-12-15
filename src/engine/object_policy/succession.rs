//! Native ancestry from one fixed Storage snapshot. A prepared proof is data,
//! never an active permission and never permission to initialize a floor.
use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_policy_floor::succession::{
    MAXIMUM_SUCCESSION_STEPS, SUCCESSION_OWNER_BYTES, SecurityChainState, SecurityChainStep,
    SuccessionError, VerifiedSecuritySuccession, advance_security_chain,
    verify_security_succession,
};
use cognivium_policy_floor::{PolicyFloor, PolicyFloorProvider};
mod neutral;
mod point;
mod spool;
pub(in crate::engine) use neutral::{
    NeutralHistoryInspection, inspect_for_host as inspect_neutral_for_host,
};
pub(in crate::engine) use spool::prepare_history;
pub use spool::{
    EncryptedObjectSecurityHistoryChunk, EncryptedPreparedObjectSecurityHistory,
    ObjectSecurityHistoryChunk, ObjectSecurityHistoryStats, PreparedObjectSecurityHistory,
};
#[cfg(test)]
mod tests;
type PointReader<'a> = dyn FnMut(
        CommitSeq,
        usize,
        Deadline,
        &mut authority::AuthorityDurableBytesVisitor<'_>,
    ) -> Result<()>
    + 'a;
type LinkReader<'a> =
    dyn FnMut(&str, u64, Deadline) -> Result<Option<authority::SecurityHistoryLink>> + 'a;
struct HistoryReaders<'a, 'b> {
    records: &'a mut PointReader<'b>,
    links: Option<&'a mut LinkReader<'b>>,
}

pub struct PreparedObjectSecuritySuccession {
    policy: ObjectPolicyLease,
    proof: VerifiedSecuritySuccession,
    provider: Arc<dyn PolicyFloorProvider>,
    floor: PolicyFloor,
    authority: [u8; 32],
    deadline: Deadline,
}
impl std::fmt::Debug for PreparedObjectSecuritySuccession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedObjectSecuritySuccession")
            .field("proof", &self.proof)
            .finish_non_exhaustive()
    }
}
impl PreparedObjectSecuritySuccession {
    /// Fences the complete local head and independently sourced base. Neither
    /// source selection nor publisher authority comes from a request body.
    pub fn verify_current(&self, database: &Database) -> Result<()> {
        self.verify_host(database)
    }
    pub(super) fn verify_host(&self, database: &impl host::SecurityAnchorHost) -> Result<()> {
        self.verify_native_host(database)?;
        self.provider
            .verify_current(self.policy.tenant(), &self.floor, absolute(self.deadline))
            .map_err(active::floor_error)?;
        self.verify_native_host(database)
    }
    pub(super) fn verify_native_host(
        &self,
        database: &impl host::SecurityAnchorHost,
    ) -> Result<()> {
        let current = host::verify_policy(database, &self.policy, self.deadline)?;
        let expected = host::native_anchor(
            database,
            self.policy.tenant(),
            self.authority,
            self.deadline,
        )?;
        if chain_state(current) != self.proof.target() || expected.security != self.proof.target() {
            return Err(rejected("native security head or authority changed"));
        }
        Ok(())
    }
    pub(super) fn into_policy(self) -> ObjectPolicyLease {
        self.policy
    }
    pub fn proof<'a>(&'a self, database: &Database) -> Result<&'a VerifiedSecuritySuccession> {
        self.proof_for_host(database)
    }
    pub(super) fn proof_for_host(
        &self,
        database: &impl host::SecurityAnchorHost,
    ) -> Result<&VerifiedSecuritySuccession> {
        self.verify_host(database)?;
        Ok(&self.proof)
    }
    pub fn policy_generation(&self) -> u64 {
        self.policy.generation()
    }
    pub fn policy_digest(&self) -> [u8; 32] {
        self.policy.digest()
    }
}

impl Database {
    /// Host-only proof preparation, using the independently configured provider
    /// and the cumulative caller ledger. It neither writes the source nor grants
    /// data access. Long/legacy chains require governed maintenance.
    pub fn prepare_object_security_succession(
        &self,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        provider: Arc<dyn PolicyFloorProvider>,
        work: &mut ResourceBudget,
        deadline_ms: u64,
    ) -> Result<PreparedObjectSecuritySuccession> {
        prepare_for_host(self, principal, authority, provider, work, deadline_ms)
    }
}

pub(in crate::engine) fn prepare_for_host(
    database: &impl host::SecurityAnchorHost,
    principal: &ObjectPolicyPrincipal,
    authority: &ObjectSecurityAnchorAuthority,
    provider: Arc<dyn PolicyFloorProvider>,
    work: &mut ResourceBudget,
    deadline_ms: u64,
) -> Result<PreparedObjectSecuritySuccession> {
    work.tighten_deadline(deadline(deadline_ms)?);
    let deadline = work.deadline();
    work.check_deadline().map_err(work_error)?;
    if principal.workspace.is_some() {
        return Err(Error::Forbidden);
    }
    let authority = anchor::authority_digest(&authority.name);
    let captured = host::capture_authorized(database, principal, authority, work).map_err(
        |error| match error {
            Error::CodedConflict { code, .. } if code == "OBJECT_SECURITY_ANCHOR_STAGED" => {
                rejected("native anchor authority is missing or differs")
            }
            error => error,
        },
    )?;
    let target = captured.target.security;
    let floor = provider
        .current_floor(&principal.tenant, absolute(deadline))
        .map_err(active::floor_error)?;
    floor.validate().map_err(active::floor_error)?;
    let base = floor
        .security
        .ok_or_else(|| rejected("security floor schema2 required"))?;
    let gap = target
        .generation
        .checked_sub(base.generation)
        .ok_or_else(|| rejected("independent source is ahead of the local history"))?;
    if gap > MAXIMUM_SUCCESSION_STEPS as u64 {
        return Err(maintenance("security succession exceeds 256 steps"));
    }
    if gap == 0 && target.digest != base.digest {
        return Err(rejected(
            "independent source belongs to another security history",
        ));
    }
    let memory = database.anchor_resources().governor.retained_memory();
    let snapshot = &captured.snapshot;
    let proof = read_proof_indexed(
        &mut HistoryReaders {
            records: &mut |seq, max, deadline, visitor| {
                snapshot.visit_durable_record_bytes(seq, max, deadline, visitor)
            },
            links: Some(&mut |tenant, generation, deadline| {
                snapshot.security_history_link(tenant, generation, deadline)
            }),
        },
        &principal.tenant,
        target,
        &floor,
        (captured.policy.generation(), captured.policy.digest()),
        memory,
        work,
    )?;
    let prepared = PreparedObjectSecuritySuccession {
        policy: captured.policy,
        proof,
        provider,
        floor,
        authority,
        deadline,
    };
    work.check_deadline().map_err(work_error)?;
    prepared.verify_host(database)?;
    Ok(prepared)
}

/// Native proof bound to one authenticated encrypted owner and independent base.
/// Proof preparation grants neither source bootstrap nor data access.
pub struct EncryptedPreparedObjectSecuritySuccession {
    inner: PreparedObjectSecuritySuccession,
}
impl std::fmt::Debug for EncryptedPreparedObjectSecuritySuccession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedPreparedObjectSecuritySuccession")
            .finish_non_exhaustive()
    }
}
impl EncryptedPreparedObjectSecuritySuccession {
    pub(in crate::engine) fn new(inner: PreparedObjectSecuritySuccession) -> Self {
        Self { inner }
    }
    pub fn verify_current(&self, db: &EncryptedDatabase) -> Result<()> {
        self.inner.verify_host(db)
    }
    pub fn proof<'a>(&'a self, db: &EncryptedDatabase) -> Result<&'a VerifiedSecuritySuccession> {
        self.inner.proof_for_host(db)
    }
    pub fn policy_generation(&self) -> u64 {
        self.inner.policy_generation()
    }
    pub fn policy_digest(&self) -> [u8; 32] {
        self.inner.policy_digest()
    }
}

#[cfg(test)]
fn read_proof(
    source: &mut PointReader<'_>,
    tenant: &str,
    target: SecurityChainState,
    floor: &PolicyFloor,
    target_policy: (u64, [u8; 32]),
    memory: &SharedMemoryBudget,
    work: &mut ResourceBudget,
) -> Result<VerifiedSecuritySuccession> {
    read_proof_indexed(
        &mut HistoryReaders {
            records: source,
            links: None,
        },
        tenant,
        target,
        floor,
        target_policy,
        memory,
        work,
    )
}
fn read_proof_indexed(
    source: &mut HistoryReaders<'_, '_>,
    tenant: &str,
    target: SecurityChainState,
    floor: &PolicyFloor,
    target_policy: (u64, [u8; 32]),
    memory: &SharedMemoryBudget,
    work: &mut ResourceBudget,
) -> Result<VerifiedSecuritySuccession> {
    work.check_deadline().map_err(work_error)?;
    let base = floor
        .security
        .ok_or_else(|| rejected("security floor schema2 required"))?;
    let gap = target
        .generation
        .checked_sub(base.generation)
        .filter(|n| *n <= MAXIMUM_SUCCESSION_STEPS as u64)
        .ok_or_else(|| maintenance("security history requires maintenance"))?;
    let _reverse_owner: MemoryReservation = memory
        .reserve(SUCCESSION_OWNER_BYTES)
        .map_err(crate::wal::map_error)?;
    let mut reverse = Vec::new();
    reverse
        .try_reserve_exact(gap as usize)
        .map_err(|_| rejected("security proof allocation failed"))?;
    let base = walk_history(
        source,
        tenant,
        target,
        floor,
        target_policy,
        memory,
        work,
        &mut |_, node| {
            reverse.push(node.step);
            Ok(())
        },
    )?;
    reverse.reverse();
    verify_security_succession(tenant, Some(base), target, &reverse, memory, work)
        .map_err(succession_error)
}

#[allow(clippy::too_many_arguments)]
fn walk_history(
    source: &mut HistoryReaders<'_, '_>,
    tenant: &str,
    target: SecurityChainState,
    floor: &PolicyFloor,
    target_policy: (u64, [u8; 32]),
    memory: &SharedMemoryBudget,
    work: &mut ResourceBudget,
    visitor: &mut dyn FnMut(SecurityChainState, point::Node) -> Result<()>,
) -> Result<SecurityChainState> {
    let base = floor
        .security
        .ok_or_else(|| rejected("security floor schema2 required"))?;
    let gap = target
        .generation
        .checked_sub(base.generation)
        .ok_or_else(|| rejected("source is ahead of native history"))?;
    let mut expected = target;
    for _ in 0..=gap {
        let node = point::read(source, tenant, expected, memory, work)?;
        if expected == target && (node.policy_generation, node.step.policy_digest) != target_policy
        {
            return Err(rejected(
                "target record policy differs from the native catalog",
            ));
        }
        if expected.generation == base.generation {
            if expected.digest != base.digest
                || node.policy_generation != floor.policy_generation
                || node.step.policy_digest != floor.policy_digest
            {
                return Err(rejected("independent base security or policy differs"));
            }
            return Ok(expected);
        }
        let previous = node
            .previous
            .ok_or_else(|| rejected("security predecessor is absent"))?;
        visitor(expected, node)?;
        expected = previous;
    }
    Err(rejected(
        "security history did not reach its independent base",
    ))
}
fn chain_state(state: ObjectSecurityState) -> SecurityChainState {
    state.chain_state()
}
fn wire_state(state: ObjectSecurityPredecessor) -> SecurityChainState {
    SecurityChainState {
        generation: state.generation,
        digest: state.digest,
        labels_root: state.labels_root,
        commit_seq: state.commit_seq,
    }
}
fn absolute(deadline: Deadline) -> Instant {
    Instant::now() + deadline.remaining()
}
fn maintenance(message: &str) -> Error {
    Error::CodedConflict {
        code: "OBJECT_SECURITY_HISTORY_MAINTENANCE_REQUIRED".into(),
        message: message.into(),
    }
}
fn rejected(message: &str) -> Error {
    Error::CodedConflict {
        code: "OBJECT_SECURITY_SUCCESSION_REJECTED".into(),
        message: message.into(),
    }
}
pub(in crate::engine) fn work_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else {
        Error::Backpressure {
            code: "OBJECT_SECURITY_SUCCESSION_BUDGET".into(),
            message: "security succession work or I/O allowance exhausted".into(),
        }
    }
}
fn succession_error(error: SuccessionError) -> Error {
    match error {
        SuccessionError::DeadlineExceeded => Error::DeadlineExceeded,
        SuccessionError::MemoryBudgetExceeded => Error::Backpressure {
            code: "OBJECT_SECURITY_SUCCESSION_MEMORY".into(),
            message: "security proof memory exhausted".into(),
        },
        SuccessionError::WorkBudgetExceeded => Error::Backpressure {
            code: "OBJECT_SECURITY_SUCCESSION_BUDGET".into(),
            message: "security proof budget exhausted".into(),
        },
        _ => rejected("security history proof is invalid"),
    }
}
