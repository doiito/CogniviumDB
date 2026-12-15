//! Host-side canonical history inspection. This result is not data authority:
//! the caller must bind the original source receipt, guard, native head and DB
//! instance before it may be cached or consumed by a request.
use super::*;
use cognivium_policy_floor::{SecurityStateFloor, directory::CachedAnchorState};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct NeutralHistoryInspection {
    pub source: SecurityChainState,
    pub native: SecurityChainState,
    pub decision_epoch: SecurityChainState,
}

#[cfg(test)]
impl Database {
    /// Inspects a fixed Authority snapshot under the caller's original work
    /// ledger. `observed` must come from the independently configured source;
    /// this function does not turn caller-supplied bytes into a permission.
    pub(in crate::engine) fn inspect_neutral_security_history(
        &self,
        tenant: &str,
        observed: CachedAnchorState,
        work: &mut ResourceBudget,
    ) -> Result<NeutralHistoryInspection> {
        inspect_for_host(self, tenant, observed, work)
    }
}

pub(in crate::engine) fn inspect_for_host(
    db: &impl host::SecurityAnchorHost,
    tenant: &str,
    observed: CachedAnchorState,
    work: &mut ResourceBudget,
) -> Result<NeutralHistoryInspection> {
    work.check_deadline().map_err(work_error)?;
    if !validation::valid_identity(tenant) {
        return Err(rejected("neutral history tenant is invalid"));
    }
    observed.floor.validate().map_err(active::floor_error)?;
    let base = observed.state.security;
    let floor = observed.floor;
    if base.generation == 0
        || base.digest == [0; 32]
        || base.labels_root == [0; 32]
        || base.commit_seq == 0
        || floor.policy_generation != observed.state.policy_generation
        || floor.policy_digest != observed.state.policy_digest
        || floor.security
            != Some(SecurityStateFloor {
                generation: base.generation,
                digest: base.digest,
            })
    {
        return Err(rejected("source full head and floor differ"));
    }
    let captured = db.capture_anchor(tenant, work.deadline())?;
    let metadata = captured.native;
    let native = metadata
        .security
        .ok_or_else(|| rejected("native security head is missing"))?
        .chain_state();
    let epoch = metadata
        .epoch
        .ok_or_else(|| rejected("native decision epoch is missing"))?
        .chain_state();
    let policy = metadata
        .mark
        .ok_or_else(|| rejected("native policy is missing"))?;
    let target_policy = (policy.generation, policy.digest);
    if native.generation < base.generation || epoch.generation > base.generation {
        return Err(rejected(
            "source is ahead of native or predates decision epoch",
        ));
    }
    if epoch.generation == base.generation && epoch != base {
        return Err(rejected("source differs from the native decision epoch"));
    }
    if native.generation == base.generation && native != base {
        return Err(rejected("source and native complete heads differ"));
    }
    if native == base {
        if target_policy != (floor.policy_generation, floor.policy_digest) {
            return Err(rejected("source policy differs from native"));
        }
    } else {
        let points = native
            .generation
            .checked_sub(base.generation)
            .and_then(|gap| gap.checked_add(1))
            .and_then(|count| usize::try_from(count).ok())
            .ok_or_else(|| rejected("neutral history work plan overflows"))?;
        work.ensure_candidates(points).map_err(work_error)?;
        let memory = db.anchor_resources().governor.retained_memory();
        let snapshot = &captured.snapshot;
        let actual_base = walk_neutral_history(
            &mut HistoryReaders {
                records: &mut |seq, max, deadline, visitor| {
                    snapshot.visit_durable_record_bytes(seq, max, deadline, visitor)
                },
                links: Some(&mut |tenant, generation, deadline| {
                    snapshot.security_history_link(tenant, generation, deadline)
                }),
            },
            tenant,
            native,
            &floor,
            target_policy,
            memory,
            work,
        )?;
        if actual_base != base {
            return Err(rejected("source complete head differs from canonical base"));
        }
    }
    work.check_deadline().map_err(work_error)?;
    floor.validate().map_err(active::floor_error)?;
    if db.anchor_head(tenant, work.deadline())? != metadata {
        return Err(rejected("native security head changed during inspection"));
    }
    Ok(NeutralHistoryInspection {
        source: base,
        native,
        decision_epoch: epoch,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn walk_neutral_history(
    source: &mut HistoryReaders<'_, '_>,
    tenant: &str,
    target: SecurityChainState,
    floor: &PolicyFloor,
    target_policy: (u64, [u8; 32]),
    memory: &SharedMemoryBudget,
    work: &mut ResourceBudget,
) -> Result<SecurityChainState> {
    walk_history(
        source,
        tenant,
        target,
        floor,
        target_policy,
        memory,
        work,
        &mut |_, node| {
            if !node.neutral
                || node.policy_generation != floor.policy_generation
                || node.step.policy_digest != floor.policy_digest
            {
                return Err(rejected(
                    "security successor changes existing-object decisions",
                ));
            }
            Ok(())
        },
    )
}
