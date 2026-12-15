//! Native history preparation and authenticated constant-memory consumption.
use super::*;
use cognivium_external_sort::{
    ExternalSortAdmissionPlan, ExternalSortIoTelemetry, ExternalSortRuntimeAdmission,
    ExternalSorter, ScratchEncryption, SortPlan, SortedOutputIterator, SourceShape,
};
mod codec;
mod cursor;
mod encrypted;
pub use encrypted::{EncryptedObjectSecurityHistoryChunk, EncryptedPreparedObjectSecurityHistory};
#[cfg(test)]
mod tests;
pub use cursor::ObjectSecurityHistoryChunk;

#[derive(Debug, Clone, Serialize)]
pub struct ObjectSecurityHistoryStats {
    pub successors: u64,
    pub chunks: u64,
    pub scratch_io_precharged_bytes: u64,
    /// Physical live-byte ceiling, including encrypted container overhead.
    pub scratch_physical_upper_bytes: u64,
    pub encrypted_scratch: bool,
    pub sort_plan: ProjectionSortPlanStats,
}
pub struct PreparedObjectSecurityHistory {
    policy: ObjectPolicyLease,
    provider: Arc<dyn PolicyFloorProvider>,
    authority: [u8; 32],
    target: SecurityChainState,
    epoch: u64,
    progress: SecurityChainState,
    progress_policy: (u64, [u8; 32]),
    hash: [u8; 32],
    terminal: [u8; 32],
    cursor: Option<SortedOutputIterator>,
    telemetry: ExternalSortIoTelemetry,
    stats: ObjectSecurityHistoryStats,
    work: ResourceBudget,
    pending: Option<(SecurityChainState, u64, [u8; 32])>,
    identity: Arc<ChunkFence>,
    failed: bool,
    finished: bool,
    _ownership: MemoryReservation,
}
struct ChunkFence {
    active: AtomicBool,
}
impl Drop for PreparedObjectSecurityHistory {
    fn drop(&mut self) {
        self.identity.active.store(false, Ordering::Release);
    }
}
impl std::fmt::Debug for PreparedObjectSecurityHistory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedObjectSecurityHistory")
            .field("successors", &self.stats.successors)
            .field("failed", &self.failed)
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}
impl Database {
    /// Trusted host lifecycle operation. Owns the original cumulative ledger;
    /// it performs no independent-source publication and grants no data access.
    pub fn prepare_object_security_history(
        &self,
        maintenance: &ObjectSecurityHistoryMaintenanceAuthority,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        provider: Arc<dyn PolicyFloorProvider>,
        work: ResourceBudget,
    ) -> Result<PreparedObjectSecurityHistory> {
        maintenance.verify(self)?;
        let runtime = self
            .projection_migration
            .as_ref()
            .ok_or_else(|| maintenance_error("history scratch runtime is unavailable"))?;
        prepare_history(self, principal, authority, provider, work, runtime, |_| {
            Ok(None)
        })
    }
}

#[allow(clippy::too_many_arguments)]
pub(in crate::engine) fn prepare_history(
    database: &impl host::SecurityAnchorHost,
    principal: &ObjectPolicyPrincipal,
    authority: &ObjectSecurityAnchorAuthority,
    provider: Arc<dyn PolicyFloorProvider>,
    mut work: ResourceBudget,
    runtime: &projection_migration::ProjectionMigrationRuntime,
    protection: impl FnOnce(u64) -> Result<Option<ScratchEncryption>>,
) -> Result<PreparedObjectSecurityHistory> {
    database.anchor_writable()?;
    if principal.workspace.is_some() {
        return Err(Error::Forbidden);
    }
    work.tighten_deadline(runtime.deadline());
    let deadline = work.deadline();
    work.check_deadline().map_err(work_error)?;
    let authority = anchor::authority_digest(&authority.name);
    let captured = host::capture_authorized(database, principal, authority, &mut work)?;
    let policy = captured.policy;
    let target = captured.target.security;
    let encryption = protection(target.commit_seq)?;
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
        .ok_or_else(|| rejected("independent source is ahead"))?;
    let memory = database.anchor_resources().governor.retained_memory();
    let ownership = memory.reserve(4096).map_err(crate::wal::map_error)?;
    let shape = shape(gap)?;
    let mut sort_policy = runtime.config().sort_policy;
    sort_policy.duplicate_policy = cognivium_external_sort::DuplicatePolicy::Reject;
    let plan = SortPlan::build(shape, sort_policy).map_err(spool_error)?;
    let admission =
        ExternalSortAdmissionPlan::build(plan, Some(runtime.page_codecs())).map_err(spool_error)?;
    let physical = encryption
        .as_ref()
        .map_or(Ok(plan.maximum_scratch_bytes), |encryption| {
            encryption.maximum_scratch_bytes(plan).map_err(spool_error)
        })?;
    let io = io_upper_physical(plan, physical)?;
    work.ensure_io(
        io.checked_add(MAXIMUM_DURABLE_POINT_BYTES as u64)
            .ok_or_else(|| rejected("spool I/O plan overflows"))?,
    )
    .map_err(work_error)?;
    let gap_usize =
        usize::try_from(gap).map_err(|_| rejected("spool work plan exceeds address space"))?;
    let steps = gap_usize
        .checked_mul(4)
        .and_then(|n| n.checked_add(4))
        .ok_or_else(|| rejected("spool work plan overflows"))?;
    work.ensure_candidates(steps).map_err(work_error)?;
    work.consume_io(io).map_err(work_error)?;
    work.consume_candidates(gap_usize).map_err(work_error)?; // reverse row-hash production
    let encrypted_scratch = encryption.is_some();
    let mut sorter = if let Some(encryption) = encryption {
        ExternalSorter::create_encrypted_with_runtime(
            runtime.scratch(),
            ExternalSortRuntimeAdmission::new(admission, runtime.page_codecs())
                .map_err(spool_error)?,
            runtime.memory(),
            runtime.config().scratch_emergency_reserve_bytes,
            encryption,
            deadline,
        )
        .map_err(spool_error)?
    } else {
        ExternalSorter::create_with_runtime(
            runtime.scratch(),
            admission,
            runtime.page_codecs(),
            runtime.memory(),
            runtime.config().scratch_emergency_reserve_bytes,
        )
        .map_err(spool_error)?
        .with_deadline(deadline)
        .map_err(spool_error)?
    };
    let telemetry = sorter.io_telemetry();
    let terminal = codec::terminal(&principal.tenant, target);
    let mut commitment = terminal;
    let snapshot = captured.snapshot;
    let actual_base = walk_history(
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
        (policy.generation(), policy.digest()),
        memory,
        &mut work,
        &mut |current, node| {
            let (record, hash) = codec::encode(
                &principal.tenant,
                codec::Row {
                    current,
                    step: node.step,
                    policy_generation: node.policy_generation,
                    next: commitment,
                },
            )?;
            sorter.push(record).map_err(spool_error)?;
            commitment = hash;
            Ok(())
        },
    )?;
    let output = sorter.finish().map_err(spool_error)?;
    let cursor = output.into_iter(deadline).map_err(spool_error)?;
    let prepared = PreparedObjectSecurityHistory {
        policy,
        provider,
        authority,
        target,
        epoch: floor.invalidation_epoch,
        progress: actual_base,
        progress_policy: (floor.policy_generation, floor.policy_digest),
        hash: commitment,
        terminal,
        cursor: Some(cursor),
        telemetry,
        stats: ObjectSecurityHistoryStats {
            successors: gap,
            chunks: gap.max(1).div_ceil(MAXIMUM_SUCCESSION_STEPS as u64),
            scratch_io_precharged_bytes: io,
            scratch_physical_upper_bytes: physical,
            encrypted_scratch,
            sort_plan: ProjectionSortPlanStats::from_admission(admission)?,
        },
        work,
        pending: None,
        identity: Arc::new(ChunkFence {
            active: AtomicBool::new(true),
        }),
        failed: false,
        finished: false,
        _ownership: ownership,
    };
    prepared.check_local(database)?;
    prepared.check_source()?;
    prepared.check_io()?;
    prepared.check_local(database)?;
    Ok(prepared)
}
fn shape(gap: u64) -> Result<SourceShape> {
    Ok(SourceShape {
        records: gap,
        key_bytes: gap
            .checked_mul(8)
            .ok_or_else(|| rejected("spool key plan overflows"))?,
        value_bytes: gap
            .checked_mul(codec::ROW_BYTES as u64)
            .ok_or_else(|| rejected("spool body plan overflows"))?,
        maximum_key_bytes: if gap == 0 { 0 } else { 8 },
        maximum_value_bytes: if gap == 0 { 0 } else { codec::ROW_BYTES as u32 },
    })
}
fn io_upper_physical(plan: SortPlan, physical: u64) -> Result<u64> {
    if plan.shape.records == 0 {
        // Empty output still writes and verifies its fixed transport headers.
        return Ok(64 * 1024);
    }
    physical
        .checked_mul(8)
        .and_then(|n| n.checked_mul(u64::from(plan.merge_passes) + 2))
        .and_then(|n| n.checked_add(64 * 1024))
        .ok_or_else(|| rejected("spool I/O upper bound overflows"))
}
fn maintenance_error(message: &str) -> Error {
    Error::Conflict(message.into())
}
fn spool_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.retryable
        || matches!(
            error.code.as_str(),
            "EXTERNAL_SORT_LIMIT" | "MEMORY_BUDGET_EXCEEDED" | "BUDGET_EXCEEDED"
        )
    {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        corrupt_message(error.to_string())
    }
}
