//! Pins logical records, without interpreting any algorithm's physical shape.

use std::sync::Arc;

use cognivium_common::{
    Deadline, Digest, MemoryReservation, Result, SharedMemoryBudget, SharedResourceBudget,
    StableError,
};
use cognivium_retention_api::source::{
    RetentionExternalRecordSink, RetentionExternalRecordSource, RetentionGenerationSource,
};
use cognivium_retention_api::{RetentionAuthorityBinding, RetentionTable};

use super::source::{AuthorityRetentionRecordSource, authority_error, scan_resources_fused};
use crate::engine::authority::{AuthorityReadSnapshot, AuthorityRepository};

pub(in crate::engine) fn capture_authority_retention_source(
    repository: &dyn AuthorityRepository,
    durable_head: u64,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
    source_work: SharedResourceBudget,
) -> Result<Arc<dyn RetentionGenerationSource>> {
    deadline.check()?;
    if !source_work.shares_parent_memory(memory) || source_work.snapshot()?.deadline != deadline {
        return Err(contract(
            "retention source budget parent or deadline differs from capture",
        ));
    }
    if durable_head == 0 {
        return Err(contract(
            "retention generation requires a non-zero authority head",
        ));
    }
    // Metadata/pin ownership only. Storage retains its own physical accounting.
    let reservation =
        memory.reserve(std::mem::size_of::<AuthorityRetentionGenerationSource>() + 4096)?;
    source_work.with_budget(|budget| budget.consume_candidates(1))?;
    let snapshot = repository
        .capture_authority(durable_head, durable_head)
        .map_err(authority_error)?;
    let source = snapshot.projection_source().map_err(authority_error)?;
    deadline.check()?;
    if source.head() != durable_head {
        return Err(contract(
            "retention authority coverage disagrees with fixed head",
        ));
    }
    let binding = RetentionAuthorityBinding {
        head: source.head(),
        source_digest: Digest::from_blake3_bytes(source.digest()),
    };
    binding.validate()?;
    Ok(Arc::new(AuthorityRetentionGenerationSource {
        snapshot: snapshot.into(),
        binding,
        memory: memory.clone(),
        source_work,
        _reservation: reservation,
    }))
}

struct AuthorityRetentionGenerationSource {
    snapshot: Arc<dyn AuthorityReadSnapshot>,
    binding: RetentionAuthorityBinding,
    memory: SharedMemoryBudget,
    source_work: SharedResourceBudget,
    _reservation: MemoryReservation,
}

impl std::fmt::Debug for AuthorityRetentionGenerationSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthorityRetentionGenerationSource")
            .field("head", &self.binding.head)
            .finish_non_exhaustive()
    }
}

impl RetentionGenerationSource for AuthorityRetentionGenerationSource {
    fn authority(&self) -> &RetentionAuthorityBinding {
        &self.binding
    }

    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.memory.shares_account(memory)
    }

    fn preflight_replay(&self, deadline: Deadline) -> Result<()> {
        self.source_work.with_budget(|budget| {
            deadline.min(budget.deadline()).check()?;
            // Governed full-source scans charge at least one source dispatch,
            // even for an empty table. This lower bound is not the full plan.
            budget.ensure_candidates(1)
        })
    }

    fn scan_table(
        &self,
        table: RetentionTable,
        deadline: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> Result<()> {
        deadline.check()?;
        AuthorityRetentionRecordSource::new(
            self.snapshot.clone(),
            table,
            self.binding.head,
            self.source_work.clone(),
        )
        .scan(deadline, &mut |record| {
            deadline.check()?;
            sink(record)
        })?;
        deadline.check()
    }

    fn scan_all(
        &self,
        deadline: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> Result<()> {
        deadline.check()?;
        if !scan_resources_fused(
            self.snapshot.as_ref(),
            self.binding.head,
            deadline,
            &self.source_work,
            sink,
        )? {
            return Ok(());
        }
        for table in [RetentionTable::Evidence, RetentionTable::Claim] {
            let mut stopped = false;
            self.scan_table(table, deadline, &mut |record| {
                stopped = !sink(record)?;
                Ok(!stopped)
            })?;
            if stopped {
                return Ok(());
            }
        }
        deadline.check()
    }
}

fn contract(message: &'static str) -> StableError {
    StableError::new("RETENTION_AUTHORITY_CONTRACT", message)
}

#[cfg(test)]
pub(in crate::engine) fn test_source_work(
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> SharedResourceBudget {
    SharedResourceBudget::new(
        cognivium_common::ResourceBudget::new(1_000_000, 0, deadline),
        memory,
    )
    .unwrap()
}
