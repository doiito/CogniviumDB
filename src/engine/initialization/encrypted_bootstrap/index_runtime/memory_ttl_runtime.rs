//! Governed Memory TTL planning and commit inside the encrypted boundary.

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use cognivium_common::Deadline;

use super::{EncryptedDatabaseRuntime, Inner};
use crate::engine::encrypted_index_commit::{CommitFault, OwnedBusinessRecord};
use crate::engine::{Error, Result, memory_ttl, now_millis};
use crate::model::{MemoryTtlReapRequest, MemoryTtlReapResponse};

#[derive(Clone, Copy)]
pub(in crate::engine) struct EncryptedMemoryTtlMetricsSnapshot {
    pub(in crate::engine) runs: u64,
    pub(in crate::engine) candidates: u64,
    pub(in crate::engine) reaped: u64,
    pub(in crate::engine) failures: u64,
    pub(in crate::engine) last_cutoff: i64,
    pub(in crate::engine) last_commit_seq: u64,
}

#[derive(Default)]
pub(super) struct EncryptedMemoryTtlMetrics {
    runs: AtomicU64,
    candidates: AtomicU64,
    reaped: AtomicU64,
    failures: AtomicU64,
    last_cutoff: AtomicI64,
    last_commit_seq: AtomicU64,
}

impl EncryptedMemoryTtlMetrics {
    pub(super) fn increment(counter: &AtomicU64, value: u64) {
        let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            Some(current.saturating_add(value))
        });
    }

    pub(super) fn snapshot(&self) -> EncryptedMemoryTtlMetricsSnapshot {
        EncryptedMemoryTtlMetricsSnapshot {
            runs: self.runs.load(Ordering::Relaxed),
            candidates: self.candidates.load(Ordering::Relaxed),
            reaped: self.reaped.load(Ordering::Relaxed),
            failures: self.failures.load(Ordering::Relaxed),
            last_cutoff: self.last_cutoff.load(Ordering::Relaxed),
            last_commit_seq: self.last_commit_seq.load(Ordering::Relaxed),
        }
    }

    fn record_success(&self, response: &MemoryTtlReapResponse) {
        if response.idempotent_replay {
            return;
        }
        Self::increment(
            &self.candidates,
            u64::try_from(response.scanned).unwrap_or(u64::MAX),
        );
        Self::increment(
            &self.reaped,
            u64::try_from(response.reaped).unwrap_or(u64::MAX),
        );
        self.last_cutoff.store(response.cutoff, Ordering::Relaxed);
        self.last_commit_seq
            .store(response.commit_seq, Ordering::Relaxed);
    }
}

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn reap_expired_memories(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryTtlReapRequest,
    ) -> Result<MemoryTtlReapResponse> {
        EncryptedMemoryTtlMetrics::increment(&self.memory_ttl_metrics.runs, 1);
        let result =
            self.reap_expired_memories_inner(tenant, idempotency_key, request, CommitFault::None);
        match &result {
            Ok(response) => self.memory_ttl_metrics.record_success(response),
            Err(_) => EncryptedMemoryTtlMetrics::increment(&self.memory_ttl_metrics.failures, 1),
        }
        result
    }

    fn reap_expired_memories_inner(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryTtlReapRequest,
        fault: CommitFault,
    ) -> Result<MemoryTtlReapResponse> {
        let now = now_millis();
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let mut inner = self.lock_business_admission(Some(deadline))?;
        inner.coordinator.require_healthy()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let plan = memory_ttl::plan_expired_memory_reap(
            &inner.replayed.state,
            tenant,
            idempotency_key,
            request,
            now,
            deadline,
            Some(&inner.transaction_memory),
        )?;
        let plan = match plan {
            memory_ttl::MemoryTtlReapPlan::Replay(response) => return Ok(response),
            memory_ttl::MemoryTtlReapPlan::Commit(plan) => *plan,
        };
        let (record, planning_memory) = plan.into_parts();
        let owned = OwnedBusinessRecord::new(record, planning_memory, deadline);
        let original_memory = inner.transaction_memory.clone();
        let Inner {
            coordinator,
            replayed,
            ..
        } = &mut *inner;
        let prepared = coordinator.prepare_ttl_commit(
            &*replayed.wal.access()?,
            &replayed.storage,
            &mut replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_ttl_business(inner, prepared, original_memory, fault)
    }

    #[cfg(test)]
    pub(in crate::engine) fn reap_expired_memories_with_fault(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryTtlReapRequest,
        fault: crate::engine::encrypted_index_commit::CommitFault,
    ) -> Result<MemoryTtlReapResponse> {
        self.reap_expired_memories_inner(tenant, idempotency_key, request, fault)
    }
}
