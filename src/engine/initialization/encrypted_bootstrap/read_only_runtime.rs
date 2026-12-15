use std::time::Duration;

use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_hook_ir::{Rule, Stage};
use cognivium_types::CommitSeq;

use super::{EncryptedActiveIndexSet, EncryptedIndexRuntimeResources, EncryptedReadOnlyBootstrap};
use crate::engine::{
    EncryptedHookRuleCommitReceipt, EncryptedMemoryList, EncryptedResourceCommitReceipt, Error,
    IntegrationOperation, Result, encrypted_commit_receipt, memory_authority, now_millis,
    storage_error,
};

/// Immutable semantic/query owner for one authenticated encrypted generation.
///
/// This type deliberately has no commit coordinator, writable WAL/Storage,
/// replication source, maintenance scheduler or key-rotation capability.
pub(in crate::engine) struct EncryptedReadOnlyRuntime {
    _retention: Option<crate::engine::retention_runtime::ActiveRetentionRuntime>,
    active: EncryptedActiveIndexSet,
    replayed: EncryptedReadOnlyBootstrap,
}

impl EncryptedReadOnlyBootstrap {
    pub(in crate::engine) fn into_read_only_runtime(
        mut self,
        resources: EncryptedIndexRuntimeResources<'_>,
    ) -> Result<EncryptedReadOnlyRuntime> {
        let retention_memory = resources.metadata_memory.clone();
        let retention_codecs = resources.paged_fulltext.page_codecs.clone();
        let active = self.open_active_indexes(resources)?;
        let head = self.state.commit_seq;
        if self.wal.head() != head || self.storage.head().map_err(storage_error)? != CommitSeq(head)
        {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted read-only runtime heads differ".into(),
            });
        }
        let retention = super::retention_artifacts::restore(
            &self.state,
            self.retention_config,
            retention_memory,
            retention_codecs,
            &self.artifact_store,
            &self.storage,
        )?;
        self.state.knowledge.activate_live_history()?;
        Ok(EncryptedReadOnlyRuntime {
            _retention: retention,
            active,
            replayed: self,
        })
    }

    fn open_active_indexes(
        &self,
        resources: EncryptedIndexRuntimeResources<'_>,
    ) -> Result<EncryptedActiveIndexSet> {
        let registry = super::build_index_registry(
            resources.paged_vector,
            resources.paged_fulltext,
            resources.learned_sparse,
        )?;
        super::build_encrypted_active_index_set(
            &self.state,
            registry,
            &self.artifact_store,
            resources.index_memory,
            resources.metadata_memory,
            resources.learned_sparse,
        )
    }
}

impl EncryptedReadOnlyRuntime {
    #[cfg(test)]
    pub(in crate::engine) fn retention_status_for_test(
        &self,
    ) -> Result<Option<crate::engine::retention_runtime::RetentionRuntimeSnapshot>> {
        self._retention
            .as_ref()
            .map(|runtime| runtime.snapshot())
            .transpose()
    }

    pub(in crate::engine) fn common_ready_head(&self) -> Result<u64> {
        let wal = self.replayed.wal.head();
        let storage = self.replayed.storage.head().map_err(storage_error)?.0;
        let state = self.replayed.state.commit_seq;
        if wal != storage || wal != state {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted read-only WAL, Storage and State heads differ".into(),
            });
        }
        Ok(wal)
    }

    pub(in crate::engine) fn active_index_count(&self) -> Result<usize> {
        self.common_ready_head()?;
        Ok(self.active.len())
    }

    pub(in crate::engine) fn memories(
        &self,
        tenant: &str,
        agent_id: Option<&str>,
        query_memory: &SharedMemoryBudget,
    ) -> Result<EncryptedMemoryList> {
        self.common_ready_head()?;
        memory_authority::list(
            &self.replayed.state,
            tenant,
            agent_id,
            now_millis(),
            query_memory,
        )
    }

    pub(in crate::engine) fn hook_rule_observation(
        &self,
        sequence: u64,
        deadline_ms: u64,
        query_memory: &SharedMemoryBudget,
    ) -> Result<EncryptedHookRuleCommitReceipt> {
        self.common_ready_head()?;
        let record = encrypted_commit_receipt::load_integration_record(
            self.replayed.storage.as_ref(),
            &self.replayed.state,
            sequence,
            Deadline::after(Duration::from_millis(deadline_ms)),
        )?;
        let IntegrationOperation::PublishHookRule { change } = &record.operation else {
            return Err(Error::InvalidInput(
                "encrypted replica Hook observation references another operation".into(),
            ));
        };
        let rule: Rule = serde_json::from_str(&change.document).map_err(|_| Error::Corruption {
            offset: 0,
            reason: "encrypted replica Hook observation document is invalid".into(),
        })?;
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        let request_digest = record
            .request_digest
            .clone()
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "encrypted replica Hook observation lacks request identity".into(),
            })?;
        let response = self
            .replayed
            .state
            .resource
            .integration_idempotency
            .get(&(tenant.clone(), idempotency_key.clone()))
            .cloned()
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "encrypted replica Hook observation lacks replay response".into(),
            })?;
        let stage: Stage = change.stage;
        let current_stamp = self.replayed.state.hooks.stamp(&tenant, stage);
        encrypted_commit_receipt::hook_rule_receipt(
            record,
            response,
            &tenant,
            &idempotency_key,
            &request_digest,
            stage,
            rule.generation,
            current_stamp,
            query_memory,
        )
    }

    pub(in crate::engine) fn resource_observation(
        &self,
        sequence: u64,
        deadline_ms: u64,
        query_memory: &SharedMemoryBudget,
    ) -> Result<EncryptedResourceCommitReceipt> {
        self.common_ready_head()?;
        let record = encrypted_commit_receipt::load_integration_record(
            self.replayed.storage.as_ref(),
            &self.replayed.state,
            sequence,
            Deadline::after(Duration::from_millis(deadline_ms)),
        )?;
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        let request_digest = record
            .request_digest
            .clone()
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "encrypted replica Resource observation lacks request identity".into(),
            })?;
        let response = self
            .replayed
            .state
            .resource
            .integration_idempotency
            .get(&(tenant.clone(), idempotency_key.clone()))
            .cloned()
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "encrypted replica Resource observation lacks replay response".into(),
            })?;
        encrypted_commit_receipt::resource_receipt(
            record,
            response,
            &tenant,
            &idempotency_key,
            &request_digest,
            query_memory,
        )
    }
}
