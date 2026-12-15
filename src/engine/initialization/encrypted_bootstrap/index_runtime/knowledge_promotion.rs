//! Governed knowledge promotion inside the encrypted transaction boundary.

use std::time::Duration;

use cognivium_common::Deadline;

use super::{EncryptedDatabaseRuntime, require_commit_owners};
use crate::engine::encrypted_index_commit::CommitFault;
use crate::engine::{Result, knowledge, now_millis};
use crate::model::{IngestResponse, PromotionRequest};

impl EncryptedDatabaseRuntime {
    #[cfg(test)]
    pub(in crate::engine) fn observation_state_debug_bytes_for_test(&self) -> Result<usize> {
        let inner = self.lock()?;
        Ok(
            crate::engine::encrypted_database::observation_state_tests::debug_bytes(
                &inner.replayed.state.knowledge.observations,
            ),
        )
    }

    #[cfg(test)]
    pub(in crate::engine) fn evict_observation_copy_for_test(
        &self,
        tenant: &str,
        observation_id: &str,
    ) -> Result<()> {
        let mut inner = self.lock()?;
        let observations = &mut inner.replayed.state.knowledge.observations;
        if observations
            .get(observation_id)
            .is_none_or(|observation| observation.tenant_id != tenant)
        {
            return Err(crate::Error::NotFound);
        }
        observations.remove(observation_id);
        Ok(())
    }

    pub(in crate::engine) fn promote(
        &self,
        tenant: &str,
        observation_id: &str,
        idempotency_key: &str,
        request: &PromotionRequest,
    ) -> Result<IngestResponse> {
        knowledge::validate_promotion_request(tenant, idempotency_key, request)?;
        let deadline = Deadline::after(Duration::from_secs(30));
        let inner = self.lock()?;
        inner.coordinator.require_healthy()?;
        if let Some(response) =
            knowledge::replay_knowledge_ingest(&inner.replayed.state, tenant, idempotency_key)?
        {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let original_memory = inner.transaction_memory.clone();
        let now = now_millis();
        let owned = knowledge::prepare_owned_knowledge_promotion(
            &inner.replayed.storage,
            &inner.replayed.state,
            &original_memory,
            knowledge::KnowledgePromotionInput {
                tenant,
                observation_id,
                idempotency_key,
                request,
                deadline,
                committed_at: now,
            },
        )?;
        self.commit_knowledge_plan(inner, owned, original_memory, CommitFault::None)
    }
}
