//! Tests exercise real coordinator admission, not a standalone replacement pool.
use super::*;

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn evidence_state_debug_bytes_for_test(&self) -> Result<usize> {
        Ok(
            crate::engine::encrypted_database::observation_state_tests::debug_bytes(
                &self.lock()?.replayed.state.knowledge.evidence,
            ),
        )
    }

    pub(in crate::engine) fn test_evidence_pre_wal_refusal(
        &self,
        parent: &SharedMemoryBudget,
    ) -> Result<()> {
        let inner = self.lock()?;
        require_commit_owners(&inner)?;
        inner.coordinator.require_healthy()?;
        let owned = knowledge::prepare_owned_knowledge_ingest(
            &inner.replayed.config,
            &inner.replayed.storage,
            &inner.replayed.state,
            &inner.transaction_memory,
            "tenant-a",
            "same-evidence",
            crate::engine::tests::input(),
        )?;
        let (record, duplicate_owner) = owned.duplicate_record(&inner.transaction_memory)?;
        let before = parent.usage().used;
        let observation = inner
            .replayed
            .state
            .knowledge
            .observations
            .prepare(0, &record, None)?;
        let evidence = inner
            .replayed
            .state
            .knowledge
            .evidence
            .prepare(0, &record, None)?
            .unwrap();
        let fee = parent.usage().used - before;
        drop((observation, evidence, record, duplicate_owner));
        let competition = parent.reserve(parent.available_bytes() - fee + 1).unwrap();
        let outcome = inner.coordinator.prepare_knowledge_commit(
            &*inner.replayed.wal.access()?,
            &inner.replayed.storage,
            &inner.replayed.state,
            &inner.transaction_memory,
            owned,
        );
        assert!(
            matches!(outcome, Err(Error::Backpressure { ref code, .. }) if code == "EVIDENCE_DIRECTORY_MEMORY")
        );
        assert_eq!(inner.replayed.state.commit_seq, 0);
        assert_eq!(inner.replayed.wal.access()?.head(), 0);
        assert_eq!(inner.replayed.storage.head().map_err(storage_error)?.0, 0);
        assert!(inner.replayed.state.knowledge.evidence.is_empty());
        assert!(inner.replayed.state.knowledge.idempotency.is_empty());
        assert!(!inner.coordinator.is_fenced());
        drop(competition);
        Ok(())
    }
}
