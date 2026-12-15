//! Preserve the actual old ticket and physical guard through a real competitor.
use super::*;
use crate::engine::encrypted_index_commit::PreparedIndexRebindingCommit;

impl EncryptedDatabaseRuntime {
    pub(super) fn test_replay_original_rebinding_ticket<'a>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        original: PreparedIndexRebindingCommit<Arc<CapturedGeneration>>,
        publication: &mut Option<PreparedEncryptedArtifactReencryption<'_>>,
    ) -> Result<CommittedRebinding> {
        assert!(original.original_deadline().is_none());
        let original = original.detach_storage(&inner.replayed.storage)?;
        let (competing, metadata, original_trace) =
            inner.coordinator.test_prepare_competing_rebinding(
                &*inner.replayed.wal.access()?,
                &inner.replayed.storage,
                &inner.replayed.state,
                &inner.active,
                publication.as_ref().expect("original physical guard"),
                &original,
            )?;
        let (mut inner, competing) = match self.resume_index_plan(inner, competing)? {
            ControlFlow::Continue(resumed) => resumed,
            ControlFlow::Break(_) => {
                return Err(Error::Conflict("competing rebind must commit fresh".into()));
            }
        };
        let Inner {
            coordinator,
            replayed,
            active,
            ..
        } = &mut *inner;
        let (reference, replaced) = coordinator.test_commit_competing_rebinding_admission(
            &mut *replayed.wal.access()?,
            &replayed.storage,
            &mut replayed.state,
            active,
            competing,
        )?;
        assert!(!reference.idempotent_replay);
        assert_ne!(reference.trace_id, original_trace);
        assert!(
            publication.is_some(),
            "retain real guard until cached ownership resolution"
        );
        let memory = inner.transaction_memory.clone();
        let usage = memory.usage();
        let pressure = memory
            .reserve(usage.limit - usage.used)
            .map_err(index_error)?;
        assert_eq!(memory.usage().used, usage.limit);
        let Inner {
            coordinator,
            replayed,
            active,
            ..
        } = &mut *inner;
        let (response, replay_replaced) = coordinator.commit_index_rebinding_ticket(
            &mut *replayed.wal.access()?,
            &replayed.storage,
            &mut replayed.state,
            active,
            &memory,
            publication,
            original,
            RebindingFault::None,
        )?;
        assert!(response.idempotent_replay);
        assert_eq!(replay_replaced, replaced);
        assert_eq!(
            (
                &response.id,
                response.version,
                response.commit_seq,
                &response.trace_id
            ),
            (
                &reference.id,
                reference.version,
                reference.commit_seq,
                &reference.trace_id
            )
        );
        assert!(
            publication.is_none(),
            "Catalog-owned replacement must not be quarantined"
        );
        drop(pressure);
        drop(reference);
        drop(original_trace);
        drop(metadata);
        committed(&mut inner, response, replay_replaced)
    }
}
