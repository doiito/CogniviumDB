//! Test-only owner tokens; real physical stores/registries remain owned.
use super::*;
use crate::engine::encrypted_index_commit::PreparedIndexPublicationCommit;

pub(in crate::engine) enum OriginalPublicationOwner {
    Store(Arc<EncryptedLocalArtifactStore>),
    Registry(Arc<IndexRegistry>),
}

impl EncryptedDatabaseRuntime {
    pub(super) fn test_replay_original_publication_ticket<'a>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        original: PreparedIndexPublicationCommit,
        publication: &mut PlannedPublication<'_>,
    ) -> Result<ManagedWriteResponse> {
        let original = original.detach_storage(&inner.replayed.storage)?;
        let (competing, metadata, original_trace) =
            inner.coordinator.test_prepare_competing_publication(
                &*inner.replayed.wal.access()?,
                &inner.replayed.storage,
                &inner.replayed.state,
                publication,
                &original,
            )?;
        let (mut inner, competing) = match self.resume_index_plan(inner, competing)? {
            ControlFlow::Continue(resumed) => resumed,
            ControlFlow::Break(_) => {
                return Err(Error::Conflict("competing probe must commit fresh".into()));
            }
        };
        let Inner {
            coordinator,
            replayed,
            active,
            ..
        } = &mut *inner;
        let reference = coordinator.test_commit_competing_publication_admission(
            &mut *replayed.wal.access()?,
            &replayed.storage,
            &mut replayed.state,
            active,
            competing,
        )?;
        assert!(!reference.idempotent_replay);
        assert_ne!(reference.trace_id, original_trace);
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
        let response = coordinator.commit_index_publication_ticket(
            &mut *replayed.wal.access()?,
            &replayed.storage,
            &mut replayed.state,
            active,
            &memory,
            publication,
            original,
            PublicationFault::None,
        )?;
        assert!(response.idempotent_replay);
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
        drop(pressure);
        drop(reference);
        drop(original_trace);
        drop(metadata);
        Ok(response)
    }

    pub(in crate::engine) fn test_swap_publication_owner_from(
        &self,
        other: &Self,
        registry: bool,
    ) -> Result<OriginalPublicationOwner> {
        if std::ptr::eq(self, other) {
            return Err(Error::InvalidInput(
                "owner probe requires a distinct runtime".into(),
            ));
        }
        let replacement = {
            let inner = other.lock()?;
            if registry {
                OriginalPublicationOwner::Registry(inner.active.registry().clone())
            } else {
                OriginalPublicationOwner::Store(inner.replayed.artifact_store.clone())
            }
        };
        self.exchange_publication_owner_for_test(replacement)
    }

    pub(in crate::engine) fn test_restore_publication_owner(
        &self,
        original: OriginalPublicationOwner,
    ) -> Result<()> {
        self.exchange_publication_owner_for_test(original)
            .map(|_| ())
    }

    fn exchange_publication_owner_for_test(
        &self,
        replacement: OriginalPublicationOwner,
    ) -> Result<OriginalPublicationOwner> {
        let mut inner = self.lock()?;
        Ok(match replacement {
            OriginalPublicationOwner::Store(store) => OriginalPublicationOwner::Store(
                std::mem::replace(&mut inner.replayed.artifact_store, store),
            ),
            OriginalPublicationOwner::Registry(registry) => OriginalPublicationOwner::Registry(
                inner.active.exchange_registry_owner_for_test(registry),
            ),
        })
    }
}
