//! Controlled metadata ownership faults while the original WAL work is paused.
use super::*;
use cognivium_index_catalog::{IndexCatalog, IndexGenerationArtifactRebinding};

pub(in crate::engine) struct ReclamationCatalogOwner {
    original: Arc<IndexCatalog>,
    _fixture_memory: MemoryReservation,
}

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn test_swap_reclamation_catalog_from(
        &self,
        other: &Self,
    ) -> Result<ReclamationCatalogOwner> {
        use crate::engine::indexes::generation_metadata::record_clone_bytes;
        assert!(!std::ptr::eq(self, other));
        let memory = self.lock()?.transaction_memory.clone();
        let mut metadata = memory.reserve(4096).map_err(index_error)?;
        let id = IndexId::parse("claim-fulltext").map_err(index_error)?;
        let foreign_binding = {
            let foreign = other.lock()?;
            foreign
                .replayed
                .state
                .catalog
                .index_catalog
                .visit_generation(&id, Generation(2), |record| {
                    Ok::<_, Error>(
                        record
                            .artifact
                            .as_ref()
                            .and_then(|a| a.encryption.as_deref())
                            .cloned(),
                    )
                })
                .map_err(index_error)?
                .transpose()?
                .flatten()
                .ok_or(Error::NotFound)?
        };
        let mut foreign_binding = Some(foreign_binding);
        let mut inner = self.lock()?;
        assert!(memory.shares_account(&inner.transaction_memory));
        let catalog = &inner.replayed.state.catalog.index_catalog;
        let replacement = Arc::new(IndexCatalog::default());
        // Reproduce exactly two actual generation lifecycles. Every bounded
        // fixture copy, including descriptor/config heap, is paid in advance;
        // production selection still copies only its narrow physical metadata.
        for generation in [Generation(2), Generation(3)] {
            catalog
                .visit_generation(&id, generation, |record| -> Result<()> {
                    metadata
                        .grow(record_clone_bytes(record)?)
                        .map_err(index_error)?;
                    let mut ready = record.clone();
                    let activated_at = record.activated_at.ok_or(Error::NotFound)?;
                    ready.state = LifecycleState::Ready;
                    ready.activated_at = None;
                    ready.retired_at = None;
                    ready.reclaimed_at = None;
                    ready.failure_code = None;
                    if generation == Generation(2) {
                        let artifact = ready.artifact.as_mut().ok_or(Error::NotFound)?;
                        let binding = foreign_binding.take().expect("one actual foreign binding");
                        assert_ne!(artifact.encryption.as_deref(), Some(&binding));
                        artifact.encryption = Some(Box::new(binding));
                    }
                    replacement.publish_ready(ready).map_err(index_error)?;
                    replacement
                        .activate(
                            &id,
                            generation,
                            (generation == Generation(3)).then_some(Generation(2)),
                            activated_at,
                        )
                        .map_err(index_error)?;
                    Ok(())
                })
                .map_err(index_error)?
                .ok_or(Error::NotFound)??;
        }
        assert_eq!(
            catalog.maintenance_epoch().map_err(index_error)?,
            replacement.maintenance_epoch().map_err(index_error)?
        );
        for generation in [Generation(2), Generation(3)] {
            let same_except_encryption = catalog
                .visit_generation(&id, generation, |record| -> Result<bool> {
                    replacement
                        .visit_generation(&id, generation, |other| {
                            let a = record.artifact.as_ref().expect("actual artifact");
                            let b = other.artifact.as_ref().expect("replacement artifact");
                            assert_eq!(a.manifest_digest, b.manifest_digest);
                            assert_eq!(a.watermark, b.watermark);
                            assert_eq!(a.total_bytes, b.total_bytes);
                            assert_eq!(a.verification, b.verification);
                            assert_eq!(a.encryption == b.encryption, generation == Generation(3));
                            Ok::<_, Error>(
                                record.descriptor == other.descriptor
                                    && record.provider_config == other.provider_config
                                    && record.state == other.state
                                    && record.target_seq == other.target_seq
                                    && record.watermark == other.watermark
                                    && record.activated_at == other.activated_at
                                    && record.retired_at == other.retired_at
                                    && record.reclaimed_at == other.reclaimed_at
                                    && record.failure_code == other.failure_code,
                            )
                        })
                        .map_err(index_error)?
                        .ok_or(Error::NotFound)?
                })
                .map_err(index_error)?
                .ok_or(Error::NotFound)??;
            assert!(
                same_except_encryption,
                "only the retired encrypted binding may differ"
            );
        }
        let original =
            std::mem::replace(&mut inner.replayed.state.catalog.index_catalog, replacement);
        Ok(ReclamationCatalogOwner {
            original,
            _fixture_memory: metadata,
        })
    }

    pub(in crate::engine) fn test_restore_reclamation_catalog(
        &self,
        owner: ReclamationCatalogOwner,
    ) -> Result<()> {
        let replaced = {
            let mut inner = self.lock()?;
            std::mem::replace(
                &mut inner.replayed.state.catalog.index_catalog,
                owner.original,
            )
        };
        drop(replaced);
        drop(owner._fixture_memory);
        Ok(())
    }

    pub(in crate::engine) fn test_advance_reclamation_epoch_with_restored_records(
        &self,
    ) -> Result<()> {
        let memory = self.lock()?.transaction_memory.clone();
        let _metadata = memory.reserve(8192).map_err(index_error)?;
        let id = IndexId::parse("claim-fulltext").map_err(index_error)?;
        let inner = self.lock()?;
        assert!(memory.shares_account(&inner.transaction_memory));
        let catalog = &inner.replayed.state.catalog.index_catalog;
        let before = catalog.maintenance_epoch().map_err(index_error)?;
        let temporary = catalog
            .visit_generation(&id, Generation(2), |record| {
                Ok::<_, Error>(
                    record
                        .artifact
                        .as_ref()
                        .and_then(|a| a.encryption.as_deref())
                        .cloned(),
                )
            })
            .map_err(index_error)?
            .transpose()?
            .flatten()
            .ok_or(Error::NotFound)?;
        let mut request = catalog
            .visit_generation(&id, Generation(3), |record| {
                assert_eq!(record.state, LifecycleState::Active);
                let artifact = record.artifact.as_ref().expect("actual active artifact");
                Ok::<_, Error>(IndexGenerationArtifactRebinding {
                    index_id: id.clone(),
                    generation: Generation(3),
                    logical_manifest_digest: artifact.manifest_digest.clone(),
                    expected_encryption: artifact
                        .encryption
                        .as_deref()
                        .expect("active encryption")
                        .clone(),
                    replacement_encryption: temporary,
                    commit_seq: CommitSeq(inner.replayed.state.commit_seq),
                })
            })
            .map_err(index_error)?
            .ok_or(Error::NotFound)??;
        assert_ne!(request.expected_encryption, request.replacement_encryption);
        // Two real CAS operations restore the exact active binding. Only the
        // maintenance epoch advances; no fake no-op or physical write is used.
        catalog.rebind_artifact(&request).map_err(index_error)?;
        std::mem::swap(
            &mut request.expected_encryption,
            &mut request.replacement_encryption,
        );
        catalog.rebind_artifact(&request).map_err(index_error)?;
        let after = catalog.maintenance_epoch().map_err(index_error)?;
        assert_ne!(before, after);
        assert!(
            catalog
                .visit_generation(&id, Generation(3), |record| {
                    Ok::<_, Error>(
                        record
                            .artifact
                            .as_ref()
                            .and_then(|a| a.encryption.as_deref())
                            == Some(&request.replacement_encryption),
                    )
                })
                .map_err(index_error)?
                .ok_or(Error::NotFound)??
        );
        eprintln!(
            "reclaim epoch-only metadata before={before:?} after={after:?}; actual active binding restored"
        );
        Ok(())
    }
}
