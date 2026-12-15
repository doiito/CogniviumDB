//! Private immutable-bootstrap restore through the same runtime lease protocol.
use super::*;
use cognivium_index_artifact_local::EncryptedLocalArtifactStore;

impl ActiveRetentionRuntime {
    /// Caller owns an unpublished immutable State and its original root lock;
    /// no Engine/Catalog guard crosses provider or key callbacks.
    pub(in crate::engine) fn restore_encrypted_active(
        &self,
        catalog: &RetentionCatalog,
        durable_head: CommitSeq,
        store: &EncryptedLocalArtifactStore,
        repository: &dyn AuthorityRepository,
    ) -> Result<Option<Arc<dyn RetentionMutableProvider>>> {
        let deadline = Deadline::after(self.config.timeout());
        let record = catalog
            .capture_active(self.registry.memory(), deadline)
            .map_err(runtime_error)?;
        self.restore_active_with(
            record.as_deref(),
            durable_head,
            |record, head| {
                super::super::open::open_encrypted_active_candidate(
                    record,
                    head,
                    store,
                    repository,
                    &self.registry,
                    self.config,
                    deadline,
                )
            },
            |candidate| {
                catalog
                    .matches_active(&candidate.catalog_record)
                    .map_err(runtime_error)
            },
        )
    }
}
