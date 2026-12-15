//! Online authority builds retain their original source account and receipt.
use super::*;
use crate::engine::encrypted_index_commit::PublicationFault;
use crate::engine::indexes::encrypted_build::{
    plan_encrypted_external_generation, prepare_encrypted_external_generation,
};
mod publication;

enum SourceRequest<'a> {
    Compatibility,
    Online {
        memory: &'a SharedMemoryBudget,
        maximum_work: usize,
        maximum_bytes: u64,
        deadline: Deadline,
    },
}

impl EncryptedDatabaseRuntime {
    /// Public-profile build: only planning and durable publication acquire the
    /// transaction mutex. Provider profiling, source scans and encrypted
    /// artifact construction run under an independent build serializer.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn build_index_generation_online(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &IndexBuildRequest,
        source_memory: &SharedMemoryBudget,
        maximum_source_work: usize,
        maximum_source_bytes: u64,
        deadline: Deadline,
    ) -> Result<ManagedWriteResponse> {
        validate_index_admin(tenant, idempotency_key)?;
        if maximum_source_work == 0 || maximum_source_bytes == 0 {
            return Err(Error::InvalidInput(
                "encrypted index source limits must be positive".into(),
            ));
        }
        self.build_index_generation_from_authority(
            tenant,
            idempotency_key,
            request,
            SourceRequest::Online {
                memory: source_memory,
                maximum_work: maximum_source_work,
                maximum_bytes: maximum_source_bytes,
                deadline,
            },
            PublicationFault::None,
        )
    }

    pub(super) fn build_index_generation_compatibility(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &IndexBuildRequest,
    ) -> Result<ManagedWriteResponse> {
        self.build_index_generation_from_authority(
            tenant,
            idempotency_key,
            request,
            SourceRequest::Compatibility,
            PublicationFault::None,
        )
    }

    fn build_index_generation_from_authority(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &IndexBuildRequest,
        source_request: SourceRequest<'_>,
        fault: PublicationFault,
    ) -> Result<ManagedWriteResponse> {
        validate_index_admin(tenant, idempotency_key)?;
        let request_digest = index_request_digest(b"build", &request.index_id, request)?;
        let _build = self.lock_index_build()?;
        let (spec, authority, artifact_store, registry, index_memory, source_memory) = {
            let inner = self.lock()?;
            if let Some(response) = inner.coordinator.replay_for_request(
                &inner.replayed.state,
                tenant,
                idempotency_key,
                &request_digest,
            )? {
                return Ok(response);
            }
            require_commit_owners(&inner)?;
            let head = common_ready_head_locked(&inner)?;
            let spec = plan_encrypted_external_generation(
                &inner.replayed.state,
                inner.active.registry(),
                tenant,
                idempotency_key,
                request,
                &inner.transaction_memory,
            )?;
            if spec.source_head() != CommitSeq(head) {
                return Err(Error::Conflict(
                    "encrypted index plan differs from the durable head".into(),
                ));
            }
            let authority = crate::engine::authority::AuthorityRepository::capture_authority(
                inner.replayed.storage.as_ref(),
                head,
                head,
            )?;
            (
                spec,
                Arc::<dyn crate::engine::authority::AuthorityReadSnapshot>::from(authority),
                inner.replayed.artifact_store.clone(),
                inner.active.registry().clone(),
                inner.index_memory.clone(),
                match &source_request {
                    SourceRequest::Compatibility => {
                        inner.index_memory.source_memory_budget().clone()
                    }
                    SourceRequest::Online { memory, .. } => (*memory).clone(),
                },
            )
        };
        let options = match source_request {
            SourceRequest::Compatibility => None,
            SourceRequest::Online {
                maximum_work,
                maximum_bytes,
                deadline,
                ..
            } => {
                deadline.check().map_err(|_| Error::DeadlineExceeded)?;
                let work = SharedResourceBudget::new(
                    ResourceBudget::new(maximum_work, maximum_bytes, deadline),
                    &source_memory,
                )
                .map_err(retrieval_resource_error)?;
                Some(cognivium_storage_api::TypeScanOptions { deadline, work })
            }
        };
        let profiler = spec.profiler(&registry)?;
        let create_source = |profiler| match options {
            Some(options) => AuthorityExternalDeltaSource::new(
                authority,
                spec.index_id(),
                profiler,
                spec.source_head(),
                options.work,
                source_memory,
                options.deadline,
            ),
            None => AuthorityExternalDeltaSource::new_compatibility(
                authority,
                spec.index_id(),
                profiler,
                spec.source_head(),
                source_memory,
            ),
        };
        let mut source = match profiler {
            Some(profiler) => {
                let estimate = profiler.memory_bound().map_err(index_error)?;
                index_memory
                    .profile_external_source(estimate, || create_source(Some(profiler)))
                    .map_err(index_error)?
            }
            None => create_source(None).map_err(index_error)?,
        };
        let prepared = prepare_encrypted_external_generation(
            artifact_store.as_ref(),
            &registry,
            &index_memory,
            spec,
            &mut source,
        )?;
        drop(source);
        let ready = prepared.into_ready()?;
        self.publish_built_generation(
            tenant,
            idempotency_key,
            &request_digest,
            ready,
            &artifact_store,
            &registry,
            &index_memory,
            fault,
        )
    }

    #[cfg(test)]
    pub(in crate::engine) fn test_build_publication_commit(
        &self,
        key: &str,
        request: &IndexBuildRequest,
        fault: PublicationFault,
    ) -> Result<ManagedWriteResponse> {
        self.build_index_generation_from_authority(
            "system",
            key,
            request,
            SourceRequest::Compatibility,
            fault,
        )
    }

    #[cfg(test)]
    pub(in crate::engine) fn test_index_source_account(&self) -> Result<SharedMemoryBudget> {
        Ok(self.lock()?.index_memory.source_memory_budget().clone())
    }
}
