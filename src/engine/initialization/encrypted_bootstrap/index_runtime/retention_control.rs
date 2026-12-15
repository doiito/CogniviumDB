//! Native registration uses the existing typed pressure/WAL/final-apply boundary.
use super::*;
use crate::engine::encrypted_index_commit::{CommitFault, RetentionRegistrationPlanning};
use crate::engine::retention_control::{RetentionManageScope, write};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_retention_api::RetentionWatermark;
use cognivium_retention_catalog::RetentionGenerationRecord;
use cognivium_retention_control_api::{RetentionLifecycleState, RetentionRegisterRequest};
use cognivium_retention_runtime::RetentionBindRequest;
use cognivium_types::ProviderId;

#[cfg(test)]
pub(in crate::engine) mod test_support;

impl EncryptedDatabaseRuntime {
    #[cfg(test)]
    pub(in crate::engine) fn test_retention_engine_available(&self) -> bool {
        self.inner.try_lock().is_ok()
    }

    pub(in crate::engine) fn register_retention_generation_control(
        &self,
        key: &str,
        request: &RetentionRegisterRequest,
        scope: &RetentionManageScope,
        deadline: Deadline,
        authorization: Option<&dyn crate::QueryIdentityVerifier>,
    ) -> Result<ManagedWriteResponse> {
        let (parent, config) = {
            let inner = self.root_upgrade_guard()?;
            require_commit_owners(&inner)?;
            (
                inner.replayed.backup_catalog_memory.clone(),
                inner.replayed.config.retention_runtime,
            )
        };
        let codecs = PageCodecRuntime::with_builtins(parent.clone())
            .map_err(retention_runtime::runtime_error)?;
        let registry = retention_runtime::with_paged_defaults(config, parent, codecs, None)?;
        let provider = ProviderId::parse(&request.provider).map_err(write::invalid)?;
        let options = registry
            .factory_registry()
            .canonicalize_options(&provider, request.options.get().as_bytes(), deadline)
            .map_err(write::invalid)?;
        let digest = write::digest(
            scope,
            b"register",
            &[request.provider.as_bytes(), options.as_bytes()],
            request.deadline_ms,
        );
        let inner = self.lock_business_admission(Some(deadline))?;
        if let Some(response) =
            inner
                .coordinator
                .replay_for_request(&inner.replayed.state, "system", key, &digest)?
        {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let head = common_ready_head_locked(&inner)?;
        if head == 0 {
            return Err(Error::CodedConflict {
                code: "RETENTION_SOURCE_NOT_READY".into(),
                message: "retention registration requires a nonzero durable authority head".into(),
            });
        }
        let id = inner
            .replayed
            .state
            .catalog
            .retention_catalog
            .next_generation()
            .map_err(write::invalid)?;
        let memory = inner.transaction_memory.clone();
        let planning = RetentionRegistrationPlanning::reserve(&memory, key, scope.subject())?;
        let bound = registry
            .factory_registry()
            .bind_configuration(RetentionBindRequest {
                provider: &provider,
                generation: id,
                base_seq: CommitSeq(head),
                options: options.as_bytes(),
                delta: config.delta(),
                deadline,
            })
            .map_err(write::invalid)?;
        let generation = RetentionGenerationRecord {
            descriptor: bound.descriptor().clone(),
            provider_config: bound.provider_config().to_vec(),
            state: RetentionLifecycleState::Building,
            target_seq: CommitSeq(head),
            watermark: RetentionWatermark {
                base_seq: CommitSeq(0),
                delta_seq: CommitSeq(0),
            },
            artifact: None,
            activated_at: None,
            retired_at: None,
            reclaimed_at: None,
            failure_code: None,
        };
        let seq = head
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        let timestamp = now_millis();
        let object = write::aggregate(id.0);
        let record = IntegrationRecord {
            decoded_memory: None,
            format_version: 1,
            commit_seq: seq,
            committed_at: timestamp,
            tenant_id: "system".into(),
            idempotency_key: key.into(),
            request_digest: Some(digest),
            hook_stamp: None,
            operation: IntegrationOperation::RegisterRetentionGeneration { generation },
            audit: crate::model::AuditEvent {
                id: crate::engine::resource_id("system", "audit"),
                tenant_id: "system".into(),
                action: "retention.generation.register".into(),
                subject: scope.subject().into(),
                object_ids: vec![object.clone()],
                outcome: "committed".into(),
                timestamp,
                commit_seq: seq,
                hook: None,
            },
            outbox: Some(OutboxEvent {
                id: crate::engine::resource_id("system", "outbox"),
                tenant_id: "system".into(),
                event_type: "retention.generation.registered".into(),
                aggregate_id: object,
                commit_seq: seq,
                created_at: timestamp,
                hook: None,
            }),
        };
        let prepared = inner.coordinator.prepare_retention_registration(
            &*inner.replayed.wal.access()?,
            &inner.replayed.storage,
            &inner.replayed.state,
            &memory,
            record,
            planning,
            deadline,
        )?;
        let (inner, prepared) = self.resume_owned_plan(inner, prepared, &memory)?;
        inner.coordinator.validate_retention_registration(
            &inner.replayed.state,
            &memory,
            &prepared,
        )?;
        let (inner, prepared, mut task) = self.persist_owned_wal_checked(
            inner,
            prepared,
            &memory,
            || authorization.map_or(Ok(()), |a| a.verify(deadline)),
            |prepared, wal| prepared.persist_original_wal(wal),
        )?;
        #[cfg(test)]
        test_support::durable(prepared.original_deadline());
        #[cfg(test)]
        self.test_retention_after_durable(prepared.original_deadline());
        self.finish_storage_commit(inner, move |inner| {
            let Inner {
                active,
                coordinator,
                replayed,
                ..
            } = inner;
            let result = task.complete(&replayed.wal, |wal| {
                coordinator.commit_retention_registration(
                    wal,
                    &replayed.storage,
                    &mut replayed.state,
                    active,
                    prepared,
                    CommitFault::None,
                )
            });
            drop(task);
            result
        })
    }
}
