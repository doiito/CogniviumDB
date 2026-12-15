//! Planned, prepared and durably committed encrypted External generations.
//!
//! The split API lets both encrypted Runtime entries release their transaction
//! mutex during authority scans and artifact construction. The borrowed-State
//! free helper preserves direct private callers without owning their locks.

use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use std::sync::Arc;

mod planning;
mod publication;
use super::generation_metadata::{add, allocation, descriptor_heap_bytes, digest, mul};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactOpenMode, ExternalBuildProfiler, IndexBuildMode,
    IndexDeltaSource, IndexDescriptor, IndexRegistry, descriptor_digest,
};
use cognivium_index_artifact_local::{
    EncryptedLocalArtifactStore, PreparedEncryptedArtifactPublication,
};
use cognivium_index_catalog::{
    GenerationArtifact, GenerationArtifactEncryption, GenerationRecord, LifecycleState,
};
use cognivium_index_runtime::{ExternalBuildPublication, IndexMemoryRuntime};
#[cfg(test)]
use cognivium_resource_api::ManagedWriteResponse;
#[cfg(test)]
use cognivium_storage_local::LocalStorage;
use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId};
#[cfg(test)]
use cognivium_wal::EncryptedWalRuntime;
#[cfg(test)]
pub(in crate::engine) use publication::competing_publication_record_for_test;
pub(in crate::engine) use publication::{PlannedPublication, PublicationPlanning};

#[cfg(test)]
use super::EngineExternalDeltaSource;
use super::{
    graph_analytics, index_domain, index_error, next_sequence, prepare_index_catalog_transition,
    validate_index_admin,
};
#[cfg(test)]
use crate::engine::encrypted_index_commit::EncryptedCommitCoordinator;
use crate::engine::{Error, Result, State};
use crate::model::{
    AuditEvent, DurableRecord, IndexBuildRequest, IntegrationOperation, IntegrationRecord,
    OutboxEvent,
};

/// Encrypted manifest seeds require non-zero schema and policy epochs. The
/// encrypted profile currently has one immutable format/policy epoch. A future
/// mutable schema/policy owner must supply authenticated values here.
const PRIVATE_SCHEMA_EPOCH: Generation = Generation(1);
const PRIVATE_POLICY_EPOCH: Generation = Generation(1);

pub(in crate::engine) struct EncryptedExternalBuildSpec {
    request_digest: String,
    descriptor: IndexDescriptor,
    provider_config: Vec<u8>,
    source_head: CommitSeq,
    memory: SharedMemoryBudget,
    _planning: MemoryReservation,
}

impl EncryptedExternalBuildSpec {
    pub(in crate::engine) fn index_id(&self) -> &IndexId {
        &self.descriptor.id
    }

    pub(in crate::engine) fn source_head(&self) -> CommitSeq {
        self.source_head
    }

    pub(in crate::engine) fn profiler(
        &self,
        registry: &IndexRegistry,
    ) -> Result<Option<Box<dyn ExternalBuildProfiler>>> {
        registry
            .provider(&self.descriptor.provider)
            .map_err(index_error)?
            .create_external_profiler(&self.descriptor, &self.provider_config)
            .map_err(index_error)
    }
}

pub(in crate::engine) struct PreparedEncryptedExternalGeneration<'a> {
    spec: EncryptedExternalBuildSpec,
    publication: PreparedEncryptedArtifactPublication<'a>,
    output: cognivium_index_api::ExternalIndexBuildOutput,
}

pub(in crate::engine) fn plan_encrypted_external_generation(
    state: &State,
    registry: &IndexRegistry,
    tenant: &str,
    idempotency_key: &str,
    request: &IndexBuildRequest,
    memory: &SharedMemoryBudget,
) -> Result<EncryptedExternalBuildSpec> {
    validate_index_admin(tenant, idempotency_key)?;
    let mut planning = planning::reserve(memory, request)?;
    let request_digest = super::index_request_digest(b"build", &request.index_id, request)?;
    let index_id = IndexId::parse(&request.index_id).map_err(index_error)?;
    if index_id.as_str() == "claim-sparse" {
        return Err(Error::InvalidInput(
            "encrypted online claim-sparse build requires its dedicated model owner".into(),
        ));
    }
    let provider_id = ProviderId::parse(&request.provider).map_err(index_error)?;
    let domain = index_domain(&index_id, &provider_id)?;
    let provider = registry.provider(&provider_id).map_err(index_error)?;
    if provider.build_mode() != IndexBuildMode::External
        || provider.artifact_open_mode() != ArtifactOpenMode::VerifiedRange
    {
        return Err(Error::InvalidInput(
            "encrypted online build requires an External VerifiedRange provider".into(),
        ));
    }

    let mut config_value = request.config.clone();
    if index_id.as_str() == "claim-graph-analytics" {
        let source_id = IndexId::parse("claim-graph").map_err(index_error)?;
        let source_generation = state
            .catalog
            .index_catalog
            .visit_active_generation(&source_id, |source| {
                Ok::<_, Error>(source.descriptor.generation.0)
            })
            .map_err(index_error)?
            .transpose()?
            .ok_or_else(|| {
                Error::Conflict(
                    "graph analytics build requires an active claim-graph generation".into(),
                )
            })?;
        graph_analytics::bind_source_generation(
            &mut config_value,
            &provider_id,
            source_generation,
        )?;
    }
    let provider_config = serde_json::to_vec(&config_value)?;
    let config_digest = provider.validate(&provider_config).map_err(index_error)?;
    let generation = state
        .catalog
        .index_catalog
        .next_generation(&index_id)
        .map_err(index_error)?;
    let format = provider.preferred_format();
    let descriptor = IndexDescriptor {
        id: index_id,
        provider: provider_id,
        domain,
        capabilities: provider
            .capabilities_for_format(format)
            .map_err(index_error)?,
        format,
        generation,
        config_digest,
    };
    // Admit actual descriptor copies made by the external provider/publisher.
    planning
        .grow(mul(descriptor_heap_bytes(&descriptor)?, 3)?)
        .map_err(index_error)?;
    Ok(EncryptedExternalBuildSpec {
        request_digest,
        descriptor,
        provider_config,
        source_head: CommitSeq(state.commit_seq),
        memory: memory.clone(),
        _planning: planning,
    })
}

pub(in crate::engine) fn prepare_encrypted_external_generation<'a>(
    artifact_store: &'a EncryptedLocalArtifactStore,
    registry: &IndexRegistry,
    index_memory: &IndexMemoryRuntime,
    spec: EncryptedExternalBuildSpec,
    source: &mut dyn IndexDeltaSource,
) -> Result<PreparedEncryptedExternalGeneration<'a>> {
    if source.shape().snapshot != spec.source_head {
        return Err(Error::Conflict(
            "encrypted external source differs from its planned head".into(),
        ));
    }
    let provider = registry
        .provider(&spec.descriptor.provider)
        .map_err(index_error)?;
    let key = ArtifactKey {
        index_id: spec.descriptor.id.clone(),
        generation: spec.descriptor.generation,
    };
    let watermark = cognivium_index_api::IndexWatermark {
        base_seq: spec.source_head,
        delta_seq: spec.source_head,
        schema_generation: PRIVATE_SCHEMA_EPOCH,
        policy_generation: PRIVATE_POLICY_EPOCH,
    };
    let built = index_memory
        .build_external_with(
            provider.as_ref(),
            spec.descriptor.clone(),
            &spec.provider_config,
            ArtifactManifestSeed {
                format: spec.descriptor.format,
                key,
                provider: spec.descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&spec.descriptor).map_err(index_error)?,
                config_digest: spec.descriptor.config_digest.clone(),
                watermark,
            },
            source,
            |seed, source, plan, builder| {
                let prepared =
                    artifact_store.publish_external_for_catalog(seed, source, plan, builder)?;
                let (publication, output, workspace) = prepared.into_catalog_parts();
                Ok(ExternalBuildPublication {
                    publication,
                    output,
                    workspace,
                })
            },
        )
        .map_err(index_error)?;
    Ok(PreparedEncryptedExternalGeneration {
        spec,
        publication: built.publication,
        output: built.output,
    })
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(in crate::engine) fn commit_prepared_encrypted_generation(
    coordinator: &mut EncryptedCommitCoordinator,
    wal: &mut EncryptedWalRuntime,
    storage: &LocalStorage,
    state: &mut State,
    artifact_store: &EncryptedLocalArtifactStore,
    registry: &IndexRegistry,
    index_memory: &IndexMemoryRuntime,
    transaction_memory: &SharedMemoryBudget,
    tenant: &str,
    idempotency_key: &str,
    prepared: PreparedEncryptedExternalGeneration<'_>,
) -> Result<ManagedWriteResponse> {
    let ready = prepared.into_ready()?;
    ready.validate_current(state, transaction_memory)?;
    let opened = super::artifact_open::prepare_publication_artifact_open(
        registry,
        artifact_store,
        index_memory,
        ready.generation(),
        ready.publication(),
        None,
    )
    .map_err(|failure| failure.into_error())?;
    let index = ready.finish_opened(state, opened)?;
    commit_opened_encrypted_generation(
        coordinator,
        wal,
        storage,
        state,
        transaction_memory,
        tenant,
        idempotency_key,
        ready,
        index,
    )
}

pub(in crate::engine) struct ReadyEncryptedExternalGeneration<'a> {
    generation: GenerationRecord,
    publication: PreparedEncryptedArtifactPublication<'a>,
    request_digest: String,
    source_head: CommitSeq,
    memory: SharedMemoryBudget,
    // Publication and all retained strings/bindings drop before their fee.
    _planning: MemoryReservation,
}
impl<'a> PreparedEncryptedExternalGeneration<'a> {
    pub(in crate::engine) fn into_ready(self) -> Result<ReadyEncryptedExternalGeneration<'a>> {
        let Self {
            mut spec,
            publication,
            output,
        } = self;
        let receipt = publication.receipt();
        let admitted = (|| {
            let extra = add(
                add(
                    allocation(std::mem::size_of::<GenerationRecord>())?,
                    allocation(std::mem::size_of::<GenerationArtifactEncryption>())?,
                )?,
                add(
                    mul(digest(receipt.logical_manifest_digest())?, 2)?,
                    mul(digest(receipt.encrypted_manifest_digest())?, 3)?,
                )?,
            )?;
            spec._planning.grow(extra).map_err(index_error)
        })();
        if let Err(error) = admitted {
            publication
                .quarantine("encrypted Ready metadata admission rejected")
                .map_err(crate::engine::initialization::encrypted_index_artifact_error)?;
            return Err(error);
        }
        let receipt = publication.receipt();
        let artifact = GenerationArtifact {
            manifest_digest: receipt.logical_manifest_digest().clone(),
            encryption: Some(Box::new(GenerationArtifactEncryption {
                format_version: 1,
                encrypted_manifest_digest: receipt.encrypted_manifest_digest().clone(),
            })),
            watermark: output.watermark,
            total_bytes: receipt.logical_body().total_bytes,
            verification: output.verification,
        };
        Ok(ReadyEncryptedExternalGeneration {
            generation: GenerationRecord {
                descriptor: spec.descriptor,
                provider_config: spec.provider_config,
                state: LifecycleState::Ready,
                target_seq: spec.source_head,
                watermark: output.watermark,
                artifact: Some(artifact),
                activated_at: None,
                retired_at: None,
                reclaimed_at: None,
                failure_code: None,
            },
            publication,
            request_digest: spec.request_digest,
            source_head: spec.source_head,
            memory: spec.memory,
            _planning: spec._planning,
        })
    }
}
pub(in crate::engine) struct OpenedBuiltGeneration {
    index: Arc<dyn cognivium_index_api::MutableIndex>,
    logical_manifest_digest: cognivium_common::Digest,
    physical: cognivium_index_artifact_local::EncryptedArtifactPhysicalBinding,
}

impl ReadyEncryptedExternalGeneration<'_> {
    pub(in crate::engine) fn finish_opened(
        &self,
        state: &State,
        opened: super::artifact_open::OpenedEncryptedGeneration<'_>,
    ) -> Result<OpenedBuiltGeneration> {
        if !std::ptr::eq(opened.generation(), &self.generation) {
            return Err(Error::Conflict(
                "encrypted build opened a different Ready owner".into(),
            ));
        }
        let artifact = self
            .generation
            .artifact
            .as_ref()
            .expect("receipt-bound Ready artifact");
        let physical =
            crate::engine::initialization::encrypted_index_artifact_physical_binding(artifact)?;
        let logical_manifest_digest = artifact.manifest_digest.clone();
        let index = opened
            .finish(state)
            .map_err(|failure| failure.into_error())?;
        Ok(OpenedBuiltGeneration {
            index,
            physical,
            logical_manifest_digest,
        })
    }
    pub(in crate::engine) fn generation(&self) -> &GenerationRecord {
        &self.generation
    }
    pub(in crate::engine) fn publication(&self) -> &PreparedEncryptedArtifactPublication<'_> {
        &self.publication
    }
    pub(in crate::engine) fn validate_current(
        &self,
        state: &State,
        memory: &SharedMemoryBudget,
    ) -> Result<()> {
        if !self.memory.shares_account(memory)
            || state.commit_seq < self.source_head.0
            || state
                .catalog
                .index_catalog
                .next_generation(&self.generation.descriptor.id)
                .map_err(index_error)?
                != self.generation.descriptor.generation
        {
            return Err(Error::Conflict(
                "encrypted index build plan changed before publication".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(in crate::engine) fn commit_opened_encrypted_generation(
    coordinator: &mut EncryptedCommitCoordinator,
    wal: &mut EncryptedWalRuntime,
    storage: &LocalStorage,
    state: &mut State,
    transaction_memory: &SharedMemoryBudget,
    tenant: &str,
    idempotency_key: &str,
    mut ready: ReadyEncryptedExternalGeneration<'_>,
    opened: OpenedBuiltGeneration,
) -> Result<ManagedWriteResponse> {
    ready.validate_current(state, transaction_memory)?;
    let artifact = ready
        .generation
        .artifact
        .as_ref()
        .expect("receipt-bound Ready artifact");
    let encryption = artifact
        .encryption
        .as_deref()
        .expect("encrypted Ready artifact");
    if opened.logical_manifest_digest != artifact.manifest_digest
        || opened.physical.format_version() != encryption.format_version
        || opened.physical.encrypted_manifest_digest() != &encryption.encrypted_manifest_digest
    {
        return Err(Error::Conflict(
            "encrypted build opened a different receipt binding".into(),
        ));
    }
    let index = opened.index;
    let commit_seq = CommitSeq(next_sequence(state)?);
    prepare_index_catalog_transition(state, &ready.generation, index.as_ref(), commit_seq, None)?;
    if index.descriptor() != &ready.generation.descriptor
        || index.watermark().delta_seq != commit_seq
    {
        return Err(Error::Conflict(
            "encrypted built generation did not reach its commit frontier".into(),
        ));
    }
    index.verify().map_err(index_error)?;
    ready.generation.target_seq = commit_seq;
    ready.generation.watermark = index.watermark();
    drop(index);
    let record = publication_record(
        tenant,
        idempotency_key,
        ready.request_digest,
        ready.generation,
        commit_seq,
    );
    coordinator.commit(
        wal,
        storage,
        state,
        transaction_memory,
        ready.publication,
        record,
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(in crate::engine) fn build_encrypted_external_generation(
    coordinator: &mut EncryptedCommitCoordinator,
    wal: &mut EncryptedWalRuntime,
    storage: &LocalStorage,
    state: &mut State,
    artifact_store: &EncryptedLocalArtifactStore,
    registry: &IndexRegistry,
    index_memory: &IndexMemoryRuntime,
    transaction_memory: &SharedMemoryBudget,
    tenant: &str,
    idempotency_key: &str,
    request: &IndexBuildRequest,
) -> Result<ManagedWriteResponse> {
    validate_index_admin(tenant, idempotency_key)?;
    let request_digest = super::index_request_digest(b"build", &request.index_id, request)?;
    if let Some(response) =
        coordinator.replay_for_request(state, tenant, idempotency_key, &request_digest)?
    {
        return Ok(response);
    }

    let spec = plan_encrypted_external_generation(
        state,
        registry,
        tenant,
        idempotency_key,
        request,
        transaction_memory,
    )?;
    debug_assert_eq!(request_digest, spec.request_digest);
    let profiler = spec.profiler(registry)?;
    let mut source = match profiler {
        Some(profiler) => {
            let memory = profiler.memory_bound().map_err(index_error)?;
            index_memory
                .profile_external_source(memory, || {
                    EngineExternalDeltaSource::new(state, spec.index_id(), Some(profiler))
                })
                .map_err(index_error)?
        }
        None => {
            EngineExternalDeltaSource::new(state, spec.index_id(), None).map_err(index_error)?
        }
    };
    let prepared = prepare_encrypted_external_generation(
        artifact_store,
        registry,
        index_memory,
        spec,
        &mut source,
    )?;
    drop(source);
    commit_prepared_encrypted_generation(
        coordinator,
        wal,
        storage,
        state,
        artifact_store,
        registry,
        index_memory,
        transaction_memory,
        tenant,
        idempotency_key,
        prepared,
    )
}

fn publication_record(
    tenant: &str,
    idempotency_key: &str,
    request_digest: String,
    generation: GenerationRecord,
    commit_seq: CommitSeq,
) -> DurableRecord {
    let timestamp = crate::engine::now_millis();
    let index_id = generation.descriptor.id.as_str().to_owned();
    DurableRecord::Integration(Box::new(IntegrationRecord {
        decoded_memory: None,
        format_version: 1,
        commit_seq: commit_seq.0,
        committed_at: timestamp,
        tenant_id: tenant.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
        request_digest: Some(request_digest),
        hook_stamp: None,
        operation: IntegrationOperation::PublishIndexGeneration { generation },
        audit: AuditEvent {
            id: crate::engine::resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "index.generation.build".into(),
            subject: tenant.to_owned(),
            object_ids: vec![index_id.clone()],
            outcome: "committed".into(),
            timestamp,
            commit_seq: commit_seq.0,
            hook: None,
        },
        outbox: Some(OutboxEvent {
            id: crate::engine::resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "index.generation.ready".into(),
            aggregate_id: index_id,
            commit_seq: commit_seq.0,
            created_at: timestamp,
            hook: None,
        }),
    }))
}
