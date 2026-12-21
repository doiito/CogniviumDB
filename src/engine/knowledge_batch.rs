//! One native ingestion WAL record, including ordinary Resource projections.
use super::*;
use crate::knowledge_batch as preparation;

mod apply;
pub(super) use apply::{BatchAdmissions, apply, validate_predecessor};
#[cfg(test)]
mod cas_tests;
mod envelope;
#[cfg(all(test, feature = "fault-injection"))]
mod fault_tests;
mod prepare;
mod receipt;
#[cfg(test)]
mod tests;
pub use receipt::ObservationBatchReceiptRead;

const INTERNAL_PREFIX: &str = "__cognivium_knowledge_batch_v1:";
pub(super) fn reserved_key(key: &str) -> bool {
    key.starts_with(INTERNAL_PREFIX)
}
fn transaction_key(tenant: &str, key: &str) -> String {
    format!("{INTERNAL_PREFIX}{}", receipt::key_digest(tenant, key))
}
fn recovering() -> Error {
    Error::RecoveryRequired {
        code: "KNOWLEDGE_BATCH_RECOVERY_REQUIRED".into(),
        message: "batch durability or derived state requires receipt reconciliation and reopen"
            .into(),
    }
}
fn check(deadline: Deadline) -> Result<()> {
    deadline.check().map_err(|_| Error::DeadlineExceeded)
}

impl Database {
    /// The projection factory is local, pure and bounded. It must not call back
    /// into this Database or perform any external side effect. It receives
    /// ORIGINAL preview identities on replay, independent of later review.
    /// Committed requires every input to clear native promotion gates unless
    /// the embedded owner explicitly adjudicates confidence via DatabaseConfig.
    /// Actor, reason, binding, original confidence and source trust still apply.
    /// Use ReviewRequired to keep the entire batch pending.
    pub fn ingest_observations_batch<F>(
        &self,
        tenant: &str,
        key: &str,
        request: ObservationBatchRequest,
        deadline: Deadline,
        projections: F,
    ) -> Result<ObservationBatchReceipt>
    where
        F: FnOnce(&ObservationBatchPreview) -> Result<Vec<ObservationBatchResource>>,
    {
        TenantId::parse(tenant).map_err(resource_error)?;
        let request_digest = preparation::request_digest(tenant, key, &request, deadline)?;
        let _input_owner = reserve_planning(self, &request)?;
        let _guard = self.lock_commit_before(deadline)?;
        let previous = self.read_batch_receipt_locked(tenant, key, deadline)?;
        if let Some(mut original) = previous.receipt.clone() {
            if original.request_digest != request_digest {
                return Err(Error::Conflict(
                    "batch key already binds different input or governance".into(),
                ));
            }
            let context = previous
                .context
                .as_ref()
                .ok_or_else(|| corrupt_message("batch receipt has no original context"))?;
            if context.binding != request.binding
                || context.actor != request.actor
                || context.reason != request.reason
            {
                return Err(corrupt_message(
                    "batch receipt context differs from its original request",
                ));
            }
            let preview = preparation::original_preview(
                tenant,
                key,
                &original,
                previous.snapshot_seq,
                deadline,
            )?;
            let resources = projections(&preview)?;
            check(deadline)?;
            if preparation::projection_digest(&resources, deadline)? != original.projection_digest {
                return Err(Error::Conflict(
                    "batch replay changed its Resource projections".into(),
                ));
            }
            original.idempotent_replay = true;
            return Ok(original);
        }
        let head = indexed_candidates::read_before(&self.state, deadline)?.commit_seq;
        let seq = head
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        let now = now_millis();
        let mut publication = prepare::observations(
            self,
            tenant,
            key,
            request,
            request_digest,
            seq,
            now,
            deadline,
        )?;
        let preview = ObservationBatchPreview {
            tenant_id: tenant.into(),
            batch_key: key.into(),
            request_digest: publication.receipt.request_digest.clone(),
            commit_seq: seq,
            items: publication.receipt.items.clone(),
        };
        let requested = projections(&preview)?;
        check(deadline)?;
        let projection_digest = preparation::projection_digest(&requested, deadline)?;
        let _resource_owner = reserve_planning(self, &requested)?;
        let audit_id = resource_id(tenant, "audit");
        let (resources, responses) =
            prepare::resources(self, tenant, requested, seq, &audit_id, deadline)?;
        publication.resources = resources;
        publication.receipt.resources = responses;
        publication.receipt.transaction_digest = preparation::transaction_digest(
            &publication.receipt.request_digest,
            &projection_digest,
        )?;
        publication.receipt.projection_digest = projection_digest;
        let record = IntegrationRecord {
            hook_stamp: None,
            decoded_memory: None,
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.into(),
            idempotency_key: transaction_key(tenant, key),
            request_digest: Some(publication.receipt.transaction_digest.clone()),
            audit: AuditEvent {
                hook: None,
                id: audit_id,
                tenant_id: tenant.into(),
                action: "knowledge.ingest_batch".into(),
                subject: publication.actor.clone(),
                object_ids: publication
                    .receipt
                    .items
                    .iter()
                    .map(|i| i.external_observation_id.clone())
                    .collect(),
                outcome: "committed".into(),
                timestamp: now,
                commit_seq: seq,
            },
            outbox: None,
            operation: IntegrationOperation::IngestObservationBatch {
                publication: Box::new(publication),
            },
        };
        let admissions = {
            let state = indexed_candidates::read_before(&self.state, deadline)?;
            apply::prepare_directories(&state, &record, deadline)?
        };
        let original = match &record.operation {
            IntegrationOperation::IngestObservationBatch { publication } => {
                publication.receipt.clone()
            }
            _ => unreachable!(),
        };
        let _copy_owner = reserve_planning(self, &record)?;
        let durable = DurableRecord::Integration(Box::new(record.clone()));
        let prepared = self.prepare_storage_record_until(&durable, deadline)?;
        check(deadline)?;
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared, seq)
            .map_err(|_| recovering())?;
        if !self.metrics.ready.load(Ordering::Acquire) {
            return Err(recovering());
        }
        let mut state = self.state.write().map_err(lock_error)?;
        if persistence::apply_integration_record_with_admissions(
            &mut state,
            record,
            persistence::IntegrationApplyAdmissions {
                batch_admissions: Some(admissions),
                ..Default::default()
            },
        )
        .is_err()
        {
            self.metrics.ready.store(false, Ordering::Release);
            return Err(recovering());
        }
        let index_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_failed = !self.synchronize_retention_after_commit(&durable, seq);
        if index_failed || retention_failed {
            self.metrics.ready.store(false, Ordering::Release);
            return Err(recovering());
        }
        match original.disposition {
            ObservationBatchDisposition::Committed => {
                self.metrics
                    .ingested
                    .fetch_add(original.items.len() as u64, Ordering::Relaxed);
            }
            ObservationBatchDisposition::ReviewRequired => {
                self.metrics
                    .reviewed
                    .fetch_add(original.items.len() as u64, Ordering::Relaxed);
            }
        }
        check(deadline)?; // An expired post-WAL call is UNKNOWN; the receipt remains authoritative.
        Ok(original)
    }

    pub fn observation_batch_receipt(
        &self,
        tenant: &str,
        key: &str,
        deadline: Deadline,
    ) -> Result<ObservationBatchReceiptRead> {
        TenantId::parse(tenant).map_err(resource_error)?;
        if key.is_empty() || key.len() > 512 {
            return Err(Error::InvalidInput(
                "batch receipt key must contain 1..512 bytes".into(),
            ));
        }
        let _guard = self
            .commit_activity
            .consistent_reads
            .before(&self.commit_lock, deadline)?;
        self.read_batch_receipt_locked(tenant, key, deadline)
    }
}

pub(super) fn validate_envelope(record: &IntegrationRecord, deadline: Deadline) -> Result<()> {
    envelope::validate(record, deadline)
}
pub(super) use receipt::receipt_mutation;

pub(super) fn validate_state(
    state: &State,
    record: &IntegrationRecord,
    deadline: Deadline,
) -> Result<()> {
    let IntegrationOperation::IngestObservationBatch { publication: p } = &record.operation else {
        return Err(corrupt_message("expected knowledge batch"));
    };
    envelope::validate(record, deadline)?;
    if !p.resources.is_empty()
        && state
            .object_policies
            .governs_resource_writes(&record.tenant_id)?
    {
        return Err(Error::Forbidden);
    }
    if state
        .resource
        .integration_idempotency
        .contains_key(&(record.tenant_id.clone(), record.idempotency_key.clone()))
        || state
            .resource
            .integration_request_digests
            .contains_key(&(record.tenant_id.clone(), record.idempotency_key.clone()))
    {
        return Err(corrupt_message("batch repeats its transaction key"));
    }
    for child in &p.observations {
        if state.knowledge.idempotency.contains_key(&(
            record.tenant_id.clone(),
            child.observation.idempotency_key.clone(),
        )) || state
            .knowledge
            .observations
            .get(&child.observation.id)
            .is_some()
        {
            return Err(corrupt_message(
                "batch repeats an observation or ingest key",
            ));
        }
        artifact_evidence::validate_record(state, child)?;
    }
    for (r, response) in p.resources.iter().zip(&p.receipt.resources) {
        let existing = state.resource.resources.get(&r.object.id);
        validate_predecessor(r, existing)?;
        hook_rules::select_resource_write_effect(
            state,
            hook_rules::ResourceIdSelection {
                tenant: &record.tenant_id,
                audit_subject: &p.actor,
                payload: &r.object.payload,
                request_id_implicit: false,
                existing: existing.is_some(),
                identity_verifier: None,
                deadline: Some(deadline),
                now: record.committed_at,
            },
        )?;
        if state
            .resource
            .integration_request_digests
            .contains_key(&(record.tenant_id.clone(), r.idempotency_key.clone()))
        {
            return Err(corrupt_message("batch Resource predecessor/key differs"));
        }
        match state
            .resource
            .integration_idempotency
            .get(&(record.tenant_id.clone(), r.idempotency_key.clone()))
        {
            None if r.alias_created => {}
            Some(original)
                if !r.alias_created
                    && original.id == response.id
                    && original.version == response.version
                    && original.commit_seq == response.commit_seq
                    && original.trace_id == response.trace_id => {}
            _ => return Err(corrupt_message("batch Resource alias predecessor differs")),
        }
    }
    Ok(())
}

fn reserve_planning(
    db: &Database,
    value: &impl serde::Serialize,
) -> Result<cognivium_common::MemoryReservation> {
    let bytes = crate::wire_json::encoded_len(value)?
        .checked_mul(256)
        .and_then(|n| n.checked_add(16 * 1024))
        .ok_or_else(|| Error::InvalidInput("batch planning memory overflow".into()))?;
    db.resource_governor
        .retained_memory()
        .reserve(bytes)
        .map_err(|_| Error::Backpressure {
            code: "KNOWLEDGE_PLANNING_MEMORY".into(),
            message: "batch planning memory unavailable".into(),
        })
}
