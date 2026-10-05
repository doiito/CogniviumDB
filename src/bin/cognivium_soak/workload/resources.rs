use std::collections::BTreeMap;

use cogniviumdb::Database;
use cogniviumdb::model::{
    ExecutionReceiptWriteRequest, ProvenanceWriteRequest, ResourcePayload, ResourceWriteRequest,
};

use super::planned_identity::PlannedIdentity;
use super::{BusinessWitness, execute_managed_write};
use crate::error::{AppError, Result};
use crate::identity::hex;
use crate::oracle::WindowOracle;
use crate::window_program::{MutationKind, PlannedMutation, WindowProgram};

pub(super) fn execute_bundle(
    database: &Database,
    program: &WindowProgram,
    witness: &mut BusinessWitness,
    oracle: &mut WindowOracle,
) -> Result<()> {
    let resource = program.mutation(
        MutationKind::Resource,
        witness.source_sequence,
        witness.ordinal,
    )?;
    require_tenant(resource, &witness.tenant)?;
    let resource_identity = PlannedIdentity::new(resource);
    let resource_id = resource_identity.stable_id("resource");
    let mut attributes = BTreeMap::new();
    attributes.insert(
        "soak_identity".into(),
        serde_json::Value::String(hex(&resource.identity_digest)),
    );
    attributes.insert(
        "knowledge_claim_id".into(),
        serde_json::Value::String(witness.claim_id.clone()),
    );
    attributes.insert(
        "soak_window".into(),
        serde_json::Value::from(witness.source_sequence),
    );
    attributes.insert(
        "soak_ordinal".into(),
        serde_json::Value::from(witness.ordinal),
    );
    attributes.insert(
        "soak_commit_seq".into(),
        serde_json::Value::from(resource.expected_commit_seq),
    );
    let valid_from = i64::try_from(witness.source_sequence)
        .map_err(|_| AppError::limit("Resource valid_from exceeds i64"))?;
    let valid_to = valid_from
        .checked_add(1)
        .ok_or_else(|| AppError::limit("Resource valid_to overflows"))?;
    attributes.insert("valid_from".into(), serde_json::Value::from(valid_from));
    attributes.insert("valid_to".into(), serde_json::Value::from(valid_to));
    let resource_request = ResourceWriteRequest {
        id: Some(resource_id.clone()),
        payload: ResourcePayload::Resource {
            iri: resource_identity.urn("resource"),
            types: vec!["agent_knowledge".into()],
            scope: witness.tenant.clone(),
        },
        attributes,
        expected_version: None,
    };
    let resource_response = execute_managed_write(resource, &resource_id, || {
        database.upsert_resource(
            &witness.tenant,
            &resource.idempotency_key,
            &resource_request,
        )
    })?;
    let stored_resource = database.resource(&witness.tenant, &resource_id, None)?;
    if stored_resource.id != resource_id
        || stored_resource.tenant_id != witness.tenant
        || stored_resource.version != 1
        || stored_resource.system_from != resource.expected_commit_seq
        || stored_resource.deleted
        || stored_resource.payload != resource_request.payload
        || stored_resource.attributes != resource_request.attributes
    {
        return Err(AppError::corrupt(
            "resource readback differs from its planned business mutation",
        ));
    }
    oracle.managed_write(b"resource", resource, &resource_response);

    let provenance = program.mutation(
        MutationKind::Provenance,
        witness.source_sequence,
        witness.ordinal,
    )?;
    require_tenant(provenance, &witness.tenant)?;
    let provenance_identity = PlannedIdentity::new(provenance);
    let provenance_id = provenance_identity.stable_id("provenance");
    let provenance_request = ProvenanceWriteRequest {
        id: Some(provenance_id.clone()),
        kind: "agent_execution_source".into(),
        external_id: provenance_identity.urn("external-provenance"),
        version: format!(
            "window-{:020}-ordinal-{:010}",
            witness.source_sequence, witness.ordinal
        ),
        digest: provenance_identity.digest(),
        uri: Some(provenance_identity.urn("provenance")),
        producer_system: "cognivium-soak".into(),
    };
    let provenance_response = execute_managed_write(provenance, &provenance_id, || {
        database.register_provenance(
            &witness.tenant,
            &provenance.idempotency_key,
            &provenance_request,
        )
    })?;
    let stored_provenance = database.provenance_ref(&witness.tenant, &provenance_id)?;
    if stored_provenance.id != provenance_id
        || stored_provenance.tenant_id != witness.tenant
        || stored_provenance.kind != provenance_request.kind
        || stored_provenance.external_id != provenance_request.external_id
        || stored_provenance.version != provenance_request.version
        || stored_provenance.digest != provenance_request.digest
        || stored_provenance.uri != provenance_request.uri
        || stored_provenance.producer_system != provenance_request.producer_system
        || stored_provenance.commit_seq != provenance.expected_commit_seq
    {
        return Err(AppError::corrupt(
            "provenance readback differs from its planned business mutation",
        ));
    }
    oracle.managed_write(b"provenance", provenance, &provenance_response);

    let execution = program.mutation(
        MutationKind::ExecutionReceipt,
        witness.source_sequence,
        witness.ordinal,
    )?;
    require_tenant(execution, &witness.tenant)?;
    let execution_identity = PlannedIdentity::new(execution);
    let execution_id = execution_identity.stable_id("execution");
    let started_at = logical_timestamp(witness.source_sequence, witness.ordinal)?;
    let execution_request = ExecutionReceiptWriteRequest {
        id: Some(execution_id.clone()),
        invocation_id: execution_identity.urn("invocation"),
        producer_system: "cognivium-soak".into(),
        started_at,
        finished_at: started_at
            .checked_add(1)
            .ok_or_else(|| AppError::limit("execution timestamp overflows"))?,
        input_digest: format!("blake3:{}", hex(&witness.identity_digest)),
        output_digest: execution_identity.digest(),
        external_provenance_ids: vec![provenance_id.clone()],
        knowledge_snapshot: Some(witness.commit_seq),
        status: "succeeded".into(),
        signature: None,
    };
    let execution_response = execute_managed_write(execution, &execution_id, || {
        database.record_execution(
            &witness.tenant,
            &execution.idempotency_key,
            &execution_request,
        )
    })?;
    let stored_execution = database.execution_receipt(&witness.tenant, &execution_id)?;
    if stored_execution.id != execution_id
        || stored_execution.tenant_id != witness.tenant
        || stored_execution.invocation_id != execution_request.invocation_id
        || stored_execution.producer_system != execution_request.producer_system
        || stored_execution.started_at != execution_request.started_at
        || stored_execution.finished_at != execution_request.finished_at
        || stored_execution.input_digest != execution_request.input_digest
        || stored_execution.output_digest != execution_request.output_digest
        || stored_execution.external_provenance_ids != execution_request.external_provenance_ids
        || stored_execution.knowledge_snapshot != execution_request.knowledge_snapshot
        || stored_execution.status != execution_request.status
        || stored_execution.signature != execution_request.signature
        || stored_execution.commit_seq != execution.expected_commit_seq
    {
        return Err(AppError::corrupt(
            "execution readback differs from its planned business mutation",
        ));
    }
    oracle.managed_write(b"execution", execution, &execution_response);

    witness.resource_id = Some(resource_id);
    witness.resource_commit_seq = Some(resource.expected_commit_seq);
    witness.provenance_id = Some(provenance_id);
    witness.execution_id = Some(execution_id);
    Ok(())
}

fn require_tenant(mutation: &PlannedMutation, expected: &str) -> Result<()> {
    if PlannedIdentity::new(mutation).tenant()? != expected {
        return Err(AppError::corrupt(
            "business bundle mutation crosses its planned tenant",
        ));
    }
    Ok(())
}

fn logical_timestamp(sequence: u64, ordinal: u32) -> Result<i64> {
    let value = sequence
        .checked_mul(1_000_000)
        .and_then(|value| value.checked_add(u64::from(ordinal) * 2))
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| AppError::limit("logical execution timestamp overflows"))?;
    i64::try_from(value).map_err(|_| AppError::limit("logical timestamp exceeds i64"))
}
