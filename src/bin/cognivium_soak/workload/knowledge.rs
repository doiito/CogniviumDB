use std::collections::BTreeMap;

use cognivium_soak_certification::{
    OperationCounts, OperationLatencyClass, SoakPlan, WindowRequest, WorkloadPlan,
};
use cogniviumdb::Database;
use cogniviumdb::model::{
    EvidenceInput, IngestResponse, ObservationInput, ObservationStatus, TypedValue,
};

use super::KnowledgeWitness;
use crate::error::{AppError, Result};
use crate::identity::BusinessIdentity;
use crate::oracle::WindowOracle;
use crate::window_program::WindowProgram;
use crate::worker_fault::WorkerFaultRuntime;
use crate::worker_latency::OperationLatencyRecorder;

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute(
    database: &Database,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    window_program: &WindowProgram,
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
    faults: &WorkerFaultRuntime,
) -> Result<Vec<KnowledgeWitness>> {
    let mut output = Vec::with_capacity(workload.ingests_per_window as usize);
    for ordinal in 0..workload.ingests_per_window {
        let identity = BusinessIdentity::ingest(plan, workload, request, ordinal)?;
        let tenant = identity.tenant();
        let key = identity.idempotency_key(plan.run_id);
        let input = observation(&identity, workload)?;
        let expected_commit = window_program
            .knowledge_mutation(ordinal)?
            .expected_commit_seq;
        let replay = operation_latency.measure(OperationLatencyClass::Write, || {
            let first = database.ingest(&tenant, &key, input.clone())?;
            validate_ingest(&first, expected_commit)?;
            faults.ingest_committed()?;
            let replay = database.ingest(&tenant, &key, input)?;
            validate_replay(&first, &replay, expected_commit)?;
            oracle.ingest(&identity, &replay);
            Ok(replay)
        })?;
        operations.ingest = operations
            .ingest
            .checked_add(1)
            .ok_or_else(|| AppError::limit("ingest operation count overflows"))?;
        output.push(KnowledgeWitness {
            token: identity.token(),
            embedding: identity.embedding(workload.embedding_dimensions),
            tenant,
            claim_id: replay.claim_ids[0].clone(),
            commit_seq: replay.commit_seq,
        });
    }
    Ok(output)
}

fn observation(identity: &BusinessIdentity, workload: &WorkloadPlan) -> Result<ObservationInput> {
    let text = format!(
        "{} durable agent knowledge for storage recovery verification",
        identity.token()
    );
    if text.len() > workload.max_text_bytes as usize {
        return Err(AppError::limit(
            "generated observation text exceeds the workload",
        ));
    }
    let mut attributes = BTreeMap::new();
    attributes.insert(
        "soak_identity".into(),
        serde_json::Value::String(crate::identity::hex(&identity.digest())),
    );
    Ok(ObservationInput {
        subject: identity.subject(),
        predicate: "records".into(),
        object: TypedValue::String(identity.object()),
        valid_from: 1,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: identity.evidence_uri(),
            content_hash: identity.content_hash(),
            locator: "record:0".into(),
            trust: 0.99,
        },
        text,
        embedding: identity.embedding(workload.embedding_dimensions),
        context_hash: None,
        attributes,
    })
}

fn validate_ingest(response: &IngestResponse, expected_commit: u64) -> Result<()> {
    if response.status != ObservationStatus::Committed
        || response.commit_seq != expected_commit
        || response.claim_ids.len() != 1
        || !response.violations.is_empty()
    {
        return Err(AppError::corrupt(
            "stable ingest response does not match its authority contract",
        ));
    }
    Ok(())
}

fn validate_replay(
    first: &IngestResponse,
    replay: &IngestResponse,
    expected_commit: u64,
) -> Result<()> {
    validate_ingest(replay, expected_commit)?;
    if !replay.idempotent_replay
        || first.external_observation_id != replay.external_observation_id
        || first.claim_ids != replay.claim_ids
        || first.commit_seq != replay.commit_seq
        || first.status != replay.status
    {
        return Err(AppError::corrupt(
            "same-key ingest did not replay the exact committed authority",
        ));
    }
    Ok(())
}
