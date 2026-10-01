use cognivium_soak_certification::{
    OperationCounts, OperationLatencyClass, WindowRequest, WorkloadPlan,
};
use cogniviumdb::Database;
use cogniviumdb::model::{
    MemoryKind, MemoryRecord, MemorySearchRequest, MemorySearchResponse, MemoryTextMode,
    MemoryTtlReapRequest, MemoryTtlReapResponse, MemoryWriteRequest,
};

use super::execute_managed_write;
use super::planned_identity::PlannedIdentity;
use crate::error::{AppError, Result};
use crate::oracle::WindowOracle;
use crate::window_program::{MutationKind, WindowProgram};
use crate::worker_latency::OperationLatencyRecorder;

pub(crate) fn execute_writes(
    database: &Database,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    program: &WindowProgram,
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
) -> Result<()> {
    for ordinal in 0..workload.memory_operations_per_window {
        operation_latency.measure(OperationLatencyClass::Write, || {
            execute_bundle(database, workload, request, program, ordinal, oracle)
        })?;
        operations.memory_operation = operations
            .memory_operation
            .checked_add(1)
            .ok_or_else(|| AppError::limit("memory operation count overflows"))?;
    }
    if super::due(
        program.execution_sequence(),
        workload.memory_maintenance_every_windows,
    )? {
        operation_latency.measure(OperationLatencyClass::Write, || {
            execute_expiry_batches(database, workload, request, program, oracle)
        })?;
        operations.memory_operation = operations
            .memory_operation
            .checked_add(1)
            .ok_or_else(|| AppError::limit("memory operation count overflows"))?;
    }
    Ok(())
}

fn execute_expiry_batches(
    database: &Database,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    program: &WindowProgram,
    oracle: &mut WindowOracle,
) -> Result<()> {
    let cutoff = i64::try_from(request.issued_unix_ms)
        .map_err(|_| AppError::limit("memory TTL cutoff exceeds i64 milliseconds"))?;
    let max_items = memory_expiry_batch_bound(workload)?;
    let deadline_ms = workload.window_deadline_ms.clamp(1, 60_000);
    for tenant_ordinal in 0..workload.tenant_count {
        let mutation = program.mutation(
            MutationKind::MemoryExpiryBatch,
            program.execution_sequence(),
            u32::from(tenant_ordinal),
        )?;
        let identity = PlannedIdentity::new(mutation);
        let tenant = identity.tenant()?;
        let ttl_request = MemoryTtlReapRequest {
            cutoff: Some(cutoff),
            after: None,
            max_items,
            deadline_ms,
        };
        let first =
            database.reap_expired_memories(&tenant, &mutation.idempotency_key, &ttl_request)?;
        let replay =
            database.reap_expired_memories(&tenant, &mutation.idempotency_key, &ttl_request)?;
        validate_expiry_response(mutation.expected_commit_seq, cutoff, &first, &replay)?;
        oracle.memory_ttl_batch(mutation, &replay);
    }
    Ok(())
}

fn memory_expiry_batch_bound(workload: &WorkloadPlan) -> Result<usize> {
    let tenants = u64::from(workload.tenant_count);
    let per_window = u64::from(workload.memory_operations_per_window)
        .checked_add(tenants - 1)
        .map(|value| value / tenants)
        .ok_or_else(|| AppError::limit("memory TTL tenant input bound overflows"))?;
    let due = per_window
        .checked_mul(u64::from(workload.memory_maintenance_every_windows))
        .ok_or_else(|| AppError::limit("memory TTL cadence input bound overflows"))?
        .max(1);
    usize::try_from(due).map_err(|_| AppError::limit("memory TTL batch bound exceeds usize"))
}

fn validate_expiry_response(
    expected_commit_seq: u64,
    cutoff: i64,
    first: &MemoryTtlReapResponse,
    replay: &MemoryTtlReapResponse,
) -> Result<()> {
    let mut expected_replay = first.clone();
    expected_replay.idempotent_replay = true;
    if first.commit_seq != expected_commit_seq
        || first.last_commit_seq != Some(expected_commit_seq)
        || first.cutoff != cutoff
        || first.scanned != first.reaped
        || first.concurrent_skips != 0
        || first.deadline_exhausted
        || first.next_after.is_some()
        || first
            .batch_id
            .strip_prefix("memory-expiry-batch:")
            .is_none()
        || first.request_digest.len() != 64
        || first.candidate_digest.len() != 64
        || replay != &expected_replay
    {
        return Err(AppError::corrupt(
            "Memory TTL batch response differs from the window program or replay",
        ));
    }
    Ok(())
}

fn execute_bundle(
    database: &Database,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    program: &WindowProgram,
    ordinal: u32,
    oracle: &mut WindowOracle,
) -> Result<()> {
    let durable = program.mutation(
        MutationKind::MemoryDurable,
        program.execution_sequence(),
        ordinal,
    )?;
    let expiring = program.mutation(
        MutationKind::MemoryExpiring,
        program.execution_sequence(),
        ordinal,
    )?;
    let durable_identity = PlannedIdentity::new(durable);
    let expiring_identity = PlannedIdentity::new(expiring);
    let tenant = durable_identity.tenant()?;
    if expiring_identity.tenant()? != tenant {
        return Err(AppError::corrupt(
            "memory bundle mutations cross their planned tenant",
        ));
    }

    let durable_id = durable_identity.stable_id("memory-durable");
    let durable_token = durable_identity.token();
    let event_time = logical_event_time(program.execution_sequence(), ordinal)?;
    let memory_kind = durable_kind(program.execution_sequence(), ordinal, workload)?;
    let agent_id = format!("soak-agent-{tenant}");
    let durable_request = MemoryWriteRequest {
        id: Some(durable_id.clone()),
        kind: memory_kind,
        agent_id: agent_id.clone(),
        content: serde_json::json!({
            "identity": durable_identity.digest(),
            "sequence": program.execution_sequence(),
            "ordinal": ordinal,
            "state": "durable"
        }),
        text: format!("{} 持久记忆 production durable memory", durable_token),
        source_digest: Some(durable_identity.digest()),
        provenance_ids: Vec::new(),
        event_time: Some(event_time),
        expires_at: None,
        expected_version: None,
    };
    let durable_response = execute_managed_write(durable, &durable_id, || {
        database.upsert_memory(&tenant, &durable.idempotency_key, &durable_request)
    })?;
    let durable_record = require_memory(database, &tenant, &durable_id)?;
    validate_memory(
        durable_record,
        &durable_request,
        durable.expected_commit_seq,
    )?;
    oracle.managed_write(b"memory-durable", durable, &durable_response);

    let expiring_id = expiring_identity.stable_id("memory-expiring");
    let expires_at = request
        .deadline_unix_ms
        .checked_add(1)
        .and_then(|value| i64::try_from(value).ok())
        .ok_or_else(|| AppError::limit("planned memory expiry exceeds i64 milliseconds"))?;
    let expiring_request = MemoryWriteRequest {
        id: Some(expiring_id.clone()),
        kind: MemoryKind::Working,
        agent_id: agent_id.clone(),
        content: serde_json::json!({
            "identity": expiring_identity.digest(),
            "sequence": program.execution_sequence(),
            "ordinal": ordinal,
            "state": "expiring"
        }),
        text: format!(
            "{} 临时记忆 production expiring memory",
            expiring_identity.token()
        ),
        source_digest: None,
        provenance_ids: Vec::new(),
        event_time: Some(event_time),
        expires_at: Some(expires_at),
        expected_version: None,
    };
    let expiring_response = execute_managed_write(expiring, &expiring_id, || {
        database.upsert_memory(&tenant, &expiring.idempotency_key, &expiring_request)
    })?;
    let expiring_record = require_memory(database, &tenant, &expiring_id)?;
    validate_memory(
        expiring_record,
        &expiring_request,
        expiring.expected_commit_seq,
    )?;
    oracle.managed_write(b"memory-expiring", expiring, &expiring_response);

    let search = MemorySearchRequest {
        agent_id: Some(agent_id),
        kinds: vec![memory_kind],
        text: Some(format!("{durable_token} 持久记忆")),
        text_mode: MemoryTextMode::All,
        event_from: Some(event_time),
        event_to: Some(
            event_time
                .checked_add(1)
                .ok_or_else(|| AppError::limit("memory event range overflows"))?,
        ),
        snapshot_seq: Some(expiring.expected_commit_seq),
        effective_at: Some(
            i64::try_from(request.issued_unix_ms)
                .map_err(|_| AppError::limit("memory effective time exceeds i64"))?,
        ),
        limit: usize::try_from(workload.max_results_per_operation)
            .map_err(|_| AppError::limit("memory result limit exceeds usize"))?
            .min(1_000),
        max_candidates: usize::try_from(workload.max_query_scan_rows)
            .unwrap_or(100_000)
            .min(100_000),
        deadline_ms: workload.window_deadline_ms.min(30_000),
        trace: true,
    };
    let response = database.search_memories(&tenant, &search)?;
    validate_search(&response, &durable_id, expiring.expected_commit_seq)?;
    oracle.memory_search(b"memory-joint", &response)?;

    Ok(())
}

fn durable_kind(sequence: u64, ordinal: u32, workload: &WorkloadPlan) -> Result<MemoryKind> {
    let global = sequence
        .checked_mul(u64::from(workload.memory_operations_per_window))
        .and_then(|value| value.checked_add(u64::from(ordinal)))
        .ok_or_else(|| AppError::limit("memory kind rotation overflows"))?;
    Ok(match global % 3 {
        0 => MemoryKind::Episodic,
        1 => MemoryKind::Procedural,
        _ => MemoryKind::Reflective,
    })
}

fn logical_event_time(sequence: u64, ordinal: u32) -> Result<i64> {
    let value = sequence
        .checked_mul(1_000_000)
        .and_then(|value| value.checked_add(u64::from(ordinal)))
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| AppError::limit("memory event time overflows"))?;
    i64::try_from(value).map_err(|_| AppError::limit("memory event time exceeds i64"))
}

fn require_memory(database: &Database, tenant: &str, id: &str) -> Result<MemoryRecord> {
    database
        .memories(tenant, None)?
        .into_iter()
        .find(|record| record.id == id)
        .ok_or_else(|| AppError::corrupt("planned memory is absent from current authority"))
}

fn validate_memory(
    record: MemoryRecord,
    request: &MemoryWriteRequest,
    expected_commit_seq: u64,
) -> Result<()> {
    if record.id.as_str() != request.id.as_deref().unwrap_or_default()
        || record.kind != request.kind
        || record.agent_id != request.agent_id
        || record.content != request.content
        || record.text != request.text
        || record.source_digest != request.source_digest
        || record.provenance_ids != request.provenance_ids
        || record.event_time != request.event_time
        || record.expires_at != request.expires_at
        || record.version != 1
        || record.system_from != expected_commit_seq
        || record.system_to.is_some()
        || record.deleted
    {
        return Err(AppError::corrupt(
            "memory readback differs from its planned business mutation",
        ));
    }
    Ok(())
}

fn validate_search(
    response: &MemorySearchResponse,
    expected_id: &str,
    expected_snapshot: u64,
) -> Result<()> {
    if response.snapshot_seq != expected_snapshot
        || response.records.len() != 1
        || response.records[0].id != expected_id
        || response.records[0].tenant_id.is_empty()
        || response.records[0].deleted
        || response.trace.is_none()
    {
        return Err(AppError::corrupt(
            "memory joint query differs from its fixed-snapshot oracle",
        ));
    }
    Ok(())
}
