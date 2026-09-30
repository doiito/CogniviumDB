use std::collections::BTreeMap;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use cognivium_soak_certification::{
    Architecture, OperationCounts, OperationLatencyClass, WindowReceipt, WorkerControlIdentity,
    WorkloadPlan,
};
use cognivium_soak_process::PublishedWorkerRequest;
use cogniviumdb::Database;
use cogniviumdb::model::{
    EvidenceBundle, EvidenceInput, IngestResponse, ObservationInput, ObservationStatus,
    QueryRequest, RetrievalMode, RetrievalRequest, TypedValue,
};

use crate::backup_restore::{ensure_backup, ensure_restore};
use crate::cli::WorkerArgs;
use crate::error::{AppError, Result};
use crate::identity::BusinessIdentity;
use crate::oracle::{WindowOracle, metrics_digest};
use crate::paths::RuntimeRoots;
use crate::profile;
use crate::resources::{self, ProcessIo};
use crate::runtime_config::{RuntimeConfig, expected_formats_digest};
use crate::worker_fault::WorkerFaultRuntime;
use crate::worker_latency::OperationLatencyRecorder;

#[derive(Debug, Clone)]
struct IngestOracle {
    tenant: String,
    claim_id: String,
    token: String,
    embedding: Vec<f32>,
    commit_seq: u64,
}

pub fn execute(args: &WorkerArgs) -> Result<Vec<u8>> {
    let roots = RuntimeRoots::existing(&args.roots)?;
    let control = WorkerControlIdentity::load(&roots.control)?;
    let plan = control.plan();
    let workload = control.workload();
    profile::validate_for_plan(plan, workload)?;
    if plan.architecture
        != Architecture::current()
            .ok_or_else(|| AppError::invalid("worker architecture is unsupported"))?
        || plan.expected_formats_digest != expected_formats_digest()
    {
        return Err(AppError::invalid(
            "worker architecture or expected format set differs from the plan",
        ));
    }
    if roots.volatile_test_only
        && plan.tier != cognivium_soak_certification::CertificationTier::Smoke
    {
        roots.reject_volatile()?;
    }
    let runtime = RuntimeConfig::new(&roots, workload)?;
    runtime.validate_plan(plan)?;
    let published =
        PublishedWorkerRequest::open(&roots.control, &args.soak_request, plan, workload)?;
    let request = published.request();
    let request_digest = request.digest(plan, workload)?;
    let started_unix_ms = unix_ms()?;
    if started_unix_ms < request.issued_unix_ms || started_unix_ms > request.deadline_unix_ms {
        return Err(AppError::invalid(
            "worker start time is outside its durable request",
        ));
    }
    let active_started = Instant::now();
    let process_io = ProcessIo::capture()?;
    let mut oracle = WindowOracle::new(request_digest);
    let mut operation_latency = OperationLatencyRecorder::default();
    let database_identity_digest = runtime.database_identity(plan.run_id)?;

    let faults = WorkerFaultRuntime::from_args(args)?;
    let mut database_config = runtime.database_config()?;
    faults.configure_database(&mut database_config);
    let database = Database::open(database_config)?;
    let physical_open_head = database.metrics()?.commit_seq;
    let logical_before = request.expected_database_head.unwrap_or(0);
    if request.sequence == 0
        && (request.expected_database_head.is_some()
            || (request.attempt == 1 && physical_open_head != 0))
    {
        return Err(AppError::invalid(
            "the first core soak window requires a new empty database",
        ));
    }
    let maximum_window_head = logical_before
        .checked_add(u64::from(workload.ingests_per_window))
        .ok_or_else(|| AppError::limit("window database head bound overflows"))?;
    if physical_open_head < logical_before || physical_open_head > maximum_window_head {
        return Err(AppError::corrupt(
            "database head contains writes not provable by this window",
        ));
    }

    let mut operations = OperationCounts::default();
    let ingests = execute_ingests(
        &database,
        plan.run_id,
        plan,
        workload,
        request,
        logical_before,
        &mut oracle,
        &mut operations,
        &mut operation_latency,
        &faults,
    )?;
    let database_head_after = database.metrics()?.commit_seq;
    if database_head_after != maximum_window_head {
        return Err(AppError::corrupt(
            "stable ingest replay did not converge to the exact window head",
        ));
    }

    execute_current_queries(
        &database,
        workload,
        database_head_after,
        &ingests,
        &mut oracle,
        &mut operations,
        &mut operation_latency,
    )?;
    execute_historical_queries(
        &database,
        workload,
        &ingests,
        &mut oracle,
        &mut operations,
        &mut operation_latency,
    )?;
    execute_retrieval_queries(
        &database,
        workload,
        &ingests,
        &mut oracle,
        &mut operations,
        &mut operation_latency,
    )?;

    if due(request.sequence, workload.checkpoint_every_windows)? {
        faults.before_checkpoint(&database)?;
        operation_latency.measure(OperationLatencyClass::Maintenance, || {
            database.checkpoint()?;
            require_head(&database, database_head_after, "checkpoint")?;
            faults.checkpoint_completed()?;
            oracle.maintenance(b"checkpoint", database_head_after, 1);
            Ok(())
        })?;
        operations.checkpoint = 1;
    }
    if due(request.sequence, workload.verify_every_windows)? {
        operation_latency.measure(OperationLatencyClass::Maintenance, || {
            let report = database.verify()?;
            if !report.valid || report.commit_seq != database_head_after {
                return Err(AppError::corrupt(
                    "full verification does not match the database head",
                ));
            }
            oracle.maintenance(
                b"verify",
                report.commit_seq,
                u64::try_from(report.transaction_count)
                    .map_err(|_| AppError::limit("verification transaction count exceeds u64"))?,
            );
            Ok(())
        })?;
        operations.verify = 1;
    }

    let mut backup = None;
    if due(request.sequence, workload.backup_every_windows)? {
        let evidence = operation_latency.measure(OperationLatencyClass::Maintenance, || {
            let evidence = ensure_backup(
                &database,
                &runtime,
                &faults,
                request.sequence,
                database_head_after,
            )?;
            faults.backup_completed()?;
            oracle.maintenance(b"backup", database_head_after, evidence.files);
            oracle.maintenance(b"backup_bytes", database_head_after, evidence.bytes);
            Ok(evidence)
        })?;
        operations.backup = 1;
        backup = Some(evidence);
    }
    if due(request.sequence, workload.restore_every_windows)? {
        let evidence = backup
            .as_ref()
            .ok_or_else(|| AppError::corrupt("restore cadence has no same-window backup"))?;
        let representative = ingests
            .first()
            .ok_or_else(|| AppError::corrupt("restore has no representative ingest"))?;
        let retrieval = retrieval_request(workload, representative)?;
        let claim_id = representative.claim_id.clone();
        let tenant = representative.tenant.clone();
        operation_latency.measure(OperationLatencyClass::Maintenance, || {
            let restored = ensure_restore(
                &runtime,
                &faults,
                &evidence.path,
                request.sequence,
                database_head_after,
                |restored_database| {
                    let result = restored_database.retrieve(&tenant, &retrieval)?;
                    validate_retrieval(&result, &claim_id, database_head_after)
                },
            )?;
            faults.restore_completed()?;
            oracle.maintenance(b"restore", database_head_after, restored.files);
            oracle.maintenance(b"restore_bytes", database_head_after, restored.bytes);
            Ok(())
        })?;
        operations.restore = 1;
    }
    operations.process_restart = 1;

    let expected_counts = workload.expected_operation_counts(request.sequence)?;
    if operations != expected_counts {
        return Err(AppError::corrupt(
            "executed operation counts differ from the immutable workload",
        ));
    }
    let final_metrics = database.metrics()?;
    if final_metrics.commit_seq != database_head_after {
        return Err(AppError::corrupt(
            "database head changed while final evidence was collected",
        ));
    }
    let stable_metrics_digest = metrics_digest(&final_metrics);
    drop(database);

    let resources = resources::observe(process_io, &roots.control, &roots.database)?;
    if resources.control_bytes > plan.limits.max_control_bytes {
        return Err(AppError::limit(
            "observed control bytes exceed the immutable plan",
        ));
    }
    let (oracle_digest, result_distribution_digest) = oracle.finish();
    let finished_unix_ms = unix_ms()?;
    let active_ns = u64::try_from(active_started.elapsed().as_nanos())
        .map_err(|_| AppError::limit("worker active duration exceeds u64"))?
        .max(1);
    if finished_unix_ms < started_unix_ms || finished_unix_ms > request.deadline_unix_ms {
        return Err(AppError::invalid(
            "worker completion time is outside its durable request",
        ));
    }
    let operation_latency = operation_latency.finish(operations, active_ns)?;
    let receipt = WindowReceipt {
        request_digest,
        database_head_before: logical_before,
        database_head_after,
        started_unix_ms,
        finished_unix_ms,
        active_ns,
        operations,
        operation_latency,
        resources,
        oracle_digest,
        metrics_digest: stable_metrics_digest,
        database_identity_digest,
        result_distribution_digest,
        degradation_mask: 0,
    };
    Ok(receipt.encode(plan, workload, request)?)
}

#[allow(clippy::too_many_arguments)]
fn execute_ingests(
    database: &Database,
    run_id: [u8; 16],
    plan: &cognivium_soak_certification::SoakPlan,
    workload: &WorkloadPlan,
    request: &cognivium_soak_certification::WindowRequest,
    logical_before: u64,
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
    faults: &WorkerFaultRuntime,
) -> Result<Vec<IngestOracle>> {
    let mut output = Vec::with_capacity(workload.ingests_per_window as usize);
    for ordinal in 0..workload.ingests_per_window {
        let identity = BusinessIdentity::ingest(plan, workload, request, ordinal)?;
        let tenant = identity.tenant();
        let key = identity.idempotency_key(run_id);
        let input = observation(&identity, workload)?;
        let expected_commit = logical_before
            .checked_add(u64::from(ordinal))
            .and_then(|value| value.checked_add(1))
            .ok_or_else(|| AppError::limit("ingest commit sequence overflows"))?;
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
        output.push(IngestOracle {
            token: identity.token(),
            embedding: identity.embedding(workload.embedding_dimensions),
            tenant,
            claim_id: replay.claim_ids[0].clone(),
            commit_seq: replay.commit_seq,
        });
    }
    Ok(output)
}

fn execute_current_queries(
    database: &Database,
    workload: &WorkloadPlan,
    expected_head: u64,
    ingests: &[IngestOracle],
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
) -> Result<()> {
    for ordinal in 0..workload.current_queries_per_window {
        let item = &ingests[ordinal as usize % ingests.len()];
        let query = format!(
            "MATCH (c:Claim) RETURN c.id ORDER BY c.id LIMIT {}",
            workload.max_results_per_operation
        );
        operation_latency.measure(OperationLatencyClass::Query, || {
            let response = database.query(&item.tenant, &query_request(workload, query)?)?;
            if response.snapshot_seq != expected_head
                || response.rows.is_empty()
                || response.plan.degraded
            {
                return Err(AppError::corrupt(
                    "current query did not return an undegraded current snapshot",
                ));
            }
            oracle.query(b"current", &response)?;
            Ok(())
        })?;
        operations.query = operations
            .query
            .checked_add(1)
            .ok_or_else(|| AppError::limit("query operation count overflows"))?;
    }
    Ok(())
}

fn execute_historical_queries(
    database: &Database,
    workload: &WorkloadPlan,
    ingests: &[IngestOracle],
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
) -> Result<()> {
    let first = ingests
        .first()
        .ok_or_else(|| AppError::corrupt("historical query has no fixed snapshot"))?;
    for _ in 0..workload.historical_queries_per_window {
        let query = format!(
            "MATCH (c:Claim) AS OF SYSTEM TIME {} RETURN c.id ORDER BY c.id LIMIT {}",
            first.commit_seq, workload.max_results_per_operation
        );
        operation_latency.measure(OperationLatencyClass::Query, || {
            let response = database.query(&first.tenant, &query_request(workload, query)?)?;
            if response.snapshot_seq != first.commit_seq
                || response.rows.is_empty()
                || response.plan.degraded
            {
                return Err(AppError::corrupt(
                    "historical query did not preserve its fixed old snapshot",
                ));
            }
            oracle.query(b"historical", &response)?;
            Ok(())
        })?;
        operations.historical_query = operations
            .historical_query
            .checked_add(1)
            .ok_or_else(|| AppError::limit("historical query count overflows"))?;
    }
    Ok(())
}

fn execute_retrieval_queries(
    database: &Database,
    workload: &WorkloadPlan,
    ingests: &[IngestOracle],
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
) -> Result<()> {
    let expected_head = database.metrics()?.commit_seq;
    for ordinal in 0..workload.retrieval_queries_per_window {
        let item = &ingests[ordinal as usize % ingests.len()];
        operation_latency.measure(OperationLatencyClass::Query, || {
            let response = database.retrieve(&item.tenant, &retrieval_request(workload, item)?)?;
            validate_retrieval(&response, &item.claim_id, expected_head)?;
            oracle.retrieval(&response);
            Ok(())
        })?;
        operations.query = operations
            .query
            .checked_add(1)
            .ok_or_else(|| AppError::limit("retrieval operation count overflows"))?;
    }
    Ok(())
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

fn query_request(workload: &WorkloadPlan, cypher: String) -> Result<QueryRequest> {
    let max_rows = usize::try_from(workload.max_results_per_operation)
        .map_err(|_| AppError::limit("query row limit exceeds this platform"))?;
    let max_scan_rows = usize::try_from(workload.max_query_scan_rows)
        .map_err(|_| AppError::limit("query scan limit exceeds this platform"))?;
    let max_join_build_rows = usize::try_from(workload.max_query_join_rows)
        .map_err(|_| AppError::limit("query join limit exceeds this platform"))?;
    Ok(QueryRequest {
        cypher,
        parameters: BTreeMap::new(),
        valid_time: Some(1),
        max_rows,
        max_scan_rows,
        max_join_build_rows,
        max_path_frontier: max_join_build_rows,
        max_expanded_edges: max_scan_rows,
        max_sort_rows: max_scan_rows,
        deadline_ms: workload.window_deadline_ms.min(30_000),
        consistency: "strict".into(),
    })
}

fn retrieval_request(workload: &WorkloadPlan, item: &IngestOracle) -> Result<RetrievalRequest> {
    let maximum = usize::try_from(workload.max_results_per_operation)
        .map_err(|_| AppError::limit("retrieval result limit exceeds this platform"))?;
    Ok(RetrievalRequest {
        query: item.token.clone(),
        query_vector: item.embedding.clone(),
        max_hops: 1,
        max_candidates: maximum,
        max_evidence: maximum,
        valid_time: Some(1),
        snapshot_seq: None,
        mode: RetrievalMode::Strict,
    })
}

fn validate_retrieval(
    response: &EvidenceBundle,
    expected_claim: &str,
    expected_head: u64,
) -> Result<()> {
    if response.snapshot_seq != expected_head
        || response.truncated
        || !response.degradation.is_empty()
        || response.trace.index_degradation_reason.is_some()
        || !response
            .facts
            .iter()
            .any(|fact| fact.claim.id == expected_claim)
    {
        return Err(AppError::corrupt(
            "strict retrieval did not return its stable claim without degradation",
        ));
    }
    Ok(())
}

fn require_head(database: &Database, expected: u64, operation: &str) -> Result<()> {
    if database.metrics()?.commit_seq != expected {
        return Err(AppError::corrupt(format!(
            "database head changed during {operation}"
        )));
    }
    Ok(())
}

fn due(sequence: u64, period: u32) -> Result<bool> {
    sequence
        .checked_add(1)
        .map(|ordinal| period != 0 && ordinal.is_multiple_of(u64::from(period)))
        .ok_or_else(|| AppError::limit("workload sequence overflows"))
}

fn unix_ms() -> Result<u64> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| AppError::invalid("system clock is before the Unix epoch"))?
            .as_millis(),
    )
    .map_err(|_| AppError::limit("Unix time exceeds u64 milliseconds"))
}
