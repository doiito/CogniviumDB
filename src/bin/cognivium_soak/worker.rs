use std::time::{Instant, SystemTime, UNIX_EPOCH};

use cognivium_soak_certification::{
    Architecture, OperationCounts, WindowReceipt, WorkerControlIdentity,
};
use cognivium_soak_process::PublishedWorkerRequest;
use cogniviumdb::Database;

use crate::cli::WorkerArgs;
use crate::error::{AppError, Result};
use crate::oracle::{WindowOracle, metrics_digest};
use crate::paths::RuntimeRoots;
use crate::profile;
use crate::resources::{self, ProcessIo};
use crate::runtime_config::{RuntimeConfig, validate_expected_formats};
use crate::worker_fault::WorkerFaultRuntime;
use crate::worker_latency::OperationLatencyRecorder;

pub fn execute(args: &WorkerArgs) -> Result<Vec<u8>> {
    let roots = RuntimeRoots::existing(&args.roots)?;
    let control = WorkerControlIdentity::load(&roots.control)?;
    let plan = control.plan();
    let workload = control.workload();
    validate_expected_formats(plan)?;
    profile::validate_for_plan(plan, workload)?;
    profile::ensure_execution_ready(workload)?;
    if plan.architecture
        != Architecture::current()
            .ok_or_else(|| AppError::invalid("worker architecture is unsupported"))?
    {
        return Err(AppError::invalid(
            "worker architecture differs from the plan",
        ));
    }
    if roots.volatile_test_only
        && plan.tier != cognivium_soak_certification::CertificationTier::Smoke
    {
        roots.reject_volatile()?;
    }
    let sparse = args.roots.learned_sparse.load(&Default::default())?;
    let runtime = RuntimeConfig::new(&roots, workload, sparse)?;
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
    let window_program = profile::window_program(plan, workload, request, logical_before)?;
    let database_head_before = window_program.database_head_before();
    let maximum_window_head = window_program.database_head_after();
    if !window_program.contains_open_head(physical_open_head) {
        return Err(AppError::corrupt(
            "database head contains writes not provable by this window",
        ));
    }

    let mut operations = OperationCounts::default();
    let ingests = crate::workload::execute_business(
        &database,
        plan,
        workload,
        request,
        &window_program,
        &mut oracle,
        &mut operations,
        &mut operation_latency,
        &faults,
    )?;
    let mut index_expectation = None;
    if window_program.kind() == crate::window_program::ProgramKind::ProductionComplete {
        crate::workload::execute_memory_writes(
            &database,
            workload,
            request,
            &window_program,
            &mut oracle,
            &mut operations,
            &mut operation_latency,
        )?;
        index_expectation = crate::workload::execute_indexes(
            &database,
            plan,
            workload,
            request,
            &window_program,
            Some(&runtime),
            &mut oracle,
            &mut operations,
            &mut operation_latency,
        )?;
    }
    let database_head_after = database.metrics()?.commit_seq;
    if database_head_after != maximum_window_head {
        return Err(AppError::corrupt(
            "stable ingest replay did not converge to the exact window head",
        ));
    }

    crate::workload::execute_retrieval(
        &database,
        workload,
        database_head_after,
        &ingests,
        index_expectation.as_ref(),
        &mut oracle,
        &mut operations,
        &mut operation_latency,
    )?;
    crate::workload::execute_graph(
        &database,
        workload,
        database_head_after,
        &ingests,
        index_expectation.as_ref(),
        &mut oracle,
        &mut operations,
        &mut operation_latency,
    )?;
    crate::workload::execute_maintenance(
        &database,
        &runtime,
        &faults,
        request,
        workload,
        database_head_after,
        &ingests,
        index_expectation.as_ref(),
        &mut oracle,
        &mut operations,
        &mut operation_latency,
    )?;
    operations.process_restart = 1;

    let expected_counts = window_program.operations();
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
        database_head_before,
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

fn unix_ms() -> Result<u64> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| AppError::invalid("system clock is before the Unix epoch"))?
            .as_millis(),
    )
    .map_err(|_| AppError::limit("Unix time exceeds u64 milliseconds"))
}
