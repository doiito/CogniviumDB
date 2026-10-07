use clap::Parser;
use cognivium_index_catalog::LifecycleState;
use cognivium_soak_certification::{OperationCounts, SoakPlan, WindowRequest, WorkloadPlan};
use cogniviumdb::Database;

use super::indexes::ActiveIndexExpectations;
use super::{BusinessWitness, graph, indexes, knowledge, memory, retrieval};
use crate::cli::{Cli, Command};
use crate::oracle::WindowOracle;
use crate::profile;
use crate::window_program::WindowProgram;
use crate::worker_fault::WorkerFaultRuntime;
use crate::worker_latency::OperationLatencyRecorder;

pub(super) fn issued_unix_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

pub(super) fn plan_and_workload() -> (SoakPlan, WorkloadPlan) {
    plan_and_workload_with_max_events(None)
}

pub(super) fn plan_and_workload_for_windows(max_events: u64) -> (SoakPlan, WorkloadPlan) {
    plan_and_workload_with_max_events(Some(max_events))
}

fn plan_and_workload_with_max_events(max_events: Option<u64>) -> (SoakPlan, WorkloadPlan) {
    let mut arguments = vec![
        "cognivium-soak".to_owned(),
        "init".to_owned(),
        "--control-root".to_owned(),
        "/control".to_owned(),
        "--database-root".to_owned(),
        "/database".to_owned(),
        "--backup-root".to_owned(),
        "/backup".to_owned(),
        "--restore-root".to_owned(),
        "/restore".to_owned(),
        "--revision".to_owned(),
        "0123456789012345678901234567890123456789".to_owned(),
        "--profile".to_owned(),
        "production-complete".to_owned(),
    ];
    if let Some(max_events) = max_events {
        arguments.push("--max-events".to_owned());
        arguments.push(max_events.to_string());
    }
    let cli = Cli::try_parse_from(arguments).unwrap();
    let Command::Init(args) = cli.command else {
        panic!("expected init command");
    };
    let workload = profile::build_workload(&args).unwrap();
    let plan = profile::build_plan(&args, &workload, [31; 32], [32; 16]).unwrap();
    (plan, workload)
}

pub(super) fn execute_business(
    database: &Database,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    program: &WindowProgram,
) -> Vec<BusinessWitness> {
    let mut oracle = WindowOracle::new([33; 32]);
    let mut operations = OperationCounts::default();
    let mut latency = OperationLatencyRecorder::default();
    let witnesses = knowledge::execute(
        database,
        plan,
        workload,
        request,
        program,
        &mut oracle,
        &mut operations,
        &mut latency,
        &WorkerFaultRuntime::default(),
    )
    .unwrap();
    assert_eq!(operations.ingest, u64::from(workload.ingests_per_window));
    latency.finish(operations, u64::MAX).unwrap();
    let _ = oracle.finish();
    witnesses
}

pub(super) fn execute_memory(
    database: &Database,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    program: &WindowProgram,
) {
    let mut oracle = WindowOracle::new([34; 32]);
    let mut operations = OperationCounts::default();
    let mut latency = OperationLatencyRecorder::default();
    memory::execute_writes(
        database,
        workload,
        request,
        program,
        &mut oracle,
        &mut operations,
        &mut latency,
    )
    .unwrap();
    assert_eq!(
        operations.memory_operation,
        workload
            .expected_operation_counts(request.sequence)
            .unwrap()
            .memory_operation
    );
    latency.finish(operations, u64::MAX).unwrap();
    let _ = oracle.finish();
}

pub(super) fn execute_index(
    database: &Database,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    program: &WindowProgram,
) -> Option<ActiveIndexExpectations> {
    execute_index_with_runtime(database, plan, workload, request, program, None)
}

pub(super) fn execute_index_with_runtime(
    database: &Database,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    program: &WindowProgram,
    runtime: Option<&crate::runtime_config::RuntimeConfig>,
) -> Option<ActiveIndexExpectations> {
    let mut oracle = WindowOracle::new([35; 32]);
    let mut operations = OperationCounts::default();
    let mut latency = OperationLatencyRecorder::default();
    let expectation = indexes::execute(
        database,
        plan,
        workload,
        request,
        program,
        runtime,
        &mut oracle,
        &mut operations,
        &mut latency,
    )
    .unwrap_or_else(|error| {
        let metrics = database.metrics().unwrap();
        panic!(
            "index window {} head {} failed: {error}; parent={:?}, provider={:?}, profile_rejections={}, build_rejections={}",
            request.sequence + 1,
            metrics.commit_seq,
            metrics.resource_governor.retained_memory,
            metrics.index_provider_memory,
            metrics.index_provider_external_profile_rejections_total,
            metrics.index_provider_external_build_rejections_total,
        );
    });
    assert_eq!(
        operations.index_operation,
        workload
            .expected_operation_counts(request.sequence)
            .unwrap()
            .index_operation
    );
    assert_eq!(
        operations.graph_query,
        workload
            .expected_operation_counts(request.sequence)
            .unwrap()
            .graph_query
            - u64::from(workload.graph_queries_per_window)
    );
    latency.finish(operations, u64::MAX).unwrap();
    let _ = oracle.finish();
    expectation
}

pub(super) fn execute_retrieval(
    database: &Database,
    workload: &WorkloadPlan,
    head: u64,
    witnesses: &[BusinessWitness],
    expectation: &ActiveIndexExpectations,
) -> ([u8; 32], [u8; 32]) {
    let mut oracle = WindowOracle::new([36; 32]);
    let mut operations = OperationCounts::default();
    let mut latency = OperationLatencyRecorder::default();
    retrieval::execute(
        database,
        workload,
        head,
        witnesses,
        Some(expectation),
        &mut oracle,
        &mut operations,
        &mut latency,
    )
    .unwrap();
    assert_eq!(
        operations.query,
        u64::from(workload.current_queries_per_window + workload.retrieval_queries_per_window)
    );
    latency.finish(operations, u64::MAX).unwrap();
    oracle.finish()
}

pub(super) fn execute_graph(
    database: &Database,
    workload: &WorkloadPlan,
    head: u64,
    witnesses: &[BusinessWitness],
    expectation: &ActiveIndexExpectations,
) -> ([u8; 32], [u8; 32]) {
    let mut oracle = WindowOracle::new([37; 32]);
    let mut operations = OperationCounts::default();
    let mut latency = OperationLatencyRecorder::default();
    graph::execute(
        database,
        workload,
        head,
        witnesses,
        Some(expectation),
        &mut oracle,
        &mut operations,
        &mut latency,
    )
    .unwrap();
    assert_eq!(
        operations.graph_query,
        u64::from(workload.graph_queries_per_window)
    );
    latency.finish(operations, u64::MAX).unwrap();
    oracle.finish()
}

pub(super) fn active_generation(database: &Database, index_id: &str) -> u64 {
    database
        .index_generations("system", index_id)
        .unwrap()
        .into_iter()
        .find(|record| record.state == LifecycleState::Active)
        .unwrap()
        .descriptor
        .generation
        .0
}
