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

pub(super) fn plan_and_workload() -> (SoakPlan, WorkloadPlan) {
    let cli = Cli::try_parse_from([
        "cognivium-soak",
        "init",
        "--control-root",
        "/control",
        "--database-root",
        "/database",
        "--backup-root",
        "/backup",
        "--restore-root",
        "/restore",
        "--revision",
        "0123456789012345678901234567890123456789",
        "--profile",
        "production-complete",
    ])
    .unwrap();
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
    let mut oracle = WindowOracle::new([35; 32]);
    let mut operations = OperationCounts::default();
    let mut latency = OperationLatencyRecorder::default();
    let expectation = indexes::execute(
        database,
        plan,
        workload,
        request,
        program,
        &mut oracle,
        &mut operations,
        &mut latency,
    )
    .unwrap();
    assert_eq!(
        operations.index_operation,
        workload
            .expected_operation_counts(request.sequence)
            .unwrap()
            .index_operation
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
) {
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
    let _ = oracle.finish();
}

pub(super) fn execute_graph(
    database: &Database,
    workload: &WorkloadPlan,
    head: u64,
    witnesses: &[BusinessWitness],
    expectation: &ActiveIndexExpectations,
) {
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
    let _ = oracle.finish();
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
