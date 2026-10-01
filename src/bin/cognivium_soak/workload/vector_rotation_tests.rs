use clap::Parser;
use cognivium_index_api::IndexIntegrityDepth;
use cognivium_index_catalog::LifecycleState;
use cognivium_soak_certification::{OperationCounts, WindowRequest};
use cogniviumdb::{Database, DatabaseConfig};

use super::indexes::ActiveIndexExpectation;
use super::{indexes, knowledge, memory, retrieval};
use crate::cli::{Cli, Command};
use crate::oracle::WindowOracle;
use crate::profile;
use crate::window_program::{ProgramKind, WindowProgram};
use crate::worker_fault::WorkerFaultRuntime;
use crate::worker_latency::OperationLatencyRecorder;

fn plan_and_workload() -> (
    cognivium_soak_certification::SoakPlan,
    cognivium_soak_certification::WorkloadPlan,
) {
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

fn execute_business(
    database: &Database,
    plan: &cognivium_soak_certification::SoakPlan,
    workload: &cognivium_soak_certification::WorkloadPlan,
    request: &WindowRequest,
    program: &WindowProgram,
) -> Vec<super::BusinessWitness> {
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

fn execute_memory(
    database: &Database,
    workload: &cognivium_soak_certification::WorkloadPlan,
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

fn execute_index(
    database: &Database,
    plan: &cognivium_soak_certification::SoakPlan,
    workload: &cognivium_soak_certification::WorkloadPlan,
    request: &WindowRequest,
    program: &WindowProgram,
) -> Option<ActiveIndexExpectation> {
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

fn execute_retrieval(
    database: &Database,
    workload: &cognivium_soak_certification::WorkloadPlan,
    head: u64,
    witnesses: &[super::BusinessWitness],
    expectation: ActiveIndexExpectation,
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

fn active_generation(database: &Database, index_id: &str) -> u64 {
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

#[test]
fn production_eighth_window_rotates_quantized_vector_reopens_and_restores() {
    let (plan, workload) = plan_and_workload();
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("production-vector-window-7");
    let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let issued = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let expected_heads = [20, 44, 64, 91, 111, 135, 155, 182];
    let mut head = 0;
    let mut latest = Vec::new();
    let mut final_expectation = None;
    for sequence in 0..8 {
        let previous_event_digest = if sequence == 0 {
            [0; 32]
        } else {
            [u8::try_from(sequence + 40).unwrap(); 32]
        };
        let request = WindowRequest::new(
            &plan,
            &workload,
            sequence,
            1,
            previous_event_digest,
            (sequence != 0).then_some(head),
            (sequence != 0).then_some([49; 32]),
            issued + sequence,
        )
        .unwrap();
        let program = WindowProgram::build(
            ProgramKind::ProductionComplete,
            &plan,
            &workload,
            &request,
            head,
        )
        .unwrap();
        latest = execute_business(&database, &plan, &workload, &request, &program);
        execute_memory(&database, &workload, &request, &program);
        let expectation = execute_index(&database, &plan, &workload, &request, &program);
        head = program.database_head_after();
        assert_eq!(head, expected_heads[sequence as usize]);
        assert_eq!(database.metrics().unwrap().commit_seq, head);
        if let Some(expectation) = expectation {
            execute_retrieval(&database, &workload, head, &latest, expectation);
            final_expectation = Some(expectation);
        }
    }

    let expectation = final_expectation.unwrap();
    assert_eq!(expectation.generation(), 2);
    assert_eq!(head, 182);
    assert_eq!(active_generation(&database, "claim-fulltext"), 2);
    assert_eq!(active_generation(&database, "claim-vector"), 2);
    let vector = database
        .index_generations("system", "claim-vector")
        .unwrap()
        .into_iter()
        .find(|record| record.state == LifecycleState::Active)
        .unwrap();
    assert_eq!(
        vector.descriptor.provider.as_str(),
        "builtin.vector.paged-exact"
    );
    assert_eq!(vector.descriptor.format.major, 1);
    assert_eq!(vector.descriptor.format.minor, 3);
    let config: serde_json::Value = serde_json::from_slice(&vector.provider_config).unwrap();
    assert_eq!(
        config["candidate_quantization"]["provider_id"],
        "builtin.vector.segmented-rabitq4"
    );
    assert_eq!(config["candidate_quantization"]["exact_scan_threshold"], 1);
    assert_eq!(
        config["partitioning"]["provider_id"],
        "builtin.vector.partition.centroid"
    );
    let metrics = database.metrics().unwrap();
    assert_eq!(metrics.claim_vector_index_generation, 2);
    assert!(metrics.paged_vector_io.quantized_queries > 0);
    assert!(metrics.paged_vector_io.quantized_code_records > 0);
    assert!(metrics.paged_vector_io.quantized_code_pages > 0);
    assert!(metrics.paged_vector_io.quantized_code_bytes > 0);
    assert_eq!(metrics.paged_vector_io.budget_aborts, 0);
    assert_eq!(metrics.paged_vector_io.deadline_aborts, 0);
    let verification = database.verify().unwrap();
    assert!(verification.valid);
    let vector_scrub = verification
        .index_scrubs
        .iter()
        .find(|scrub| scrub.index_id.as_str() == "claim-vector")
        .unwrap();
    assert_eq!(vector_scrub.generation.0, 2);
    assert_eq!(
        vector_scrub.integrity.depth,
        IndexIntegrityDepth::FullArtifact
    );
    assert_eq!(vector_scrub.integrity.checked_files, 6);

    let backup_manifest = database.backup(&backup).unwrap();
    assert_eq!(backup_manifest.commit_seq, head);
    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    assert_eq!(restored.metrics().unwrap().commit_seq, head);
    assert_eq!(active_generation(&restored, "claim-vector"), 2);
    execute_retrieval(&restored, &workload, head, &latest, expectation);
    assert!(restored.verify().unwrap().valid);
    drop(restored);
    drop(database);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(reopened.metrics().unwrap().commit_seq, head);
    assert_eq!(active_generation(&reopened, "claim-fulltext"), 2);
    assert_eq!(active_generation(&reopened, "claim-vector"), 2);
    execute_retrieval(&reopened, &workload, head, &latest, expectation);
    assert!(reopened.verify().unwrap().valid);
}
