//! Real durable prefixes for bootstrap, repeat refresh, and changed-source refresh.
use cognivium_soak_certification::{OperationCounts, WindowRequest};
use cogniviumdb::DatabaseConfig;

use super::*;
use crate::window_program::{LifecyclePurpose, ProgramKind};
use crate::worker_latency::OperationLatencyRecorder;
use crate::workload::indexes::executor;
use crate::workload::rotation_expectations::{default_generation_after, default_head_after};
use crate::workload::rotation_test_support::{
    execute_business, execute_graph, execute_index, execute_memory, execute_retrieval, issued_unix_ms,
    plan_and_workload_for_windows,
};

#[allow(clippy::too_many_arguments)]
fn resume(
    database: &Database,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    program: &WindowProgram,
) -> (
    super::super::oracle::ActiveIndexExpectations,
    ([u8; 32], [u8; 32]),
) {
    let mut oracle = WindowOracle::new([137; 32]);
    let mut operations = OperationCounts::default();
    let mut latency = OperationLatencyRecorder::default();
    let expectation = executor::execute(
        database,
        plan,
        workload,
        request,
        program,
        None,
        &mut oracle,
        &mut operations,
        &mut latency,
    )
    .unwrap()
    .unwrap();
    assert_eq!(operations.index_operation, 1);
    assert_eq!(operations.graph_query, 1);
    let _ = latency.finish(operations, u64::MAX).unwrap();
    (expectation, oracle.finish())
}

#[test]
fn periodic_bootstrap_and_refresh_committed_prefixes_reopen_exactly() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(directory.path().join("live"))).unwrap();
    let (plan, workload) = plan_and_workload_for_windows(16);
    let mut head = 0;
    let mut cases = 0;
    for sequence in 0..12 {
        let request = WindowRequest::new(
            &plan,
            &workload,
            sequence,
            1,
            if sequence == 0 { [0; 32] } else { [131; 32] },
            (sequence != 0).then_some(head),
            (sequence != 0).then_some([132; 32]),
            issued_unix_ms(),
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
        let witnesses = execute_business(&database, &plan, &workload, &request, &program);
        execute_memory(&database, &workload, &request, &program);
        for action in program.maintenance_plan().unwrap().actions().copied() {
            if action.purpose() != LifecyclePurpose::Rotation {
                let spec = *spec_for_slot(action.slot()).unwrap();
                let seed = directory
                    .path()
                    .join(format!("seed-{sequence}-{}", action.slot()));
                database.backup(&seed).unwrap();
                let [build, activate, reclaim] = action.mutations(&program).unwrap();
                for prefix in 1..=3 {
                    let path = directory
                        .path()
                        .join(format!("prefix-{sequence}-{}-{prefix}", action.slot()));
                    cognivium_backup_local::seed_verified_snapshot(
                        &seed,
                        &path,
                        &Default::default(),
                    )
                    .unwrap();
                    let config = DatabaseConfig::new(&path);
                    let partial = Database::open(config.clone()).unwrap();
                    assert_eq!(
                        partial.metrics().unwrap().commit_seq,
                        build.expected_commit_seq - 1
                    );
                    let provider = provider_config(
                        &spec,
                        &plan,
                        &workload,
                        config_context(&partial, spec).unwrap(),
                    )
                    .unwrap();
                    let built = partial
                        .build_index_generation(
                            "system",
                            &build.idempotency_key,
                            &IndexBuildRequest {
                                index_id: spec.index_id.into(),
                                provider: spec.provider.into(),
                                config: provider,
                            },
                        )
                        .unwrap();
                    assert_eq!(built.commit_seq, build.expected_commit_seq);
                    assert_eq!(
                        built.version,
                        default_generation_after(spec.index_id, sequence + 1)
                    );
                    let records = partial.index_generations("system", spec.index_id).unwrap();
                    let target = generation(&records, built.version).unwrap();
                    let predecessor = activation_predecessor(&records, target).unwrap();
                    if prefix >= 2 {
                        let response = partial
                            .activate_index_generation(
                                "system",
                                spec.index_id,
                                &activate.idempotency_key,
                                &IndexActivationRequest {
                                    generation: built.version,
                                    expected_active_generation: predecessor,
                                },
                            )
                            .unwrap();
                        assert_eq!(response.commit_seq, activate.expected_commit_seq);
                    }
                    if prefix == 3 {
                        let response = partial
                            .reclaim_index_generations(
                                "system",
                                spec.index_id,
                                &reclaim.idempotency_key,
                                &IndexReclaimRequest {
                                    retain_retired_generations: 0,
                                    minimum_retired_commits: 0,
                                    max_reclaims: 256,
                                    quarantine_grace_seconds: RECLAIM_QUARANTINE_GRACE_SECONDS,
                                },
                            )
                            .unwrap();
                        assert_eq!(response.transaction.commit_seq, reclaim.expected_commit_seq);
                    }
                    assert_eq!(
                        partial.metrics().unwrap().commit_seq,
                        build.expected_commit_seq - 1 + prefix,
                    );
                    drop(partial);
                    let reopened = Database::open(config).unwrap();
                    let first = resume(&reopened, &plan, &workload, &request, &program);
                    let second = resume(&reopened, &plan, &workload, &request, &program);
                    assert_eq!(first, second);
                    assert_eq!(
                        reopened.metrics().unwrap().commit_seq,
                        default_head_after(sequence + 1)
                    );
                    for index in ["claim-graph", "claim-graph-analytics"] {
                        assert_eq!(
                            first.0.generation_for(index),
                            Some(default_generation_after(index, sequence + 1))
                        );
                    }
                    // Preserve production query ordering: retrieval proves a real
                    // immutable vector-code scan before later GraphRAG may use delta only.
                    execute_retrieval(
                        &reopened,
                        &workload,
                        default_head_after(sequence + 1),
                        &witnesses,
                        &first.0,
                    );
                    execute_graph(
                        &reopened,
                        &workload,
                        default_head_after(sequence + 1),
                        &witnesses,
                        &first.0,
                    );
                    cases += 1;
                }
            }
            execute_lifecycle(
                &database,
                &plan,
                &workload,
                action,
                &program,
                None,
                &mut WindowOracle::new([133; 32]),
            )
            .unwrap();
        }
        // Full coordinator replay after each manually completed suffix. Non-due windows
        // also verify that prior analytics become stale after real business writes.
        let expectation = execute_index(&database, &plan, &workload, &request, &program);
        head = default_head_after(sequence + 1);
        assert_eq!(program.database_head_after(), head);
        assert_eq!(database.metrics().unwrap().commit_seq, head);
        if let Some(expectation) = expectation {
            execute_retrieval(&database, &workload, head, &witnesses, &expectation);
            execute_graph(&database, &workload, head, &witnesses, &expectation);
        }
    }
    assert_eq!(cases, 12); // bootstrap plus three distinct periodic refreshes, each 1/2/3 commits.
}
