use cognivium_soak_certification::WindowRequest;
use cogniviumdb::Database;
use cogniviumdb::config::LearnedSparseConfigDocument;

use super::rotation_expectations::default_head_after;
use super::rotation_test_support::{
    execute_business, execute_graph, execute_index_with_runtime, execute_memory, execute_retrieval,
    issued_unix_ms, plan_and_workload_for_windows,
};
use super::sparse_inventory_tests::assert_all_eight;
use super::{BusinessWitness, retrieval};
use crate::assets::Fixture;
use crate::paths::RuntimeRoots;
use crate::runtime_config::RuntimeConfig;
use crate::window_program::{ProgramKind, WindowProgram};

#[test]
fn runtime_plan_drift_is_rejected_before_any_index_operation() {
    let directory = tempfile::tempdir().unwrap();
    let (plan, workload) = plan_and_workload_for_windows(36);
    let runtime = RuntimeConfig::new(
        &RuntimeRoots {
            control: directory.path().join("control"),
            database: directory.path().join("database"),
            backups: directory.path().join("backups"),
            restores: directory.path().join("restores"),
            volatile_test_only: false,
        },
        &workload,
        None,
    )
    .unwrap();
    let database = Database::open(runtime.database_config().unwrap()).unwrap();
    let request = WindowRequest::new(
        &plan,
        &workload,
        0,
        1,
        [0; 32],
        None,
        None,
        issued_unix_ms(),
    )
    .unwrap();
    let program = WindowProgram::build(
        ProgramKind::ProductionComplete,
        &plan,
        &workload,
        &request,
        0,
    )
    .unwrap();
    let mut oracle = crate::oracle::WindowOracle::new([1; 32]);
    let mut operations = cognivium_soak_certification::OperationCounts::default();
    let error = super::indexes::execute(
        &database,
        &plan,
        &workload,
        &request,
        &program,
        Some(&runtime),
        &mut oracle,
        &mut operations,
        &mut Default::default(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("immutable soak plan"));
    assert_eq!(
        operations,
        cognivium_soak_certification::OperationCounts::default()
    );
    assert_eq!(database.metrics().unwrap().commit_seq, 0);
    assert!(
        database
            .index_generations("system", "claim-sparse")
            .unwrap()
            .is_empty()
    );
}

struct PreserveOnFailure(Option<Fixture>);

impl Drop for PreserveOnFailure {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(fixture) = self.0.take()
        {
            eprintln!(
                "retained sparse rotation fixture: {}",
                fixture.directory.keep().display()
            );
        }
    }
}

#[test]
#[ignore = "requires pinned offline model and persistent root; explicitly run sparse rotation gate"]
fn real_offline_sparse_rotation_and_committed_prefixes() {
    real_rotation(false);
}

#[test]
#[ignore = "requires pinned offline model and persistent root; explicit document reuse arm"]
fn real_offline_sparse_rotation_with_document_reuse() {
    real_rotation(true);
}

fn real_rotation(enable_reuse: bool) {
    let guard = PreserveOnFailure(Some(Fixture::prepare()));
    let fixture = guard.0.as_ref().unwrap();
    let root = fixture.directory.path();
    let roots = RuntimeRoots {
        control: root.join("control"),
        database: root.join("database"),
        backups: root.join("backups"),
        restores: root.join("restores"),
        volatile_test_only: false,
    };
    let (mut plan, workload) = plan_and_workload_for_windows(68);
    let mut configured = crate::fixture_config::configured(&roots.database, fixture);
    if enable_reuse {
        configured.learned_sparse.as_mut().unwrap().document_reuse =
            cognivium_learned_sparse_cache::DocumentReuseConfig {
                maximum_entries: 4_096,
                memory_hard_bytes: 64 * 1024 * 1024,
            };
    }
    let document =
        LearnedSparseConfigDocument::new(configured.learned_sparse.unwrap(), &Default::default())
            .unwrap();
    let runtime = RuntimeConfig::new(&roots, &workload, Some(document)).unwrap();
    eprintln!(
        "real sparse rotation reuse_enabled={enable_reuse} config_digest={:?}",
        runtime.digest().unwrap()
    );
    plan.database_config_digest = runtime.digest().unwrap();
    runtime.validate_plan(&plan).unwrap();
    let config = runtime.database_config().unwrap();
    assert_eq!(
        config.resources.retained_memory_hard_bytes,
        4 * 1024 * 1024 * 1024
    );
    let mut database = Database::open(config).unwrap();
    let mut head = 0;
    let mut anchor = None;
    let mut prefixes = Vec::with_capacity(2);
    for sequence in 0..65 {
        let request = WindowRequest::new(
            &plan,
            &workload,
            sequence,
            1,
            if sequence == 0 { [0; 32] } else { [111; 32] },
            (sequence != 0).then_some(head),
            (sequence != 0).then_some([112; 32]),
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
        if sequence == 0 {
            anchor = Some(witnesses[0].clone());
        }
        if matches!(sequence, 31 | 63) {
            let expected_base = if sequence == 31 { 746 } else { 1495 };
            assert_eq!(database.metrics().unwrap().commit_seq, expected_base);
            let prefix_seed = root.join(format!("before-sparse-build-{}", sequence + 1));
            database.backup(&prefix_seed).unwrap();
            prefixes.push((
                request.clone(),
                program.clone(),
                witnesses.clone(),
                prefix_seed,
            ));
        }
        let expectation = execute_index_with_runtime(
            &database,
            &plan,
            &workload,
            &request,
            &program,
            Some(&runtime),
        );
        head = program.database_head_after();
        assert_eq!(head, default_head_after(sequence + 1));
        assert_eq!(database.metrics().unwrap().commit_seq, head);
        if let Some(expectation) = expectation {
            let retrieval_digest =
                execute_retrieval(&database, &workload, head, &witnesses, &expectation);
            let graph_digest = execute_graph(&database, &workload, head, &witnesses, &expectation);
            if matches!(sequence, 31 | 32 | 63 | 64) {
                assert_witness(&database, &workload, anchor.as_ref().unwrap(), &expectation);
                for witness in &witnesses {
                    assert_witness(&database, &workload, witness, &expectation);
                }
                execute_business(&database, &plan, &workload, &request, &program);
                execute_memory(&database, &workload, &request, &program);
                let replay = execute_index_with_runtime(
                    &database,
                    &plan,
                    &workload,
                    &request,
                    &program,
                    Some(&runtime),
                )
                .unwrap();
                assert_eq!(replay, expectation);
                assert_eq!(database.metrics().unwrap().commit_seq, head);
                assert_eq!(
                    execute_retrieval(&database, &workload, head, &witnesses, &replay),
                    retrieval_digest
                );
                assert_eq!(
                    execute_graph(&database, &workload, head, &witnesses, &replay),
                    graph_digest
                );
                assert_all_eight(&database, sequence + 1);
            }
            if matches!(sequence, 32 | 64) {
                database = super::sparse_recovery_tests::verify(
                    database,
                    &runtime,
                    &plan,
                    &workload,
                    &program,
                    &witnesses,
                    anchor.as_ref().unwrap(),
                    &expectation,
                    retrieval_digest,
                    graph_digest,
                    root,
                );
            }
        }
    }
    assert_eq!(prefixes.len(), 2);
    for (request, program, witnesses, seed) in prefixes {
        super::sparse_prefix_tests::verify(
            &runtime, &plan, &workload, &request, &program, &witnesses, &seed, root,
        );
    }
    eprintln!(
        "real sparse rotation: 65 windows, heads 752/772 and 1501/1521, two eight-slot cycles, six sparse committed prefixes, base/delta, both-cycle reopen and backup restore passed"
    );
}

pub(super) fn assert_witness(
    database: &Database,
    workload: &cognivium_soak_certification::WorkloadPlan,
    witness: &BusinessWitness,
    expectation: &super::indexes::ActiveIndexExpectations,
) {
    let probe = expectation.begin(database).unwrap();
    let response = database
        .retrieve(
            &witness.tenant,
            &retrieval::retrieval_request(workload, witness).unwrap(),
        )
        .unwrap();
    let proof = expectation
        .validate_retrieval(
            database,
            probe,
            &response,
            &witness.tenant,
            &witness.claim_id,
        )
        .unwrap()
        .expect("pinned real-model full-seed query must provide a saturated authority proof");
    assert_eq!(proof.count(), response.facts.len() as u64);
    let fact = response
        .facts
        .iter()
        .find(|fact| fact.claim.id == witness.claim_id)
        .unwrap();
    assert_eq!(fact.claim.tenant_id, witness.tenant);
    assert!(
        fact.channels
            .iter()
            .any(|channel| channel == "learned_sparse")
    );
    for fault in 0..4 {
        let mut wrong = response.clone();
        match fault {
            0 => wrong.facts[0].claim.tenant_id = "foreign-tenant".into(),
            1 => {
                for fact in &mut wrong.facts {
                    fact.channels.retain(|channel| channel != "learned_sparse");
                }
            }
            2 => wrong.truncated = true,
            _ => wrong.degradation.push("synthetic-degradation".into()),
        }
        assert!(
            expectation
                .validate_retrieval(database, probe, &wrong, &witness.tenant, &witness.claim_id)
                .is_err()
        );
    }
}
