use cognivium_index_api::IndexIntegrityDepth;
use cognivium_index_catalog::LifecycleState;
use cognivium_soak_certification::WindowRequest;
use cogniviumdb::Database;
use cogniviumdb::config::LearnedSparseConfigDocument;

use super::indexes::collect_active_expectations;
use super::rotation_test_support::{
    execute_business, execute_graph, execute_index_with_runtime, execute_memory, execute_retrieval,
    issued_unix_ms, plan_and_workload_for_windows,
};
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
    let (mut plan, workload) = plan_and_workload_for_windows(36);
    let configured = crate::fixture_config::configured(&roots.database, fixture);
    let document =
        LearnedSparseConfigDocument::new(configured.learned_sparse.unwrap(), &Default::default())
            .unwrap();
    let runtime = RuntimeConfig::new(&roots, &workload, Some(document)).unwrap();
    plan.database_config_digest = runtime.digest().unwrap();
    runtime.validate_plan(&plan).unwrap();
    let config = runtime.database_config().unwrap();
    assert_eq!(
        config.resources.retained_memory_hard_bytes,
        4 * 1024 * 1024 * 1024
    );
    let database = Database::open(config).unwrap();
    let prefix_seed = root.join("before-sparse-build");
    let mut head = 0;
    let mut anchor = None;
    let mut final_state = None;
    let mut prefix_state = None;
    for sequence in 0..33 {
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
        if sequence == 31 {
            assert_eq!(database.metrics().unwrap().commit_seq, 725);
            database.backup(&prefix_seed).unwrap();
            prefix_state = Some((request.clone(), program.clone(), witnesses.clone()));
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
        assert_eq!(database.metrics().unwrap().commit_seq, head);
        if let Some(expectation) = expectation {
            let retrieval_digest =
                execute_retrieval(&database, &workload, head, &witnesses, &expectation);
            let graph_digest = execute_graph(&database, &workload, head, &witnesses, &expectation);
            if sequence >= 31 {
                assert_eq!(head, if sequence == 31 { 728 } else { 748 });
                assert_sparse(&database, head);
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
            }
            final_state = Some((
                program,
                witnesses,
                expectation,
                retrieval_digest,
                graph_digest,
            ));
        }
    }
    let (program, witnesses, expectation, retrieval_digest, graph_digest) = final_state.unwrap();
    let backup = root.join("all-eight-backup");
    database.backup(&backup).unwrap();
    drop(database);
    let restored_root = root.join("all-eight-restored");
    cognivium_backup_local::seed_verified_snapshot(&backup, &restored_root, &Default::default())
        .unwrap();
    for config in [
        runtime.database_config().unwrap(),
        runtime.restored_database_config(&restored_root).unwrap(),
    ] {
        let reopened = Database::open(config).unwrap();
        assert_sparse(&reopened, 748);
        let unbound = collect_active_expectations(&reopened).unwrap().unwrap();
        assert!(unbound.begin(&reopened).is_err());
        assert!(
            unbound
                .clone()
                .bind_sparse_runtime(&reopened, None)
                .is_err()
        );
        let bound = unbound
            .bind_query_plan(&plan, &workload)
            .unwrap()
            .bind_memory_window(&workload, &program)
            .unwrap()
            .bind_sparse_runtime(&reopened, runtime.learned_sparse())
            .unwrap();
        assert_eq!(bound, expectation);
        assert_eq!(
            execute_retrieval(&reopened, &workload, 748, &witnesses, &bound),
            retrieval_digest
        );
        assert_eq!(
            execute_graph(&reopened, &workload, 748, &witnesses, &bound),
            graph_digest
        );
        assert_witness(&reopened, &workload, anchor.as_ref().unwrap(), &bound);
        for witness in &witnesses {
            assert_witness(&reopened, &workload, witness, &bound);
        }
        // Public catalog configuration must remain exactly runtime-bound, not just model-compatible.
        let mut changed = runtime.learned_sparse().unwrap().runtime().clone();
        let mut provider: serde_json::Value =
            serde_json::from_slice(&changed.provider_config).unwrap();
        provider["query"]["maximum_query_io_bytes"] = serde_json::json!(2_147_483_648_u64);
        let parsed: cognivium_index_sparse_paged::PagedSparseConfig =
            serde_json::from_value(provider).unwrap();
        changed.provider_config = serde_json::to_vec(&parsed).unwrap();
        let changed = LearnedSparseConfigDocument::new(changed, &Default::default()).unwrap();
        assert!(
            bound
                .clone()
                .bind_sparse_runtime(&reopened, Some(&changed))
                .is_err()
        );
    }
    let (request, program, witnesses) = prefix_state.unwrap();
    super::sparse_prefix_tests::verify(
        &runtime,
        &plan,
        &workload,
        &request,
        &program,
        &witnesses,
        &prefix_seed,
        root,
    );
    eprintln!(
        "real sparse rotation: 33 windows, heads 728/748, eight slots, three committed prefixes, base/delta, reopen and backup restore passed"
    );
}

fn assert_sparse(database: &Database, head: u64) {
    assert_eq!(database.metrics().unwrap().commit_seq, head);
    let records = database
        .index_generations("system", "claim-sparse")
        .unwrap();
    let active = records
        .iter()
        .find(|record| record.state == LifecycleState::Active)
        .unwrap();
    assert_eq!(active.descriptor.generation.0, 2);
    assert_eq!(active.watermark.base_seq.0, 725);
    assert_eq!(active.watermark.delta_seq.0, head);
    assert!(active.artifact.is_some());
    let report = database.verify().unwrap();
    assert!(report.valid);
    let scrub = report
        .index_scrubs
        .iter()
        .find(|scrub| scrub.index_id.as_str() == "claim-sparse")
        .unwrap();
    assert_eq!(scrub.integrity.depth, IndexIntegrityDepth::FullArtifact);
    assert_eq!(scrub.integrity.checked_files, 4);
    assert!(scrub.integrity.checked_pages > 0 && scrub.integrity.checked_bytes > 0);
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
