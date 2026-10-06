use std::path::Path;

use cognivium_soak_certification::{SoakPlan, WindowRequest, WorkloadPlan};
use cogniviumdb::Database;
use cogniviumdb::model::{IndexActivationRequest, IndexBuildRequest, IndexReclaimRequest};

use super::BusinessWitness;
use super::rotation_expectations::{default_generation_after, default_head_after};
use super::rotation_test_support::{execute_index_with_runtime, execute_retrieval};
use crate::runtime_config::RuntimeConfig;
use crate::window_program::{MutationKind, WindowProgram};

#[allow(clippy::too_many_arguments)]
pub(super) fn verify(
    runtime: &RuntimeConfig,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    program: &WindowProgram,
    witnesses: &[BusinessWitness],
    seed: &Path,
    root: &Path,
) {
    let windows = request.sequence + 1;
    assert!(matches!(windows, 32 | 64));
    let head = default_head_after(windows);
    let generation = default_generation_after("claim-sparse", windows);
    let predecessor = (generation > 2).then_some(generation - 1);
    let build = program
        .mutation(MutationKind::IndexBuild, request.sequence, 0)
        .unwrap();
    let activate = program
        .mutation(MutationKind::IndexActivate, request.sequence, 0)
        .unwrap();
    let reclaim = program
        .mutation(MutationKind::IndexReclaim, request.sequence, 0)
        .unwrap();
    for prefix in 1..=3 {
        let path = root.join(format!("sparse-window-{windows}-committed-prefix-{prefix}"));
        cognivium_backup_local::seed_verified_snapshot(seed, &path, &Default::default()).unwrap();
        let config = runtime.restored_database_config(&path).unwrap();
        let database = Database::open(config.clone()).unwrap();
        assert_eq!(
            database.metrics().unwrap().commit_seq,
            build.expected_commit_seq - 1
        );
        let built = database
            .build_index_generation(
                "system",
                &build.idempotency_key,
                &IndexBuildRequest {
                    index_id: "claim-sparse".into(),
                    provider: "builtin.sparse.paged".into(),
                    config: serde_json::from_slice(
                        &runtime.learned_sparse().unwrap().runtime().provider_config,
                    )
                    .unwrap(),
                },
            )
            .unwrap();
        assert_eq!(built.commit_seq, build.expected_commit_seq);
        assert_eq!(built.version, generation);
        if prefix >= 2 {
            let activated = database
                .activate_index_generation(
                    "system",
                    "claim-sparse",
                    &activate.idempotency_key,
                    &IndexActivationRequest {
                        generation: built.version,
                        expected_active_generation: predecessor,
                    },
                )
                .unwrap();
            assert_eq!(activated.commit_seq, activate.expected_commit_seq);
        }
        if prefix == 3 {
            let reclaimed = database
                .reclaim_index_generations(
                    "system",
                    "claim-sparse",
                    &reclaim.idempotency_key,
                    &IndexReclaimRequest {
                        retain_retired_generations: 0,
                        minimum_retired_commits: 0,
                        max_reclaims: 256,
                        quarantine_grace_seconds: 3_600,
                    },
                )
                .unwrap();
            assert_eq!(
                reclaimed.transaction.commit_seq,
                reclaim.expected_commit_seq
            );
        }
        drop(database);
        let reopened = Database::open(config).unwrap();
        let expected =
            execute_index_with_runtime(&reopened, plan, workload, request, program, Some(runtime))
                .unwrap();
        assert_eq!(reopened.metrics().unwrap().commit_seq, head);
        let replay =
            execute_index_with_runtime(&reopened, plan, workload, request, program, Some(runtime))
                .unwrap();
        assert_eq!(expected, replay);
        assert_eq!(reopened.metrics().unwrap().commit_seq, head);
        execute_retrieval(&reopened, workload, head, witnesses, &expected);
        for witness in witnesses {
            super::sparse_rotation_tests::assert_witness(&reopened, workload, witness, &expected);
        }
        super::sparse_inventory_tests::assert_all_eight(&reopened, windows);
        eprintln!(
            "real sparse window {windows} committed prefix {prefix}: reopened and replay converged to {head}"
        );
    }
}
