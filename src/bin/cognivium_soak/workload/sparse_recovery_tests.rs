//! Both-cycle recovery assertions kept separate from the continuous real-model driver.
use std::path::Path;

use cognivium_soak_certification::{SoakPlan, WorkloadPlan};
use cogniviumdb::Database;
use cogniviumdb::config::LearnedSparseConfigDocument;

use super::BusinessWitness;
use super::indexes::{ActiveIndexExpectations, collect_active_expectations};
use super::rotation_expectations::default_head_after;
use super::rotation_test_support::{execute_graph, execute_retrieval};
use super::sparse_inventory_tests::assert_all_eight;
use super::sparse_rotation_tests::assert_witness;
use crate::runtime_config::RuntimeConfig;
use crate::window_program::WindowProgram;

#[allow(clippy::too_many_arguments)]
pub(super) fn verify(
    database: Database,
    runtime: &RuntimeConfig,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    program: &WindowProgram,
    witnesses: &[BusinessWitness],
    anchor: &BusinessWitness,
    expectation: &ActiveIndexExpectations,
    retrieval_digest: ([u8; 32], [u8; 32]),
    graph_digest: ([u8; 32], [u8; 32]),
    root: &Path,
) -> Database {
    let windows = program.execution_sequence() + 1;
    assert!(matches!(windows, 33 | 65));
    let head = default_head_after(windows);
    let backup = root.join(format!("all-eight-backup-{windows}"));
    database.backup(&backup).unwrap();
    drop(database);
    let restored_root = root.join(format!("all-eight-restored-{windows}"));
    cognivium_backup_local::seed_verified_snapshot(&backup, &restored_root, &Default::default())
        .unwrap();
    for config in [
        runtime.database_config().unwrap(),
        runtime.restored_database_config(&restored_root).unwrap(),
    ] {
        let reopened = Database::open(config).unwrap();
        assert_all_eight(&reopened, windows);
        let unbound = collect_active_expectations(&reopened).unwrap().unwrap();
        assert!(unbound.begin(&reopened).is_err());
        assert!(
            unbound
                .clone()
                .bind_sparse_runtime(&reopened, None)
                .is_err()
        );
        let bound = unbound
            .bind_query_plan(plan, workload)
            .unwrap()
            .bind_memory_window(workload, program)
            .unwrap()
            .bind_sparse_runtime(&reopened, runtime.learned_sparse())
            .unwrap();
        assert_eq!(&bound, expectation);
        assert_eq!(
            execute_retrieval(&reopened, workload, head, witnesses, &bound),
            retrieval_digest
        );
        assert_eq!(
            execute_graph(&reopened, workload, head, witnesses, &bound),
            graph_digest
        );
        assert_witness(&reopened, workload, anchor, &bound);
        for witness in witnesses {
            assert_witness(&reopened, workload, witness, &bound);
        }
        // Exact public catalog configuration, not merely model compatibility.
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
    Database::open(runtime.database_config().unwrap()).unwrap()
}
