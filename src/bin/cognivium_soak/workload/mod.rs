use cogniviumdb::Database;
use cogniviumdb::model::ManagedWriteResponse;

use crate::error::{AppError, Result};
use crate::window_program::PlannedMutation;

#[cfg(test)]
mod analytics_rotation_tests;
mod graph;
#[cfg(test)]
mod graph_rotation_tests;
mod indexes;
mod knowledge;
mod maintenance;
mod memory;
#[cfg(test)]
mod memory_rotation_tests;
#[cfg(test)]
mod memory_temporal_rotation_tests;
mod memory_witness;
mod planned_identity;
mod query_budget;
#[cfg(test)]
mod resource_rotation_tests;
mod resources;
mod retrieval;
#[cfg(test)]
mod rotation_expectations;
#[cfg(test)]
mod rotation_test_support;
#[cfg(test)]
mod sparse_inventory_tests;
#[cfg(all(test, feature = "hdd-benchmark"))]
mod sparse_pair;
#[cfg(test)]
mod sparse_pair_config;
#[cfg(test)]
mod sparse_prefix_tests;
#[cfg(test)]
mod sparse_rebuild_tests;
#[cfg(test)]
mod sparse_recovery_tests;
#[cfg(test)]
mod sparse_rotation_tests;
#[cfg(test)]
mod vector_rotation_tests;

pub(crate) use graph::execute as execute_graph;
pub(crate) use indexes::SaturatedGraphProof;
pub(crate) use indexes::execute as execute_indexes;
pub(crate) use knowledge::execute as execute_business;
pub(crate) use maintenance::execute as execute_maintenance;
pub(crate) use memory::execute_writes as execute_memory_writes;
pub(crate) use retrieval::execute as execute_retrieval;

#[derive(Debug, Clone)]
pub(crate) struct BusinessWitness {
    pub(super) tenant: String,
    pub(super) claim_id: String,
    pub(super) token: String,
    pub(super) embedding: Vec<f32>,
    pub(super) commit_seq: u64,
    pub(super) source_sequence: u64,
    pub(super) ordinal: u32,
    pub(super) identity_digest: [u8; 32],
    pub(super) resource_id: Option<String>,
    pub(super) resource_commit_seq: Option<u64>,
    pub(super) provenance_id: Option<String>,
    pub(super) execution_id: Option<String>,
}

pub(super) fn require_head(database: &Database, expected: u64, operation: &str) -> Result<()> {
    if database.metrics()?.commit_seq != expected {
        return Err(AppError::corrupt(format!(
            "database head changed during {operation}"
        )));
    }
    Ok(())
}

pub(super) fn due(sequence: u64, period: u32) -> Result<bool> {
    sequence
        .checked_add(1)
        .map(|ordinal| period != 0 && ordinal.is_multiple_of(u64::from(period)))
        .ok_or_else(|| AppError::limit("workload sequence overflows"))
}

pub(super) fn execute_managed_write(
    mutation: &PlannedMutation,
    expected_id: &str,
    mut operation: impl FnMut() -> cogniviumdb::Result<ManagedWriteResponse>,
) -> Result<ManagedWriteResponse> {
    let first = operation()?;
    let replay = operation()?;
    if first.id != expected_id
        || first.version != 1
        || first.commit_seq != mutation.expected_commit_seq
        || replay.id != first.id
        || replay.version != first.version
        || replay.commit_seq != first.commit_seq
        || replay.trace_id != first.trace_id
        || !replay.idempotent_replay
    {
        return Err(AppError::corrupt(format!(
            "managed {:?} write differs from the window program: expected id={expected_id} commit={}, first={first:?}, replay={replay:?}",
            mutation.kind, mutation.expected_commit_seq
        )));
    }
    Ok(replay)
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use cognivium_soak_certification::{OperationCounts, WindowRequest};
    use cogniviumdb::{Database, DatabaseConfig};

    use super::*;
    use crate::cli::{Cli, Command};
    use crate::oracle::WindowOracle;
    use crate::profile;
    use crate::window_program::{ProgramKind, WindowProgram};
    use crate::worker_fault::WorkerFaultRuntime;
    use crate::worker_latency::OperationLatencyRecorder;

    #[test]
    fn production_business_bundle_is_deterministic_and_replay_exact() {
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
        let plan = profile::build_plan(&args, &workload, [7; 32], [9; 16]).unwrap();
        let issued_unix_ms = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();
        let request =
            WindowRequest::new(&plan, &workload, 0, 1, [0; 32], None, None, issued_unix_ms)
                .unwrap();
        let program = WindowProgram::build(
            ProgramKind::ProductionComplete,
            &plan,
            &workload,
            &request,
            0,
        )
        .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();

        let first = execute_once(&database, &plan, &workload, &request, &program);
        assert_eq!(first.len(), workload.ingests_per_window as usize);
        assert_eq!(database.metrics().unwrap().commit_seq, 16);
        assert!(first.iter().all(|item| {
            item.resource_id.is_some()
                && item.resource_commit_seq.is_some()
                && item.provenance_id.is_some()
                && item.execution_id.is_some()
        }));
        execute_memory_once(&database, &workload, &request, &program);
        assert_eq!(database.metrics().unwrap().commit_seq, 20);
        let first_memories = memory_ids(&database, &workload);
        execute_retrieval_once(&database, &workload, 20, &first, None);
        execute_graph_once(&database, &workload, 20, &first, None);
        let replay = execute_once(&database, &plan, &workload, &request, &program);
        execute_memory_once(&database, &workload, &request, &program);
        assert_eq!(database.metrics().unwrap().commit_seq, 20);
        for (first, replay) in first.iter().zip(replay) {
            assert_eq!(first.tenant, replay.tenant);
            assert_eq!(first.claim_id, replay.claim_id);
            assert_eq!(first.commit_seq, replay.commit_seq);
            assert_eq!(first.resource_id, replay.resource_id);
            assert_eq!(first.resource_commit_seq, replay.resource_commit_seq);
            assert_eq!(first.provenance_id, replay.provenance_id);
            assert_eq!(first.execution_id, replay.execution_id);
        }
        assert_eq!(first_memories, memory_ids(&database, &workload));

        let second_request = WindowRequest::new(
            &plan,
            &workload,
            1,
            1,
            [3; 32],
            Some(20),
            Some([4; 32]),
            u64::try_from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis(),
            )
            .unwrap(),
        )
        .unwrap();
        let second_program = WindowProgram::build(
            ProgramKind::ProductionComplete,
            &plan,
            &workload,
            &second_request,
            20,
        )
        .unwrap();
        let second = execute_once(
            &database,
            &plan,
            &workload,
            &second_request,
            &second_program,
        );
        execute_memory_once(&database, &workload, &second_request, &second_program);
        assert_eq!(database.metrics().unwrap().commit_seq, 44);
        execute_retrieval_once(&database, &workload, 44, &second, None);
        execute_graph_once(&database, &workload, 44, &second, None);
        let second_replay = execute_once(
            &database,
            &plan,
            &workload,
            &second_request,
            &second_program,
        );
        execute_memory_once(&database, &workload, &second_request, &second_program);
        assert_eq!(database.metrics().unwrap().commit_seq, 44);
        assert_eq!(
            second
                .iter()
                .map(|item| item.commit_seq)
                .collect::<Vec<_>>(),
            second_replay
                .iter()
                .map(|item| item.commit_seq)
                .collect::<Vec<_>>()
        );
        assert!(database.verify().unwrap().valid);
    }

    fn execute_once(
        database: &Database,
        plan: &cognivium_soak_certification::SoakPlan,
        workload: &cognivium_soak_certification::WorkloadPlan,
        request: &WindowRequest,
        program: &WindowProgram,
    ) -> Vec<BusinessWitness> {
        let mut oracle = WindowOracle::new([5; 32]);
        let mut operations = OperationCounts::default();
        let mut latency = OperationLatencyRecorder::default();
        let faults = WorkerFaultRuntime::default();
        let output = knowledge::execute(
            database,
            plan,
            workload,
            request,
            program,
            &mut oracle,
            &mut operations,
            &mut latency,
            &faults,
        )
        .unwrap();
        assert_eq!(operations.ingest, u64::from(workload.ingests_per_window));
        latency.finish(operations, u64::MAX).unwrap();
        let _ = oracle.finish();
        output
    }

    fn execute_memory_once(
        database: &Database,
        workload: &cognivium_soak_certification::WorkloadPlan,
        request: &WindowRequest,
        program: &WindowProgram,
    ) {
        let mut oracle = WindowOracle::new([6; 32]);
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

    fn memory_ids(
        database: &Database,
        workload: &cognivium_soak_certification::WorkloadPlan,
    ) -> Vec<String> {
        let mut ids = Vec::new();
        for ordinal in 0..workload.tenant_count {
            ids.extend(
                database
                    .memories(&format!("soak-tenant-{ordinal:04}"), None)
                    .unwrap()
                    .into_iter()
                    .map(|record| record.id),
            );
        }
        ids.sort();
        ids
    }

    fn execute_retrieval_once(
        database: &Database,
        workload: &cognivium_soak_certification::WorkloadPlan,
        expected_head: u64,
        witnesses: &[BusinessWitness],
        index_expectation: Option<&indexes::ActiveIndexExpectations>,
    ) {
        let mut oracle = WindowOracle::new([8; 32]);
        let mut operations = OperationCounts::default();
        let mut latency = OperationLatencyRecorder::default();
        retrieval::execute(
            database,
            workload,
            expected_head,
            witnesses,
            index_expectation,
            &mut oracle,
            &mut operations,
            &mut latency,
        )
        .unwrap();
        assert_eq!(
            operations.query,
            u64::from(workload.current_queries_per_window + workload.retrieval_queries_per_window)
        );
        assert_eq!(
            operations.historical_query,
            u64::from(workload.historical_queries_per_window)
        );
        latency.finish(operations, u64::MAX).unwrap();
        let _ = oracle.finish();
    }

    fn execute_graph_once(
        database: &Database,
        workload: &cognivium_soak_certification::WorkloadPlan,
        expected_head: u64,
        witnesses: &[BusinessWitness],
        index_expectation: Option<&indexes::ActiveIndexExpectations>,
    ) {
        let mut oracle = WindowOracle::new([9; 32]);
        let mut operations = OperationCounts::default();
        let mut latency = OperationLatencyRecorder::default();
        graph::execute(
            database,
            workload,
            expected_head,
            witnesses,
            index_expectation,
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

    fn execute_indexes_once(
        database: &Database,
        plan: &cognivium_soak_certification::SoakPlan,
        workload: &cognivium_soak_certification::WorkloadPlan,
        request: &WindowRequest,
        program: &WindowProgram,
    ) -> Option<indexes::ActiveIndexExpectations> {
        let mut oracle = WindowOracle::new([10; 32]);
        let mut operations = OperationCounts::default();
        let mut latency = OperationLatencyRecorder::default();
        let expectation = indexes::execute(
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

    #[test]
    fn production_fourth_window_rotates_paged_fulltext_and_reopens() {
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
        let plan = profile::build_plan(&args, &workload, [11; 32], [12; 16]).unwrap();
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let issued = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();
        let mut head = 0;
        let mut latest = Vec::new();
        let mut index_expectation = None;
        for sequence in 0..4 {
            let request = WindowRequest::new(
                &plan,
                &workload,
                sequence,
                1,
                [u8::try_from(sequence).unwrap(); 32],
                (sequence != 0).then_some(head),
                (sequence != 0).then_some([13; 32]),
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
            latest = execute_once(&database, &plan, &workload, &request, &program);
            execute_memory_once(&database, &workload, &request, &program);
            index_expectation =
                execute_indexes_once(&database, &plan, &workload, &request, &program);
            head = program.database_head_after();
            assert_eq!(database.metrics().unwrap().commit_seq, head);
        }
        // Original 91 commits plus planned source bootstrap and analytics refresh.
        assert_eq!(head, 97);
        let active = database
            .index_generations("system", "claim-fulltext")
            .unwrap()
            .into_iter()
            .find(|record| record.state == cognivium_index_catalog::LifecycleState::Active)
            .unwrap();
        assert_eq!(active.descriptor.generation.0, 2);
        assert_eq!(active.descriptor.provider.as_str(), "builtin.bm25.paged");
        assert!(active.artifact.is_some());
        execute_retrieval_once(
            &database,
            &workload,
            head,
            &latest,
            index_expectation.as_ref(),
        );
        assert!(database.verify().unwrap().valid);
        drop(database);

        let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        assert_eq!(reopened.metrics().unwrap().commit_seq, head);
        assert_eq!(
            reopened
                .index_generations("system", "claim-fulltext")
                .unwrap()
                .into_iter()
                .find(|record| record.state == cognivium_index_catalog::LifecycleState::Active)
                .unwrap()
                .descriptor
                .generation
                .0,
            2
        );
        execute_retrieval_once(
            &reopened,
            &workload,
            head,
            &latest,
            index_expectation.as_ref(),
        );
        assert!(reopened.verify().unwrap().valid);
    }
}
