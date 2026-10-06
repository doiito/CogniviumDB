use std::collections::BTreeMap;

use clap::Parser;
use cognivium_soak_certification::{OperationCounts, WindowRequest};
use cogniviumdb::DatabaseConfig;
use cogniviumdb::model::{EvidenceInput, ObservationInput, TypedValue};

use super::super::executor::execute;
use super::super::registry::select;
use super::*;
use crate::cli::{Cli, Command};
use crate::profile;
use crate::window_program::{MutationKind, ProgramKind, TenantScope, WindowProgram};
use crate::worker_latency::OperationLatencyRecorder;

#[test]
fn planned_index_commits_must_be_contiguous() {
    let mutation = |kind, sequence| PlannedMutation {
        kind,
        source_sequence: 3,
        ordinal: 0,
        tenant: TenantScope::System,
        expected_commit_seq: sequence,
        identity_digest: [0; 32],
        idempotency_key: format!("index/{sequence}"),
    };
    assert!(
        validate_planned_sequence(
            &mutation(MutationKind::IndexBuild, 10),
            &mutation(MutationKind::IndexActivate, 11),
            &mutation(MutationKind::IndexReclaim, 12),
        )
        .is_ok()
    );
    assert!(
        validate_planned_sequence(
            &mutation(MutationKind::IndexBuild, 10),
            &mutation(MutationKind::IndexActivate, 12),
            &mutation(MutationKind::IndexReclaim, 13),
        )
        .is_err()
    );
}

fn production_program(
    sequence: u64,
    database_head_before: u64,
) -> (
    cognivium_soak_certification::SoakPlan,
    WorkloadPlan,
    WindowRequest,
    WindowProgram,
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
        "--max-events",
        "1024",
    ])
    .unwrap();
    let Command::Init(args) = cli.command else {
        panic!("expected init command");
    };
    let workload = profile::build_workload(&args).unwrap();
    let plan = profile::build_plan(&args, &workload, [21; 32], [22; 16]).unwrap();
    let request = WindowRequest::new(
        &plan,
        &workload,
        sequence,
        2,
        [23; 32],
        Some(database_head_before),
        Some([24; 32]),
        super::super::super::rotation_test_support::issued_unix_ms(),
    )
    .unwrap();
    let program = WindowProgram::build(
        ProgramKind::ProductionComplete,
        &plan,
        &workload,
        &request,
        database_head_before,
    )
    .unwrap();
    (plan, workload, request, program)
}

fn seed_to_head(database: &Database, dimensions: u16, head: u64) {
    for ordinal in 0..head {
        database
            .ingest(
                "soak-tenant-0000",
                &format!("index-recovery-seed-{ordinal}"),
                ObservationInput {
                    subject: format!("entity:index-source-{ordinal}"),
                    predicate: "records".into(),
                    object: TypedValue::Resource(format!("entity:index-target-{ordinal}")),
                    valid_from: 0,
                    valid_to: None,
                    confidence: 0.99,
                    evidence: EvidenceInput {
                        artifact_id: None,
                        artifact_uri: "urn:cognivium:soak:index-recovery".into(),
                        content_hash: format!("blake3:{ordinal:064x}"),
                        locator: format!("row:{ordinal}"),
                        trust: 0.99,
                    },
                    text: format!("index recovery durable fulltext token {ordinal}"),
                    embedding: vec![0.125; usize::from(dimensions)],
                    context_hash: None,
                    attributes: BTreeMap::new(),
                },
            )
            .unwrap();
    }
    assert_eq!(database.metrics().unwrap().commit_seq, head);
}

#[test]
fn typed_index_committed_prefixes_reopen_and_converge_exactly() {
    for (sequence, database_head_before, expected_index) in [
        (3, 64, "claim-fulltext"),
        (7, 155, "claim-vector"),
        (11, 246, "claim-graph"),
        (15, 337, "claim-graph-analytics"),
        (19, 428, "resource-current"),
        (23, 519, "memory-fulltext"),
        (27, 610, "memory-temporal"),
    ] {
        for committed_prefix in 1..=3 {
            let (plan, workload, request, program) =
                production_program(sequence, database_head_before);
            let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
            let build = program
                .mutation(MutationKind::IndexBuild, request.sequence, 0)
                .unwrap();
            let activate = program
                .mutation(MutationKind::IndexActivate, request.sequence, 0)
                .unwrap();
            let spec = *select(request.sequence, workload.index_every_windows).unwrap();
            assert_eq!(spec.index_id, expected_index);
            if matches!(
                spec.oracle,
                IndexOracle::MemoryFullText | IndexOracle::MemoryTemporal
            ) {
                let memory_commits = u64::from(workload.memory_operations_per_window) * 2
                    + u64::from(workload.tenant_count);
                seed_to_head(
                    &database,
                    workload.embedding_dimensions,
                    build.expected_commit_seq - 1 - memory_commits,
                );
                super::super::super::rotation_test_support::execute_memory(
                    &database, &workload, &request, &program,
                );
            } else if spec.oracle == IndexOracle::GraphAnalytics {
                seed_to_head(
                    &database,
                    workload.embedding_dimensions,
                    build.expected_commit_seq - 4,
                );
                install_managed_claim_graph(&database, &plan, &workload);
                assert_eq!(
                    database.metrics().unwrap().commit_seq,
                    build.expected_commit_seq - 1
                );
            } else {
                seed_to_head(
                    &database,
                    workload.embedding_dimensions,
                    build.expected_commit_seq - 1,
                );
            }
            let config = provider_config(
                &spec,
                &plan,
                &workload,
                config_context(&database, spec).unwrap(),
            )
            .unwrap();
            let built = database
                .build_index_generation(
                    "system",
                    &build.idempotency_key,
                    &IndexBuildRequest {
                        index_id: spec.index_id.into(),
                        provider: spec.provider.into(),
                        config,
                    },
                )
                .unwrap();
            assert_eq!(built.commit_seq, build.expected_commit_seq);
            if committed_prefix == 2 {
                let activated = database
                    .activate_index_generation(
                        "system",
                        spec.index_id,
                        &activate.idempotency_key,
                        &IndexActivationRequest {
                            generation: built.version,
                            expected_active_generation: None,
                        },
                    )
                    .unwrap();
                assert_eq!(activated.commit_seq, activate.expected_commit_seq);
            }
            if committed_prefix == 3 {
                let activated = database
                    .activate_index_generation(
                        "system",
                        spec.index_id,
                        &activate.idempotency_key,
                        &IndexActivationRequest {
                            generation: built.version,
                            expected_active_generation: None,
                        },
                    )
                    .unwrap();
                assert_eq!(activated.commit_seq, activate.expected_commit_seq);
                let reclaim = program
                    .mutation(MutationKind::IndexReclaim, request.sequence, 0)
                    .unwrap();
                let reclaimed = database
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
                assert_eq!(
                    reclaimed.transaction.commit_seq,
                    reclaim.expected_commit_seq
                );
            }
            drop(database);

            let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
            let mut oracle = WindowOracle::new([25; 32]);
            let mut operations = OperationCounts::default();
            let mut latency = OperationLatencyRecorder::default();
            let expectation = execute(
                &reopened,
                &plan,
                &workload,
                &request,
                &program,
                None,
                &mut oracle,
                &mut operations,
                &mut latency,
            )
            .unwrap()
            .unwrap();
            assert_eq!(expectation.generation_for(spec.index_id), Some(2));
            if spec.oracle == IndexOracle::MemoryFullText {
                assert_eq!(
                    expectation
                        .validate_memory_fulltext(
                            &reopened,
                            &workload,
                            program.database_head_after()
                        )
                        .unwrap()
                        .len(),
                    7
                );
            }
            if spec.oracle == IndexOracle::MemoryTemporal {
                assert_eq!(
                    expectation
                        .validate_memory_temporal(
                            &reopened,
                            &workload,
                            program.database_head_after()
                        )
                        .unwrap()
                        .len(),
                    7
                );
            }
            if spec.oracle == IndexOracle::GraphAnalytics {
                assert!(matches!(
                    expectation
                        .validate_graph_analytics(&reopened, "soak-tenant-0000")
                        .unwrap(),
                    super::super::oracle::GraphAnalyticsEvidence::Fresh(responses)
                        if responses.len() == 4
                ));
            }
            assert_eq!(operations.index_operation, 1);
            assert_eq!(
                reopened.metrics().unwrap().commit_seq,
                program.database_head_after()
            );
            assert!(reopened.verify().unwrap().valid);
        }
    }
}

fn install_managed_claim_graph(
    database: &Database,
    plan: &cognivium_soak_certification::SoakPlan,
    workload: &WorkloadPlan,
) {
    let graph = *select(11, workload.index_every_windows).unwrap();
    assert_eq!(graph.oracle, IndexOracle::ClaimGraph);
    let config = provider_config(&graph, plan, workload, IndexConfigContext::default()).unwrap();
    let built = database
        .build_index_generation(
            "system",
            "analytics-prefix-source-graph-build",
            &IndexBuildRequest {
                index_id: graph.index_id.into(),
                provider: graph.provider.into(),
                config,
            },
        )
        .unwrap();
    database
        .activate_index_generation(
            "system",
            graph.index_id,
            "analytics-prefix-source-graph-activate",
            &IndexActivationRequest {
                generation: built.version,
                expected_active_generation: None,
            },
        )
        .unwrap();
    database
        .reclaim_index_generations(
            "system",
            graph.index_id,
            "analytics-prefix-source-graph-reclaim",
            &IndexReclaimRequest {
                retain_retired_generations: 0,
                minimum_retired_commits: 0,
                max_reclaims: 256,
                quarantine_grace_seconds: RECLAIM_QUARANTINE_GRACE_SECONDS,
            },
        )
        .unwrap();
}
