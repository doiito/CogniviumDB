use cognivium_index_api::IndexIntegrityDepth;
use cognivium_index_catalog::{GenerationRecord, LifecycleState};
use cognivium_soak_certification::{
    OperationCounts, OperationLatencyClass, SoakPlan, WindowRequest, WorkloadPlan,
};
use cogniviumdb::Database;
use cogniviumdb::model::{
    IndexActivationRequest, IndexBuildRequest, IndexReclaimRequest, ManagedWriteResponse,
};

use super::oracle::ActiveIndexExpectations;
use super::registry::{
    IndexConfigContext, IndexLifecycleSpec, IndexOracle, provider_config, select, specs,
};
use crate::error::{AppError, Result};
use crate::oracle::WindowOracle;
use crate::runtime_config::RuntimeConfig;
use crate::window_program::{MutationKind, PlannedMutation, WindowProgram};
use crate::worker_latency::OperationLatencyRecorder;

const RECLAIM_QUARANTINE_GRACE_SECONDS: u64 = 3_600;

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute(
    database: &Database,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    program: &WindowProgram,
    runtime: Option<&RuntimeConfig>,
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
) -> Result<Option<ActiveIndexExpectations>> {
    if let Some(runtime) = runtime {
        runtime.validate_plan(plan)?;
    }
    if super::super::due(request.sequence, workload.index_every_windows)? {
        let spec = *select(request.sequence, workload.index_every_windows)?;
        ActiveIndexExpectations::ensure_supported(spec.oracle)?;
        let build = program.mutation(MutationKind::IndexBuild, request.sequence, 0)?;
        let activate = program.mutation(MutationKind::IndexActivate, request.sequence, 0)?;
        let reclaim = program.mutation(MutationKind::IndexReclaim, request.sequence, 0)?;
        validate_planned_sequence(build, activate, reclaim)?;

        operation_latency.measure(OperationLatencyClass::Maintenance, || {
            execute_lifecycle(
                database, plan, workload, spec, build, activate, reclaim, runtime, oracle,
            )
        })?;
        operations.index_operation = operations
            .index_operation
            .checked_add(1)
            .ok_or_else(|| AppError::limit("index operation count overflows"))?;
    }
    collect_active_expectations(database)?
        .map(|expectation| {
            expectation
                .bind_vector_plan(plan, workload)?
                .bind_memory_window(workload, program)?
                .bind_sparse_runtime(database, runtime.and_then(RuntimeConfig::learned_sparse))
        })
        .transpose()
}

#[allow(clippy::too_many_arguments)]
fn execute_lifecycle(
    database: &Database,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    spec: IndexLifecycleSpec,
    build: &PlannedMutation,
    activate: &PlannedMutation,
    reclaim: &PlannedMutation,
    runtime: Option<&RuntimeConfig>,
    oracle: &mut WindowOracle,
) -> Result<()> {
    let mut context = config_context(database, spec)?;
    context.learned_sparse = runtime.and_then(RuntimeConfig::learned_sparse);
    let config = provider_config(&spec, plan, workload, context)?;
    let build_request = IndexBuildRequest {
        index_id: spec.index_id.into(),
        provider: spec.provider.into(),
        config: config.clone(),
    };
    let built =
        database.build_index_generation("system", &build.idempotency_key, &build_request)?;
    let built_replay =
        database.build_index_generation("system", &build.idempotency_key, &build_request)?;
    validate_managed_pair(
        build,
        spec.index_id,
        Some(built.version),
        &built,
        &built_replay,
    )?;
    let target_generation = built.version;
    let records_after_build = database.index_generations("system", spec.index_id)?;
    let target_after_build = generation(&records_after_build, target_generation)?;
    validate_generation_binding(&spec, target_after_build, &config)?;
    if !matches!(
        target_after_build.state,
        LifecycleState::Ready | LifecycleState::Active
    ) {
        return Err(AppError::corrupt(
            "index build replay did not preserve a ready or already-active target",
        ));
    }
    let previous_active = activation_predecessor(&records_after_build, target_after_build)?;

    let activation_request = IndexActivationRequest {
        generation: target_generation,
        expected_active_generation: previous_active,
    };
    let activated = database.activate_index_generation(
        "system",
        spec.index_id,
        &activate.idempotency_key,
        &activation_request,
    )?;
    let activated_replay = database.activate_index_generation(
        "system",
        spec.index_id,
        &activate.idempotency_key,
        &activation_request,
    )?;
    validate_managed_pair(
        activate,
        spec.index_id,
        Some(target_generation),
        &activated,
        &activated_replay,
    )?;

    let reclaim_request = IndexReclaimRequest {
        retain_retired_generations: 0,
        minimum_retired_commits: 0,
        max_reclaims: 256,
        quarantine_grace_seconds: RECLAIM_QUARANTINE_GRACE_SECONDS,
    };
    let reclaimed = database.reclaim_index_generations(
        "system",
        spec.index_id,
        &reclaim.idempotency_key,
        &reclaim_request,
    )?;
    let reclaimed_replay = database.reclaim_index_generations(
        "system",
        spec.index_id,
        &reclaim.idempotency_key,
        &reclaim_request,
    )?;
    validate_managed_pair(
        reclaim,
        spec.index_id,
        None,
        &reclaimed.transaction,
        &reclaimed_replay.transaction,
    )?;
    if reclaimed.reclaimed_generations != reclaimed_replay.reclaimed_generations
        || !reclaimed.leased_generations.is_empty()
        || !reclaimed_replay.leased_generations.is_empty()
        || reclaimed.retained_by_policy != 0
        || reclaimed_replay.retained_by_policy != 0
        || previous_active
            .is_some_and(|generation| !reclaimed.reclaimed_generations.contains(&generation))
    {
        return Err(AppError::corrupt(
            "index reclamation logical receipt differs from the lifecycle plan",
        ));
    }

    let records = database.index_generations("system", spec.index_id)?;
    let target = generation(&records, target_generation)?;
    validate_generation_binding(&spec, target, &config)?;
    if target.state != LifecycleState::Active
        || records
            .iter()
            .any(|record| record.state == LifecycleState::Retired)
    {
        return Err(AppError::corrupt(
            "index lifecycle did not converge to one active target without retired debt",
        ));
    }
    if spec.persistent_artifact != target.artifact.is_some() {
        return Err(AppError::corrupt(
            "index lifecycle artifact binding differs from its registry contract",
        ));
    }
    let verification = database.verify()?;
    let scrub = verification
        .index_scrubs
        .iter()
        .find(|scrub| {
            scrub.index_id.as_str() == spec.index_id && scrub.generation.0 == target_generation
        })
        .ok_or_else(|| AppError::corrupt("index lifecycle target lacks scrub evidence"))?;
    if !verification.valid {
        return Err(AppError::corrupt(
            "index lifecycle target failed database verification",
        ));
    }
    if spec.persistent_artifact {
        if scrub.integrity.depth != IndexIntegrityDepth::FullArtifact {
            return Err(AppError::corrupt(
                "persistent index lifecycle target lacks a full artifact scrub",
            ));
        }
    } else if scrub.integrity.depth != IndexIntegrityDepth::Structural
        || scrub.integrity.checked_files != 0
        || scrub.integrity.checked_pages != 0
        || scrub.integrity.checked_bytes != 0
    {
        return Err(AppError::corrupt(
            "non-persistent index lifecycle target lacks an artifact-free structural scrub",
        ));
    }
    let health = database.index_health("system")?;
    let runtime = health
        .iter()
        .find(|record| record.index_id == spec.index_id)
        .ok_or_else(|| AppError::corrupt("active index is absent from runtime health"))?;
    if runtime.runtime_generation != target_generation
        || runtime.catalog_generation != Some(target_generation)
        || runtime.runtime_watermark != reclaim.expected_commit_seq
        || runtime.catalog_watermark != Some(reclaim.expected_commit_seq)
        || !matches!(
            runtime.status,
            cogniviumdb::model::IndexHealthStatus::Healthy
        )
    {
        return Err(AppError::corrupt(
            "active index runtime, catalog or watermark differs from the window plan",
        ));
    }

    oracle.managed_write(b"index-build", build, &built_replay);
    oracle.managed_write(b"index-activate", activate, &activated_replay);
    oracle.managed_write(b"index-reclaim", reclaim, &reclaimed_replay.transaction);
    oracle.maintenance(
        b"index-reclaimed-generations",
        reclaim.expected_commit_seq,
        u64::try_from(reclaimed.reclaimed_generations.len())
            .map_err(|_| AppError::limit("reclaimed generation count exceeds u64"))?,
    );
    Ok(())
}

fn config_context(database: &Database, spec: IndexLifecycleSpec) -> Result<IndexConfigContext<'_>> {
    if spec.oracle != IndexOracle::GraphAnalytics {
        return Ok(IndexConfigContext::default());
    }
    let records = database.index_generations("system", "claim-graph")?;
    let mut active = records
        .iter()
        .filter(|record| record.state == LifecycleState::Active);
    let generation = active
        .next()
        .map(|record| record.descriptor.generation.0)
        .filter(|generation| *generation != 0)
        .ok_or_else(|| {
            AppError::invalid(
                "graph analytics lifecycle requires one managed active Claim graph generation",
            )
        })?;
    if active.next().is_some() {
        return Err(AppError::corrupt(
            "graph analytics lifecycle found multiple active Claim graph generations",
        ));
    }
    let health = database.index_health("system")?;
    let runtime = health
        .iter()
        .find(|record| record.index_id == "claim-graph")
        .ok_or_else(|| AppError::corrupt("Claim graph source is absent from runtime health"))?;
    let head = database.metrics()?.commit_seq;
    if runtime.status != cogniviumdb::model::IndexHealthStatus::Healthy
        || runtime.runtime_generation != generation
        || runtime.catalog_generation != Some(generation)
        || runtime.runtime_watermark != head
        || runtime
            .catalog_watermark
            .is_none_or(|watermark| watermark > runtime.runtime_watermark)
    {
        return Err(AppError::corrupt(format!(
            "Claim graph source is not one healthy current managed generation: expected_generation={generation}, head={head}, health={runtime:?}",
        )));
    }
    Ok(IndexConfigContext {
        claim_graph_generation: Some(generation),
        ..Default::default()
    })
}

pub(crate) fn collect_active_expectations(
    database: &Database,
) -> Result<Option<ActiveIndexExpectations>> {
    let mut entries = Vec::new();
    let health = database.index_health("system")?;
    for spec in specs()? {
        let records = database.index_generations("system", spec.index_id)?;
        if let Some(active) = records
            .iter()
            .find(|record| record.state == LifecycleState::Active)
        {
            ActiveIndexExpectations::ensure_supported(spec.oracle)?;
            let fresh = if spec.oracle == IndexOracle::GraphAnalytics {
                let runtime = health
                    .iter()
                    .find(|record| record.index_id == spec.index_id)
                    .ok_or_else(|| {
                        AppError::corrupt("active graph analytics index is absent from health")
                    })?;
                match runtime.status {
                    cogniviumdb::model::IndexHealthStatus::Healthy => true,
                    cogniviumdb::model::IndexHealthStatus::RebuildPending => false,
                    _ => {
                        return Err(AppError::corrupt(
                            "active graph analytics index has an unsupported runtime status",
                        ));
                    }
                }
            } else {
                true
            };
            entries.push((
                spec.oracle,
                active.descriptor.generation.0,
                active.watermark.base_seq.0,
                active.watermark.delta_seq.0,
                fresh,
            ));
        }
    }
    if entries.is_empty() {
        Ok(None)
    } else {
        ActiveIndexExpectations::new(entries).map(Some)
    }
}

fn validate_planned_sequence(
    build: &PlannedMutation,
    activate: &PlannedMutation,
    reclaim: &PlannedMutation,
) -> Result<()> {
    if build.expected_commit_seq.checked_add(1) != Some(activate.expected_commit_seq)
        || activate.expected_commit_seq.checked_add(1) != Some(reclaim.expected_commit_seq)
    {
        return Err(AppError::corrupt(
            "index lifecycle mutations are not one contiguous commit sequence",
        ));
    }
    Ok(())
}

fn validate_managed_pair(
    mutation: &PlannedMutation,
    index_id: &str,
    expected_version: Option<u64>,
    first: &ManagedWriteResponse,
    replay: &ManagedWriteResponse,
) -> Result<()> {
    if first.id != index_id
        || first.commit_seq != mutation.expected_commit_seq
        || expected_version.is_some_and(|version| first.version != version)
        || replay.id != first.id
        || replay.version != first.version
        || replay.commit_seq != first.commit_seq
        || replay.trace_id != first.trace_id
        || !replay.idempotent_replay
    {
        return Err(AppError::corrupt(format!(
            "managed {:?} response differs from its planned index lifecycle commit",
            mutation.kind
        )));
    }
    Ok(())
}

fn generation(records: &[GenerationRecord], target: u64) -> Result<&GenerationRecord> {
    records
        .iter()
        .find(|record| record.descriptor.generation.0 == target)
        .ok_or_else(|| AppError::corrupt("index lifecycle target generation is absent"))
}

fn validate_generation_binding(
    spec: &IndexLifecycleSpec,
    record: &GenerationRecord,
    config: &serde_json::Value,
) -> Result<()> {
    let actual_config: serde_json::Value = serde_json::from_slice(&record.provider_config)
        .map_err(|_| AppError::corrupt("index generation provider config is not JSON"))?;
    if record.descriptor.id.as_str() != spec.index_id
        || record.descriptor.provider.as_str() != spec.provider
        || &actual_config != config
    {
        return Err(AppError::corrupt(
            "index generation provider or config differs from the rotation registry",
        ));
    }
    Ok(())
}

fn activation_predecessor(
    records: &[GenerationRecord],
    target: &GenerationRecord,
) -> Result<Option<u64>> {
    if target.state == LifecycleState::Ready {
        return Ok(records
            .iter()
            .find(|record| record.state == LifecycleState::Active)
            .map(|record| record.descriptor.generation.0));
    }
    if target.state != LifecycleState::Active {
        return Err(AppError::corrupt(
            "index activation target has an invalid lifecycle state",
        ));
    }
    let activated_at = target
        .activated_at
        .ok_or_else(|| AppError::corrupt("active index target lacks activation sequence"))?;
    let mut predecessors = records.iter().filter(|record| {
        record.descriptor.generation != target.descriptor.generation
            && record.retired_at == Some(activated_at)
    });
    let previous = predecessors
        .next()
        .map(|record| record.descriptor.generation.0);
    if predecessors.next().is_some() {
        return Err(AppError::corrupt(
            "index activation has more than one predecessor",
        ));
    }
    Ok(previous)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use clap::Parser;
    use cognivium_soak_certification::{OperationCounts, WindowRequest};
    use cogniviumdb::DatabaseConfig;
    use cogniviumdb::model::{EvidenceInput, ObservationInput, TypedValue};

    use super::*;
    use crate::cli::{Cli, Command};
    use crate::profile;
    use crate::window_program::{ProgramKind, TenantScope};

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
        let config =
            provider_config(&graph, plan, workload, IndexConfigContext::default()).unwrap();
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
}
