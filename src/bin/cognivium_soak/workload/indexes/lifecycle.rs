//! Planned three-commit lifecycle shared by rotation and maintenance coordinators.
use cognivium_index_api::IndexIntegrityDepth;
use cognivium_index_catalog::{GenerationRecord, LifecycleState};
use cognivium_soak_certification::{SoakPlan, WorkloadPlan};
use cogniviumdb::Database;
use cogniviumdb::model::{
    IndexActivationRequest, IndexBuildRequest, IndexReclaimRequest, ManagedWriteResponse,
};

use crate::error::{AppError, Result};
use crate::index_registry::{
    IndexConfigContext, IndexLifecycleSpec, IndexOracle, provider_config, spec_for_slot,
};
use crate::oracle::WindowOracle;
use crate::runtime_config::RuntimeConfig;
use crate::window_program::{PlannedIndexLifecycle, PlannedMutation, WindowProgram};

const RECLAIM_QUARANTINE_GRACE_SECONDS: u64 = 3_600;

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_lifecycle(
    database: &Database,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    action: PlannedIndexLifecycle,
    program: &WindowProgram,
    runtime: Option<&RuntimeConfig>,
    oracle: &mut WindowOracle,
) -> Result<VerifiedLifecycle> {
    let spec = *spec_for_slot(action.slot())?;
    let [build, activate, reclaim] = action.mutations(program)?;
    validate_planned_sequence(build, activate, reclaim)?;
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
    let verified = VerifiedLifecycle {
        action,
        generation: target_generation,
        request_digest: program.request_digest(),
    };
    // This is a live observation, not proof of any subsequent committed action.
    // The coordinator must consume every planned receipt before final acceptance.
    verified.validate_at(database, database.metrics()?.commit_seq)?;
    let [
        build_domain,
        activate_domain,
        reclaim_domain,
        reclaimed_domain,
    ] = action.oracle_domains();
    oracle.managed_write(build_domain, build, &built_replay);
    oracle.managed_write(activate_domain, activate, &activated_replay);
    oracle.managed_write(reclaim_domain, reclaim, &reclaimed_replay.transaction);
    oracle.maintenance(
        reclaimed_domain,
        reclaim.expected_commit_seq,
        u64::try_from(reclaimed.reclaimed_generations.len())
            .map_err(|_| AppError::limit("reclaimed generation count exceeds u64"))?,
    );
    Ok(verified)
}

/// Created only after all three exact durable response pairs and artifact checks.
#[derive(Debug)]
pub(super) struct VerifiedLifecycle {
    action: PlannedIndexLifecycle,
    generation: u64,
    request_digest: [u8; 32],
}

impl VerifiedLifecycle {
    pub(super) const fn action(&self) -> PlannedIndexLifecycle {
        self.action
    }

    pub(super) const fn request_digest(&self) -> [u8; 32] {
        self.request_digest
    }

    pub(super) fn validate_at(&self, database: &Database, head: u64) -> Result<()> {
        let spec = spec_for_slot(self.action.slot())?;
        let health = database.index_health("system")?;
        let mut matching = health
            .iter()
            .filter(|record| record.index_id == spec.index_id);
        let runtime = matching
            .next()
            .ok_or_else(|| AppError::corrupt("active index is absent from runtime health"))?;
        if matching.next().is_some()
            || runtime.runtime_generation != self.generation
            || runtime.catalog_generation != Some(self.generation)
            || runtime.runtime_watermark != head
            || runtime.catalog_watermark != Some(head)
            || runtime.status != cogniviumdb::model::IndexHealthStatus::Healthy
        {
            return Err(AppError::corrupt(format!(
                "active index runtime, catalog or watermark differs from the verified frontier: index={}, generation={}, head={head}, health={runtime:?}",
                spec.index_id, self.generation,
            )));
        }
        Ok(())
    }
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

pub(super) fn validate_planned_sequence(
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
#[path = "periodic_prefix_tests.rs"]
mod periodic_tests;

#[cfg(test)]
#[path = "lifecycle_tests.rs"]
mod tests;
