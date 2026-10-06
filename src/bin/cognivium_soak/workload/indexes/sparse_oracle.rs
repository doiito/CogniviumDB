//! Runtime-bound query proof; never constructs a producer or loads model files.
use cognivium_index_api::sparse::SparseModelIdentity;
use cognivium_index_catalog::LifecycleState;
use cognivium_index_sparse_paged::PagedSparseConfig;
use cogniviumdb::Database;
use cogniviumdb::config::LearnedSparseConfigDocument;
use cogniviumdb::engine::LearnedSparseInferenceSnapshot;
use cogniviumdb::model::{EvidenceBundle, RetrievalTrace};

use crate::error::{AppError, Result};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SparseBinding {
    model: SparseModelIdentity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SparseQueryProbe {
    pool: LearnedSparseInferenceSnapshot,
}

impl SparseBinding {
    pub(super) fn bind(
        database: &Database,
        generation: u64,
        document: Option<&LearnedSparseConfigDocument>,
    ) -> Result<Self> {
        let document = document.ok_or_else(|| {
            AppError::invalid("active sparse oracle requires its immutable runtime configuration")
        })?;
        let expected: PagedSparseConfig =
            serde_json::from_slice(&document.runtime().provider_config)?;
        let records = database.index_generations("system", "claim-sparse")?;
        let mut active = records
            .iter()
            .filter(|record| record.state == LifecycleState::Active);
        let record = active
            .next()
            .ok_or_else(|| AppError::corrupt("sparse oracle has no active generation to bind"))?;
        if active.next().is_some()
            || record.descriptor.generation.0 != generation
            || record.descriptor.provider.as_str() != "builtin.sparse.paged"
            || serde_json::from_slice::<serde_json::Value>(&record.provider_config)?
                != serde_json::from_slice::<serde_json::Value>(&document.runtime().provider_config)?
        {
            return Err(AppError::corrupt(
                "sparse generation differs from its immutable provider/pipeline configuration",
            ));
        }
        Ok(Self {
            model: expected.model,
        })
    }

    pub(super) fn begin(
        &self,
        database: &Database,
        generation: u64,
        watermark: u64,
    ) -> Result<SparseQueryProbe> {
        let metrics = database.metrics()?;
        if metrics.commit_seq != watermark
            || metrics.claim_sparse_index_generation != Some(generation)
            || metrics.claim_sparse_index_delta_seq != Some(watermark)
        {
            return Err(AppError::corrupt(
                "sparse runtime generation or watermark differs from plan",
            ));
        }
        let pool = metrics.learned_sparse_inference.ok_or_else(|| {
            AppError::corrupt("sparse query oracle has no real inference session pool")
        })?;
        validate_idle(pool)?;
        Ok(SparseQueryProbe { pool })
    }

    pub(super) fn validate(
        &self,
        database: &Database,
        before: SparseQueryProbe,
        response: &EvidenceBundle,
        tenant: &str,
        generation: u64,
        watermark: u64,
    ) -> Result<()> {
        let after = self.begin(database, generation, watermark)?;
        validate_trace(
            &response.trace,
            before.pool,
            after.pool,
            generation,
            watermark,
        )?;
        if response.snapshot_seq != watermark
            || response.truncated
            || !response.degradation.is_empty()
            || response
                .facts
                .iter()
                .any(|fact| fact.claim.tenant_id != tenant)
            || !response.facts.iter().any(|fact| {
                fact.channels
                    .iter()
                    .any(|channel| channel == "learned_sparse")
            })
        {
            return Err(AppError::corrupt(
                "sparse query did not prove a complete tenant-local learned channel",
            ));
        }
        Ok(())
    }
}

fn validate_idle(pool: LearnedSparseInferenceSnapshot) -> Result<()> {
    if pool.configured_sessions == 0
        || pool.in_use_sessions != 0
        || pool.queued_waiters != 0
        || pool.available_sessions != pool.configured_sessions
    {
        return Err(AppError::corrupt(
            "sparse inference session resources were not returned",
        ));
    }
    Ok(())
}

fn validate_trace(
    trace: &RetrievalTrace,
    before: LearnedSparseInferenceSnapshot,
    after: LearnedSparseInferenceSnapshot,
    generation: u64,
    watermark: u64,
) -> Result<()> {
    validate_idle(before)?;
    validate_idle(after)?;
    if trace.snapshot_seq != watermark
        || trace.sparse_index_generation != Some(generation)
        || trace.sparse_index_watermark != Some(watermark)
        || trace.sparse_candidates == 0
        || trace.index_degradation_reason.is_some()
        || before.acquisitions.checked_add(1) != Some(after.acquisitions)
        || after.configured_sessions != before.configured_sessions
        || after.deadline_rejections != before.deadline_rejections
        || after.queue_rejections != before.queue_rejections
    {
        return Err(AppError::corrupt(
            "sparse trace or inference acquisition does not prove the bound generation query",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_trace_requires_exact_watermarks_and_real_released_inference() {
        let before = LearnedSparseInferenceSnapshot {
            execution: Default::default(),
            document_reuse: Default::default(),
            configured_sessions: 1,
            available_sessions: 1,
            in_use_sessions: 0,
            queued_waiters: 0,
            peak_in_use_sessions: 1,
            peak_queued_waiters: 0,
            acquisitions: 7,
            deadline_rejections: 0,
            queue_rejections: 0,
        };
        let after = LearnedSparseInferenceSnapshot {
            acquisitions: 8,
            ..before
        };
        let trace: RetrievalTrace = serde_json::from_value(serde_json::json!({
            "trace_id": "sparse-proof", "snapshot_seq": 748, "text_candidates": 1,
            "vector_candidates": 0, "sparse_candidates": 1, "expanded_candidates": 0,
            "filtered_candidates": 0, "elapsed_micros": 0,
            "sparse_index_generation": 2, "sparse_index_watermark": 748
        }))
        .unwrap();
        validate_trace(&trace, before, after, 2, 748).unwrap();
        for fault in 0..6 {
            let mut wrong = trace.clone();
            match fault {
                0 => wrong.snapshot_seq -= 1,
                1 => wrong.sparse_index_generation = None,
                2 => wrong.sparse_index_generation = Some(3),
                3 => wrong.sparse_index_watermark = Some(747),
                4 => wrong.sparse_candidates = 0,
                _ => wrong.index_degradation_reason = Some("fallback".into()),
            }
            assert!(validate_trace(&wrong, before, after, 2, 748).is_err());
        }
        for fault in 0..8 {
            let mut wrong = after;
            match fault {
                0 => wrong.acquisitions = before.acquisitions,
                1 => wrong.acquisitions += 1,
                2 => wrong.in_use_sessions = 1,
                3 => wrong.available_sessions = 0,
                4 => wrong.queued_waiters = 1,
                5 => wrong.configured_sessions = 0,
                6 => wrong.queue_rejections += 1,
                _ => wrong.deadline_rejections += 1,
            }
            assert!(validate_trace(&trace, before, wrong, 2, 748).is_err());
        }
        let overflow = LearnedSparseInferenceSnapshot {
            acquisitions: u64::MAX,
            ..before
        };
        assert!(validate_trace(&trace, overflow, after, 2, 748).is_err());
    }
}
