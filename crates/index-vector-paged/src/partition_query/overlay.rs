use cognivium_common::{Result, StableError};
use cognivium_index_api::VectorMetricSpec;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use cognivium_types::ResourceId;

use crate::topk::StableTopK;

use super::{CANDIDATE_OWNER_BYTES, PartitionBaseQueryResult, corrupt};

const OVERLAY_REFERENCE_BYTES: u64 = 16;

#[derive(Debug, Clone, Copy)]
pub struct PartitionOverlayChange<'a> {
    pub id: &'a ResourceId,
    /// `None` is a tombstone. `Some` must use the same persisted-vector
    /// normalization contract as the immutable base generation.
    pub vector: Option<&'a [f32]>,
}

impl<'a> PartitionOverlayChange<'a> {
    pub const fn upsert(id: &'a ResourceId, vector: &'a [f32]) -> Self {
        Self {
            id,
            vector: Some(vector),
        }
    }

    pub const fn delete(id: &'a ResourceId) -> Self {
        Self { id, vector: None }
    }
}

pub(super) fn memory(change_count: usize, result_limit: usize) -> Result<IndexMemoryEstimate> {
    let change_count =
        u64::try_from(change_count).map_err(|_| limit("partition overlay count exceeds u64"))?;
    let result_limit = u64::try_from(result_limit)
        .map_err(|_| limit("partition overlay result limit exceeds u64"))?;
    let references = checked_mul(change_count, OVERLAY_REFERENCE_BYTES)?;
    let owners = checked_mul(
        change_count
            .checked_add(result_limit)
            .ok_or_else(|| limit("partition overlay owner count overflows"))?,
        CANDIDATE_OWNER_BYTES,
    )?;
    IndexMemoryEstimate::new(checked_add(references, owners)?, 0)
}

pub(super) fn prepare<'a>(
    changes: &'a [PartitionOverlayChange<'a>],
) -> Result<Vec<&'a PartitionOverlayChange<'a>>> {
    let mut prepared = changes.iter().collect::<Vec<_>>();
    prepared.sort_unstable_by(|left, right| left.id.cmp(right.id));
    if prepared.windows(2).any(|pair| pair[0].id == pair[1].id) {
        return Err(corrupt("partition overlay contains duplicate resource IDs"));
    }
    Ok(prepared)
}

pub(super) fn merge(
    metric: VectorMetricSpec,
    query: &[f32],
    mut base: PartitionBaseQueryResult,
    changes: &[&PartitionOverlayChange<'_>],
    result_limit: usize,
) -> Result<PartitionBaseQueryResult> {
    let mut top = StableTopK::new(result_limit);
    for candidate in base.values.drain(..) {
        if changes
            .binary_search_by(|change| change.id.cmp(&candidate.id))
            .is_err()
        {
            top.insert(candidate.id, candidate.score);
        }
    }
    for change in changes {
        if let Some(vector) = change.vector {
            let score = cognivium_index_api::vector_score_with_spec(metric, query, vector)
                .map_err(|error| corrupt(error.message))?;
            top.insert(change.id.clone(), score);
        }
    }
    base.values = top.finish();
    Ok(base)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_QUERY_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_index_api::{VectorMetric, VectorMetricSpec};
    use cognivium_types::ScoredId;

    use super::*;

    fn id(value: &str) -> ResourceId {
        ResourceId::parse(value).unwrap()
    }

    fn result(values: Vec<ScoredId>) -> PartitionBaseQueryResult {
        PartitionBaseQueryResult {
            values,
            probed_partitions: 2,
            located_partitions: 2,
            scanned_quantized_records: 8,
            scanned_quantized_pages: 2,
            scanned_quantized_extents: 2,
            scanned_quantized_bytes: 8_192,
            approximate_candidates: 4,
            fp32_page_reads: 1,
            fp32_page_bytes: 4096,
        }
    }

    #[test]
    fn deletes_updates_and_inserts_shadow_base_before_stable_topk() {
        let delete = id("delete");
        let update = id("update");
        let insert = id("insert");
        let update_vector = [0.0_f32, 0.0];
        let insert_vector = [0.5_f32, 0.0];
        let changes = [
            PartitionOverlayChange::upsert(&update, &update_vector),
            PartitionOverlayChange::delete(&delete),
            PartitionOverlayChange::upsert(&insert, &insert_vector),
        ];
        let prepared = prepare(&changes).unwrap();
        let base = result(vec![
            ScoredId {
                id: delete.clone(),
                score: 100.0,
            },
            ScoredId {
                id: update.clone(),
                score: 90.0,
            },
            ScoredId {
                id: id("survivor"),
                score: -0.25,
            },
        ]);
        let merged = merge(
            VectorMetricSpec::canonical(VectorMetric::L2),
            &[0.0, 0.0],
            base,
            &prepared,
            3,
        )
        .unwrap();
        assert_eq!(
            merged
                .values
                .iter()
                .map(|value| value.id.as_str())
                .collect::<Vec<_>>(),
            vec!["update", "survivor", "insert"]
        );
        assert_eq!(merged.probed_partitions, 2);
    }

    #[test]
    fn duplicate_overlay_identity_fails_closed() {
        let duplicate = id("duplicate");
        let vector = [1.0_f32, 0.0];
        let changes = [
            PartitionOverlayChange::upsert(&duplicate, &vector),
            PartitionOverlayChange::delete(&duplicate),
        ];
        let error = prepare(&changes).unwrap_err();
        assert_eq!(error.code, "PAGED_VECTOR_PARTITION_QUERY_CORRUPT");
    }
}
