//! Bound the result buffer independently of the number of scored documents.
use std::cmp::Ordering;

use super::{CommitSeq, ResourceBudget, ResourceId, Result, SparseSearchHit, TenantId, corrupt};
use cognivium_index_api::{CandidateEligibility, visit_filtered};

pub(super) fn select_hits(
    scores: impl IntoIterator<Item = (ResourceId, (f64, CommitSeq)), IntoIter: ExactSizeIterator>,
    limit: usize,
    tenant: &TenantId,
    eligibility: Option<&mut dyn CandidateEligibility>,
    budget: &mut ResourceBudget,
) -> Result<Vec<SparseSearchHit>> {
    debug_assert_ne!(limit, 0);
    let scores = scores.into_iter();
    let window = scores.len().min(limit.saturating_mul(2));
    let mut hits = Vec::with_capacity(window);
    let mut push = |resource_id, (score, source_commit): (f64, CommitSeq)| {
        // Even a candidate outside the final prefix must have a valid f32 score.
        let score = score as f32;
        if !score.is_finite() || score <= 0.0 {
            return Err(corrupt("paged sparse score is outside finite f32 range"));
        }
        if hits.len() == window {
            keep_best(&mut hits, limit);
        }
        hits.push(SparseSearchHit {
            resource_id,
            score,
            source_commit,
        });
        Ok(())
    };
    if let Some(filter) = eligibility {
        // Only finalized, unmasked IDs reach the filter, once each. Continue
        // callbacks after an invalid score to preserve the original priority
        // of filter errors and the deadline over score conversion.
        let mut status = Ok(());
        let rows = scores.map(|(id, values)| Ok((std::borrow::Cow::Owned(id), values)));
        visit_filtered(
            tenant,
            rows,
            usize::MAX,
            filter,
            budget,
            |id, values, accepted, _| {
                if accepted && status.is_ok() {
                    status = push(id.into_owned(), values);
                }
                Ok(())
            },
        )?;
        budget.check_deadline()?;
        status?;
    } else {
        for (id, values) in scores {
            push(id, values)?;
        }
    }
    keep_best(&mut hits, limit);
    // IDs are unique in the score map, so equal scores still have a total order.
    hits.sort_unstable_by(rank);
    Ok(hits)
}

fn keep_best(hits: &mut Vec<SparseSearchHit>, limit: usize) {
    if hits.len() > limit {
        // Every discarded hit already has at least limit better hits.
        hits.select_nth_unstable_by(limit, rank);
        hits.truncate(limit);
    }
}

fn rank(left: &SparseSearchHit, right: &SparseSearchHit) -> Ordering {
    right
        .score
        .total_cmp(&left.score)
        .then_with(|| left.resource_id.cmp(&right.resource_id))
}
