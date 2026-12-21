//! Packed ID dictionary and eligibility bits scoped to an immutable hybrid lease.
use super::*;
use cognivium_index_api::ELIGIBILITY_BATCH_SIZE;

/// A closed set. Candidates outside the supplied ID dictionary never qualify.
/// Borrows the original tenant, snapshot and generations for its whole lifetime.
pub struct PreparedHybridFilter<'a> {
    lease: &'a FrozenHybridClaims,
    valid_time: TimestampMillis,
    ids: Vec<u8>,
    offsets: Vec<u32>,
    accepted: Vec<u64>,
    stats: HybridAuthorityStats,
    _memory: QueryResultLease,
}

impl std::fmt::Debug for PreparedHybridFilter<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedHybridFilter")
            .field("accepted", &self.accepted_count())
            .finish_non_exhaustive()
    }
}

impl PreparedHybridFilter<'_> {
    pub(super) fn check_lease(
        &self,
        lease: &FrozenHybridClaims,
        time: TimestampMillis,
    ) -> Result<()> {
        if !std::ptr::eq(self.lease, lease) || self.valid_time != time {
            return Err(Error::InvalidInput(
                "prepared filter lease or valid time differs from query".into(),
            ));
        }
        Ok(())
    }

    pub fn accepted_count(&self) -> usize {
        self.accepted
            .iter()
            .map(|bits| bits.count_ones() as usize)
            .sum()
    }

    pub fn preparation_stats(&self) -> HybridAuthorityStats {
        self.stats
    }

    pub fn search(
        &self,
        query: &HybridClaimQuery,
        business: Option<&mut dyn CandidateEligibility>,
    ) -> Result<HybridClaimResponse> {
        self.check_lease(self.lease, query.valid_time)?;
        self.lease.read(
            query,
            Filters {
                gate: Gate::Prepared(self),
                business,
            },
        )
    }

    pub(in crate::engine::hybrid_claims) fn allows(&self, id: &ResourceId) -> bool {
        let keys = &self.offsets[..self.offsets.len() - 1];
        let key = id.as_str().as_bytes();
        // Search by ordinal so no per-lookup strings or slices are retained.
        let mut lo = 0;
        let mut hi = keys.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            let candidate = &self.ids[keys[mid] as usize..self.offsets[mid + 1] as usize];
            match candidate.cmp(key) {
                std::cmp::Ordering::Equal => {
                    return self.accepted[mid / 64] & (1 << (mid % 64)) != 0;
                }
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
            }
        }
        false
    }
}

impl FrozenHybridClaims {
    /// Precompute visibility and attributes only within a strictly sorted set
    /// of Claim IDs. Use an explicit work/I/O budget, shared across all chunks.
    pub fn prepare_filter(
        &self,
        ids: &[ResourceId],
        valid_time: TimestampMillis,
        filter: &HybridClaimFilter,
        budget: &mut ResourceBudget,
    ) -> Result<PreparedHybridFilter<'_>> {
        budget.tighten_deadline(Deadline::after(Duration::from_secs(1)));
        if ids.len() > 100_000
            || !(1..=RetrievalRequest::MAX_INDEX_WORK).contains(&budget.remaining_candidates())
            || !(1..=64 * 1024 * 1024).contains(&budget.remaining_io_bytes())
        {
            return Err(invalid());
        }
        budget
            .consume_candidates(ids.len())
            .map_err(candidate_error)?;
        let mut bytes = 0usize;
        for (i, id) in ids.iter().enumerate() {
            budget.check_deadline().map_err(candidate_error)?;
            let key = id.as_str();
            if key.len() > 4096 || key.trim().is_empty() || (i != 0 && ids[i - 1] >= *id) {
                return Err(invalid());
            }
            bytes += key.len();
        }
        let words = ids.len().div_ceil(64);
        let memory = self
            .db
            .query_result_memory
            .retain_bytes(bytes + 4 * (ids.len() + 1) + 8 * words + 1024)?;
        let mut packed = Vec::with_capacity(bytes);
        let mut offsets = Vec::with_capacity(ids.len() + 1);
        offsets.push(0);
        let mut accepted = vec![0_u64; words];
        let filters = Filters {
            gate: Gate::Visible(filter, self.snapshot_seq(), valid_time),
            business: None,
        };
        let mut eligibility = chinese::Eligibility::new(
            &self.db,
            &self.tenant,
            Some(&self.runtime.authority),
            filters,
            &[],
            false,
            budget,
        )?;
        let chunk = if eligibility.supports_batch() {
            ELIGIBILITY_BATCH_SIZE
        } else {
            1
        };
        for (i, group) in ids.chunks(chunk).enumerate() {
            let mut inputs = [&group[0]; ELIGIBILITY_BATCH_SIZE];
            for (idx, id) in group.iter().enumerate() {
                inputs[idx] = id;
                packed.extend_from_slice(id.as_str().as_bytes());
                offsets.push(packed.len() as u32);
            }
            let mask = if chunk == 1 {
                u32::from(
                    eligibility
                        .allows(&self.tenant, inputs[0], budget)
                        .map_err(candidate_error)?,
                )
            } else {
                eligibility
                    .allows_batch(&self.tenant, &inputs[..group.len()], budget)
                    .map_err(candidate_error)?
            };
            let start = i * chunk;
            accepted[start / 64] |= u64::from(mask) << (start % 64);
        }
        budget.check_deadline().map_err(candidate_error)?;
        Ok(PreparedHybridFilter {
            lease: self,
            valid_time,
            ids: packed,
            offsets,
            accepted,
            stats: eligibility.stats,
            _memory: memory,
        })
    }
}
