//! Amortize repeated sparse ranking over a fixed query support.
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SparsePreparationStats {
    pub retained_bytes: usize,
    pub index_work: usize,
    pub index_io_bytes: u64,
    pub elapsed_micros: u64,
}

/// Borrowed from one frozen lease. Query weights, limits, filters and the
/// other retrieval channels may vary. Sparse token IDs must stay fixed.
pub struct PreparedHybridSparse<'a> {
    lease: &'a FrozenHybridClaims,
    index: Box<dyn PreparedSparse + 'a>,
    stats: SparsePreparationStats,
}

impl std::fmt::Debug for PreparedHybridSparse<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedHybridSparse")
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

impl FrozenHybridClaims {
    /// Use the query's own deadline, work and I/O caps for preparation.
    /// Regular searches keep their independent explicit request budgets.
    pub fn prepare_sparse(&self, query: &HybridClaimQuery) -> Result<PreparedHybridSparse<'_>> {
        let start = Instant::now();
        let channel = query.sparse.as_ref().ok_or_else(invalid)?;
        let (mut budget, _scratch) = query.admit(&self.db)?;
        query.check_snapshot(self.snapshot_seq())?;
        let source = self
            .runtime
            .sources
            .get()
            .sparse_at(&self.db, self.snapshot_seq())?;
        let index = source
            .prepare_sparse(
                &SparseIndexQuery {
                    tenant: self.tenant.clone(),
                    embedding: channel.input.clone(),
                    limit: channel.limit as u32,
                    snapshot: CommitSeq(self.snapshot_seq()),
                },
                &mut budget,
            )
            .map_err(candidate_error)?;
        budget.check_deadline().map_err(candidate_error)?;
        let stats = SparsePreparationStats {
            retained_bytes: index.retained_bytes(),
            index_work: query.max_index_work - budget.remaining_candidates(),
            index_io_bytes: query.max_index_io_bytes - budget.remaining_io_bytes(),
            elapsed_micros: start.elapsed().as_micros().try_into().unwrap_or(u64::MAX),
        };
        Ok(PreparedHybridSparse {
            lease: self,
            index,
            stats,
        })
    }
}

impl PreparedHybridSparse<'_> {
    pub fn search_explained(
        &self,
        query: &HybridClaimQuery,
        mode: SparseRankMode,
        options: HybridSearchOptions<'_>,
    ) -> Result<HybridClaimResponse> {
        self.lease
            .explained(query, options, Some((self.index.as_ref(), mode)), None)
    }

    pub fn preparation_stats(&self) -> SparsePreparationStats {
        self.stats
    }

    pub fn search(
        &self,
        query: &HybridClaimQuery,
        mode: SparseRankMode,
        business: Option<&mut dyn CandidateEligibility>,
    ) -> Result<HybridClaimResponse> {
        self.lease.read_plan(
            query,
            Filters {
                gate: Gate::None,
                business,
            },
            Some((self.index.as_ref(), mode)),
        )
    }
    pub fn search_where(
        &self,
        query: &HybridClaimQuery,
        mode: SparseRankMode,
        conditions: &HybridClaimFilter,
        business: Option<&mut dyn CandidateEligibility>,
    ) -> Result<HybridClaimResponse> {
        let gate = Gate::Visible(conditions, self.lease.snapshot_seq(), query.valid_time);
        self.lease.read_plan(
            query,
            Filters { gate, business },
            Some((self.index.as_ref(), mode)),
        )
    }
    pub fn search_with_bitmap(
        &self,
        query: &HybridClaimQuery,
        mode: SparseRankMode,
        bitmap: &PreparedHybridFilter<'_>,
        business: Option<&mut dyn CandidateEligibility>,
    ) -> Result<HybridClaimResponse> {
        bitmap.check_lease(self.lease, query.valid_time)?;
        self.lease.read_plan(
            query,
            Filters {
                gate: Gate::Prepared(bitmap),
                business,
            },
            Some((self.index.as_ref(), mode)),
        )
    }
}
