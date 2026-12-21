//! Per-execution accounting. No query text, embeddings or additional IDs.
use super::*;
pub use cognivium_ranking::RrfContribution;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HybridCost {
    pub index_work: usize,
    pub index_io_bytes: u64,
    pub elapsed_micros: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct HybridChannelCost {
    /// Includes analysis and candidate filtering, excludes RRF.
    pub cost: HybridCost,
    pub weight: f32,
    pub limit: usize,
    pub returned: usize,
    pub at_candidate_limit: bool,
}

/// Same position as the corresponding final response.fused item.
#[derive(Debug, PartialEq)]
pub struct HybridRank {
    pub fusion_rank: usize,
    pub fusion_score: f32,
    pub contributions: Vec<RrfContribution>,
    pub rerank_score: Option<f32>,
}

#[derive(Debug)]
pub struct HybridExplanation {
    pub route: Option<HybridRoute>,
    pub admission: HybridCost,
    pub channels: BTreeMap<&'static str, HybridChannelCost>,
    pub fusion: HybridCost,
    pub rerank: HybridCost,
    pub reranked: usize,
    pub total: HybridCost,
    pub ranks: Vec<HybridRank>,
    _memory: QueryResultLease,
}

#[derive(Default)]
pub struct HybridSearchOptions<'a> {
    /// At most one of conditions or a precomputed visibility bitmap.
    pub conditions: Option<&'a HybridClaimFilter>,
    pub bitmap: Option<&'a PreparedHybridFilter<'a>>,
    pub business: Option<&'a mut dyn CandidateEligibility>,
    pub rerank: Option<HybridRerank<'a>>,
}

pub struct HybridRerank<'a> {
    /// Number of RRF results to score, between the final limit and 1000.
    pub depth: usize,
    pub scorer: &'a mut dyn HybridReranker,
}

/// Trusted local extension. Candidates are tenant-scoped but not ACL grants.
/// The caller supplies any model and query context, and must account for any
/// additional work and reads. A score is required for every input.
pub trait HybridReranker {
    fn score(
        &mut self,
        context: HybridRerankContext<'_>,
        candidates: &[ScoredId],
        scores: &mut [f32],
        budget: HybridRerankBudget<'_>,
    ) -> cognivium_common::Result<()>;
}

#[derive(Clone, Copy)]
pub struct HybridRerankContext<'a> {
    pub tenant_id: &'a str,
    pub snapshot_seq: u64,
    pub valid_time: TimestampMillis,
}

/// Non-replenishable view of the original request budget.
pub struct HybridRerankBudget<'a>(&'a mut ResourceBudget);

impl std::fmt::Debug for HybridRerankBudget<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridRerankBudget")
            .field("remaining", &self.remaining())
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for HybridRerankContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridRerankContext")
            .field("snapshot_seq", &self.snapshot_seq)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for HybridRerank<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridRerank")
            .field("depth", &self.depth)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for HybridSearchOptions<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridSearchOptions")
            .field("rerank", &self.rerank)
            .finish_non_exhaustive()
    }
}

impl HybridRerankBudget<'_> {
    pub fn remaining(&self) -> (usize, u64) {
        (self.0.remaining_candidates(), self.0.remaining_io_bytes())
    }

    pub fn deadline(&self) -> Deadline {
        self.0.deadline()
    }

    pub fn charge(&mut self, work: usize, io_bytes: u64) -> cognivium_common::Result<()> {
        self.0.ensure_io(io_bytes)?;
        self.0.consume_candidates(work)?;
        self.0.consume_io(io_bytes)
    }
}

pub(super) struct Trace<'a, 'p> {
    pricing: Option<Pricing<'p>>,
    pub output: Box<HybridExplanation>,
    rerank: Option<HybridRerank<'a>>,
    started: Instant,
    previous: HybridCost,
    max_work: usize,
    max_io: u64,
}

impl<'a, 'p> Trace<'a, 'p> {
    pub fn new(
        db: &Database,
        request: &HybridClaimQuery,
        started: Instant,
        rerank: Option<HybridRerank<'a>>,
        pricing: Option<Pricing<'p>>,
    ) -> Result<Self> {
        let depth = rerank.as_ref().map_or(request.limit, |r| r.depth);
        if !(request.limit..=MAX_PAGE).contains(&depth) {
            return Err(invalid());
        }
        // IDs stay in the existing charged response. Extra storage holds ranks,
        // contributions, scratch for ordering and fixed bookkeeping.
        let memory = db.query_result_memory.retain_bytes(4096 + 512 * depth)?;
        Ok(Self {
            pricing,
            output: Box::new(HybridExplanation {
                route: None,
                admission: HybridCost::default(),
                channels: BTreeMap::new(),
                fusion: HybridCost::default(),
                rerank: HybridCost::default(),
                reranked: 0,
                total: HybridCost::default(),
                ranks: Vec::with_capacity(depth),
                _memory: memory,
            }),
            rerank,
            started,
            previous: HybridCost::default(),
            max_work: request.max_index_work,
            max_io: request.max_index_io_bytes,
        })
    }

    pub fn depth(&self, limit: usize) -> usize {
        self.rerank.as_ref().map_or(limit, |r| r.depth)
    }

    fn step(&mut self, budget: &ResourceBudget) -> Result<HybridCost> {
        let now = HybridCost {
            index_work: self
                .max_work
                .checked_sub(budget.remaining_candidates())
                .ok_or_else(invalid)?,
            index_io_bytes: self
                .max_io
                .checked_sub(budget.remaining_io_bytes())
                .ok_or_else(invalid)?,
            elapsed_micros: self
                .started
                .elapsed()
                .as_micros()
                .try_into()
                .unwrap_or(u64::MAX),
        };
        let last = std::mem::replace(&mut self.previous, now);
        Ok(HybridCost {
            index_work: now
                .index_work
                .checked_sub(last.index_work)
                .ok_or_else(invalid)?,
            index_io_bytes: now
                .index_io_bytes
                .checked_sub(last.index_io_bytes)
                .ok_or_else(invalid)?,
            elapsed_micros: now.elapsed_micros - last.elapsed_micros,
        })
    }

    pub fn admission(&mut self, budget: &ResourceBudget) -> Result<()> {
        self.output.admission = self.step(budget)?;
        Ok(())
    }

    pub fn choose(
        &mut self,
        request: &HybridClaimQuery,
        budget: &ResourceBudget,
    ) -> Result<Option<HybridRoute>> {
        let depth = self.rerank.as_ref().map_or(0, |r| r.depth);
        self.output.route = self
            .pricing
            .map(|p| p.choose(request, budget, depth))
            .transpose()?;
        Ok(self.output.route)
    }

    pub fn channel(
        &mut self,
        name: &'static str,
        weight: f32,
        limit: usize,
        page: &IndexedCandidateChannel,
        budget: &ResourceBudget,
    ) -> Result<()> {
        let cost = self.step(budget)?;
        self.output.channels.insert(
            name,
            HybridChannelCost {
                cost,
                weight,
                limit,
                returned: page.scores.len(),
                at_candidate_limit: page.at_candidate_limit,
            },
        );
        Ok(())
    }

    pub fn finish(
        mut self,
        context: HybridRerankContext<'_>,
        fused: &mut Vec<ScoredId>,
        limit: usize,
        budget: &mut ResourceBudget,
    ) -> Result<Box<HybridExplanation>> {
        self.output.fusion = self.step(budget)?;
        if let Some(r) = self.rerank.take().filter(|_| !fused.is_empty()) {
            let n = fused.len();
            budget.consume_candidates(n).map_err(candidate_error)?;
            let mut scores = vec![f32::NAN; n];
            r.scorer
                .score(context, fused, &mut scores, HybridRerankBudget(budget))
                .map_err(candidate_error)?;
            budget.check_deadline().map_err(candidate_error)?;
            if scores.iter().any(|s| !s.is_finite()) {
                return Err(Error::InvalidInput(
                    "reranker must supply a finite score for every candidate".into(),
                ));
            }
            let ranks = &mut self.output.ranks;
            let mut items = fused
                .drain(..)
                .zip(ranks.drain(..))
                .zip(scores)
                .collect::<Vec<_>>();
            items.sort_unstable_by(|((_, a), x), ((_, b), y)| {
                // Treat both signed zeros as a tie. NaNs were rejected above.
                y.partial_cmp(x)
                    .unwrap()
                    .then_with(|| a.fusion_rank.cmp(&b.fusion_rank))
            });
            for ((mut item, mut rank), score) in items.into_iter().take(limit) {
                item.score = score;
                rank.rerank_score = Some(score);
                fused.push(item);
                ranks.push(rank);
            }
            self.output.reranked = n;
            self.output.rerank = self.step(budget)?;
        }
        self.output.total = self.previous;
        Ok(self.output)
    }
}
