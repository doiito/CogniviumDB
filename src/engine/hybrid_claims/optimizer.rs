//! Explicit, lease-local cost sampling. No index scans or text cache.
use super::*;
use std::cmp::Reverse;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HybridRole {
    #[default]
    Required,
    /// Positive business priority, independent of the RRF weight.
    Optional(u16),
}

#[derive(Clone, Copy, Debug)]
pub struct HybridPolicy {
    pub fulltext: HybridRole,
    pub vector: HybridRole,
    pub sparse: HybridRole,
    /// May only lower the sum of the input channel limits.
    pub max_total_depth: usize,
    /// Never increase a smaller original depth. MAX_PAGE preserves each limit.
    pub minimum_depth: usize,
    /// Target for the sum of measured channel times. Not a new deadline.
    pub target_micros: Option<u64>,
}

impl Default for HybridPolicy {
    fn default() -> Self {
        Self {
            fulltext: HybridRole::Required,
            vector: HybridRole::Required,
            sparse: HybridRole::Required,
            max_total_depth: 3 * MAX_PAGE,
            minimum_depth: MAX_PAGE,
            target_micros: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Profile {
    samples: u64,
    peak: HybridCost,
    dimensions: Option<usize>,
}

impl Profile {
    fn record(&mut self, cost: HybridCost) {
        self.samples = self.samples.saturating_add(1);
        self.peak.index_work = self.peak.index_work.max(cost.index_work);
        self.peak.index_io_bytes = self.peak.index_io_bytes.max(cost.index_io_bytes);
        self.peak.elapsed_micros = self.peak.elapsed_micros.max(cost.elapsed_micros);
    }
}

/// Build a separate optimizer for each workload on the same pinned view.
/// Only observe() updates the calibration. Search never learns from held-out data.
#[derive(Debug)]
pub struct HybridOptimizer<'a> {
    lease: &'a FrozenHybridClaims,
    profiles: [Profile; 3],
}

impl FrozenHybridClaims {
    pub fn optimizer(&self) -> HybridOptimizer<'_> {
        HybridOptimizer {
            lease: self,
            profiles: [Profile::default(); 3],
        }
    }
}

impl HybridOptimizer<'_> {
    pub fn observe(
        &mut self,
        query: &HybridClaimQuery,
        options: HybridSearchOptions<'_>,
    ) -> Result<HybridClaimResponse> {
        let result = self.lease.search_explained(query, options)?;
        let e = result.explanation.as_deref().ok_or_else(invalid)?;
        for (p, name) in self
            .profiles
            .iter_mut()
            .zip(["fulltext", "vector", "sparse"])
        {
            if let Some(stage) = e.channels.get(name) {
                p.record(stage.cost);
            }
        }
        if let Some(vector) = &query.vector {
            self.profiles[1].dimensions = Some(vector.input.len());
        }
        Ok(result)
    }

    pub fn search(
        &self,
        query: &HybridClaimQuery,
        policy: HybridPolicy,
        options: HybridSearchOptions<'_>,
    ) -> Result<HybridClaimResponse> {
        self.lease.explained(
            query,
            options,
            None,
            Some(Pricing {
                profiles: &self.profiles,
                policy,
            }),
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HybridAssignment {
    pub requested: usize,
    /// Zero means the caller explicitly allowed omission and this channel was omitted.
    pub depth: usize,
    pub samples: u64,
    pub peak: HybridCost,
    pub reserved_work: usize,
    pub reserved_io_bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HybridRoute {
    pub fulltext: Option<HybridAssignment>,
    pub vector: Option<HybridAssignment>,
    pub sparse: Option<HybridAssignment>,
    /// Sum of calibrated costs for the selected channels plus work reserved
    /// for fusion and reranking. Excludes admission and extra callback charges.
    pub estimate: HybridCost,
    pub fusion_work: usize,
    pub rerank_work: usize,
}

#[derive(Clone, Copy)]
pub(super) struct Pricing<'p> {
    profiles: &'p [Profile; 3],
    policy: HybridPolicy,
}

fn allocate(limits: [usize; 3], minimum: usize, capacity: usize) -> Option<[usize; 3]> {
    let at = |bound: usize| limits.map(|n| n.min(bound));
    let total = |depths: [usize; 3]| depths.iter().sum::<usize>();
    if total(limits) <= capacity {
        return Some(limits);
    }
    if total(at(minimum)) > capacity {
        return None;
    }
    let (mut low, mut high) = (minimum, MAX_PAGE);
    while high > low + 1 {
        let mid = (high + low) / 2;
        if total(at(mid)) <= capacity {
            low = mid;
        } else {
            high = mid;
        }
    }
    let mut out = at(low);
    let mut extra = capacity - total(out);
    for (n, cap) in out.iter_mut().zip(limits) {
        if extra != 0 && *n < cap {
            *n += 1;
            extra -= 1;
        }
    }
    Some(out)
}

impl Pricing<'_> {
    pub fn choose(
        self,
        request: &HybridClaimQuery,
        budget: &ResourceBudget,
        rerank: usize,
    ) -> Result<HybridRoute> {
        let p = self.policy;
        let roles = [p.fulltext, p.vector, p.sparse];
        if !(1..=MAX_PAGE).contains(&p.minimum_depth)
            || !(request.limit..=3 * MAX_PAGE).contains(&p.max_total_depth)
            || p.target_micros == Some(0)
            || roles.contains(&HybridRole::Optional(0))
        {
            return Err(invalid());
        }
        let limits = [
            request.fulltext.as_ref().map_or(0, |c| c.limit),
            request.vector.as_ref().map_or(0, |c| c.limit),
            request.sparse.as_ref().map_or(0, |c| c.limit),
        ];
        let mut available = 0;
        let mut required = 0;
        for (i, &limit) in limits.iter().enumerate() {
            if limit == 0 {
                continue;
            }
            if self.profiles[i].samples == 0 {
                return Err(Error::CodedConflict {
                    code: "HYBRID_PROFILE_MISSING".into(),
                    message: "calibrate every requested channel on this lease first".into(),
                });
            }
            if i == 1
                && self.profiles[i].dimensions != request.vector.as_ref().map(|c| c.input.len())
            {
                return Err(invalid());
            }
            available |= 1 << i;
            if roles[i] == HybridRole::Required {
                required |= 1 << i;
            }
        }
        let mut best = None;
        for mask in 1..8 {
            if mask & available != mask || mask & required != required {
                continue;
            }
            let mut priority = 0_u32;
            let mut total = HybridCost::default();
            let mut selected = [0; 3];
            for (i, profile) in self.profiles.iter().enumerate() {
                if mask & (1 << i) == 0 {
                    continue;
                }
                selected[i] = limits[i];
                if let HybridRole::Optional(value) = roles[i] {
                    priority += u32::from(value);
                }
                total.index_work += profile.peak.index_work;
                total.index_io_bytes += profile.peak.index_io_bytes;
                total.elapsed_micros = total
                    .elapsed_micros
                    .saturating_add(profile.peak.elapsed_micros);
            }
            if total.index_io_bytes > budget.remaining_io_bytes()
                || p.target_micros.is_some_and(|t| total.elapsed_micros > t)
            {
                continue;
            }
            let free = budget
                .remaining_candidates()
                .saturating_sub(total.index_work);
            // The reranker sees at most min(prefix, emitted rows).
            let capacity = if free / 2 >= rerank {
                free - rerank
            } else {
                free / 2
            };
            let Some(depths) = allocate(selected, p.minimum_depth, capacity.min(p.max_total_depth))
            else {
                continue;
            };
            let fusion_work = depths.iter().sum::<usize>();
            if fusion_work < request.limit {
                continue;
            }
            let rerank_work = rerank.min(fusion_work);
            let mut work = fusion_work + rerank_work;
            let mut io = 0;
            total.index_work += work;
            let mut assignments = [None; 3];
            for i in (0..3).rev() {
                if limits[i] == 0 {
                    continue;
                }
                let sample = self.profiles[i];
                let used = depths[i] > 0;
                assignments[i] = Some(HybridAssignment {
                    requested: limits[i],
                    depth: depths[i],
                    samples: sample.samples,
                    peak: sample.peak,
                    reserved_work: if used { work } else { 0 },
                    reserved_io_bytes: if used { io } else { 0 },
                });
                if used {
                    work += sample.peak.index_work;
                    io += sample.peak.index_io_bytes;
                }
            }
            let order = (
                priority,
                fusion_work,
                Reverse(total.elapsed_micros),
                Reverse(total.index_io_bytes),
            );
            let [fulltext, vector, sparse] = assignments;
            let route = HybridRoute {
                fulltext,
                vector,
                sparse,
                estimate: total,
                fusion_work,
                rerank_work,
            };
            if best.as_ref().is_none_or(|(current, _)| order > *current) {
                best = Some((order, route));
            }
        }
        budget.check_deadline().map_err(candidate_error)?;
        best.map(|(_, route)| route)
            .ok_or_else(|| Error::CodedConflict {
                code: "HYBRID_NO_FEASIBLE_PLAN".into(),
                message: "no calibrated channel combination fits the requested policy and budget"
                    .into(),
            })
    }
}

pub(super) fn run_reserved<T>(
    budget: &mut ResourceBudget,
    assignment: Option<HybridAssignment>,
    run: impl FnOnce(&mut ResourceBudget) -> Result<T>,
) -> Result<T> {
    let Some(step) = assignment else {
        return run(budget);
    };
    let mut child = budget.clone();
    child
        .consume_candidates(step.reserved_work)
        .map_err(candidate_error)?;
    child
        .consume_io(step.reserved_io_bytes)
        .map_err(candidate_error)?;
    let work = child.remaining_candidates();
    let io = child.remaining_io_bytes();
    let out = run(&mut child)?;
    if child.deadline() > budget.deadline() {
        return Err(invalid());
    }
    budget.tighten_deadline(child.deadline());
    budget
        .consume_candidates(
            work.checked_sub(child.remaining_candidates())
                .ok_or_else(invalid)?,
        )
        .map_err(candidate_error)?;
    budget
        .consume_io(
            io.checked_sub(child.remaining_io_bytes())
                .ok_or_else(invalid)?,
        )
        .map_err(candidate_error)?;
    Ok(out)
}
