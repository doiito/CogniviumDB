//! Positive postings, canonical term order and the same final f32 rounding
//! as the paged scorer. Document ordinals strictly increase with ResourceId.
use super::*;
use cognivium_index_api::visit_filtered;
use std::{borrow::Cow, cmp::Ordering, collections::BinaryHeap};

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Block {
    pub(super) word: u32,
    pub(super) start: u32,
    pub(super) bits: u64,
    pub(super) maximum: f32,
}

#[derive(Default)]
pub(super) struct Column {
    pub(super) term: u32,
    pub(super) blocks: Vec<Block>,
    pub(super) weights: Vec<f32>,
    pub(super) maximum: f32,
    pub(super) minimum: f32,
    pub(super) sealed_maxima: f64,
}

impl Column {
    pub(super) fn push(&mut self, ordinal: u32, weight: f32) -> Result<()> {
        let word = ordinal / 64;
        if self.blocks.last().is_none_or(|last| last.word != word) {
            if let Some(previous) = self.blocks.last() {
                self.sealed_maxima += f64::from(previous.maximum);
            }
            self.blocks.push(Block {
                word,
                start: self.weights.len() as u32,
                ..Block::default()
            });
        }
        let block = self
            .blocks
            .last_mut()
            .ok_or_else(|| corrupt("missing sparse block"))?;
        let bit = 1_u64 << (ordinal % 64);
        if bit <= block.bits {
            return Err(corrupt("unordered prepared postings"));
        }
        block.bits |= bit;
        block.maximum = block.maximum.max(weight);
        self.minimum = if self.weights.is_empty() {
            weight
        } else {
            self.minimum.min(weight)
        };
        self.maximum = self.maximum.max(weight);
        self.weights.push(weight);
        Ok(())
    }
}

struct Cursor<'a> {
    column: &'a Column,
    weight: f64,
    next: usize,
    block: Block,
    priority: usize,
}

impl Cursor<'_> {
    fn enter(&mut self, word: u32) {
        if let Some(block) = self.column.blocks.get(self.next).filter(|b| b.word == word) {
            self.block = *block;
            self.next += 1;
        } else {
            self.block = Block::default();
        }
    }
    fn global(&self) -> f64 {
        f64::from(self.column.maximum) * self.weight
    }
    fn local(&self) -> f64 {
        f64::from(self.block.maximum) * self.weight
    }
    fn contribution(&self, bit: u64) -> f64 {
        let offset = (self.block.bits & (bit - 1)).count_ones() as usize;
        f64::from(self.column.weights[self.block.start as usize + offset]) * self.weight
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Hit {
    score: f32,
    ordinal: usize,
}
impl Eq for Hit {}
impl PartialOrd for Hit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Hit {
    // The maximum is the worst retained hit.
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| self.ordinal.cmp(&other.ordinal))
    }
}

fn bound(cursors: &[Cursor<'_>], mut contribution: impl FnMut(&Cursor<'_>) -> f64) -> f32 {
    cursors.iter().fold(0f64, |sum, c| sum + contribution(c)) as f32
}

// Find the largest group of low-impact terms that cannot replace the
// current threshold on their own. Sum bounds in query order, not priority
// order. The cutoff can only grow as better hits arrive.
fn essential(cursors: &[Cursor<'_>], threshold: f32, cutoff: &mut usize) -> u64 {
    let mut high = cursors.len() + 1;
    while *cutoff + 1 < high {
        let mid = (*cutoff + high) / 2;
        let score = bound(cursors, |c| if c.priority < mid { c.global() } else { 0. });
        if score <= threshold {
            *cutoff = mid;
        } else {
            high = mid;
        }
    }
    cursors
        .iter()
        .filter(|c| c.priority >= *cutoff)
        .fold(0, |bits, c| bits | c.block.bits)
}

// A 64-bit prefix encodes all posting heads at or before the pivot. The first
// prefix whose block bound beats threshold is the WAND pivot. Earlier ordinals
// can be discarded at once, with no reorder of the floating-point additions.
fn pivot(cursors: &[Cursor<'_>], remaining: u64, threshold: f32) -> u64 {
    let upper = |prefix: u64| {
        bound(cursors, |c| {
            if c.block.bits & prefix != 0 {
                c.local()
            } else {
                0.
            }
        })
    };
    let mut lo = remaining.trailing_zeros();
    if upper(1 << lo) > threshold {
        return remaining;
    }
    if upper(remaining) <= threshold {
        return 0;
    }
    let mut hi = 63 - remaining.leading_zeros();
    while lo < hi {
        let mid = (lo + hi) / 2;
        let prefix = remaining & (u64::MAX >> (63 - mid));
        if upper(prefix) > threshold {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    remaining & (u64::MAX << lo)
}

// A cost hint only. All correctness decisions continue to use the original
// canonical, per-query bounds, never this estimate.
fn automatic(cursors: &[Cursor<'_>], documents: usize, k: usize) -> SparseRankMode {
    use SparseRankMode::*;
    if documents < 512 || k > documents / 8 {
        return Exhaustive;
    }
    let mut total = 0.0;
    let mut rare = 0.0_f64;
    let mut blocks = 0.0;
    for cursor in cursors {
        let column = cursor.column;
        total += cursor.global();
        if column.weights.len() <= documents / 8 {
            rare = rare.max(cursor.global());
        }
        let tail = column.blocks.last().map_or(0., |b| f64::from(b.maximum));
        blocks += (column.sealed_maxima + tail) * cursor.weight;
    }
    if total > 0. && rare * 4. >= total * 3. {
        MaxScore
    } else if total > 0. && blocks * 3. <= total * documents.div_ceil(64) as f64 {
        BlockMaxWand
    } else {
        Exhaustive
    }
}

impl Table {
    pub(super) fn rank(
        &self,
        query: &SparseIndexQuery,
        mode: SparseRankMode,
        mut eligibility: Option<&mut dyn CandidateEligibility>,
        budget: &mut ResourceBudget,
    ) -> Result<(Vec<SparseSearchHit>, SparseRankStats)> {
        budget.consume_candidates(self.documents.len())?;
        let mut cursors = self
            .columns
            .iter()
            .zip(&query.embedding.entries)
            .map(|(column, entry)| Cursor {
                column,
                weight: f64::from(entry.weight),
                next: 0,
                priority: 0,
                block: Block::default(),
            })
            .collect::<Vec<_>>();
        let numeric_fallback = mode != SparseRankMode::Exhaustive
            && (!bound(&cursors, |c| c.global()).is_finite()
                || cursors.iter().any(|c| {
                    !c.column.weights.is_empty()
                        && (c.weight * f64::from(c.column.minimum)) as f32 == 0.
                }));
        let strategy = if numeric_fallback {
            SparseRankMode::Exhaustive
        } else if mode == SparseRankMode::Auto {
            automatic(&cursors, self.documents.len(), query.limit as usize)
        } else {
            mode
        };
        if strategy == SparseRankMode::MaxScore {
            let mut by_bound = (0..cursors.len()).collect::<Vec<_>>();
            by_bound.sort_unstable_by(|&a, &b| {
                cursors[a]
                    .global()
                    .total_cmp(&cursors[b].global())
                    .then_with(|| a.cmp(&b))
            });
            for (priority, index) in by_bound.into_iter().enumerate() {
                cursors[index].priority = priority;
            }
        }
        let k = query.limit as usize;
        let mut stats = SparseRankStats {
            mode: if mode == SparseRankMode::Auto {
                strategy
            } else {
                mode
            },
            candidates: self.documents.len(),
            numeric_fallback,
            ..SparseRankStats::default()
        };
        let mut best = BinaryHeap::<Hit>::with_capacity(k.min(self.documents.len()));
        let mut invalid_score = false;
        let mut cutoff = 0;
        for (word, group) in self.documents.chunks(64).enumerate() {
            budget.check_deadline()?;
            let mut remaining = 0u64;
            if let Some(filter) = eligibility.as_deref_mut() {
                let input = group
                    .iter()
                    .enumerate()
                    .map(|(i, (id, _))| Ok((Cow::Borrowed(id), i)));
                visit_filtered(
                    &query.tenant,
                    input,
                    usize::MAX,
                    filter,
                    budget,
                    |_, i, keep, _| {
                        remaining |= u64::from(keep) << i;
                        Ok(())
                    },
                )?;
            } else {
                remaining = u64::MAX >> (64 - group.len());
            }
            stats.accepted += remaining.count_ones() as usize;
            if invalid_score {
                continue;
            } // later eligibility failures take precedence
            for c in &mut cursors {
                c.enter(word as u32);
            }
            if remaining == 0 {
                continue;
            }
            let mut first = true;
            let mut last_threshold = None;
            while remaining != 0 {
                budget.check_deadline()?;
                if best.len() == k
                    && let Some(threshold) = best.peek().map(|h| h.score)
                {
                    if last_threshold != Some(threshold) || strategy == SparseRankMode::BlockMaxWand
                    {
                        match strategy {
                            SparseRankMode::Exhaustive | SparseRankMode::Auto => {}
                            SparseRankMode::MaxScore => {
                                remaining &= essential(&cursors, threshold, &mut cutoff)
                            }
                            SparseRankMode::BlockMaxWand => {
                                remaining = pivot(&cursors, remaining, threshold)
                            }
                        }
                        last_threshold = Some(threshold);
                    }
                    if remaining == 0 {
                        stats.skipped_blocks += usize::from(first);
                        break;
                    }
                }
                let ordinal = word * 64 + remaining.trailing_zeros() as usize;
                let bit = remaining.isolate_lowest_one();
                remaining &= remaining - 1;
                let mut total = 0f64;
                for c in &cursors {
                    if c.block.bits & bit != 0 {
                        total += c.contribution(bit);
                        stats.contributions += 1;
                    }
                }
                let score = total as f32;
                if !score.is_finite() || score <= 0. {
                    invalid_score = true;
                    break;
                }
                stats.scored += 1;
                first = false;
                let hit = Hit { ordinal, score };
                if best.len() < k {
                    best.push(hit);
                } else if let Some(mut worst) = best.peek_mut()
                    && hit < *worst
                {
                    *worst = hit;
                }
            }
        }
        budget.check_deadline()?;
        if invalid_score {
            return Err(corrupt("paged sparse score is outside finite f32 range"));
        }
        let hits = best
            .into_sorted_vec()
            .into_iter()
            .map(|hit| {
                let (id, source_commit) = &self.documents[hit.ordinal];
                SparseSearchHit {
                    resource_id: id.clone(),
                    score: hit.score,
                    source_commit: *source_commit,
                }
            })
            .collect();
        Ok((hits, stats))
    }
}
