//! Exact term-at-a-time accumulation for immutable paged bases. A tenant
//! is fixed by the caller. Keep one document ID and one f32 accumulator,
//! not a candidate map plus a copy of every decoded term map.
use super::*;
use cognivium_common::MemoryReservation;
use std::collections::btree_map::Entry;

// Covers the map slot and split-node space, score, ranking window, returned
// ID set and score records. Variable ID storage is charged separately.
// The existing query scratch covers fixed tree roots and the decoded page.
const FIXED: usize = 512;
const GROWTH: usize = 64 * 1024;

#[derive(Debug)]
struct Score {
    length: u32,
    matched: usize,
    value: f32,
}

pub(super) struct Scores {
    values: BTreeMap<String, Score>,
    owner: MemoryReservation,
    charged: usize,
}

impl Scores {
    fn new(pool: &PagedFullTextQueryMemory) -> Result<Self> {
        Ok(Self {
            values: BTreeMap::new(),
            owner: pool.reserve(1)?,
            charged: 0,
        })
    }

    fn record(
        &mut self,
        pool: &PagedFullTextQueryMemory,
        posting: DecodedPosting,
        contribution: f32,
    ) -> Result<()> {
        let length = posting.hit.document_length;
        let score = match self.values.entry(posting.document_id) {
            Entry::Occupied(slot) => slot.into_mut(),
            Entry::Vacant(slot) => {
                let bytes = slot
                    .key()
                    .capacity()
                    .checked_mul(3)
                    .and_then(|n| n.checked_add(FIXED))
                    .and_then(|n| n.checked_add(self.charged))
                    .ok_or_else(|| corrupt("frequency score memory overflow"))?;
                cover(pool, &mut self.owner, bytes)?;
                self.charged = bytes;
                slot.insert(Score {
                    length,
                    matched: 0,
                    value: 0.,
                })
            }
        };
        if score.length != length {
            return Err(corrupt("document length differs between posting lists"));
        }
        score.matched += 1;
        score.value += contribution;
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        mode: FullTextMode,
        terms: usize,
    ) -> (
        impl ExactSizeIterator<Item = (String, Option<f32>)>,
        MemoryReservation,
    ) {
        if mode == FullTextMode::All {
            self.values.retain(|_, s| s.matched == terms);
        }
        let rows = self.values.into_iter().map(|(id, s)| (id, Some(s.value)));
        (rows, self.owner)
    }
}

fn cover(
    pool: &PagedFullTextQueryMemory,
    owner: &mut MemoryReservation,
    bytes: usize,
) -> Result<()> {
    let extra = bytes.saturating_sub(owner.bytes());
    if extra == 0 {
        return Ok(());
    }
    // Speculative growth is never a reason to reject a request. If the
    // block does not fit, retry with only the required bytes and the same
    // budget lineage. Report just the real denial through the provider.
    if extra < GROWTH && owner.grow(GROWTH).is_ok() {
        return Ok(());
    }
    owner.absorb(pool.reserve(extra)?)
}

impl PagedFullTextIndex {
    pub(super) fn accumulate_base(
        &self,
        tenant: &str,
        terms: &[String],
        statistics: TenantStatistics,
        budget: &mut ReadBudget<'_>,
    ) -> Result<Scores> {
        let BaseStorage::Paged {
            directory, data, ..
        } = &self.base
        else {
            return Err(corrupt("missing paged frequency base"));
        };
        let pool = &self.resources.query_memory;
        let mut scores = Scores::new(pool)?;
        let count = statistics.document_count as f32;
        let avg = statistics.total_document_length as f32 / count;
        let metrics = &self.resources.metrics;
        for term in terms {
            budget.check_deadline()?;
            let Some(entry) = directory.lookup(&EntryKey::term(tenant, term), budget, metrics)?
            else {
                continue;
            };
            // Strictly increasing IDs imply at least this many distinct
            // slots for the union. No need to fund duplicate keys twice.
            let floor = usize::try_from(entry.record_count)
                .ok()
                .and_then(|n| n.checked_mul(FIXED))
                .ok_or_else(|| corrupt("frequency posting count overflow"))?;
            cover(pool, &mut scores.owner, floor)?;
            let mut failure = None;
            let mut future = false;
            data.visit_postings(
                &entry,
                budget,
                &self.resources.page_codecs,
                metrics,
                false,
                |posting| {
                    if posting.source_commit > self.base_watermark.base_seq {
                        future = true;
                        return;
                    }
                    if failure.is_some() || future {
                        return;
                    }
                    let partial = bm25_term_score(
                        count,
                        entry.record_count as f32,
                        posting.hit.frequency as f32,
                        posting.hit.document_length as f32,
                        avg,
                        self.config.bm25.k1,
                        self.config.bm25.b,
                    );
                    if let Err(error) = scores.record(pool, posting, partial) {
                        failure = Some(error);
                    }
                },
            )?;
            // A tentative score is never observable until the complete
            // extent (including fences, record count and CRC) has passed.
            if future {
                return Err(corrupt("posting source commit exceeds base watermark"));
            }
            if let Some(error) = failure {
                return Err(error);
            }
        }
        Ok(scores)
    }
}
