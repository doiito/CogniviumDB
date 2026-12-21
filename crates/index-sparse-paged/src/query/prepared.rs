//! One prepaid posting projection. Reuse requires an immutable plaintext source
//! with identity validation, a fixed snapshot and exactly the same term IDs.
use super::*;
use crate::source_io::source_error;
use cognivium_common::MemoryReservation;
use cognivium_index_api::{
    CandidateEligibility,
    sparse::{SparseIndexQuery, SparseRankMode, SparseRankStats},
};
mod rank;
use rank::Column;

pub(crate) struct Table {
    tenant: TenantId,
    snapshot: CommitSeq,
    documents: Vec<(ResourceId, CommitSeq)>,
    columns: Vec<Column>,
    memory: MemoryReservation,
}

impl std::fmt::Debug for Table {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Table")
            .field("columns", &self.columns.len())
            .field("documents", &self.documents.len())
            .finish_non_exhaustive()
    }
}

struct Builder {
    documents: BTreeMap<ResourceId, (u32, CommitSeq)>,
    postings: Vec<Vec<(u32, f32)>>,
    charged: usize,
    reservation: MemoryReservation,
    max_docs: u64,
    work: usize,
    remaining: usize,
}

impl Builder {
    fn admit(&mut self, bytes: usize) -> Result<()> {
        self.charged = self
            .charged
            .checked_add(bytes)
            .ok_or_else(|| limit("sparse preparation size overflow"))?;
        if self.charged > self.reservation.bytes() {
            self.reservation
                .grow((self.charged - self.reservation.bytes()).max(8192))?;
        }
        Ok(())
    }
    fn add(&mut self, term: usize, p: &PagedWeightedPosting, masked: bool) -> Result<()> {
        if self.remaining == 0 {
            return Err(StableError::new(
                "BUDGET_EXCEEDED",
                "sparse preparation work exhausted",
            ));
        }
        self.remaining -= 1;
        self.work += 1;
        if masked {
            return Ok(());
        }
        let id = &p.resource_id;
        let ordinal = if let Some(&(ordinal, commit)) = self.documents.get(id) {
            if p.source_commit != commit {
                return Err(corrupt("paged sparse document commit is inconsistent"));
            }
            ordinal
        } else {
            if self.documents.len() as u64 >= self.max_docs {
                return Err(StableError::new(
                    "BUDGET_EXCEEDED",
                    "sparse preparation document limit exceeded",
                ));
            }
            let ordinal = u32::try_from(self.documents.len())
                .map_err(|_| limit("too many sparse ordinals"))?;
            // Key, B-tree node, sorted document vector, remapping and alignment.
            self.admit(512 + id.as_str().len())?;
            self.documents
                .insert(id.clone(), (ordinal, p.source_commit));
            ordinal
        };
        // Staging and final arrays coexist until the column has been packed.
        self.admit(128)?;
        self.postings[term].push((ordinal, p.weight));
        Ok(())
    }

    fn finish(mut self, query: &SparseIndexQuery, budget: &ResourceBudget) -> Result<Table> {
        let mut mapping = vec![0u32; self.documents.len()];
        let mut documents = Vec::with_capacity(self.documents.len());
        let mut bytes = 4096 + query.tenant.as_str().len() + self.postings.len() * 256;
        for (idx, (id, (old, commit))) in self.documents.into_iter().enumerate() {
            if idx.is_multiple_of(256) {
                budget.check_deadline()?;
            }
            mapping[old as usize] = idx as u32;
            bytes += id.allocation_bytes() + 96;
            documents.push((id, commit));
        }
        let mut columns = Vec::with_capacity(self.postings.len());
        for (mut list, entry) in self.postings.into_iter().zip(&query.embedding.entries) {
            budget.check_deadline()?;
            for (ordinal, _) in &mut list {
                *ordinal = mapping[*ordinal as usize];
            }
            list.sort_unstable_by_key(|p| p.0);
            let mut column = Column {
                term: entry.term_id,
                ..Column::default()
            };
            column.weights.reserve_exact(list.len());
            let mut last = None;
            let mut blocks = 0;
            for (ordinal, _) in &list {
                let word = ordinal / 64;
                if last != Some(word) {
                    blocks += 1;
                    last = Some(word);
                }
            }
            column.blocks.reserve_exact(blocks);
            for (i, (ordinal, weight)) in list.into_iter().enumerate() {
                if i.is_multiple_of(256) {
                    budget.check_deadline()?;
                }
                column.push(ordinal, weight)?;
            }
            bytes +=
                column.weights.capacity() * 4 + column.blocks.capacity() * size_of::<rank::Block>();
            columns.push(column);
        }
        drop(mapping);
        budget.check_deadline()?;
        let refund = self
            .reservation
            .bytes()
            .checked_sub(bytes)
            .ok_or_else(|| limit("prepared projection exceeded reservation"))?;
        self.reservation.shrink(refund)?;
        Ok(Table {
            tenant: query.tenant.clone(),
            snapshot: query.snapshot,
            documents,
            columns,
            memory: self.reservation,
        })
    }
}

impl PagedSparseBase {
    fn validate_derived_read(&self, budget: &ResourceBudget) -> Result<()> {
        for file in [
            &self.sources.meta,
            &self.sources.terms,
            &self.sources.postings,
            &self.sources.documents,
        ] {
            budget.check_deadline()?;
            file.source
                .validate_prepared_read(budget.deadline())
                .map_err(source_error)?;
        }
        budget.check_deadline()
    }

    pub(crate) fn prepare_terms(
        &self,
        query: &SparseIndexQuery,
        changed: &BTreeSet<ResourceId>,
        overlay: &BTreeMap<u32, Vec<PagedWeightedPosting>>,
        budget: &mut ResourceBudget,
    ) -> Result<Table> {
        let entries = &query.embedding.entries;
        validate_query(
            &query.embedding,
            &self.meta.model,
            self.limits.maximum_query_non_zero,
        )?;
        if query.tenant.as_str().len() > self.limits.terms.maximum_tenant_bytes as usize
            || query.tenant.as_str().trim().is_empty()
            || entries.is_empty()
            || query.limit == 0
            || query.limit > self.limits.maximum_result_limit
            || query.snapshot < self.meta.base_watermark
        {
            return Err(contract("invalid sparse preparation request"));
        }
        self.validate_derived_read(budget)?;
        budget.consume_candidates(entries.len())?;
        let _scratch =
            self.query_memory
                .reserve(query_memory_bytes(self.limits, 0, entries.len())?)?;
        let initial = 8192 + query.tenant.as_str().len() + entries.len() * 512;
        let reservation = self.query_memory.reserve(initial)?;
        let mut build = Builder {
            documents: BTreeMap::new(),
            postings: vec![Vec::new(); entries.len()],
            charged: initial,
            reservation,
            max_docs: self.limits.maximum_query_candidates,
            work: 0,
            remaining: budget.remaining_candidates(),
        };
        let status = (|| -> Result<()> {
            let mut reads = PagedSparseReadBudget::new(budget, self.limits.maximum_query_io_bytes)?;
            let mut terms = self
                .terms
                .query_cursor(&query.tenant)
                .with_cache(self.term_cache.as_deref());
            let mut reader = self
                .postings
                .run_reader()
                .with_cache(self.posting_cache.as_deref());
            for (i, entry) in entries.iter().enumerate() {
                reads.check_deadline()?;
                if let Some(extent) = terms.lookup(entry.term_id, &mut reads)? {
                    let mut status = Ok(());
                    reader.visit(
                        terms.key(),
                        &extent,
                        || {
                            terms
                                .following(entries[i + 1..].iter().map(|x| x.term_id))
                                .map(|(_, s)| s)
                        },
                        terms.leaf_charge(),
                        &mut reads,
                        |p, r| {
                            if status.is_ok() {
                                status = r.check_deadline().and_then(|()| {
                                    build.add(i, &p, changed.contains(&p.resource_id))
                                });
                            }
                        },
                    )?;
                    status?;
                }
                for p in overlay.get(&entry.term_id).into_iter().flatten() {
                    reads.check_deadline()?;
                    build.add(i, p, false)?;
                }
            }
            Ok(())
        })();
        budget.consume_candidates(build.work)?;
        status?;
        let table = build.finish(query, budget)?;
        self.validate_derived_read(budget)?;
        Ok(table)
    }
}

impl Table {
    pub(crate) fn bytes(&self) -> usize {
        self.memory.bytes()
    }
    pub(crate) fn search(
        &self,
        base: &PagedSparseBase,
        query: &SparseIndexQuery,
        mode: SparseRankMode,
        eligibility: Option<&mut dyn CandidateEligibility>,
        budget: &mut ResourceBudget,
    ) -> Result<(Vec<SparseSearchHit>, SparseRankStats)> {
        validate_query(
            &query.embedding,
            &base.meta.model,
            base.limits.maximum_query_non_zero,
        )?;
        if query.tenant != self.tenant
            || query.snapshot != self.snapshot
            || query.limit == 0
            || query.limit > base.limits.maximum_result_limit
            || self.columns.iter().map(|c| c.term).ne(query
                .embedding
                .entries
                .iter()
                .map(|e| e.term_id))
        {
            return Err(contract(
                "prepared sparse tenant, snapshot, limit or terms changed",
            ));
        }
        base.validate_derived_read(budget)?;
        let k = self.documents.len().min(query.limit as usize);
        let _scratch = base.query_memory.reserve(
            8192 + self.columns.len() * 256
                + k * (512 + base.limits.terms.maximum_resource_id_bytes as usize),
        )?;
        let out = self.rank(query, mode, eligibility, budget)?;
        base.validate_derived_read(budget)?;
        Ok(out)
    }
}
