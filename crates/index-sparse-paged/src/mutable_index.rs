//! Atomic resident delta overlay over an immutable paged sparse base.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use cognivium_common::{
    Digest, MemoryReservation, MemoryUsage, ResourceBudget, Result, SharedMemoryBudget, StableError,
};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::sparse::{SparseEmbedding, SparseEntry};
use cognivium_index_sparse_core::{SparseMutation, SparseSearchHit};
use cognivium_types::{CommitSeq, ResourceId, TenantId};
use serde::{Deserialize, Serialize};

use crate::semantic_scrub::SparseSemanticScrubReport;
use crate::{PagedSparseBase, PagedSparseReadBudget, PagedWeightedPosting};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SparseDeltaLimits {
    pub maximum_documents: u64,
    pub maximum_total_entries: u64,
    pub maximum_entries_per_document: u32,
    pub maximum_changed_documents: u64,
    pub maximum_overlay_postings: u64,
    pub maximum_resident_bytes: u64,
    pub maximum_apply_io_bytes: u64,
}

impl SparseDeltaLimits {
    pub fn validate(self, vocabulary_size: u32) -> Result<Self> {
        if self.maximum_documents == 0
            || self.maximum_total_entries == 0
            || self.maximum_entries_per_document == 0
            || self.maximum_entries_per_document > vocabulary_size
            || self.maximum_changed_documents == 0
            || self.maximum_overlay_postings == 0
            || self.maximum_resident_bytes == 0
            || self.maximum_apply_io_bytes == 0
        {
            return Err(limit("paged sparse delta limits are invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SparseOverlayStatistics {
    pub watermark: CommitSeq,
    pub effective_documents: u64,
    pub effective_entries: u64,
    pub changed_documents: u64,
    pub overlay_postings: u64,
    pub resident_bytes: u64,
}

#[derive(Debug, Clone)]
struct BaseWitness {
    source_commit: CommitSeq,
    entry_count: u32,
    digest: Digest,
}

#[derive(Debug, Clone)]
struct StoredDocument {
    source_commit: CommitSeq,
    entries: Vec<SparseEntry>,
}

#[derive(Debug, Clone)]
struct DocumentChange {
    base: Option<BaseWitness>,
    current: Option<StoredDocument>,
}

#[derive(Debug, Clone, Default)]
struct TenantOverlay {
    changes: BTreeMap<ResourceId, DocumentChange>,
    changed: BTreeSet<ResourceId>,
    postings: BTreeMap<u32, Vec<PagedWeightedPosting>>,
}

#[derive(Debug, Clone)]
struct SparseDeltaOverlay {
    watermark: CommitSeq,
    tenants: BTreeMap<TenantId, TenantOverlay>,
    statistics: SparseOverlayStatistics,
}

#[derive(Debug)]
struct OverlayOwner {
    data: SparseDeltaOverlay,
    _memory: MemoryReservation,
}

#[derive(Debug)]
pub struct PagedSparseIndex {
    base: Arc<PagedSparseBase>,
    limits: SparseDeltaLimits,
    memory: SharedMemoryBudget,
    overlay: RwLock<Arc<OverlayOwner>>,
    published_watermark: AtomicU64,
}

impl PagedSparseIndex {
    pub fn open(
        base: Arc<PagedSparseBase>,
        limits: SparseDeltaLimits,
        memory: SharedMemoryBudget,
    ) -> Result<Self> {
        let limits = limits.validate(base.identity().vocabulary_size)?;
        if base.document_count() > limits.maximum_documents
            || base.document_directory().total_sparse_entries() > limits.maximum_total_entries
        {
            return Err(limit("paged sparse base exceeds delta index limits"));
        }
        let statistics = SparseOverlayStatistics {
            watermark: base.base_watermark(),
            effective_documents: base.document_count(),
            effective_entries: base.document_directory().total_sparse_entries(),
            changed_documents: 0,
            overlay_postings: 0,
            resident_bytes: 256,
        };
        if statistics.resident_bytes > limits.maximum_resident_bytes {
            return Err(limit("paged sparse empty overlay exceeds resident limit"));
        }
        let reservation = memory.reserve(statistics.resident_bytes as usize)?;
        let published_watermark = base.base_watermark().0;
        Ok(Self {
            base,
            limits,
            memory,
            overlay: RwLock::new(Arc::new(OverlayOwner {
                data: SparseDeltaOverlay {
                    watermark: statistics.watermark,
                    tenants: BTreeMap::new(),
                    statistics,
                },
                _memory: reservation,
            })),
            published_watermark: AtomicU64::new(published_watermark),
        })
    }

    pub fn watermark(&self) -> Result<CommitSeq> {
        self.overlay
            .read()
            .map(|overlay| overlay.data.watermark)
            .map_err(|_| lock_error())
    }

    pub fn published_watermark(&self) -> CommitSeq {
        CommitSeq(self.published_watermark.load(Ordering::Acquire))
    }

    pub fn base_watermark(&self) -> CommitSeq {
        self.base.base_watermark()
    }

    pub fn identity(&self) -> &cognivium_index_api::sparse::SparseModelIdentity {
        self.base.identity()
    }

    pub fn statistics(&self) -> Result<SparseOverlayStatistics> {
        self.overlay
            .read()
            .map(|overlay| overlay.data.statistics)
            .map_err(|_| lock_error())
    }

    pub fn memory_usage(&self) -> MemoryUsage {
        self.memory.usage()
    }

    pub fn resident_memory_bytes(&self) -> Result<u64> {
        self.base
            .resident_memory_bytes()?
            .checked_add(self.memory.usage().used as u64)
            .ok_or_else(|| limit("paged sparse resident memory overflows"))
    }

    pub(crate) fn semantic_scrub(
        &self,
        budget: &mut ResourceBudget,
    ) -> Result<SparseSemanticScrubReport> {
        self.base.semantic_scrub(budget)
    }

    pub fn apply_memory_estimate(
        &self,
        mutations: &[SparseMutation],
    ) -> Result<IndexMemoryEstimate> {
        let base = self.base.resident_memory_bytes()?;
        let live = self
            .overlay
            .read()
            .map(|overlay| overlay.data.statistics.resident_bytes)
            .map_err(|_| lock_error())?;
        let existing = self.memory.usage().used as u64;
        let staged = staged_memory_upper_bound(live, mutations, self.base.identity(), self.limits)?;
        let retained = base
            .checked_add(existing)
            .and_then(|value| value.checked_add(staged))
            .ok_or_else(|| limit("paged sparse apply memory estimate overflows"))?;
        Ok(IndexMemoryEstimate::retained(retained))
    }

    /// Applies exactly one contiguous commit. All mutations and base witness
    /// reads complete against a staged clone before one live Arc replacement.
    pub fn apply_batch(
        &self,
        commit_seq: CommitSeq,
        mutations: &[SparseMutation],
        budget: &mut ResourceBudget,
    ) -> Result<()> {
        budget.check_deadline()?;
        let observed = self
            .overlay
            .read()
            .map(|overlay| Arc::clone(&overlay))
            .map_err(|_| lock_error())?;
        let expected = observed
            .data
            .watermark
            .0
            .checked_add(1)
            .map(CommitSeq)
            .ok_or_else(|| contract("paged sparse delta watermark overflows"))?;
        if commit_seq != expected {
            return Err(contract(
                "paged sparse delta commit must be the next contiguous sequence",
            ));
        }
        let staged_upper_bound = staged_memory_upper_bound(
            observed.data.statistics.resident_bytes,
            mutations,
            self.base.identity(),
            self.limits,
        )?;
        let mut reservation = self
            .memory
            .reserve(usize::try_from(staged_upper_bound).map_err(|_| {
                limit("paged sparse staged memory does not fit this architecture")
            })?)?;
        let mut staged = observed.data.clone();
        let mut touched = BTreeSet::new();
        let mut read_budget =
            PagedSparseReadBudget::new(budget, self.limits.maximum_apply_io_bytes)?;
        for mutation in mutations {
            read_budget.check_deadline()?;
            let (key, replacement) = match mutation {
                SparseMutation::Upsert { key, embedding } => (
                    key,
                    Some(StoredDocument {
                        source_commit: commit_seq,
                        entries: embedding.entries.clone(),
                    }),
                ),
                SparseMutation::Delete { key } => (key, None),
                SparseMutation::Noop => continue,
            };
            if !touched.insert(key.clone()) {
                return Err(contract("paged sparse delta batch has a duplicate key"));
            }
            let tenant = staged.tenants.entry(key.tenant.clone()).or_default();
            if let Some(change) = tenant.changes.get_mut(&key.resource_id) {
                change.current = replacement;
                continue;
            }
            let base = self
                .base
                .document_directory()
                .lookup(key, &mut read_budget)?
                .map(|entry| BaseWitness {
                    source_commit: entry.source_commit,
                    entry_count: entry.sparse_entry_count,
                    digest: entry.sparse_digest,
                });
            tenant.changes.insert(
                key.resource_id.clone(),
                DocumentChange {
                    base,
                    current: replacement,
                },
            );
        }
        rebuild_overlay(&mut staged, self.base.as_ref(), self.limits)?;
        staged.watermark = commit_seq;
        staged.statistics.watermark = commit_seq;
        let actual_bytes = usize::try_from(staged.statistics.resident_bytes)
            .map_err(|_| limit("paged sparse resident memory does not fit this architecture"))?;
        if actual_bytes > reservation.bytes() {
            return Err(limit(
                "paged sparse staged memory estimate was not conservative",
            ));
        }
        reservation.shrink(reservation.bytes() - actual_bytes)?;
        let mut live = self.overlay.write().map_err(|_| lock_error())?;
        if !Arc::ptr_eq(&live, &observed) {
            return Err(StableError {
                code: "SPARSE_DELTA_CONFLICT".into(),
                message: "paged sparse overlay changed during staged apply".into(),
                retryable: true,
            });
        }
        *live = Arc::new(OverlayOwner {
            data: staged,
            _memory: reservation,
        });
        self.published_watermark
            .store(commit_seq.0, Ordering::Release);
        Ok(())
    }

    pub fn verify(&self) -> Result<()> {
        self.identity().validate()?;
        let overlay = self.overlay.read().map_err(|_| lock_error())?;
        let statistics = overlay.data.statistics;
        if statistics.watermark != overlay.data.watermark
            || statistics.watermark != self.published_watermark()
            || statistics.watermark < self.base.base_watermark()
            || statistics.effective_documents > self.limits.maximum_documents
            || statistics.effective_entries > self.limits.maximum_total_entries
            || statistics.changed_documents > self.limits.maximum_changed_documents
            || statistics.overlay_postings > self.limits.maximum_overlay_postings
            || statistics.resident_bytes > self.limits.maximum_resident_bytes
        {
            return Err(corrupt("paged sparse live index invariants are invalid"));
        }
        Ok(())
    }

    pub(crate) fn base(&self) -> &PagedSparseBase {
        &self.base
    }

    pub(crate) fn prepare_terms(
        &self,
        query: &cognivium_index_api::sparse::SparseIndexQuery,
        budget: &mut ResourceBudget,
    ) -> Result<crate::query::prepared::Table> {
        let overlay = self
            .overlay
            .read()
            .map(|overlay| Arc::clone(&overlay))
            .map_err(|_| lock_error())?;
        if query.snapshot != overlay.data.watermark {
            return Err(StableError::new(
                "SPARSE_SNAPSHOT_UNAVAILABLE",
                "sparse preparation snapshot changed",
            ));
        }
        match overlay.data.tenants.get(&query.tenant) {
            Some(data) => self
                .base
                .prepare_terms(query, &data.changed, &data.postings, budget),
            None => self
                .base
                .prepare_terms(query, &BTreeSet::new(), &BTreeMap::new(), budget),
        }
    }

    pub fn search(
        &self,
        tenant: &TenantId,
        query: &SparseEmbedding,
        limit: usize,
        snapshot: CommitSeq,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<SparseSearchHit>> {
        self.search_with_eligibility(tenant, query, limit, snapshot, None, budget)
    }

    pub(crate) fn search_with_eligibility(
        &self,
        tenant: &TenantId,
        query: &SparseEmbedding,
        limit: usize,
        snapshot: CommitSeq,
        eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<SparseSearchHit>> {
        let overlay = self
            .overlay
            .read()
            .map(|overlay| Arc::clone(&overlay))
            .map_err(|_| lock_error())?;
        let empty_changed = BTreeSet::new();
        let empty_postings = BTreeMap::new();
        let (changed, postings) = overlay
            .data
            .tenants
            .get(tenant)
            .map_or((&empty_changed, &empty_postings), |tenant| {
                (&tenant.changed, &tenant.postings)
            });
        self.base.search_merged(
            tenant,
            query,
            limit,
            snapshot,
            overlay.data.watermark,
            changed,
            postings,
            eligibility,
            budget,
        )
    }
}

fn rebuild_overlay(
    overlay: &mut SparseDeltaOverlay,
    base: &PagedSparseBase,
    limits: SparseDeltaLimits,
) -> Result<()> {
    let mut effective_documents = base.document_count();
    let mut effective_entries = base.document_directory().total_sparse_entries();
    let mut changed_documents = 0_u64;
    let mut overlay_postings = 0_u64;
    for tenant in overlay.tenants.values_mut() {
        tenant.changed.clear();
        tenant.postings.clear();
        for (resource_id, change) in &tenant.changes {
            changed_documents = changed_documents
                .checked_add(1)
                .ok_or_else(|| limit("paged sparse changed document count overflows"))?;
            tenant.changed.insert(resource_id.clone());
            if let Some(witness) = &change.base {
                if witness.source_commit > base.base_watermark() {
                    return Err(corrupt("paged sparse base witness is newer than its base"));
                }
                effective_documents = effective_documents
                    .checked_sub(1)
                    .ok_or_else(|| corrupt("paged sparse base document count underflows"))?;
                effective_entries = effective_entries
                    .checked_sub(u64::from(witness.entry_count))
                    .ok_or_else(|| corrupt("paged sparse base entry count underflows"))?;
            }
            let Some(current) = &change.current else {
                continue;
            };
            effective_documents = effective_documents
                .checked_add(1)
                .ok_or_else(|| limit("paged sparse effective document count overflows"))?;
            effective_entries = effective_entries
                .checked_add(current.entries.len() as u64)
                .ok_or_else(|| limit("paged sparse effective entry count overflows"))?;
            overlay_postings = overlay_postings
                .checked_add(current.entries.len() as u64)
                .ok_or_else(|| limit("paged sparse overlay posting count overflows"))?;
            for entry in &current.entries {
                tenant
                    .postings
                    .entry(entry.term_id)
                    .or_default()
                    .push(PagedWeightedPosting {
                        resource_id: resource_id.clone(),
                        source_commit: current.source_commit,
                        weight: entry.weight,
                    });
            }
        }
        for postings in tenant.postings.values_mut() {
            postings.sort_by(|left, right| left.resource_id.cmp(&right.resource_id));
        }
    }
    let resident_bytes = overlay_memory_bytes(overlay)?;
    if effective_documents > limits.maximum_documents
        || effective_entries > limits.maximum_total_entries
        || changed_documents > limits.maximum_changed_documents
        || overlay_postings > limits.maximum_overlay_postings
        || resident_bytes > limits.maximum_resident_bytes
    {
        return Err(StableError::new(
            "SPARSE_DELTA_CAPACITY",
            "paged sparse delta overlay requires a shadow rebuild",
        ));
    }
    overlay.statistics = SparseOverlayStatistics {
        watermark: overlay.watermark,
        effective_documents,
        effective_entries,
        changed_documents,
        overlay_postings,
        resident_bytes,
    };
    Ok(())
}

fn overlay_memory_bytes(overlay: &SparseDeltaOverlay) -> Result<u64> {
    let mut bytes = 256_u64;
    for (tenant_id, tenant) in &overlay.tenants {
        bytes = add(bytes, 192 + tenant_id.as_str().len() as u64)?;
        for (resource_id, change) in &tenant.changes {
            bytes = add(bytes, 256 + resource_id.as_str().len() as u64)?;
            if let Some(witness) = &change.base {
                bytes = add(
                    bytes,
                    40 + witness.digest.algorithm.len() as u64 + witness.digest.value.len() as u64,
                )?;
            }
            if let Some(current) = &change.current {
                bytes = add(bytes, (current.entries.capacity() as u64).saturating_mul(8))?;
            }
        }
        for postings in tenant.postings.values() {
            bytes = add(bytes, 128)?;
            for posting in postings {
                bytes = add(bytes, 96 + posting.resource_id.as_str().len() as u64)?;
            }
        }
        for resource_id in &tenant.changed {
            bytes = add(bytes, 96 + resource_id.as_str().len() as u64)?;
        }
    }
    Ok(bytes)
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("paged sparse overlay memory estimate overflows"))
}

fn staged_memory_upper_bound(
    current: u64,
    mutations: &[SparseMutation],
    identity: &cognivium_index_api::sparse::SparseModelIdentity,
    limits: SparseDeltaLimits,
) -> Result<u64> {
    let mut bytes = current;
    for mutation in mutations {
        let (key, entries) = match mutation {
            SparseMutation::Upsert { key, embedding } => {
                validate_embedding(embedding, identity, limits.maximum_entries_per_document)?;
                (key, embedding.entries.len() as u64)
            }
            SparseMutation::Delete { key } => (key, 0),
            SparseMutation::Noop => continue,
        };
        let identifier_bytes = (key.tenant.as_str().len() as u64)
            .checked_add(key.resource_id.as_str().len() as u64)
            .ok_or_else(|| limit("paged sparse staged identifier memory overflows"))?;
        let posting_bytes = entries
            .checked_mul(256_u64.saturating_add(key.resource_id.as_str().len() as u64))
            .ok_or_else(|| limit("paged sparse staged posting memory overflows"))?;
        bytes = bytes
            .checked_add(1_024)
            .and_then(|value| value.checked_add(identifier_bytes.saturating_mul(4)))
            .and_then(|value| value.checked_add(posting_bytes))
            .ok_or_else(|| limit("paged sparse staged memory estimate overflows"))?;
    }
    if bytes > limits.maximum_resident_bytes {
        return Err(StableError::new(
            "SPARSE_DELTA_CAPACITY",
            "paged sparse staged overlay requires a shadow rebuild",
        ));
    }
    Ok(bytes)
}

fn validate_embedding(
    embedding: &SparseEmbedding,
    identity: &cognivium_index_api::sparse::SparseModelIdentity,
    maximum_non_zero: u32,
) -> Result<()> {
    if &embedding.identity != identity
        || embedding.entries.len() > maximum_non_zero as usize
        || embedding.usage.output_non_zero as usize != embedding.entries.len()
    {
        return Err(contract(
            "paged sparse delta embedding identity or shape is invalid",
        ));
    }
    let mut previous = None;
    for entry in &embedding.entries {
        if entry.term_id >= identity.vocabulary_size
            || !entry.weight.is_finite()
            || entry.weight <= 0.0
            || previous.is_some_and(|term_id| term_id >= entry.term_id)
        {
            return Err(contract("paged sparse delta entries are not canonical"));
        }
        previous = Some(entry.term_id);
    }
    Ok(())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_CORRUPT", message)
}
fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_LIMIT", message)
}
fn contract(message: impl Into<String>) -> StableError {
    StableError::new("SPARSE_CONTRACT", message)
}
fn lock_error() -> StableError {
    StableError::new("LOCK_POISONED", "paged sparse overlay lock poisoned")
}
