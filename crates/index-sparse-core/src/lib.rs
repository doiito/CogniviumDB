#![forbid(unsafe_code)]

//! Deterministic resident oracle for learned-sparse weighted postings.
//!
//! This crate deliberately owns neither tokenization nor model inference. It
//! indexes validated vocabulary ordinals emitted by a `SparseEmbeddingProducer`
//! and provides the semantic oracle for later paged implementations.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

use cognivium_common::{ResourceBudget, Result, StableError};
pub use cognivium_index_api::sparse::{SparseDocument, SparseDocumentKey, SparseMutation};
use cognivium_index_api::sparse::{SparseEmbedding, SparseEntry, SparseModelIdentity};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SparseIndexLimits {
    pub maximum_documents: u32,
    pub maximum_entries_per_document: u32,
    pub maximum_total_entries: u64,
    pub maximum_query_non_zero: u32,
    pub maximum_result_limit: u32,
}

impl SparseIndexLimits {
    pub fn validate(self, vocabulary_size: u32) -> Result<Self> {
        if self.maximum_documents == 0
            || self.maximum_entries_per_document == 0
            || self.maximum_total_entries == 0
            || self.maximum_query_non_zero == 0
            || self.maximum_result_limit == 0
            || self.maximum_entries_per_document > vocabulary_size
            || self.maximum_query_non_zero > vocabulary_size
        {
            return Err(contract("learned-sparse index limits are invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct WeightedPosting {
    pub resource_id: ResourceId,
    pub source_commit: CommitSeq,
    pub weight: f32,
}

#[derive(Debug, Clone)]
pub struct WeightedPostingTable {
    identity: SparseModelIdentity,
    base_seq: CommitSeq,
    documents: BTreeMap<SparseDocumentKey, StoredDocument>,
    postings: BTreeMap<PostingKey, Vec<WeightedPosting>>,
    total_entries: u64,
}

#[derive(Debug, Clone, PartialEq)]
struct StoredDocument {
    source_commit: CommitSeq,
    entries: Vec<SparseEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct PostingKey {
    tenant: TenantId,
    term_id: u32,
}

impl WeightedPostingTable {
    pub fn build(
        identity: SparseModelIdentity,
        base_seq: CommitSeq,
        limits: SparseIndexLimits,
        documents: impl IntoIterator<Item = SparseDocument>,
    ) -> Result<Self> {
        identity.validate()?;
        let limits = limits.validate(identity.vocabulary_size)?;
        let mut stored = BTreeMap::new();
        let mut total_entries = 0_u64;
        for document in documents {
            if document.source_commit > base_seq {
                return Err(contract("base document is newer than the base watermark"));
            }
            validate_embedding(
                &document.embedding,
                &identity,
                limits.maximum_entries_per_document,
            )?;
            total_entries = total_entries
                .checked_add(document.embedding.entries.len() as u64)
                .ok_or_else(|| contract("learned-sparse entry count overflow"))?;
            if stored
                .insert(
                    document.key,
                    StoredDocument {
                        source_commit: document.source_commit,
                        entries: document.embedding.entries,
                    },
                )
                .is_some()
            {
                return Err(contract("base contains a duplicate document key"));
            }
            enforce_shape(stored.len(), total_entries, limits)?;
        }
        let postings = build_postings(&stored)?;
        Ok(Self {
            identity,
            base_seq,
            documents: stored,
            postings,
            total_entries,
        })
    }

    pub fn identity(&self) -> &SparseModelIdentity {
        &self.identity
    }

    pub const fn base_seq(&self) -> CommitSeq {
        self.base_seq
    }

    pub fn document_count(&self) -> usize {
        self.documents.len()
    }

    pub const fn total_entries(&self) -> u64 {
        self.total_entries
    }
}

#[derive(Debug, Clone, Default)]
struct Overlay {
    watermark: CommitSeq,
    changes: BTreeMap<TenantId, BTreeMap<ResourceId, Option<StoredDocument>>>,
    postings: BTreeMap<PostingKey, Vec<WeightedPosting>>,
}

#[derive(Debug)]
pub struct ResidentSparseIndex {
    base: Arc<WeightedPostingTable>,
    limits: SparseIndexLimits,
    overlay: RwLock<Overlay>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SparseSearchHit {
    pub resource_id: ResourceId,
    pub score: f32,
    pub source_commit: CommitSeq,
}

impl ResidentSparseIndex {
    pub fn open(base: Arc<WeightedPostingTable>, limits: SparseIndexLimits) -> Result<Self> {
        let limits = limits.validate(base.identity.vocabulary_size)?;
        enforce_shape(base.documents.len(), base.total_entries, limits)?;
        Ok(Self {
            overlay: RwLock::new(Overlay {
                watermark: base.base_seq,
                ..Overlay::default()
            }),
            base,
            limits,
        })
    }

    pub fn identity(&self) -> &SparseModelIdentity {
        &self.base.identity
    }

    pub fn watermark(&self) -> Result<CommitSeq> {
        self.overlay
            .read()
            .map(|overlay| overlay.watermark)
            .map_err(|_| lock_error())
    }

    /// Applies one commit atomically. A failed validation leaves the live
    /// overlay and watermark unchanged.
    pub fn apply_batch(&self, commit_seq: CommitSeq, mutations: &[SparseMutation]) -> Result<()> {
        let mut live = self.overlay.write().map_err(|_| lock_error())?;
        let expected = live
            .watermark
            .0
            .checked_add(1)
            .map(CommitSeq)
            .ok_or_else(|| contract("learned-sparse watermark overflows"))?;
        if commit_seq != expected {
            return Err(contract(
                "delta commit must be the next contiguous sequence",
            ));
        }
        let mut staged = live.clone();
        let mut touched = BTreeSet::new();
        for mutation in mutations {
            match mutation {
                SparseMutation::Upsert { key, embedding } => {
                    if !touched.insert(key.clone()) {
                        return Err(contract("delta batch contains a duplicate document key"));
                    }
                    validate_embedding(
                        embedding,
                        &self.base.identity,
                        self.limits.maximum_entries_per_document,
                    )?;
                    staged
                        .changes
                        .entry(key.tenant.clone())
                        .or_default()
                        .insert(
                            key.resource_id.clone(),
                            Some(StoredDocument {
                                source_commit: commit_seq,
                                entries: embedding.entries.clone(),
                            }),
                        );
                }
                SparseMutation::Delete { key } => {
                    if !touched.insert(key.clone()) {
                        return Err(contract("delta batch contains a duplicate document key"));
                    }
                    staged
                        .changes
                        .entry(key.tenant.clone())
                        .or_default()
                        .insert(key.resource_id.clone(), None);
                }
                SparseMutation::Noop => {}
            }
        }
        let (document_count, total_entries) = effective_shape(&self.base, &staged)?;
        enforce_shape(document_count, total_entries, self.limits)?;
        staged.postings = build_overlay_postings(&staged.changes)?;
        staged.watermark = commit_seq;
        *live = staged;
        Ok(())
    }

    pub fn search(
        &self,
        tenant: &TenantId,
        query: &SparseEmbedding,
        limit: usize,
        snapshot: CommitSeq,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<SparseSearchHit>> {
        if limit == 0 || limit > self.limits.maximum_result_limit as usize {
            return Err(contract("learned-sparse result limit is invalid"));
        }
        validate_embedding(
            query,
            &self.base.identity,
            self.limits.maximum_query_non_zero,
        )?;
        budget.check_deadline()?;
        let overlay = self.overlay.read().map_err(|_| lock_error())?;
        if snapshot != overlay.watermark {
            return Err(StableError::new(
                "SPARSE_SNAPSHOT_UNAVAILABLE",
                "resident learned-sparse index serves only its current watermark",
            ));
        }

        let mut unique = BTreeSet::new();
        let candidate_allowance = budget.remaining_candidates();
        visit_matching_postings(
            &self.base,
            &overlay,
            tenant,
            query,
            |posting| {
                unique.insert(posting.resource_id.clone());
                if unique.len() > candidate_allowance {
                    return Err(StableError::new(
                        "BUDGET_EXCEEDED",
                        "candidate budget exceeded",
                    ));
                }
                Ok(())
            },
            budget,
        )?;
        budget.consume_candidates(unique.len())?;

        let mut scores = BTreeMap::<ResourceId, (f64, CommitSeq)>::new();
        for query_entry in &query.entries {
            budget.check_deadline()?;
            let posting_key = PostingKey {
                tenant: tenant.clone(),
                term_id: query_entry.term_id,
            };
            if let Some(postings) = self.base.postings.get(&posting_key) {
                for posting in postings {
                    if !overlay_document_changed(&overlay, tenant, &posting.resource_id) {
                        add_score(&mut scores, posting, query_entry.weight)?;
                    }
                }
            }
            if let Some(postings) = overlay.postings.get(&posting_key) {
                for posting in postings {
                    add_score(&mut scores, posting, query_entry.weight)?;
                }
            }
        }
        let mut hits = scores
            .into_iter()
            .map(|(resource_id, (score, source_commit))| {
                let score = score as f32;
                if !score.is_finite() || score <= 0.0 {
                    return Err(contract("learned-sparse score is outside finite f32 range"));
                }
                Ok(SparseSearchHit {
                    resource_id,
                    score,
                    source_commit,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        hits.sort_by(|left, right| {
            right
                .score
                .total_cmp(&left.score)
                .then_with(|| left.resource_id.cmp(&right.resource_id))
        });
        hits.truncate(limit);
        Ok(hits)
    }
}

fn visit_matching_postings(
    base: &WeightedPostingTable,
    overlay: &Overlay,
    tenant: &TenantId,
    query: &SparseEmbedding,
    mut visitor: impl FnMut(&WeightedPosting) -> Result<()>,
    budget: &ResourceBudget,
) -> Result<()> {
    for query_entry in &query.entries {
        budget.check_deadline()?;
        let posting_key = PostingKey {
            tenant: tenant.clone(),
            term_id: query_entry.term_id,
        };
        if let Some(postings) = base.postings.get(&posting_key) {
            for posting in postings {
                if !overlay_document_changed(overlay, tenant, &posting.resource_id) {
                    visitor(posting)?;
                }
            }
        }
        if let Some(postings) = overlay.postings.get(&posting_key) {
            for posting in postings {
                visitor(posting)?;
            }
        }
    }
    Ok(())
}

fn add_score(
    scores: &mut BTreeMap<ResourceId, (f64, CommitSeq)>,
    posting: &WeightedPosting,
    query_weight: f32,
) -> Result<()> {
    let contribution = f64::from(posting.weight) * f64::from(query_weight);
    let entry = scores
        .entry(posting.resource_id.clone())
        .or_insert((0.0, posting.source_commit));
    entry.0 += contribution;
    if !entry.0.is_finite() {
        return Err(contract("learned-sparse score accumulation overflow"));
    }
    Ok(())
}

fn validate_embedding(
    embedding: &SparseEmbedding,
    identity: &SparseModelIdentity,
    maximum_non_zero: u32,
) -> Result<()> {
    identity.validate()?;
    if &embedding.identity != identity
        || embedding.entries.len() > maximum_non_zero as usize
        || embedding.usage.output_non_zero as usize != embedding.entries.len()
    {
        return Err(contract(
            "learned-sparse embedding identity or shape is invalid",
        ));
    }
    let mut previous = None;
    for entry in &embedding.entries {
        if entry.term_id >= identity.vocabulary_size
            || !entry.weight.is_finite()
            || entry.weight <= 0.0
            || previous.is_some_and(|value| entry.term_id <= value)
        {
            return Err(contract(
                "learned-sparse entries must be increasing, in range and finite positive",
            ));
        }
        previous = Some(entry.term_id);
    }
    Ok(())
}

fn build_postings(
    documents: &BTreeMap<SparseDocumentKey, StoredDocument>,
) -> Result<BTreeMap<PostingKey, Vec<WeightedPosting>>> {
    let mut changes = BTreeMap::<TenantId, BTreeMap<ResourceId, Option<StoredDocument>>>::new();
    for (key, document) in documents {
        changes
            .entry(key.tenant.clone())
            .or_default()
            .insert(key.resource_id.clone(), Some(document.clone()));
    }
    build_overlay_postings(&changes)
}

fn build_overlay_postings(
    changes: &BTreeMap<TenantId, BTreeMap<ResourceId, Option<StoredDocument>>>,
) -> Result<BTreeMap<PostingKey, Vec<WeightedPosting>>> {
    let mut postings = BTreeMap::<PostingKey, Vec<WeightedPosting>>::new();
    for (tenant, documents) in changes {
        for (resource_id, document) in documents {
            let Some(document) = document else { continue };
            for entry in &document.entries {
                postings
                    .entry(PostingKey {
                        tenant: tenant.clone(),
                        term_id: entry.term_id,
                    })
                    .or_default()
                    .push(WeightedPosting {
                        resource_id: resource_id.clone(),
                        source_commit: document.source_commit,
                        weight: entry.weight,
                    });
            }
        }
    }
    for values in postings.values_mut() {
        values.sort_by(|left, right| left.resource_id.cmp(&right.resource_id));
        if values
            .windows(2)
            .any(|pair| pair[0].resource_id == pair[1].resource_id)
        {
            return Err(contract("posting list contains a duplicate document"));
        }
    }
    Ok(postings)
}

fn effective_shape(base: &WeightedPostingTable, overlay: &Overlay) -> Result<(usize, u64)> {
    let mut count = base.documents.len();
    let mut entries = base.total_entries;
    for (tenant, changes) in &overlay.changes {
        for (resource_id, replacement) in changes {
            let key = SparseDocumentKey {
                tenant: tenant.clone(),
                resource_id: resource_id.clone(),
            };
            if let Some(original) = base.documents.get(&key) {
                count = count
                    .checked_sub(1)
                    .ok_or_else(|| contract("learned-sparse document count underflow"))?;
                entries = entries
                    .checked_sub(original.entries.len() as u64)
                    .ok_or_else(|| contract("learned-sparse entry count underflow"))?;
            }
            if let Some(replacement) = replacement {
                count = count
                    .checked_add(1)
                    .ok_or_else(|| contract("learned-sparse document count overflow"))?;
                entries = entries
                    .checked_add(replacement.entries.len() as u64)
                    .ok_or_else(|| contract("learned-sparse entry count overflow"))?;
            }
        }
    }
    Ok((count, entries))
}

fn overlay_document_changed(
    overlay: &Overlay,
    tenant: &TenantId,
    resource_id: &ResourceId,
) -> bool {
    overlay
        .changes
        .get(tenant)
        .is_some_and(|documents| documents.contains_key(resource_id))
}

fn enforce_shape(count: usize, entries: u64, limits: SparseIndexLimits) -> Result<()> {
    if count > limits.maximum_documents as usize || entries > limits.maximum_total_entries {
        return Err(contract(
            "learned-sparse index shape exceeds configured limits",
        ));
    }
    Ok(())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("SPARSE_INDEX_CONTRACT", message)
}

fn lock_error() -> StableError {
    StableError::new("LOCK_POISONED", "learned-sparse overlay lock poisoned")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::{Deadline, Digest};
    use cognivium_index_api::{
        FormatVersion,
        sparse::{SparseInferenceUsage, SparseOutputTransform},
    };
    use cognivium_types::ProviderId;

    use super::*;

    fn identity(provider: &str) -> SparseModelIdentity {
        SparseModelIdentity {
            provider_id: ProviderId::parse(provider).unwrap(),
            format: FormatVersion { major: 1, minor: 0 },
            revision: "fixture-v1".into(),
            model_digest: Digest::blake3(b"model"),
            tokenizer_digest: Digest::blake3(b"tokenizer"),
            vocabulary_digest: Digest::blake3(b"vocabulary"),
            pipeline_digest: Digest::blake3(b"fixture-pipeline"),
            vocabulary_size: 16,
            output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
        }
    }

    fn limits() -> SparseIndexLimits {
        SparseIndexLimits {
            maximum_documents: 16,
            maximum_entries_per_document: 8,
            maximum_total_entries: 64,
            maximum_query_non_zero: 8,
            maximum_result_limit: 16,
        }
    }

    fn key(tenant: &str, id: &str) -> SparseDocumentKey {
        SparseDocumentKey {
            tenant: TenantId::parse(tenant).unwrap(),
            resource_id: ResourceId::parse(id).unwrap(),
        }
    }

    fn embedding(identity: &SparseModelIdentity, entries: &[(u32, f32)]) -> SparseEmbedding {
        SparseEmbedding {
            identity: identity.clone(),
            entries: entries
                .iter()
                .map(|&(term_id, weight)| SparseEntry { term_id, weight })
                .collect(),
            usage: SparseInferenceUsage {
                output_non_zero: entries.len() as u32,
                ..SparseInferenceUsage::default()
            },
        }
    }

    fn document(
        identity: &SparseModelIdentity,
        tenant: &str,
        id: &str,
        entries: &[(u32, f32)],
    ) -> SparseDocument {
        SparseDocument {
            key: key(tenant, id),
            source_commit: CommitSeq(1),
            embedding: embedding(identity, entries),
        }
    }

    fn budget(candidates: usize) -> ResourceBudget {
        ResourceBudget::new(candidates, 0, Deadline::after(Duration::from_secs(2)))
    }

    #[test]
    fn resident_matches_dot_product_oracle_and_ties_by_id() {
        let model = identity("fixture.sparse");
        let base = WeightedPostingTable::build(
            model.clone(),
            CommitSeq(1),
            limits(),
            [
                document(&model, "a", "doc-b", &[(1, 2.0), (3, 1.0)]),
                document(&model, "a", "doc-a", &[(1, 2.0), (4, 9.0)]),
                document(&model, "a", "doc-c", &[(1, 2.0)]),
                document(&model, "b", "hidden", &[(1, 100.0)]),
            ],
        )
        .unwrap();
        assert_eq!(base.document_count(), 4);
        assert_eq!(base.total_entries(), 6);
        let index = ResidentSparseIndex::open(Arc::new(base), limits()).unwrap();
        let query = embedding(&model, &[(1, 0.5), (3, 4.0)]);
        let mut request_budget = budget(3);
        let hits = index
            .search(
                &TenantId::parse("a").unwrap(),
                &query,
                10,
                CommitSeq(1),
                &mut request_budget,
            )
            .unwrap();
        assert_eq!(
            hits.iter()
                .map(|hit| hit.resource_id.as_str())
                .collect::<Vec<_>>(),
            ["doc-b", "doc-a", "doc-c"]
        );
        assert_eq!(hits[0].score.to_bits(), 5.0_f32.to_bits());
        assert_eq!(hits[1].score.to_bits(), 1.0_f32.to_bits());
        assert_eq!(hits[2].score.to_bits(), 1.0_f32.to_bits());
        assert_eq!(request_budget.remaining_candidates(), 0);
    }

    #[test]
    fn update_delete_and_noop_advance_an_atomic_overlay() {
        let model = identity("fixture.sparse");
        let base = WeightedPostingTable::build(
            model.clone(),
            CommitSeq(1),
            limits(),
            [
                document(&model, "a", "old", &[(1, 1.0)]),
                document(&model, "a", "delete", &[(1, 8.0)]),
            ],
        )
        .unwrap();
        let index = ResidentSparseIndex::open(Arc::new(base), limits()).unwrap();
        index
            .apply_batch(
                CommitSeq(2),
                &[
                    SparseMutation::upsert(key("a", "old"), embedding(&model, &[(1, 3.0)])),
                    SparseMutation::delete(key("a", "delete")),
                    SparseMutation::upsert(key("a", "new"), embedding(&model, &[(1, 2.0)])),
                ],
            )
            .unwrap();
        index
            .apply_batch(CommitSeq(3), &[SparseMutation::noop()])
            .unwrap();
        assert_eq!(index.watermark().unwrap(), CommitSeq(3));
        let mut request_budget = budget(2);
        let hits = index
            .search(
                &TenantId::parse("a").unwrap(),
                &embedding(&model, &[(1, 1.0)]),
                10,
                CommitSeq(3),
                &mut request_budget,
            )
            .unwrap();
        assert_eq!(
            hits.iter()
                .map(|hit| hit.resource_id.as_str())
                .collect::<Vec<_>>(),
            ["old", "new"]
        );
        assert_eq!(hits[0].source_commit, CommitSeq(2));
    }

    #[test]
    fn invalid_batch_is_rolled_back_and_model_identity_is_exact() {
        let model = identity("fixture.sparse");
        let base = WeightedPostingTable::build(
            model.clone(),
            CommitSeq(1),
            limits(),
            [document(&model, "a", "base", &[(1, 1.0)])],
        )
        .unwrap();
        let index = ResidentSparseIndex::open(Arc::new(base), limits()).unwrap();
        let wrong = identity("fixture.other");
        let error = index
            .apply_batch(
                CommitSeq(2),
                &[
                    SparseMutation::upsert(
                        key("a", "would-have-been-written"),
                        embedding(&model, &[(2, 2.0)]),
                    ),
                    SparseMutation::upsert(key("a", "bad"), embedding(&wrong, &[(2, 2.0)])),
                ],
            )
            .unwrap_err();
        assert_eq!(error.code, "SPARSE_INDEX_CONTRACT");
        assert_eq!(index.watermark().unwrap(), CommitSeq(1));
        let mut request_budget = budget(1);
        let hits = index
            .search(
                &TenantId::parse("a").unwrap(),
                &embedding(&model, &[(1, 1.0)]),
                10,
                CommitSeq(1),
                &mut request_budget,
            )
            .unwrap();
        assert_eq!(hits.len(), 1);
    }

    #[test]
    fn pipeline_only_drift_rejects_query_and_batch_without_mutation() {
        let model = identity("fixture.sparse");
        let base = WeightedPostingTable::build(
            model.clone(),
            CommitSeq(1),
            limits(),
            [document(&model, "a", "base", &[(1, 1.0)])],
        )
        .unwrap();
        let index = ResidentSparseIndex::open(Arc::new(base), limits()).unwrap();
        let query = embedding(&model, &[(1, 1.0)]);
        let tenant = TenantId::parse("a").unwrap();
        let before = index
            .search(&tenant, &query, 10, CommitSeq(1), &mut budget(10))
            .unwrap();
        let mut changed = query.clone();
        changed.identity.pipeline_digest = Digest::blake3(b"different-pipeline");
        assert_eq!(
            index
                .search(&tenant, &changed, 10, CommitSeq(1), &mut budget(10))
                .unwrap_err()
                .code,
            "SPARSE_INDEX_CONTRACT"
        );
        assert_eq!(
            index
                .apply_batch(
                    CommitSeq(2),
                    &[
                        SparseMutation::delete(key("a", "base")),
                        SparseMutation::upsert(key("a", "changed"), changed),
                    ]
                )
                .unwrap_err()
                .code,
            "SPARSE_INDEX_CONTRACT"
        );
        assert_eq!(index.watermark().unwrap(), CommitSeq(1));
        assert_eq!(
            index
                .search(&tenant, &query, 10, CommitSeq(1), &mut budget(10))
                .unwrap(),
            before
        );
    }

    #[test]
    fn budget_snapshot_and_duplicate_mutations_fail_closed() {
        let model = identity("fixture.sparse");
        let base = WeightedPostingTable::build(
            model.clone(),
            CommitSeq(1),
            limits(),
            [
                document(&model, "a", "one", &[(1, 1.0)]),
                document(&model, "a", "two", &[(1, 1.0)]),
            ],
        )
        .unwrap();
        let index = ResidentSparseIndex::open(Arc::new(base), limits()).unwrap();
        let mut too_small = budget(1);
        assert_eq!(
            index
                .search(
                    &TenantId::parse("a").unwrap(),
                    &embedding(&model, &[(1, 1.0)]),
                    10,
                    CommitSeq(1),
                    &mut too_small,
                )
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
        let mut enough = budget(2);
        assert_eq!(
            index
                .search(
                    &TenantId::parse("a").unwrap(),
                    &embedding(&model, &[(1, 1.0)]),
                    10,
                    CommitSeq(0),
                    &mut enough,
                )
                .unwrap_err()
                .code,
            "SPARSE_SNAPSHOT_UNAVAILABLE"
        );
        let duplicate = SparseMutation::delete(key("a", "one"));
        assert!(
            index
                .apply_batch(CommitSeq(2), &[duplicate.clone(), duplicate])
                .is_err()
        );
        assert_eq!(index.watermark().unwrap(), CommitSeq(1));
        assert!(
            index
                .apply_batch(CommitSeq(3), &[SparseMutation::noop()])
                .is_err()
        );
        let mut expired = ResourceBudget::new(2, 0, Deadline::after(Duration::ZERO));
        assert_eq!(
            index
                .search(
                    &TenantId::parse("a").unwrap(),
                    &embedding(&model, &[(1, 1.0)]),
                    10,
                    CommitSeq(1),
                    &mut expired,
                )
                .unwrap_err()
                .code,
            "DEADLINE_EXCEEDED"
        );
    }
}
