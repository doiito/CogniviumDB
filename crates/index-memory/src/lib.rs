#![forbid(unsafe_code)]

mod memory;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{
    CapabilitySet, ConsistencyCapability, DeltaOperation, FullTextMode, Index, IndexBuildOutput,
    IndexBuilder, IndexDelta, IndexDescriptor, IndexProvider, IndexQuery, IndexStatistics,
    IndexVerificationReport, IndexWatermark, MutableIndex, QueryCapability,
};
use cognivium_types::{
    CandidateSet, CommitSeq, FilterProvenance, Generation, IdSet, ProviderId, ResourceId, ScoredId,
};

type DocumentKey = (String, String);
type ExactKey = (String, String, String);

#[derive(Debug, Clone)]
struct Document {
    fields: BTreeMap<String, String>,
    text: String,
    vector: Vec<f32>,
}

#[derive(Debug, Default)]
struct Data {
    documents: HashMap<DocumentKey, Document>,
    exact: BTreeMap<ExactKey, BTreeSet<String>>,
    watermark: CommitSeq,
}

#[derive(Debug)]
pub struct MemoryIndex {
    descriptor: IndexDescriptor,
    data: RwLock<Data>,
    resident_bytes: AtomicU64,
}

impl MemoryIndex {
    pub fn empty(descriptor: IndexDescriptor) -> Self {
        let data = Data::default();
        let resident_bytes = memory::resident(&data).expect("empty memory index charge is valid");
        Self {
            descriptor,
            data: RwLock::new(data),
            resident_bytes: AtomicU64::new(resident_bytes),
        }
    }

    fn data(&self) -> Result<std::sync::RwLockReadGuard<'_, Data>> {
        self.data
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "index read lock poisoned"))
    }

    fn result(
        &self,
        snapshot: CommitSeq,
        ranked: Vec<(ResourceId, f32)>,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        budget.consume_candidates(ranked.len())?;
        let mut ids = IdSet::default();
        let scores = ranked
            .into_iter()
            .map(|(id, score)| {
                ids.insert(id.clone());
                ScoredId { id, score }
            })
            .collect();
        let result = CandidateSet {
            domain: self.descriptor.domain,
            snapshot,
            ids,
            scores,
            filter_provenance: FilterProvenance::default(),
            authoritative_acl_checked: false,
        };
        result.validate()?;
        Ok(result)
    }
}

impl Index for MemoryIndex {
    fn descriptor(&self) -> &IndexDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> IndexWatermark {
        let seq = self.data().map_or(CommitSeq(0), |data| data.watermark);
        IndexWatermark {
            base_seq: CommitSeq(0),
            delta_seq: seq,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        }
    }

    fn search(&self, query: &IndexQuery, budget: &mut ResourceBudget) -> Result<CandidateSet> {
        let data = self.data()?;
        let (tenant, snapshot) = query_context(query);
        if snapshot > data.watermark {
            return Err(StableError::new(
                "INDEX_STALE",
                "query snapshot is newer than index watermark",
            ));
        }
        let mut ranked: Vec<(ResourceId, f32)> = match query {
            IndexQuery::Exact { field, value, .. } => {
                let posting = data
                    .exact
                    .get(&(tenant.to_owned(), field.clone(), value.clone()));
                budget.ensure_candidates(posting.map_or(0, BTreeSet::len))?;
                posting
                    .into_iter()
                    .flatten()
                    .map(|id| (valid_id(id), 1.0))
                    .collect()
            }
            IndexQuery::FullText {
                terms, mode, limit, ..
            } => {
                if *mode != FullTextMode::Any {
                    return Err(StableError::new(
                        "UNSUPPORTED_CAPABILITY",
                        "memory provider does not implement positional full-text modes",
                    ));
                }
                let terms: Vec<_> = terms.iter().map(|term| term.to_lowercase()).collect();
                let mut values: Vec<_> = data
                    .documents
                    .iter()
                    .filter(|((owner, _), _)| owner == tenant)
                    .filter_map(|((_, id), doc)| {
                        let text = doc.text.to_lowercase();
                        let matched = terms
                            .iter()
                            .filter(|term| text.contains(term.as_str()))
                            .count();
                        (matched > 0).then(|| (valid_id(id), matched as f32))
                    })
                    .collect();
                rank_and_limit(&mut values, *limit);
                values
            }
            IndexQuery::VectorKnn { vector, limit, .. } => {
                let mut values: Vec<_> = data
                    .documents
                    .iter()
                    .filter(|((owner, _), doc)| owner == tenant && doc.vector.len() == vector.len())
                    .filter_map(|((_, id), doc)| {
                        cosine(vector, &doc.vector).map(|score| (valid_id(id), score))
                    })
                    .collect();
                rank_and_limit(&mut values, *limit);
                values
            }
            IndexQuery::VectorRerank {
                vector,
                candidates,
                limit,
                ..
            } => {
                let candidates = candidates
                    .iter()
                    .map(ResourceId::as_str)
                    .collect::<BTreeSet<_>>();
                let mut values: Vec<_> = data
                    .documents
                    .iter()
                    .filter(|((owner, id), document)| {
                        owner == tenant
                            && document.vector.len() == vector.len()
                            && candidates.contains(id.as_str())
                    })
                    .filter_map(|((_, id), document)| {
                        cosine(vector, &document.vector).map(|score| (valid_id(id), score))
                    })
                    .collect();
                rank_and_limit(&mut values, *limit);
                values
            }
            IndexQuery::GraphExpand { .. } => {
                return Err(StableError::new(
                    "UNSUPPORTED_CAPABILITY",
                    "this provider does not implement graph expansion",
                ));
            }
            IndexQuery::Range { .. } | IndexQuery::Prefix { .. } | IndexQuery::Temporal { .. } => {
                return Err(StableError::new(
                    "UNSUPPORTED_CAPABILITY",
                    "this provider does not implement scalar range queries",
                ));
            }
        };
        rank_and_limit(&mut ranked, usize::MAX);
        drop(data);
        self.result(snapshot, ranked, budget)
    }

    fn statistics(&self) -> Result<IndexStatistics> {
        let data = self.data()?;
        let document_bytes = data
            .documents
            .iter()
            .map(|((tenant, id), doc)| {
                tenant.len()
                    + id.len()
                    + doc
                        .fields
                        .iter()
                        .map(|(field, value)| field.len() + value.len())
                        .sum::<usize>()
                    + doc.text.len()
                    + doc.vector.len() * std::mem::size_of::<f32>()
            })
            .sum::<usize>();
        let posting_bytes = data
            .exact
            .iter()
            .map(|((tenant, field, value), ids)| {
                tenant.len()
                    + field.len()
                    + value.len()
                    + ids.iter().map(String::len).sum::<usize>()
            })
            .sum::<usize>();
        Ok(IndexStatistics {
            entries: data.documents.len() as u64,
            bytes: document_bytes.saturating_add(posting_bytes) as u64,
            watermark: IndexWatermark {
                base_seq: CommitSeq(0),
                delta_seq: data.watermark,
                schema_generation: Generation(0),
                policy_generation: Generation(0),
            },
        })
    }

    fn verify(&self) -> Result<()> {
        let data = self.data()?;
        if data
            .documents
            .values()
            .flat_map(|doc| &doc.vector)
            .any(|value| !value.is_finite())
        {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "vector contains a non-finite value",
            ));
        }
        for ((tenant, id), document) in &data.documents {
            for (field, value) in &document.fields {
                if !data
                    .exact
                    .get(&(tenant.clone(), field.clone(), value.clone()))
                    .is_some_and(|ids| ids.contains(id))
                {
                    return Err(StableError::new(
                        "INDEX_CORRUPT",
                        "exact posting is missing",
                    ));
                }
            }
        }
        for ((tenant, field, value), ids) in &data.exact {
            if ids.is_empty()
                || ids.iter().any(|id| {
                    data.documents
                        .get(&(tenant.clone(), id.clone()))
                        .and_then(|document| document.fields.get(field))
                        != Some(value)
                })
            {
                return Err(StableError::new(
                    "INDEX_CORRUPT",
                    "exact posting does not match its document",
                ));
            }
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        Ok(self.resident_bytes.load(Ordering::Acquire))
    }
}

impl MutableIndex for MemoryIndex {
    fn apply_memory(&self, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
        memory::apply(self.resident_bytes.load(Ordering::Acquire), deltas)
    }

    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        let mut data = self
            .data
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "index write lock poisoned"))?;
        if deltas
            .iter()
            .all(|delta| delta.operation == DeltaOperation::Noop)
        {
            if deltas.iter().any(|delta| delta.commit_seq < data.watermark) {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "delta sequence moved backwards",
                ));
            }
            if let Some(last) = deltas.last() {
                data.watermark = last.commit_seq;
            }
            drop(data);
            return Ok(self.watermark());
        }
        let mut next_watermark = data.watermark;
        let mut changed = false;
        for delta in deltas {
            if delta.commit_seq < next_watermark {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "delta sequence moved backwards",
                ));
            }
            next_watermark = delta.commit_seq;
        }
        for delta in deltas {
            let key = (
                delta.tenant.as_str().to_owned(),
                delta.resource_id.as_str().to_owned(),
            );
            match delta.operation {
                DeltaOperation::Upsert => {
                    changed = true;
                    if let Some(previous) = data.documents.remove(&key) {
                        remove_exact_postings(&mut data.exact, &key, &previous);
                    }
                    let document = Document {
                        fields: delta.fields.clone(),
                        text: delta.text.clone().unwrap_or_default(),
                        vector: delta.vector.clone().unwrap_or_default(),
                    };
                    add_exact_postings(&mut data.exact, &key, &document);
                    data.documents.insert(key, document);
                }
                DeltaOperation::Delete => {
                    changed = true;
                    if let Some(previous) = data.documents.remove(&key) {
                        remove_exact_postings(&mut data.exact, &key, &previous);
                    }
                }
                DeltaOperation::Noop => {}
            }
            data.watermark = delta.commit_seq;
        }
        if changed {
            self.resident_bytes
                .store(memory::resident(&data)?, Ordering::Release);
        }
        drop(data);
        Ok(self.watermark())
    }

    fn flush(&self) -> Result<IndexWatermark> {
        Ok(self.watermark())
    }
}

fn add_exact_postings(
    exact: &mut BTreeMap<ExactKey, BTreeSet<String>>,
    key: &DocumentKey,
    document: &Document,
) {
    for (field, value) in &document.fields {
        exact
            .entry((key.0.clone(), field.clone(), value.clone()))
            .or_default()
            .insert(key.1.clone());
    }
}

fn remove_exact_postings(
    exact: &mut BTreeMap<ExactKey, BTreeSet<String>>,
    key: &DocumentKey,
    document: &Document,
) {
    let posting_keys: Vec<_> = document
        .fields
        .iter()
        .map(|(field, value)| (key.0.clone(), field.clone(), value.clone()))
        .collect();
    for posting_key in posting_keys {
        if let Some(ids) = exact.get_mut(&posting_key) {
            ids.remove(&key.1);
            if ids.is_empty() {
                exact.remove(&posting_key);
            }
        }
    }
}

#[derive(Debug)]
struct Builder {
    descriptor: IndexDescriptor,
    deltas: Vec<IndexDelta>,
}

impl IndexBuilder for Builder {
    fn ingest(&mut self, deltas: &[IndexDelta]) -> Result<()> {
        self.deltas.extend_from_slice(deltas);
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<IndexBuildOutput> {
        let index = MemoryIndex::empty(self.descriptor);
        index.apply(&self.deltas)?;
        Ok(IndexBuildOutput {
            index: Box::new(index),
            artifact_files: BTreeMap::new(),
            artifact_producer: None,
            verification: IndexVerificationReport::default(),
        })
    }
}

#[derive(Debug)]
pub struct MemoryIndexProvider {
    id: ProviderId,
}

impl MemoryIndexProvider {
    pub fn new(id: ProviderId) -> Self {
        Self { id }
    }
}

impl IndexProvider for MemoryIndexProvider {
    fn provider_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            queries: BTreeSet::from([
                QueryCapability::Exact,
                QueryCapability::RelationshipSeek,
                QueryCapability::FullText,
                QueryCapability::VectorKnn,
                QueryCapability::VectorRerank,
            ]),
            consistency: ConsistencyCapability::Synchronous,
            supports_pre_filter: true,
            supports_delete: true,
        }
    }

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        Ok(Digest::blake3(config))
    }

    fn build_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        deltas: &[IndexDelta],
    ) -> Result<IndexMemoryEstimate> {
        self.validate_descriptor(descriptor, normalized_config)?;
        memory::build(deltas)
    }

    fn create(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
        self.validate_descriptor(&descriptor, normalized_config)?;
        Ok(Box::new(Builder {
            descriptor,
            deltas: Vec::new(),
        }))
    }
}

impl MemoryIndexProvider {
    fn validate_descriptor(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<()> {
        if descriptor.provider != self.id {
            return Err(StableError::new(
                "PROVIDER_MISMATCH",
                "descriptor provider does not match factory",
            ));
        }
        if self.validate(normalized_config)? != descriptor.config_digest {
            return Err(StableError::new(
                "CONFIG_DIGEST_MISMATCH",
                "provider config does not match the descriptor digest",
            ));
        }
        Ok(())
    }
}

fn query_context(query: &IndexQuery) -> (&str, CommitSeq) {
    match query {
        IndexQuery::Exact {
            tenant, snapshot, ..
        }
        | IndexQuery::FullText {
            tenant, snapshot, ..
        }
        | IndexQuery::VectorKnn {
            tenant, snapshot, ..
        }
        | IndexQuery::VectorRerank {
            tenant, snapshot, ..
        }
        | IndexQuery::GraphExpand {
            tenant, snapshot, ..
        }
        | IndexQuery::Range {
            tenant, snapshot, ..
        }
        | IndexQuery::Prefix {
            tenant, snapshot, ..
        }
        | IndexQuery::Temporal {
            tenant, snapshot, ..
        } => (tenant.as_str(), *snapshot),
    }
}

fn valid_id(value: &str) -> ResourceId {
    ResourceId::parse(value.to_owned()).expect("stored IDs were validated")
}

fn rank_and_limit(values: &mut Vec<(ResourceId, f32)>, limit: usize) {
    values.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    values.truncate(limit);
}

fn cosine(left: &[f32], right: &[f32]) -> Option<f32> {
    let (mut dot, mut aa, mut bb) = (0.0_f32, 0.0_f32, 0.0_f32);
    for (a, b) in left.iter().zip(right) {
        dot += a * b;
        aa += a * a;
        bb += b * b;
    }
    let divisor = aa.sqrt() * bb.sqrt();
    (divisor > f32::EPSILON).then_some(dot / divisor)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::{Deadline, ResourceBudget};
    use cognivium_index_api::{
        DeltaOperation, FormatVersion, IndexDelta, IndexProvider, IndexQuery,
    };
    use cognivium_types::{
        CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId,
    };

    use super::*;

    #[test]
    fn contract_covers_search_watermark_delete_and_tenant() {
        let provider_id = ProviderId::parse("memory.hybrid").unwrap();
        let provider = MemoryIndexProvider::new(provider_id.clone());
        let mut builder = provider
            .create(
                IndexDescriptor {
                    id: IndexId::parse("claims").unwrap(),
                    provider: provider_id,
                    domain: Domain::Claim,
                    capabilities: provider.capabilities(),
                    format: FormatVersion { major: 1, minor: 0 },
                    generation: Generation(1),
                    config_digest: Digest::blake3(b"{}"),
                },
                b"{}",
            )
            .unwrap();
        let tenant = TenantId::parse("tenant-a").unwrap();
        let id = ResourceId::parse("claim-1").unwrap();
        builder
            .ingest(&[IndexDelta {
                commit_seq: CommitSeq(1),
                tenant: tenant.clone(),
                resource_id: id.clone(),
                operation: DeltaOperation::Upsert,
                fields: BTreeMap::from([("subject".into(), "entity:old".into())]),
                ordered_fields: BTreeMap::new(),
                text: Some("可验证知识 database".into()),
                vector: Some(vec![1.0, 0.0]),
                prior_vector_presence: None,
                links: Vec::new(),
                graph: None,
            }])
            .unwrap();
        let index = builder.finish().unwrap().index;
        let mut budget = ResourceBudget::new(10, 1024, Deadline::after(Duration::from_secs(1)));
        let found = index
            .search(
                &IndexQuery::FullText {
                    tenant: tenant.clone(),
                    terms: vec!["知识".into()],
                    mode: cognivium_index_api::FullTextMode::Any,
                    limit: 10,
                    snapshot: CommitSeq(1),
                },
                &mut budget,
            )
            .unwrap();
        assert!(found.ids.contains(&id));
        assert!(!found.authoritative_acl_checked);

        let exact = index
            .search(
                &IndexQuery::Exact {
                    tenant: tenant.clone(),
                    field: "subject".into(),
                    value: "entity:old".into(),
                    snapshot: CommitSeq(1),
                },
                &mut budget,
            )
            .unwrap();
        assert_eq!(exact.ids.len(), 1);
        let other_tenant = index
            .search(
                &IndexQuery::Exact {
                    tenant: TenantId::parse("tenant-b").unwrap(),
                    field: "subject".into(),
                    value: "entity:old".into(),
                    snapshot: CommitSeq(1),
                },
                &mut budget,
            )
            .unwrap();
        assert!(other_tenant.ids.is_empty());

        index
            .apply(&[IndexDelta {
                commit_seq: CommitSeq(2),
                tenant: tenant.clone(),
                resource_id: id.clone(),
                operation: DeltaOperation::Upsert,
                fields: BTreeMap::from([("subject".into(), "entity:new".into())]),
                ordered_fields: BTreeMap::new(),
                text: Some("updated".into()),
                vector: Some(vec![0.0, 1.0]),
                prior_vector_presence: None,
                links: Vec::new(),
                graph: None,
            }])
            .unwrap();
        for (value, expected) in [("entity:old", 0), ("entity:new", 1)] {
            let found = index
                .search(
                    &IndexQuery::Exact {
                        tenant: tenant.clone(),
                        field: "subject".into(),
                        value: value.into(),
                        snapshot: CommitSeq(2),
                    },
                    &mut budget,
                )
                .unwrap();
            assert_eq!(found.ids.len(), expected);
        }
        index
            .apply(&[IndexDelta {
                commit_seq: CommitSeq(3),
                tenant,
                resource_id: id,
                operation: DeltaOperation::Delete,
                fields: BTreeMap::new(),
                ordered_fields: BTreeMap::new(),
                text: None,
                vector: None,
                prior_vector_presence: None,
                links: Vec::new(),
                graph: None,
            }])
            .unwrap();
        assert_eq!(index.watermark().delta_seq, CommitSeq(3));
        index.verify().unwrap();
    }

    #[test]
    fn non_monotonic_batch_fails_before_document_or_posting_mutation() {
        let provider_id = ProviderId::parse("memory.hybrid").unwrap();
        let provider = MemoryIndexProvider::new(provider_id.clone());
        let descriptor = IndexDescriptor {
            id: IndexId::parse("claims").unwrap(),
            provider: provider_id,
            domain: Domain::Claim,
            capabilities: provider.capabilities(),
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(1),
            config_digest: Digest::blake3(b"{}"),
        };
        let index = MemoryIndex::empty(descriptor);
        let tenant = TenantId::parse("tenant-a").unwrap();
        let id = ResourceId::parse("claim-atomic").unwrap();
        let delta = |seq, value: &str| IndexDelta {
            commit_seq: CommitSeq(seq),
            tenant: tenant.clone(),
            resource_id: id.clone(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::from([("subject".into(), value.into())]),
            ordered_fields: BTreeMap::new(),
            text: None,
            vector: None,
            prior_vector_presence: None,
            links: Vec::new(),
            graph: None,
        };
        index.apply(&[delta(2, "entity:stable")]).unwrap();

        assert!(
            index
                .apply(&[delta(3, "entity:partial"), delta(2, "entity:invalid")])
                .is_err()
        );
        assert_eq!(index.watermark().delta_seq, CommitSeq(2));
        let mut budget =
            ResourceBudget::new(10, 1024, Deadline::after(std::time::Duration::from_secs(1)));
        let stable = index
            .search(
                &IndexQuery::Exact {
                    tenant,
                    field: "subject".into(),
                    value: "entity:stable".into(),
                    snapshot: CommitSeq(2),
                },
                &mut budget,
            )
            .unwrap();
        assert!(stable.ids.contains(&id));
        index.verify().unwrap();
    }

    #[test]
    fn create_rejects_config_digest_mismatch() {
        let provider_id = ProviderId::parse("memory.hybrid").unwrap();
        let provider = MemoryIndexProvider::new(provider_id.clone());
        let descriptor = IndexDescriptor {
            id: IndexId::parse("claims").unwrap(),
            provider: provider_id,
            domain: Domain::Claim,
            capabilities: provider.capabilities(),
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(1),
            config_digest: Digest::blake3(b"{}"),
        };
        assert!(provider.create(descriptor, b"{\"tampered\":true}").is_err());
    }

    #[test]
    fn build_and_apply_memory_contracts_cover_actual_ownership() {
        let provider_id = ProviderId::parse("memory.hybrid").unwrap();
        let provider = MemoryIndexProvider::new(provider_id.clone());
        let descriptor = IndexDescriptor {
            id: IndexId::parse("claims").unwrap(),
            provider: provider_id,
            domain: Domain::Claim,
            capabilities: provider.capabilities(),
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(1),
            config_digest: Digest::blake3(b"{}"),
        };
        let value = IndexDelta {
            commit_seq: CommitSeq(1),
            tenant: TenantId::parse("tenant-a").unwrap(),
            resource_id: ResourceId::parse("claim-1").unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::from([("subject".into(), "entity:1".into())]),
            ordered_fields: BTreeMap::new(),
            text: Some("可验证 knowledge".into()),
            vector: Some(vec![1.0, 2.0, 3.0]),
            prior_vector_presence: None,
            links: Vec::new(),
            graph: None,
        };
        let build_plan = provider
            .build_memory(&descriptor, b"{}", std::slice::from_ref(&value))
            .unwrap();
        let mut builder = provider.create(descriptor, b"{}").unwrap();
        builder.ingest(std::slice::from_ref(&value)).unwrap();
        let index = builder.finish().unwrap().index;
        assert!(index.resident_memory_bytes().unwrap() <= build_plan.retained_bytes);

        let mut update = value;
        update.commit_seq = CommitSeq(2);
        update.text = Some("larger replacement value".repeat(4));
        let apply_plan = index.apply_memory(std::slice::from_ref(&update)).unwrap();
        index.apply(&[update]).unwrap();
        assert!(index.resident_memory_bytes().unwrap() <= apply_plan.retained_bytes);
    }
}
