#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::RwLock;

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::{
    CapabilitySet, ConsistencyCapability, DeltaOperation, FullTextMode, Index, IndexBuildOutput,
    IndexBuilder, IndexDelta, IndexDescriptor, IndexProvider, IndexQuery, IndexStatistics,
    IndexVerificationReport, IndexWatermark, MutableIndex, QueryCapability,
};
use cognivium_types::{
    CandidateSet, CommitSeq, FilterProvenance, Generation, IdSet, ProviderId, ResourceId, ScoredId,
};

#[derive(Debug, Clone)]
struct Document {
    fields: BTreeMap<String, String>,
    text: String,
    vector: Vec<f32>,
}

#[derive(Debug, Default)]
struct Data {
    documents: HashMap<(String, String), Document>,
    watermark: CommitSeq,
}

#[derive(Debug)]
pub struct MemoryIndex {
    descriptor: IndexDescriptor,
    data: RwLock<Data>,
}

impl MemoryIndex {
    pub fn empty(descriptor: IndexDescriptor) -> Self {
        Self {
            descriptor,
            data: RwLock::new(Data::default()),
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
            IndexQuery::Exact { field, value, .. } => data
                .documents
                .iter()
                .filter(|((owner, _), doc)| owner == tenant && doc.fields.get(field) == Some(value))
                .map(|((_, id), _)| (valid_id(id), 1.0))
                .collect(),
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
        Ok(IndexStatistics {
            entries: data.documents.len() as u64,
            bytes: data
                .documents
                .values()
                .map(|doc| doc.text.len() + doc.vector.len() * std::mem::size_of::<f32>())
                .sum::<usize>() as u64,
            watermark: self.watermark(),
        })
    }

    fn verify(&self) -> Result<()> {
        if self
            .data()?
            .documents
            .values()
            .flat_map(|doc| &doc.vector)
            .any(|value| !value.is_finite())
        {
            Err(StableError::new(
                "INDEX_CORRUPT",
                "vector contains a non-finite value",
            ))
        } else {
            Ok(())
        }
    }
}

impl MutableIndex for MemoryIndex {
    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        let mut data = self
            .data
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "index write lock poisoned"))?;
        for delta in deltas {
            if delta.commit_seq < data.watermark {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "delta sequence moved backwards",
                ));
            }
            let key = (
                delta.tenant.as_str().to_owned(),
                delta.resource_id.as_str().to_owned(),
            );
            match delta.operation {
                DeltaOperation::Upsert => {
                    data.documents.insert(
                        key,
                        Document {
                            fields: delta.fields.clone(),
                            text: delta.text.clone().unwrap_or_default(),
                            vector: delta.vector.clone().unwrap_or_default(),
                        },
                    );
                }
                DeltaOperation::Delete => {
                    data.documents.remove(&key);
                }
                DeltaOperation::Noop => {}
            }
            data.watermark = delta.commit_seq;
        }
        drop(data);
        Ok(self.watermark())
    }

    fn flush(&self) -> Result<IndexWatermark> {
        Ok(self.watermark())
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
                QueryCapability::FullText,
                QueryCapability::VectorKnn,
            ]),
            consistency: ConsistencyCapability::Synchronous,
            supports_pre_filter: true,
            supports_delete: true,
        }
    }

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        Ok(Digest::blake3(config))
    }

    fn create(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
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
        Ok(Box::new(Builder {
            descriptor,
            deltas: Vec::new(),
        }))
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
                fields: BTreeMap::new(),
                text: Some("可验证知识 database".into()),
                vector: Some(vec![1.0, 0.0]),
                links: Vec::new(),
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
        index
            .apply(&[IndexDelta {
                commit_seq: CommitSeq(2),
                tenant,
                resource_id: id,
                operation: DeltaOperation::Delete,
                fields: BTreeMap::new(),
                text: None,
                vector: None,
                links: Vec::new(),
            }])
            .unwrap();
        assert_eq!(index.watermark().delta_seq, CommitSeq(2));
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
}
