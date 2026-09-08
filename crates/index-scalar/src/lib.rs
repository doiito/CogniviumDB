#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::RwLock;

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::{
    CapabilitySet, ConsistencyCapability, DeltaOperation, Index, IndexBuildOutput, IndexBuilder,
    IndexDelta, IndexDescriptor, IndexProvider, IndexQuery, IndexStatistics,
    IndexVerificationReport, IndexWatermark, MutableIndex, QueryCapability,
};
use cognivium_types::{
    CandidateSet, CommitSeq, FilterProvenance, Generation, IdSet, ProviderId, ResourceId, ScoredId,
};

type DocumentKey = (String, String);
type ScalarKey = (String, String, String);

#[derive(Debug, Clone)]
struct Document {
    fields: BTreeMap<String, String>,
}

#[derive(Debug, Default)]
struct Data {
    documents: HashMap<DocumentKey, Document>,
    exact: BTreeMap<ScalarKey, BTreeSet<String>>,
    watermark: CommitSeq,
}

#[derive(Debug)]
pub struct ScalarIndex {
    descriptor: IndexDescriptor,
    data: RwLock<Data>,
}

impl ScalarIndex {
    pub fn empty(descriptor: IndexDescriptor) -> Self {
        Self {
            descriptor,
            data: RwLock::new(Data::default()),
        }
    }

    fn read(&self) -> Result<std::sync::RwLockReadGuard<'_, Data>> {
        self.data
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "scalar index lock poisoned"))
    }

    fn candidates(
        &self,
        snapshot: CommitSeq,
        ids: impl IntoIterator<Item = String>,
        limit: usize,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        let mut values: Vec<_> = ids.into_iter().collect();
        values.sort();
        values.dedup();
        values.truncate(limit);
        budget.consume_candidates(values.len())?;
        let mut set = IdSet::default();
        let scores = values
            .into_iter()
            .map(|value| {
                let id = ResourceId::parse(value).expect("stored resource IDs were validated");
                set.insert(id.clone());
                ScoredId { id, score: 1.0 }
            })
            .collect();
        let result = CandidateSet {
            domain: self.descriptor.domain,
            snapshot,
            ids: set,
            scores,
            filter_provenance: FilterProvenance::default(),
            authoritative_acl_checked: false,
        };
        result.validate()?;
        Ok(result)
    }
}

impl Index for ScalarIndex {
    fn descriptor(&self) -> &IndexDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> IndexWatermark {
        let delta_seq = self.read().map_or(CommitSeq(0), |data| data.watermark);
        IndexWatermark {
            base_seq: CommitSeq(0),
            delta_seq,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        }
    }

    fn search(&self, query: &IndexQuery, budget: &mut ResourceBudget) -> Result<CandidateSet> {
        let (tenant, snapshot, limit) = query_context(query)?;
        let data = self.read()?;
        if snapshot > data.watermark {
            return Err(StableError::new(
                "INDEX_STALE",
                "query snapshot is newer than scalar index watermark",
            ));
        }
        if snapshot < data.watermark {
            return Err(StableError::new(
                "HISTORICAL_SNAPSHOT_UNSUPPORTED",
                "scalar index generation stores only its current snapshot",
            ));
        }
        let ids: Vec<String> = match query {
            IndexQuery::Exact { field, value, .. } => data
                .exact
                .get(&(tenant.to_owned(), field.clone(), value.clone()))
                .into_iter()
                .flatten()
                .cloned()
                .collect(),
            IndexQuery::Range {
                field,
                lower,
                upper,
                include_lower,
                include_upper,
                ..
            } => data
                .exact
                .iter()
                .filter(|((owner, indexed_field, value), _)| {
                    owner == tenant
                        && indexed_field == field
                        && within_bounds(
                            value,
                            lower.as_deref(),
                            upper.as_deref(),
                            *include_lower,
                            *include_upper,
                        )
                })
                .flat_map(|(_, values)| values.iter().cloned())
                .collect(),
            IndexQuery::Prefix { field, prefix, .. } => data
                .exact
                .iter()
                .filter(|((owner, indexed_field, value), _)| {
                    owner == tenant && indexed_field == field && value.starts_with(prefix)
                })
                .flat_map(|(_, values)| values.iter().cloned())
                .collect(),
            IndexQuery::Temporal { valid_at, .. } => data
                .documents
                .iter()
                .filter(|((owner, _), document)| {
                    owner == tenant && visible_at(&document.fields, *valid_at)
                })
                .map(|((_, id), _)| id.clone())
                .collect(),
            _ => {
                return Err(StableError::new(
                    "UNSUPPORTED_CAPABILITY",
                    "scalar provider supports exact, range, prefix and temporal queries",
                ));
            }
        };
        drop(data);
        self.candidates(snapshot, ids, limit, budget)
    }

    fn statistics(&self) -> Result<IndexStatistics> {
        let data = self.read()?;
        let bytes = data
            .documents
            .iter()
            .map(|((tenant, id), document)| {
                tenant.len()
                    + id.len()
                    + document
                        .fields
                        .iter()
                        .map(|(field, value)| field.len() + value.len())
                        .sum::<usize>()
            })
            .sum::<usize>();
        Ok(IndexStatistics {
            entries: data.documents.len() as u64,
            bytes: bytes as u64,
            watermark: self.watermark(),
        })
    }

    fn verify(&self) -> Result<()> {
        let data = self.read()?;
        for ((tenant, id), document) in &data.documents {
            for (field, value) in &document.fields {
                if !data
                    .exact
                    .get(&(tenant.clone(), field.clone(), value.clone()))
                    .is_some_and(|ids| ids.contains(id))
                {
                    return Err(StableError::new(
                        "INDEX_CORRUPT",
                        "scalar secondary entry is missing",
                    ));
                }
            }
        }
        Ok(())
    }
}

impl MutableIndex for ScalarIndex {
    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        let mut data = self
            .data
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "scalar index lock poisoned"))?;
        for delta in deltas {
            if delta.commit_seq < data.watermark {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "scalar delta sequence moved backwards",
                ));
            }
            let key = (
                delta.tenant.as_str().to_owned(),
                delta.resource_id.as_str().to_owned(),
            );
            if let Some(previous) = data.documents.remove(&key) {
                remove_secondary(&mut data.exact, &key, &previous);
            }
            match delta.operation {
                DeltaOperation::Upsert => {
                    let document = Document {
                        fields: delta.fields.clone(),
                    };
                    add_secondary(&mut data.exact, &key, &document);
                    data.documents.insert(key, document);
                }
                DeltaOperation::Delete | DeltaOperation::Noop => {}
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
        let index = ScalarIndex::empty(self.descriptor);
        index.apply(&self.deltas)?;
        Ok(IndexBuildOutput {
            index: Box::new(index),
            artifact_files: BTreeMap::new(),
            verification: IndexVerificationReport::default(),
        })
    }
}

#[derive(Debug)]
pub struct ScalarIndexProvider {
    id: ProviderId,
}

impl ScalarIndexProvider {
    pub fn new(id: ProviderId) -> Self {
        Self { id }
    }
}

impl IndexProvider for ScalarIndexProvider {
    fn provider_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            queries: BTreeSet::from([
                QueryCapability::Exact,
                QueryCapability::RelationshipSeek,
                QueryCapability::Range,
                QueryCapability::Prefix,
                QueryCapability::Temporal,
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
                "descriptor provider does not match scalar factory",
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

fn add_secondary(
    index: &mut BTreeMap<ScalarKey, BTreeSet<String>>,
    key: &DocumentKey,
    doc: &Document,
) {
    for (field, value) in &doc.fields {
        index
            .entry((key.0.clone(), field.clone(), value.clone()))
            .or_default()
            .insert(key.1.clone());
    }
}

fn remove_secondary(
    index: &mut BTreeMap<ScalarKey, BTreeSet<String>>,
    key: &DocumentKey,
    doc: &Document,
) {
    let keys: Vec<_> = doc
        .fields
        .iter()
        .map(|(field, value)| (key.0.clone(), field.clone(), value.clone()))
        .collect();
    for scalar_key in keys {
        if let Some(ids) = index.get_mut(&scalar_key) {
            ids.remove(&key.1);
            if ids.is_empty() {
                index.remove(&scalar_key);
            }
        }
    }
}

fn query_context(query: &IndexQuery) -> Result<(&str, CommitSeq, usize)> {
    match query {
        IndexQuery::Exact {
            tenant, snapshot, ..
        } => Ok((tenant.as_str(), *snapshot, usize::MAX)),
        IndexQuery::Range {
            tenant,
            snapshot,
            limit,
            ..
        }
        | IndexQuery::Prefix {
            tenant,
            snapshot,
            limit,
            ..
        }
        | IndexQuery::Temporal {
            tenant,
            snapshot,
            limit,
            ..
        } => Ok((tenant.as_str(), *snapshot, *limit)),
        _ => Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "query is not scalar",
        )),
    }
}

fn within_bounds(
    value: &str,
    lower: Option<&str>,
    upper: Option<&str>,
    include_lower: bool,
    include_upper: bool,
) -> bool {
    let lower_matches = lower.is_none_or(|bound| {
        if include_lower {
            value >= bound
        } else {
            value > bound
        }
    });
    let upper_matches = upper.is_none_or(|bound| {
        if include_upper {
            value <= bound
        } else {
            value < bound
        }
    });
    lower_matches && upper_matches
}

fn visible_at(fields: &BTreeMap<String, String>, valid_at: i64) -> bool {
    let Some(valid_from) = fields
        .get("valid_from")
        .and_then(|value| value.parse::<i64>().ok())
    else {
        return false;
    };
    let valid_to = fields
        .get("valid_to")
        .and_then(|value| value.parse::<i64>().ok());
    valid_from <= valid_at && valid_to.is_none_or(|end| valid_at < end)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::{Deadline, ResourceBudget};
    use cognivium_index_api::{FormatVersion, IndexProvider};
    use cognivium_types::{Domain, IndexId, TenantId};

    use super::*;

    fn budget() -> ResourceBudget {
        ResourceBudget::new(100, 100, Deadline::after(Duration::from_secs(1)))
    }

    fn descriptor(provider: ProviderId) -> IndexDescriptor {
        IndexDescriptor {
            id: IndexId::parse("resources.scalar").unwrap(),
            provider,
            domain: Domain::Resource,
            capabilities: ScalarIndexProvider::new(ProviderId::parse("scalar").unwrap())
                .capabilities(),
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(1),
            config_digest: Digest::blake3(b"{}"),
        }
    }

    fn delta(seq: u64, tenant: &str, id: &str, fields: &[(&str, &str)]) -> IndexDelta {
        IndexDelta {
            commit_seq: CommitSeq(seq),
            tenant: TenantId::parse(tenant).unwrap(),
            resource_id: ResourceId::parse(id).unwrap(),
            operation: DeltaOperation::Upsert,
            fields: fields
                .iter()
                .map(|(key, value)| ((*key).into(), (*value).into()))
                .collect(),
            text: None,
            vector: None,
            links: Vec::new(),
        }
    }

    #[test]
    fn exact_range_prefix_temporal_update_delete_and_tenant_contract() {
        let provider_id = ProviderId::parse("scalar").unwrap();
        let provider = ScalarIndexProvider::new(provider_id.clone());
        let index = provider
            .create(descriptor(provider_id), b"{}")
            .unwrap()
            .finish()
            .unwrap()
            .index;
        index
            .apply(&[
                delta(
                    1,
                    "tenant-a",
                    "resource-1",
                    &[("name", "alpha"), ("valid_from", "10"), ("valid_to", "20")],
                ),
                delta(
                    1,
                    "tenant-a",
                    "resource-2",
                    &[("name", "beta"), ("valid_from", "15")],
                ),
                delta(1, "tenant-b", "resource-3", &[("name", "alpha")]),
            ])
            .unwrap();
        let tenant = TenantId::parse("tenant-a").unwrap();
        let exact = index
            .search(
                &IndexQuery::Exact {
                    tenant: tenant.clone(),
                    field: "name".into(),
                    value: "alpha".into(),
                    snapshot: CommitSeq(1),
                },
                &mut budget(),
            )
            .unwrap();
        assert_eq!(exact.ids.len(), 1);
        let range = index
            .search(
                &IndexQuery::Range {
                    tenant: tenant.clone(),
                    field: "name".into(),
                    lower: Some("alpha".into()),
                    upper: Some("beta".into()),
                    include_lower: true,
                    include_upper: false,
                    limit: 10,
                    snapshot: CommitSeq(1),
                },
                &mut budget(),
            )
            .unwrap();
        assert_eq!(range.ids.len(), 1);
        let prefix = index
            .search(
                &IndexQuery::Prefix {
                    tenant: tenant.clone(),
                    field: "name".into(),
                    prefix: "b".into(),
                    limit: 10,
                    snapshot: CommitSeq(1),
                },
                &mut budget(),
            )
            .unwrap();
        assert_eq!(prefix.ids.len(), 1);
        let temporal = index
            .search(
                &IndexQuery::Temporal {
                    tenant,
                    valid_at: 20,
                    limit: 10,
                    snapshot: CommitSeq(1),
                },
                &mut budget(),
            )
            .unwrap();
        assert_eq!(temporal.ids.len(), 1);

        let mut update = delta(2, "tenant-a", "resource-1", &[("name", "gamma")]);
        index.apply(&[update.clone()]).unwrap();
        update.commit_seq = CommitSeq(3);
        update.operation = DeltaOperation::Delete;
        index.apply(&[update]).unwrap();
        index.verify().unwrap();
        assert!(
            index
                .search(
                    &IndexQuery::Exact {
                        tenant: TenantId::parse("tenant-a").unwrap(),
                        field: "name".into(),
                        value: "gamma".into(),
                        snapshot: CommitSeq(3),
                    },
                    &mut budget(),
                )
                .unwrap()
                .ids
                .is_empty()
        );
    }

    #[test]
    fn create_rejects_config_digest_mismatch() {
        let provider_id = ProviderId::parse("scalar").unwrap();
        let provider = ScalarIndexProvider::new(provider_id.clone());
        assert!(
            provider
                .create(descriptor(provider_id), b"{\"tampered\":true}")
                .is_err()
        );
    }
}
