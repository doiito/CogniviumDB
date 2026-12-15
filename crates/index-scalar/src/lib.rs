#![forbid(unsafe_code)]

mod candidate_collector;
mod memory;
mod prefix;
mod snapshot;
mod temporal;

pub use snapshot::{PERSISTENT_SCALAR_SNAPSHOT_PROVIDER, PersistentScalarSnapshotProvider};

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{
    CapabilitySet, ConsistencyCapability, DeltaOperation, Index, IndexBuildOutput, IndexBuilder,
    IndexDelta, IndexDescriptor, IndexProvider, IndexQuery, IndexStatistics,
    IndexVerificationReport, IndexWatermark, MutableIndex, OrderedScalar, QueryCapability,
};
use cognivium_types::{
    CandidateSet, CommitSeq, FilterProvenance, Generation, IdSet, ProviderId, ResourceId, ScoredId,
};

use temporal::{TemporalPostings, ValidInterval};

type DocumentKey = (String, String);
type ScalarKey = (String, String, String);
type OrderedFieldKey = (String, String);

#[derive(Debug, Clone)]
struct Document {
    fields: BTreeMap<String, String>,
    ordered_fields: BTreeMap<String, OrderedScalar>,
    valid_interval: ValidInterval,
}

#[derive(Debug, Default)]
struct Data {
    documents: HashMap<DocumentKey, Document>,
    exact: BTreeMap<ScalarKey, BTreeSet<String>>,
    ordered: BTreeMap<OrderedFieldKey, BTreeMap<OrderedScalar, BTreeSet<String>>>,
    temporal: TemporalPostings,
    watermark: CommitSeq,
}

#[derive(Debug)]
pub struct ScalarIndex {
    descriptor: IndexDescriptor,
    base_seq: CommitSeq,
    data: RwLock<Data>,
    resident_bytes: AtomicU64,
}

impl ScalarIndex {
    pub fn empty(descriptor: IndexDescriptor) -> Self {
        let data = Data::default();
        let resident_bytes = memory::resident(&data).expect("empty scalar index charge is valid");
        Self {
            descriptor,
            base_seq: CommitSeq(0),
            data: RwLock::new(data),
            resident_bytes: AtomicU64::new(resident_bytes),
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
            base_seq: self.base_seq,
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
            IndexQuery::Exact { field, value, .. } => {
                let posting = data
                    .exact
                    .get(&(tenant.to_owned(), field.clone(), value.clone()));
                budget.ensure_candidates(posting.map_or(0, BTreeSet::len))?;
                posting.into_iter().flatten().cloned().collect()
            }
            IndexQuery::Range {
                field,
                lower,
                upper,
                include_lower,
                include_upper,
                ..
            } => ordered_range_ids(
                &data.ordered,
                tenant,
                field,
                (lower.as_ref(), *include_lower),
                (upper.as_ref(), *include_upper),
                limit,
                budget,
            )?,
            IndexQuery::Prefix { field, prefix, .. } => {
                prefix::candidates(&data.ordered, tenant, field, prefix, limit, budget)?
            }
            IndexQuery::Temporal { valid_at, .. } => {
                data.temporal.candidates(tenant, *valid_at, limit, budget)?
            }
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
                    + document
                        .ordered_fields
                        .iter()
                        .map(|(field, value)| field.len() + ordered_scalar_size(value))
                        .sum::<usize>()
            })
            .sum::<usize>()
            .saturating_add(data.temporal.estimated_bytes());
        Ok(IndexStatistics {
            entries: data.documents.len() as u64,
            bytes: bytes as u64,
            watermark: self.watermark(),
        })
    }

    fn verify(&self) -> Result<()> {
        let data = self.read()?;
        data.temporal.verify()?;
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
            for (field, value) in &document.ordered_fields {
                if !data
                    .ordered
                    .get(&(tenant.clone(), field.clone()))
                    .and_then(|postings| postings.get(value))
                    .is_some_and(|ids| ids.contains(id))
                {
                    return Err(StableError::new(
                        "INDEX_CORRUPT",
                        "scalar ordered secondary entry is missing",
                    ));
                }
            }
            if !data.temporal.contains(tenant, id, document.valid_interval) {
                return Err(StableError::new(
                    "INDEX_CORRUPT",
                    "scalar temporal secondary entry is missing",
                ));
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
                    "scalar exact secondary entry is orphaned",
                ));
            }
        }
        for ((tenant, field), postings) in &data.ordered {
            if postings.is_empty()
                || postings.iter().any(|(value, ids)| {
                    ids.is_empty()
                        || ids.iter().any(|id| {
                            data.documents
                                .get(&(tenant.clone(), id.clone()))
                                .and_then(|document| document.ordered_fields.get(field))
                                != Some(value)
                        })
                })
            {
                return Err(StableError::new(
                    "INDEX_CORRUPT",
                    "scalar ordered secondary entry is orphaned",
                ));
            }
        }
        for (tenant, start, end, id) in data.temporal.entries() {
            let expected = ValidInterval { start, end };
            if data
                .documents
                .get(&(tenant, id))
                .is_none_or(|document| document.valid_interval != expected)
            {
                return Err(StableError::new(
                    "INDEX_CORRUPT",
                    "scalar temporal secondary entry is orphaned",
                ));
            }
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        Ok(self.resident_bytes.load(Ordering::Acquire))
    }
}

impl MutableIndex for ScalarIndex {
    fn apply_memory(&self, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
        let data = self.read()?;
        memory::apply(
            self.resident_bytes.load(Ordering::Acquire),
            data.documents.len(),
            data.documents.capacity(),
            deltas,
        )
    }

    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        let mut data = self
            .data
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "scalar index lock poisoned"))?;
        if deltas
            .iter()
            .all(|delta| delta.operation == DeltaOperation::Noop)
        {
            if deltas.iter().any(|delta| delta.commit_seq < data.watermark) {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "scalar delta sequence moved backwards",
                ));
            }
            if let Some(last) = deltas.last() {
                data.watermark = last.commit_seq;
            }
            drop(data);
            return Ok(self.watermark());
        }
        let mut next_watermark = data.watermark;
        for delta in deltas {
            if delta.commit_seq < next_watermark {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "scalar delta sequence moved backwards",
                ));
            }
            next_watermark = delta.commit_seq;
        }
        let prepared_intervals: Vec<Option<ValidInterval>> = deltas
            .iter()
            .map(|delta| match delta.operation {
                DeltaOperation::Upsert => ValidInterval::parse(&delta.fields).map(Some),
                DeltaOperation::Delete | DeltaOperation::Noop => Ok(None),
            })
            .collect::<Result<_>>()?;
        let mut changed = false;
        for (delta, prepared_interval) in deltas.iter().zip(prepared_intervals) {
            let key = (
                delta.tenant.as_str().to_owned(),
                delta.resource_id.as_str().to_owned(),
            );
            match delta.operation {
                DeltaOperation::Upsert => {
                    changed = true;
                    if let Some(previous) = data.documents.remove(&key) {
                        remove_secondary(&mut data, &key, &previous);
                    }
                    let document = Document {
                        fields: delta.fields.clone(),
                        ordered_fields: delta.ordered_fields.clone(),
                        valid_interval: prepared_interval
                            .expect("upsert intervals were prepared before mutation"),
                    };
                    add_secondary(&mut data, &key, &document);
                    data.documents.insert(key, document);
                }
                DeltaOperation::Delete => {
                    changed = true;
                    if let Some(previous) = data.documents.remove(&key) {
                        remove_secondary(&mut data, &key, &previous);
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

#[derive(Debug)]
struct Builder {
    index: ScalarIndex,
}

impl IndexBuilder for Builder {
    fn ingest(&mut self, deltas: &[IndexDelta]) -> Result<()> {
        self.index.apply(deltas).map(|_| ())
    }

    fn finish(self: Box<Self>) -> Result<IndexBuildOutput> {
        let mut index = self.index;
        let base_seq = { index.read()?.watermark };
        index.base_seq = base_seq;
        Ok(IndexBuildOutput {
            index: Box::new(index),
            artifact_files: BTreeMap::new(),
            artifact_producer: None,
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
                QueryCapability::NumericRange,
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
            index: ScalarIndex::empty(descriptor),
        }))
    }
}

impl ScalarIndexProvider {
    fn validate_descriptor(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<()> {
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
        Ok(())
    }
}

fn add_secondary(data: &mut Data, key: &DocumentKey, doc: &Document) {
    for (field, value) in &doc.fields {
        data.exact
            .entry((key.0.clone(), field.clone(), value.clone()))
            .or_default()
            .insert(key.1.clone());
    }
    for (field, value) in &doc.ordered_fields {
        data.ordered
            .entry((key.0.clone(), field.clone()))
            .or_default()
            .entry(value.clone())
            .or_default()
            .insert(key.1.clone());
    }
    data.temporal.insert(&key.0, &key.1, doc.valid_interval);
}

fn remove_secondary(data: &mut Data, key: &DocumentKey, doc: &Document) {
    let keys: Vec<_> = doc
        .fields
        .iter()
        .map(|(field, value)| (key.0.clone(), field.clone(), value.clone()))
        .collect();
    for scalar_key in keys {
        if let Some(ids) = data.exact.get_mut(&scalar_key) {
            ids.remove(&key.1);
            if ids.is_empty() {
                data.exact.remove(&scalar_key);
            }
        }
    }
    for (field, value) in &doc.ordered_fields {
        let ordered_key = (key.0.clone(), field.clone());
        if let Some(postings) = data.ordered.get_mut(&ordered_key) {
            if let Some(ids) = postings.get_mut(value) {
                ids.remove(&key.1);
                if ids.is_empty() {
                    postings.remove(value);
                }
            }
            if postings.is_empty() {
                data.ordered.remove(&ordered_key);
            }
        }
    }
    data.temporal.remove(&key.0, &key.1, doc.valid_interval);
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

fn ordered_range_ids(
    index: &BTreeMap<OrderedFieldKey, BTreeMap<OrderedScalar, BTreeSet<String>>>,
    tenant: &str,
    field: &str,
    (lower, include_lower): (Option<&OrderedScalar>, bool),
    (upper, include_upper): (Option<&OrderedScalar>, bool),
    limit: usize,
    budget: &ResourceBudget,
) -> Result<Vec<String>> {
    let value_type = lower.or(upper).ok_or_else(|| {
        StableError::new(
            "INVALID_RANGE_BOUNDS",
            "scalar range requires at least one typed bound",
        )
    })?;
    if lower
        .zip(upper)
        .is_some_and(|(left, right)| !left.same_type(right))
    {
        return Err(StableError::new(
            "INVALID_RANGE_BOUND_TYPE",
            "scalar range bounds must use the same type",
        ));
    }
    if lower.zip(upper).is_some_and(|(left, right)| {
        left > right || left == right && (!include_lower || !include_upper)
    }) {
        return Ok(Vec::new());
    }
    let mut collector = candidate_collector::SortedPostingCollector::new(limit, budget)?;
    if !collector.accepts_candidates() {
        return Ok(Vec::new());
    }
    let Some(postings) = index.get(&(tenant.to_owned(), field.to_owned())) else {
        return Ok(Vec::new());
    };
    let lower_bound = lower.map_or(Bound::Unbounded, |value| {
        if include_lower {
            Bound::Included(value)
        } else {
            Bound::Excluded(value)
        }
    });
    let upper_bound = upper.map_or(Bound::Unbounded, |value| {
        if include_upper {
            Bound::Included(value)
        } else {
            Bound::Excluded(value)
        }
    });
    for (value, ids) in postings.range((lower_bound, upper_bound)) {
        if value.same_type(value_type) {
            collector.offer_posting(ids, budget)?;
        } else {
            budget.check_deadline()?;
        }
    }
    collector.finish(budget)
}

fn ordered_scalar_size(value: &OrderedScalar) -> usize {
    match value {
        OrderedScalar::Number(value) => value.to_string().len(),
        OrderedScalar::String(value) => value.len(),
    }
}

#[cfg(test)]
mod tests {
    mod bounded_scalar;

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
        let mut fields: BTreeMap<String, String> = fields
            .iter()
            .map(|(key, value)| ((*key).into(), (*value).into()))
            .collect();
        fields
            .entry("valid_from".into())
            .or_insert_with(|| i64::MIN.to_string());
        IndexDelta {
            commit_seq: CommitSeq(seq),
            tenant: TenantId::parse(tenant).unwrap(),
            resource_id: ResourceId::parse(id).unwrap(),
            operation: DeltaOperation::Upsert,
            ordered_fields: fields
                .iter()
                .map(|(key, value)| (key.clone(), OrderedScalar::String(value.clone())))
                .collect(),
            fields,
            text: None,
            vector: None,
            prior_vector_presence: None,
            links: Vec::new(),
            graph: None,
        }
    }

    fn numeric_delta(seq: u64, tenant: &str, id: &str, value: &str) -> IndexDelta {
        let mut delta = delta(seq, tenant, id, &[("ordinal", value)]);
        delta.ordered_fields.insert(
            "ordinal".into(),
            OrderedScalar::Number(cognivium_index_api::OrderedNumber::parse(value).unwrap()),
        );
        delta
    }

    fn string(value: &str) -> OrderedScalar {
        OrderedScalar::String(value.into())
    }

    fn number(value: &str) -> OrderedScalar {
        OrderedScalar::Number(cognivium_index_api::OrderedNumber::parse(value).unwrap())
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
                    lower: Some(string("alpha")),
                    upper: Some(string("beta")),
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
        index.apply(std::slice::from_ref(&update)).unwrap();
        let updated_prefix = index
            .search(
                &IndexQuery::Prefix {
                    tenant: TenantId::parse("tenant-a").unwrap(),
                    field: "name".into(),
                    prefix: "g".into(),
                    limit: 10,
                    snapshot: CommitSeq(2),
                },
                &mut budget(),
            )
            .unwrap();
        assert_eq!(updated_prefix.ids.len(), 1);
        assert!(
            updated_prefix
                .ids
                .iter()
                .any(|id| id.as_str() == "resource-1")
        );
        assert!(
            index
                .search(
                    &IndexQuery::Prefix {
                        tenant: TenantId::parse("tenant-a").unwrap(),
                        field: "name".into(),
                        prefix: "a".into(),
                        limit: 10,
                        snapshot: CommitSeq(2),
                    },
                    &mut budget(),
                )
                .unwrap()
                .ids
                .is_empty()
        );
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
        assert!(
            index
                .search(
                    &IndexQuery::Prefix {
                        tenant: TenantId::parse("tenant-a").unwrap(),
                        field: "name".into(),
                        prefix: "g".into(),
                        limit: 10,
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
    fn numeric_ranges_are_exact_tenant_isolated_and_type_isolated() {
        let provider_id = ProviderId::parse("scalar").unwrap();
        let provider = ScalarIndexProvider::new(provider_id.clone());
        let index = provider
            .create(descriptor(provider_id), b"{}")
            .unwrap()
            .finish()
            .unwrap()
            .index;
        let values = [
            ("negative-ten", "-10"),
            ("negative-fraction", "-1.5"),
            ("zero", "0"),
            ("two", "2"),
            ("ten", "10"),
            ("safe-boundary", "9007199254740992"),
            ("past-boundary", "9007199254740993"),
        ];
        let mut deltas: Vec<_> = values
            .iter()
            .map(|(id, value)| numeric_delta(1, "tenant-a", id, value))
            .collect();
        deltas.push(numeric_delta(1, "tenant-b", "other-tenant", "2"));
        let mut lexical = delta(1, "tenant-a", "lexical-ten", &[("ordinal", "10")]);
        lexical
            .ordered_fields
            .insert("ordinal".into(), string("10"));
        deltas.push(lexical);
        index.apply(&deltas).unwrap();

        let result = index
            .search(
                &IndexQuery::Range {
                    tenant: TenantId::parse("tenant-a").unwrap(),
                    field: "ordinal".into(),
                    lower: Some(number("-1.5")),
                    upper: Some(number("10")),
                    include_lower: false,
                    include_upper: true,
                    limit: 100,
                    snapshot: CommitSeq(1),
                },
                &mut budget(),
            )
            .unwrap();
        let ids: BTreeSet<_> = result.ids.iter().map(|id| id.as_str()).collect();
        assert_eq!(ids, BTreeSet::from(["ten", "two", "zero"]));

        let boundary = index
            .search(
                &IndexQuery::Range {
                    tenant: TenantId::parse("tenant-a").unwrap(),
                    field: "ordinal".into(),
                    lower: Some(number("9007199254740992")),
                    upper: Some(number("9007199254740993")),
                    include_lower: false,
                    include_upper: true,
                    limit: 100,
                    snapshot: CommitSeq(1),
                },
                &mut budget(),
            )
            .unwrap();
        assert_eq!(boundary.ids.len(), 1);
        assert!(boundary.ids.iter().any(|id| id.as_str() == "past-boundary"));
        let numeric_prefix = index
            .search(
                &IndexQuery::Prefix {
                    tenant: TenantId::parse("tenant-a").unwrap(),
                    field: "ordinal".into(),
                    prefix: "9".into(),
                    limit: 100,
                    snapshot: CommitSeq(1),
                },
                &mut budget(),
            )
            .unwrap();
        assert!(numeric_prefix.ids.is_empty());
        index.verify().unwrap();
    }

    #[test]
    fn prefix_seek_is_unicode_typed_stable_and_budgeted() {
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
                delta(1, "tenant-a", "z-id", &[("name", "alpha")]),
                delta(1, "tenant-a", "a-id", &[("name", "alpine")]),
                delta(1, "tenant-a", "unicode", &[("name", "\u{d7ff}tail")]),
                delta(1, "tenant-a", "next", &[("name", "\u{e000}")]),
                delta(1, "tenant-b", "foreign", &[("name", "alpha")]),
            ])
            .unwrap();
        let query = |prefix: &str, limit| IndexQuery::Prefix {
            tenant: TenantId::parse("tenant-a").unwrap(),
            field: "name".into(),
            prefix: prefix.into(),
            limit,
            snapshot: CommitSeq(1),
        };

        let stable = index.search(&query("al", 1), &mut budget()).unwrap();
        assert_eq!(
            stable
                .ids
                .iter()
                .map(ResourceId::as_str)
                .collect::<Vec<_>>(),
            vec!["a-id"]
        );
        let unicode = index.search(&query("\u{d7ff}", 10), &mut budget()).unwrap();
        assert_eq!(
            unicode
                .ids
                .iter()
                .map(ResourceId::as_str)
                .collect::<Vec<_>>(),
            vec!["unicode"]
        );

        let mut narrow = ResourceBudget::new(1, 100, Deadline::after(Duration::from_secs(1)));
        assert_eq!(
            index
                .search(&query("al", 10), &mut narrow)
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
        assert_eq!(narrow.remaining_candidates(), 1);
        let mut zero = ResourceBudget::new(0, 100, Deadline::after(Duration::from_secs(1)));
        assert!(
            index
                .search(&query("", 0), &mut zero)
                .unwrap()
                .ids
                .is_empty()
        );
        assert_eq!(zero.remaining_candidates(), 0);
        let mut expired = ResourceBudget::new(10, 100, Deadline::after(Duration::ZERO));
        assert_eq!(
            index
                .search(&query("al", 10), &mut expired)
                .unwrap_err()
                .code,
            "DEADLINE_EXCEEDED"
        );
        index.verify().unwrap();
    }

    #[test]
    fn range_validation_updates_deletes_noops_and_batch_preflight_are_atomic() {
        let provider_id = ProviderId::parse("scalar").unwrap();
        let provider = ScalarIndexProvider::new(provider_id.clone());
        let index = provider
            .create(descriptor(provider_id), b"{}")
            .unwrap()
            .finish()
            .unwrap()
            .index;
        index
            .apply(&[numeric_delta(2, "tenant-a", "resource-1", "1")])
            .unwrap();

        let mut noop = numeric_delta(3, "tenant-a", "resource-1", "999");
        noop.operation = DeltaOperation::Noop;
        index.apply(&[noop]).unwrap();
        let exact = index
            .search(
                &IndexQuery::Exact {
                    tenant: TenantId::parse("tenant-a").unwrap(),
                    field: "ordinal".into(),
                    value: "1".into(),
                    snapshot: CommitSeq(3),
                },
                &mut budget(),
            )
            .unwrap();
        assert_eq!(exact.ids.len(), 1);

        let invalid = IndexQuery::Range {
            tenant: TenantId::parse("tenant-a").unwrap(),
            field: "ordinal".into(),
            lower: Some(number("1")),
            upper: Some(string("2")),
            include_lower: true,
            include_upper: true,
            limit: 100,
            snapshot: CommitSeq(3),
        };
        assert_eq!(
            index.search(&invalid, &mut budget()).unwrap_err().code,
            "INVALID_RANGE_BOUND_TYPE"
        );
        let contradictory = IndexQuery::Range {
            tenant: TenantId::parse("tenant-a").unwrap(),
            field: "ordinal".into(),
            lower: Some(number("2")),
            upper: Some(number("1")),
            include_lower: true,
            include_upper: true,
            limit: 100,
            snapshot: CommitSeq(3),
        };
        assert!(
            index
                .search(&contradictory, &mut budget())
                .unwrap()
                .ids
                .is_empty()
        );

        let before = index.statistics().unwrap();
        assert!(
            index
                .apply(&[
                    numeric_delta(4, "tenant-a", "resource-2", "2"),
                    numeric_delta(2, "tenant-a", "resource-3", "3"),
                ])
                .is_err()
        );
        assert_eq!(index.statistics().unwrap().entries, before.entries);
        assert_eq!(index.watermark().delta_seq, CommitSeq(3));

        let mut update = numeric_delta(4, "tenant-a", "resource-1", "10");
        index.apply(&[update.clone()]).unwrap();
        update.commit_seq = CommitSeq(5);
        update.operation = DeltaOperation::Delete;
        index.apply(&[update]).unwrap();
        index.verify().unwrap();
        assert_eq!(index.statistics().unwrap().entries, 0);
    }

    #[test]
    fn temporal_batch_validation_update_delete_and_noop_are_atomic() {
        let provider_id = ProviderId::parse("scalar").unwrap();
        let provider = ScalarIndexProvider::new(provider_id.clone());
        let index = provider
            .create(descriptor(provider_id), b"{}")
            .unwrap()
            .finish()
            .unwrap()
            .index;
        index
            .apply(&[delta(
                1,
                "tenant-a",
                "resource-1",
                &[("valid_from", "10"), ("valid_to", "20")],
            )])
            .unwrap();

        let invalid = delta(
            2,
            "tenant-a",
            "invalid",
            &[("valid_from", "30"), ("valid_to", "30")],
        );
        assert_eq!(
            index
                .apply(&[
                    delta(2, "tenant-a", "would-leak", &[("valid_from", "0")]),
                    invalid.clone(),
                ])
                .unwrap_err()
                .code,
            "INVALID_INDEX_DELTA"
        );
        assert_eq!(index.watermark().delta_seq, CommitSeq(1));
        assert_eq!(index.statistics().unwrap().entries, 1);
        assert_eq!(
            index
                .search(
                    &IndexQuery::Temporal {
                        tenant: TenantId::parse("tenant-a").unwrap(),
                        valid_at: 10,
                        limit: 10,
                        snapshot: CommitSeq(1),
                    },
                    &mut budget(),
                )
                .unwrap()
                .ids
                .len(),
            1
        );

        let mut noop = invalid;
        noop.operation = DeltaOperation::Noop;
        index.apply(&[noop]).unwrap();
        let update = delta(
            3,
            "tenant-a",
            "resource-1",
            &[("valid_from", "20"), ("valid_to", "40")],
        );
        index.apply(std::slice::from_ref(&update)).unwrap();
        let at_old_end = index
            .search(
                &IndexQuery::Temporal {
                    tenant: TenantId::parse("tenant-a").unwrap(),
                    valid_at: 20,
                    limit: 10,
                    snapshot: CommitSeq(3),
                },
                &mut budget(),
            )
            .unwrap();
        assert_eq!(at_old_end.ids.len(), 1);
        let before_new_start = index
            .search(
                &IndexQuery::Temporal {
                    tenant: TenantId::parse("tenant-a").unwrap(),
                    valid_at: 19,
                    limit: 10,
                    snapshot: CommitSeq(3),
                },
                &mut budget(),
            )
            .unwrap();
        assert!(before_new_start.ids.is_empty());

        let mut delete = update;
        delete.commit_seq = CommitSeq(4);
        delete.operation = DeltaOperation::Delete;
        index.apply(&[delete]).unwrap();
        index.verify().unwrap();
        assert_eq!(index.statistics().unwrap().entries, 0);
    }

    #[test]
    fn build_freezes_base_snapshot_while_incremental_apply_advances_delta() {
        let provider_id = ProviderId::parse("scalar").unwrap();
        let provider = ScalarIndexProvider::new(provider_id.clone());
        let mut builder = provider.create(descriptor(provider_id), b"{}").unwrap();
        builder
            .ingest(&[delta(7, "tenant-a", "resource-1", &[("name", "alpha")])])
            .unwrap();
        let index = builder.finish().unwrap().index;
        assert_eq!(
            index.watermark(),
            IndexWatermark {
                base_seq: CommitSeq(7),
                delta_seq: CommitSeq(7),
                schema_generation: Generation(0),
                policy_generation: Generation(0),
            }
        );

        index
            .apply(&[delta(8, "tenant-a", "resource-2", &[("name", "beta")])])
            .unwrap();
        assert_eq!(index.watermark().base_seq, CommitSeq(7));
        assert_eq!(index.watermark().delta_seq, CommitSeq(8));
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

    #[test]
    fn build_and_apply_memory_contracts_cover_actual_secondary_structures() {
        let provider_id = ProviderId::parse("scalar").unwrap();
        let provider = ScalarIndexProvider::new(provider_id.clone());
        let single = numeric_delta(1, "tenant-a", "resource-1", "123.45");
        let single_descriptor = descriptor(provider_id.clone());
        let single_plan = provider
            .build_memory(&single_descriptor, b"{}", std::slice::from_ref(&single))
            .unwrap();
        let mut single_builder = provider.create(single_descriptor, b"{}").unwrap();
        single_builder.ingest(&[single]).unwrap();
        let single_index = single_builder.finish().unwrap().index;
        assert!(single_index.resident_memory_bytes().unwrap() <= single_plan.retained_bytes);

        let descriptor = descriptor(provider_id);
        let values = vec![
            numeric_delta(1, "tenant-a", "resource-1", "123.45"),
            delta(
                1,
                "tenant-a",
                "resource-2",
                &[("name", "知识库"), ("valid_from", "10"), ("valid_to", "20")],
            ),
        ];
        let build_plan = provider.build_memory(&descriptor, b"{}", &values).unwrap();
        let mut builder = provider.create(descriptor, b"{}").unwrap();
        builder.ingest(&values).unwrap();
        let index = builder.finish().unwrap().index;
        assert!(index.resident_memory_bytes().unwrap() <= build_plan.retained_bytes);

        let update = delta(
            2,
            "tenant-a",
            "resource-3",
            &[("name", "expanded"), ("valid_from", "-10")],
        );
        let apply_plan = index.apply_memory(std::slice::from_ref(&update)).unwrap();
        index.apply(&[update]).unwrap();
        assert!(index.resident_memory_bytes().unwrap() <= apply_plan.retained_bytes);
    }

    #[test]
    fn apply_memory_covers_every_document_hash_growth_boundary() {
        let provider_id = ProviderId::parse("scalar").unwrap();
        let provider = ScalarIndexProvider::new(provider_id.clone());
        let index = provider
            .create(descriptor(provider_id), b"{}")
            .unwrap()
            .finish()
            .unwrap()
            .index;
        for sequence in 1..=512 {
            let value = numeric_delta(
                sequence,
                "tenant-a",
                &format!("resource-{sequence:04}"),
                &sequence.to_string(),
            );
            let plan = index.apply_memory(std::slice::from_ref(&value)).unwrap();
            index.apply(&[value]).unwrap();
            assert!(index.resident_memory_bytes().unwrap() <= plan.retained_bytes);
        }
    }
}
