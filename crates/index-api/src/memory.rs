//! Architecture-stable allocation ownership estimates for index providers.

use cognivium_common::{Result, StableError};

use crate::{ArtifactSnapshot, IndexDelta, OrderedScalar};

pub const ALLOCATION_OVERHEAD_V1: u64 = 32;
pub const BTREE_ENTRY_OVERHEAD_V1: u64 = 192;
pub const HASH_ENTRY_OVERHEAD_V1: u64 = 96;
pub const INDEX_DELTA_INLINE_V1: u64 = 384;
pub const INDEX_OWNER_OVERHEAD_V1: u64 = 512;
pub const VECTOR_INLINE_ELEMENT_V1: u64 = 32;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct IndexMemoryEstimate {
    pub peak_bytes: u64,
    pub retained_bytes: u64,
}

impl IndexMemoryEstimate {
    pub fn new(peak_bytes: u64, retained_bytes: u64) -> Result<Self> {
        let value = Self {
            peak_bytes,
            retained_bytes,
        };
        value.validate()?;
        Ok(value)
    }

    pub fn retained(bytes: u64) -> Self {
        Self {
            peak_bytes: bytes,
            retained_bytes: bytes,
        }
    }

    pub fn validate(self) -> Result<Self> {
        if self.peak_bytes < self.retained_bytes {
            return Err(contract("peak bytes are below retained bytes"));
        }
        Ok(self)
    }

    pub fn with_owner_overhead(self) -> Result<Self> {
        self.validate()?;
        Self::new(
            checked_add(self.peak_bytes, INDEX_OWNER_OVERHEAD_V1)?,
            checked_add(self.retained_bytes, INDEX_OWNER_OVERHEAD_V1)?,
        )
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemoryEstimator {
    bytes: u64,
}

impl MemoryEstimator {
    pub const fn new() -> Self {
        Self { bytes: 0 }
    }

    pub const fn bytes(self) -> u64 {
        self.bytes
    }

    pub fn add(&mut self, bytes: u64) -> Result<&mut Self> {
        self.bytes = checked_add(self.bytes, bytes)?;
        Ok(self)
    }

    pub fn add_product(&mut self, count: u64, bytes: u64) -> Result<&mut Self> {
        self.add(checked_mul(count, bytes)?)
    }

    pub fn add_allocation(&mut self, payload_bytes: u64) -> Result<&mut Self> {
        if payload_bytes != 0 {
            self.add(checked_add(payload_bytes, ALLOCATION_OVERHEAD_V1)?)?;
        }
        Ok(self)
    }

    pub fn add_string_len(&mut self, bytes: usize) -> Result<&mut Self> {
        self.add_allocation(to_u64(bytes)?)
    }

    pub fn add_string_capacity(&mut self, bytes: usize) -> Result<&mut Self> {
        self.add_allocation(to_u64(bytes)?)
    }

    pub fn add_vec_capacity(&mut self, capacity: usize, element_bytes: u64) -> Result<&mut Self> {
        self.add_allocation(checked_mul(to_u64(capacity)?, element_bytes)?)
    }

    pub fn add_btree_entries(&mut self, count: usize) -> Result<&mut Self> {
        self.add_product(to_u64(count)?, BTREE_ENTRY_OVERHEAD_V1)
    }

    pub fn add_hash_entries(&mut self, capacity: usize) -> Result<&mut Self> {
        self.add_product(to_u64(capacity)?, HASH_ENTRY_OVERHEAD_V1)
    }
}

pub fn checked_add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right).ok_or_else(size_overflow)
}

pub fn checked_mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right).ok_or_else(size_overflow)
}

pub fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| size_overflow())
}

pub fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value)
        .ok()
        .filter(|value| *value <= isize::MAX as usize)
        .ok_or_else(size_overflow)
}

pub fn artifact_files_memory_bytes(snapshot: &ArtifactSnapshot) -> Result<u64> {
    artifact_file_map_memory_bytes(
        snapshot
            .files
            .iter()
            .map(|(name, bytes)| (name.len(), bytes.capacity())),
    )
}

pub fn artifact_file_map_memory_bytes(
    files: impl IntoIterator<Item = (usize, usize)>,
) -> Result<u64> {
    let mut estimator = MemoryEstimator::new();
    let mut count = 0_usize;
    for (name_bytes, payload_capacity) in files {
        count = count.checked_add(1).ok_or_else(size_overflow)?;
        estimator.add_string_len(name_bytes)?;
        estimator.add_allocation(to_u64(payload_capacity)?)?;
    }
    estimator.add_btree_entries(count)?;
    Ok(estimator.bytes())
}

pub fn index_delta_memory_bytes(delta: &IndexDelta) -> Result<u64> {
    let mut estimator = MemoryEstimator::new();
    estimator.add(INDEX_DELTA_INLINE_V1)?;
    estimator.add_string_len(delta.tenant.as_str().len())?;
    estimator.add_string_len(delta.resource_id.as_str().len())?;
    estimator.add_btree_entries(delta.fields.len())?;
    for (field, value) in &delta.fields {
        estimator.add_string_len(field.len())?;
        estimator.add_string_len(value.len())?;
    }
    estimator.add_btree_entries(delta.ordered_fields.len())?;
    for (field, value) in &delta.ordered_fields {
        estimator.add_string_len(field.len())?;
        estimator.add_allocation(to_u64(value.allocation_bytes())?)?;
        if matches!(value, OrderedScalar::Number(_)) {
            estimator.add(24)?;
        }
    }
    if let Some(text) = &delta.text {
        estimator.add_string_len(text.len())?;
    }
    if let Some(vector) = &delta.vector {
        estimator.add_vec_capacity(vector.len(), 4)?;
    }
    estimator.add_vec_capacity(delta.links.len(), VECTOR_INLINE_ELEMENT_V1)?;
    for link in &delta.links {
        estimator.add_string_len(link.as_str().len())?;
    }
    if let Some(graph) = &delta.graph {
        estimator.add(96)?;
        estimator.add_string_len(graph.source.as_str().len())?;
        if let Some(destination) = &graph.destination {
            estimator.add_string_len(destination.as_str().len())?;
        }
        estimator.add_string_len(graph.relationship_type.len())?;
    }
    Ok(estimator.bytes())
}

pub fn index_deltas_memory_bytes(deltas: &[IndexDelta]) -> Result<u64> {
    deltas.iter().try_fold(0_u64, |total, delta| {
        checked_add(total, index_delta_memory_bytes(delta)?)
    })
}

pub fn contract(message: impl Into<String>) -> StableError {
    StableError::new("INDEX_MEMORY_CONTRACT", message)
}

pub fn contract_required(subject: &str) -> StableError {
    contract(format!(
        "{subject} does not implement the index memory contract"
    ))
}

fn size_overflow() -> StableError {
    StableError::new(
        "INDEX_MEMORY_SIZE",
        "index memory estimate exceeds the supported address space",
    )
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use cognivium_types::{CommitSeq, ResourceId, TenantId};

    use super::*;
    use crate::{DeltaOperation, GraphEdgeDelta};

    fn delta() -> IndexDelta {
        IndexDelta {
            commit_seq: CommitSeq(7),
            tenant: TenantId::parse("tenant").unwrap(),
            resource_id: ResourceId::parse("resource").unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::from([("kind".into(), "claim".into())]),
            ordered_fields: BTreeMap::from([(
                "score".into(),
                OrderedScalar::Number(crate::OrderedNumber::parse("123.45").unwrap()),
            )]),
            text: Some("knowledge".into()),
            vector: Some(vec![1.0, 2.0]),
            prior_vector_presence: None,
            links: vec![ResourceId::parse("linked").unwrap()],
            graph: Some(GraphEdgeDelta {
                source: ResourceId::parse("source").unwrap(),
                destination: Some(ResourceId::parse("destination").unwrap()),
                relationship_type: "supports".into(),
                valid_from: 0,
                valid_to: None,
            }),
        }
    }

    #[test]
    fn estimate_validation_and_arithmetic_fail_closed() {
        assert_eq!(
            IndexMemoryEstimate::new(1, 2).unwrap_err().code,
            "INDEX_MEMORY_CONTRACT"
        );
        assert_eq!(
            checked_add(u64::MAX, 1).unwrap_err().code,
            "INDEX_MEMORY_SIZE"
        );
        assert_eq!(
            checked_mul(u64::MAX, 2).unwrap_err().code,
            "INDEX_MEMORY_SIZE"
        );
        assert_eq!(to_usize(u64::MAX).unwrap_err().code, "INDEX_MEMORY_SIZE");
    }

    #[test]
    fn delta_charge_is_deterministic_and_content_monotonic() {
        let value = delta();
        let base = index_delta_memory_bytes(&value).unwrap();
        assert_eq!(base, index_delta_memory_bytes(&value).unwrap());
        let mut larger = value;
        larger.text.as_mut().unwrap().push_str(" and evidence");
        larger.vector.as_mut().unwrap().extend([3.0, 4.0]);
        assert!(index_delta_memory_bytes(&larger).unwrap() > base);
    }

    #[test]
    fn artifact_charge_counts_capacity_names_and_nodes() {
        let one = artifact_file_map_memory_bytes([(1, 10)]).unwrap();
        let larger = artifact_file_map_memory_bytes([(1, 10), (5, 100)]).unwrap();
        assert!(one >= 10);
        assert!(larger > one);
    }
}
