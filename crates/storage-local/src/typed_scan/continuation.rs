use std::fmt;
use std::sync::Arc;

use cognivium_common::{MemoryReservation, Result, StableError};
use cognivium_storage_columnar::{ColumnCodecRegistry, TypedColumnValue};
use cognivium_types::{CommitSeq, ResourceId};

use crate::manifest::Manifest;
use crate::metadata_io::MetadataMemoryPool;

use super::contract::TypedSnapshotScanRequest;

const CONTRACT_VERSION: u16 = 1;
const MAX_RESOURCE_ID_BYTES: usize = 4_096;
const ARC_COUNTER_BYTES: usize = 2 * std::mem::size_of::<usize>();

#[derive(Clone)]
pub struct TypedScanContinuation {
    inner: Arc<ContinuationInner>,
}

struct ContinuationInner {
    contract_version: u16,
    snapshot: CommitSeq,
    manifest_generation: u64,
    manifest_fingerprint: [u8; 32],
    projection_registry_digest: [u8; 32],
    predicate_registry_digest: [u8; 32],
    query_digest: [u8; 32],
    after: ResourceId,
    _memory: MemoryReservation,
}

impl fmt::Debug for TypedScanContinuation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TypedScanContinuation")
            .field("contract_version", &self.inner.contract_version)
            .field("snapshot", &self.inner.snapshot)
            .field("manifest_generation", &self.inner.manifest_generation)
            .field("after", &self.inner.after)
            .finish_non_exhaustive()
    }
}

impl TypedScanContinuation {
    pub fn contract_version(&self) -> u16 {
        self.inner.contract_version
    }

    pub fn after(&self) -> &ResourceId {
        &self.inner.after
    }

    pub(crate) fn create(
        binding: &ContinuationBinding,
        request: &TypedSnapshotScanRequest,
        after: &ResourceId,
        memory: &MetadataMemoryPool,
    ) -> Result<Self> {
        let admitted = std::mem::size_of::<ContinuationInner>()
            .checked_add(ARC_COUNTER_BYTES)
            .and_then(|bytes| bytes.checked_add(MAX_RESOURCE_ID_BYTES))
            .ok_or_else(|| limit("typed continuation size overflows"))?;
        let mut reservation = memory.reserve(admitted)?;
        let after = after.clone();
        let retained = std::mem::size_of::<ContinuationInner>()
            .checked_add(ARC_COUNTER_BYTES)
            .and_then(|bytes| bytes.checked_add(after.allocation_bytes()))
            .ok_or_else(|| limit("typed continuation retained size overflows"))?;
        reservation
            .shrink(admitted.saturating_sub(retained))
            .map_err(|error| limit(error.message))?;
        Ok(Self {
            inner: Arc::new(ContinuationInner {
                contract_version: CONTRACT_VERSION,
                snapshot: binding.snapshot,
                manifest_generation: binding.manifest_generation,
                manifest_fingerprint: binding.manifest_fingerprint,
                projection_registry_digest: binding.projection_registry_digest,
                predicate_registry_digest: binding.predicate_registry_digest,
                query_digest: query_digest(request),
                after,
                _memory: reservation,
            }),
        })
    }

    pub(crate) fn validate(
        &self,
        binding: &ContinuationBinding,
        request: &TypedSnapshotScanRequest,
    ) -> Result<()> {
        let inner = self.inner.as_ref();
        if inner.contract_version != CONTRACT_VERSION
            || inner.snapshot != binding.snapshot
            || inner.manifest_generation != binding.manifest_generation
            || inner.manifest_fingerprint != binding.manifest_fingerprint
            || inner.projection_registry_digest != binding.projection_registry_digest
            || inner.predicate_registry_digest != binding.predicate_registry_digest
            || inner.query_digest != query_digest(request)
        {
            return Err(StableError::new(
                "INVALID_TYPED_CONTINUATION",
                "typed continuation does not match the pinned snapshot or query",
            ));
        }
        Ok(())
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        std::mem::size_of::<ContinuationInner>()
            + ARC_COUNTER_BYTES
            + self.inner.after.allocation_bytes()
    }

    pub(crate) const fn admitted_bytes() -> usize {
        std::mem::size_of::<ContinuationInner>() + ARC_COUNTER_BYTES + MAX_RESOURCE_ID_BYTES
    }

    pub(crate) fn id_bytes(&self) -> usize {
        self.inner.after.allocation_bytes()
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ContinuationBinding {
    snapshot: CommitSeq,
    manifest_generation: u64,
    manifest_fingerprint: [u8; 32],
    projection_registry_digest: [u8; 32],
    predicate_registry_digest: [u8; 32],
}

impl ContinuationBinding {
    pub(crate) fn new(
        snapshot: CommitSeq,
        manifest: &Manifest,
        codecs: &ColumnCodecRegistry,
    ) -> Result<Self> {
        let encoded = serde_json::to_vec(manifest).map_err(|error| {
            StableError::new(
                "STORAGE_MANIFEST",
                format!("cannot fingerprint typed continuation manifest: {error}"),
            )
        })?;
        Ok(Self {
            snapshot,
            manifest_generation: manifest.generation,
            manifest_fingerprint: *blake3::hash(&encoded).as_bytes(),
            projection_registry_digest: codecs.typed_projections().digest(),
            predicate_registry_digest: codecs.typed_predicates().digest(),
        })
    }
}

fn query_digest(request: &TypedSnapshotScanRequest) -> [u8; 32] {
    let selection = &request.selection;
    let predicate = &request.predicate;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.typed-scan-continuation-query.v1\0");
    hasher.update(&selection.schema_id.to_le_bytes());
    hasher.update(&selection.schema_version.to_le_bytes());
    hasher.update(&selection.generation.to_le_bytes());
    hasher.update(&selection.schema_digest);
    hasher.update(&selection.field_id.to_le_bytes());
    hasher.update(&[selection.kind as u8]);
    let algorithm = predicate.algorithm();
    hasher.update(&algorithm.id.to_le_bytes());
    hasher.update(&algorithm.version.to_le_bytes());
    hasher.update(&[predicate.kind() as u8, predicate.operator() as u8]);
    hash_bound(&mut hasher, predicate.lower());
    hash_bound(&mut hasher, predicate.upper());
    *hasher.finalize().as_bytes()
}

fn hash_bound(
    hasher: &mut blake3::Hasher,
    bound: Option<&cognivium_storage_columnar::TypedPredicateBound>,
) {
    let Some(bound) = bound else {
        hasher.update(&[0]);
        return;
    };
    hasher.update(&[1, u8::from(bound.inclusive)]);
    match &bound.value {
        TypedColumnValue::Boolean(value) => {
            hasher.update(&[1, u8::from(*value)]);
        }
        TypedColumnValue::SignedInteger(value) => {
            hasher.update(&[2]);
            hasher.update(&value.to_le_bytes());
        }
        TypedColumnValue::FiniteFloat(value) => {
            hasher.update(&[3]);
            hasher.update(&value.bits().to_le_bytes());
        }
        TypedColumnValue::TimestampMillis(value) => {
            hasher.update(&[4]);
            hasher.update(&value.to_le_bytes());
        }
        TypedColumnValue::Utf8String(value) => hash_bytes(hasher, 5, value.as_bytes()),
        TypedColumnValue::ResourceReference(value) => hash_bytes(hasher, 6, value.as_bytes()),
        TypedColumnValue::UnsignedInteger(value) => {
            hasher.update(&[7]);
            hasher.update(&value.to_le_bytes());
        }
    }
}

fn hash_bytes(hasher: &mut blake3::Hasher, tag: u8, value: &[u8]) {
    hasher.update(&[tag]);
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_SCAN_LIMIT", message)
}
