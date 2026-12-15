//! Native management of trusted labels. These staged management receipts never
//! grant data access; independent floor activation and query consumption differ.
use super::*;
use cognivium_authenticated_map::{
    AuthenticatedProof, AuthenticatedValues, MapKey, PreparedUpdate,
};
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_policy::{ObjectKind, ResourceView};
use std::mem;

mod atomic_create;
mod body;
mod principal;
mod recovery;
mod resource_write;
mod verify;
mod write_admission;
pub(in crate::engine) use verify::verify_roots;
pub(in crate::engine) use write_admission::authorization as resource_write_authorization;
mod runtime;
pub(in crate::engine) use recovery::validate_target_history;
pub(in crate::engine) use resource_write::{
    PreparedResourceWriteAuthorization, fingerprint as resource_write_fingerprint,
    prepare as prepare_resource_write_authorization,
};
#[cfg(test)]
pub(in crate::engine) mod tests;
mod transition;

pub(in crate::engine) struct QueryLabels {
    pub value: StoredObjectLabels,
    _owner: MemoryReservation,
}
pub(in crate::engine) struct QueryLabelBatch {
    values: AuthenticatedValues,
    memory: SharedMemoryBudget,
}
impl QueryLabelBatch {
    pub(in crate::engine) fn decode(
        &self,
        index: usize,
        tenant: &str,
        target: &ObjectLabelTarget,
    ) -> Result<Option<QueryLabels>> {
        let raw = self
            .values
            .value(index)
            .ok_or_else(|| corrupt_message("query label batch index is outside its proof"))?;
        raw.map(|value| decode_query_label(value, tenant, target, &self.memory))
            .transpose()
    }
}
pub(in crate::engine) fn query_labels(
    db: &Database,
    tenant: &str,
    target: &ObjectLabelTarget,
    head: u64,
    security: ObjectSecurityState,
    memory: &SharedMemoryBudget,
    work: &mut ResourceBudget,
) -> Result<Option<QueryLabels>> {
    body::validate_target(target)?;
    let owner = memory
        .reserve(OWNED_BYTES)
        .map_err(|_| Error::Backpressure {
            code: "OBJECT_LABEL_MEMORY".into(),
            message: "query label decoder capacity exhausted".into(),
        })?;
    let snapshot = db
        .storage
        .snapshot(CommitSeq(head))
        .map_err(storage_error)?;
    let source = cognivium_authenticated_map_storage::SnapshotNodeSource::new(
        snapshot.as_ref(),
        CommitSeq(head),
        None,
    );
    let proof = AuthenticatedProof::load(
        security.labels_root(),
        label_key(tenant, target)?,
        &source,
        memory,
        work,
    )
    .map_err(map_error)?;
    let value = proof
        .value()
        .map(|value| body::decode(value, tenant, target))
        .transpose()?;
    Ok(value.map(|value| QueryLabels {
        value,
        _owner: owner,
    }))
}

pub(in crate::engine) fn query_labels_batch(
    db: &Database,
    tenant: &str,
    targets: &[&ObjectLabelTarget],
    head: u64,
    security: ObjectSecurityState,
    memory: &SharedMemoryBudget,
    work: &mut ResourceBudget,
) -> Result<QueryLabelBatch> {
    let _key_owner = reserve_batch_keys(memory, targets.len())?;
    let mut keys = Vec::new();
    keys.try_reserve_exact(targets.len())
        .map_err(|_| Error::Backpressure {
            code: "OBJECT_LABEL_MEMORY".into(),
            message: "query label batch key capacity exhausted".into(),
        })?;
    for target in targets {
        body::validate_target(target)?;
        keys.push(label_key(tenant, target)?);
    }
    let snapshot = db
        .storage
        .snapshot(CommitSeq(head))
        .map_err(storage_error)?;
    let source = cognivium_authenticated_map_storage::SnapshotNodeSource::new(
        snapshot.as_ref(),
        CommitSeq(head),
        None,
    );
    let values = AuthenticatedValues::load(security.labels_root(), &keys, &source, memory, work)
        .map_err(map_error)?;
    Ok(QueryLabelBatch {
        values,
        memory: memory.clone(),
    })
}

fn reserve_batch_keys(memory: &SharedMemoryBudget, count: usize) -> Result<MemoryReservation> {
    let bytes = batch_key_owned_bytes(count)?;
    memory
        .reserve(bytes)
        .map_err(|_| object_label_memory("query label batch key capacity exhausted"))
}

fn batch_key_owned_bytes(count: usize) -> Result<usize> {
    count
        .checked_mul(mem::size_of::<MapKey>())
        .and_then(|bytes| bytes.checked_add(ALLOCATION_OVERHEAD_BYTES))
        .ok_or_else(|| object_label_memory("query label batch key capacity overflows"))
}

fn decode_query_label(
    raw: &[u8],
    tenant: &str,
    target: &ObjectLabelTarget,
    memory: &SharedMemoryBudget,
) -> Result<QueryLabels> {
    let bytes = query_label_decode_owned_bytes(raw.len())?;
    let owner = memory
        .reserve(bytes)
        .map_err(|_| object_label_memory("query label decoder capacity exhausted"))?;
    let value = body::decode(raw, tenant, target)?;
    Ok(QueryLabels {
        value,
        _owner: owner,
    })
}

fn query_label_decode_owned_bytes(raw_bytes: usize) -> Result<usize> {
    raw_bytes
        .checked_mul(LABEL_DECODE_WIRE_MULTIPLIER)
        .and_then(|bytes| bytes.checked_add(mem::size_of::<StoredObjectLabels>()))
        .and_then(|bytes| bytes.checked_add(ALLOCATION_OVERHEAD_BYTES))
        .ok_or_else(|| object_label_memory("query label decoder capacity overflows"))
}

fn object_label_memory(message: &'static str) -> Error {
    Error::Backpressure {
        code: "OBJECT_LABEL_MEMORY".into(),
        message: message.into(),
    }
}

pub(in crate::engine) use atomic_create::fingerprint as created_fingerprint;
pub(in crate::engine) use atomic_create::{append_created_nodes, prepare_created_transition};
pub use principal::{ObjectLabelCapabilities, ObjectLabelPrincipal, ObjectLabelRequestScope};
pub use runtime::ObjectLabelLease;
pub(in crate::engine) use runtime::{created_application, load_at};
pub(in crate::engine) use transition::fingerprint as record_fingerprint;
pub(in crate::engine) use transition::{PreparedLabelTransition, append_nodes, prepare_transition};

const MANAGE_ACTION: &str = "security.labels.manage";
const READ_ACTION: &str = "security.labels.read";
const OWNED_BYTES: usize = 8 * 1024 * 1024;
const MAX_RECORD_BYTES: usize = 256 * 1024;
const LABEL_DECODE_WIRE_MULTIPLIER: usize = 64;
const ALLOCATION_OVERHEAD_BYTES: usize = 4 * mem::size_of::<usize>();

fn reserve(memory: &SharedMemoryBudget) -> Result<MemoryReservation> {
    memory
        .reserve(OWNED_BYTES)
        .map_err(|_| Error::Backpressure {
            code: "OBJECT_LABEL_MEMORY".into(),
            message: "trusted label shared memory capacity exhausted".into(),
        })
}
pub(in crate::engine) fn reserve_write_planning(
    memory: &SharedMemoryBudget,
) -> Result<MemoryReservation> {
    reserve(memory)
}
fn work(deadline: Deadline) -> ResourceBudget {
    ResourceBudget::new(
        4096,
        cognivium_authenticated_map::MAXIMUM_PROOF_BYTES as u64,
        deadline,
    )
}
fn map_error(error: cognivium_authenticated_map::MapError) -> Error {
    use cognivium_authenticated_map::MapError;
    match error {
        MapError::DeadlineExceeded => Error::DeadlineExceeded,
        MapError::MemoryBudgetExceeded => Error::Backpressure {
            code: "OBJECT_LABEL_MEMORY".into(),
            message: "trusted label shared memory capacity exhausted".into(),
        },
        MapError::WorkBudgetExceeded => Error::Backpressure {
            code: "OBJECT_LABEL_BUDGET".into(),
            message: "trusted label resource budget exhausted".into(),
        },
        MapError::InvalidNode => corrupt_message("trusted label authenticated node is invalid"),
        MapError::InvalidProof => corrupt_message("trusted label authenticated proof is invalid"),
        MapError::BoundaryExceeded => {
            corrupt_message("trusted label authenticated proof exceeds its boundary")
        }
        MapError::SourceUnavailable => {
            corrupt_message("trusted label authenticated node source is unavailable")
        }
        MapError::Unsupported => {
            corrupt_message("trusted label authenticated node source is unsupported")
        }
    }
}
pub(in crate::engine) fn label_key(tenant: &str, target: &ObjectLabelTarget) -> Result<[u8; 32]> {
    body::validate_target(target)?;
    authority::object_identity_key(tenant, target.kind, &target.id)
}
pub(in crate::engine) fn identity(tenant: &str, target: &ObjectLabelTarget) -> Result<String> {
    Ok(format!(
        "object-label:{}",
        blake3::Hash::from_bytes(label_key(tenant, target)?).to_hex()
    ))
}
fn check_deadline(deadline: Deadline) -> Result<()> {
    deadline.check().map_err(|_| Error::DeadlineExceeded)
}
