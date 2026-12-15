//! Fixed-size current identity authority. This is existence, never an access grant.
use super::*;
use cognivium_policy::ObjectKind;
use serde::{Deserialize, Serialize};

mod codec;
mod derive;
#[cfg(test)]
pub(in crate::engine::authority) mod tests;

pub(in crate::engine) use codec::key_digest;

pub(in crate::engine) fn verify_current_coverage(
    storage: &LocalStorage,
    head: u64,
    deadline: Deadline,
) -> Result<()> {
    if head == 0 {
        return Ok(());
    }
    let snapshot = storage.snapshot(CommitSeq(head)).map_err(storage_error)?;
    codec::validate_snapshot_coverage(snapshot.as_ref(), head, deadline)?;
    Ok(())
}
pub(super) use codec::{coverage_mutation, needs_migration, validate_coverage};
pub(super) use derive::visit;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::engine) struct ObjectIdentity {
    pub kind: ObjectKind,
    pub version: u64,
    pub commit_seq: u64,
    pub deleted: bool,
}

/// Transient migration input only; disk rows retain no owned identity strings.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct IdentityEvent {
    pub tenant: String,
    pub id: String,
    pub identity: ObjectIdentity,
}

impl IdentityEvent {
    pub(super) fn digest(&self) -> Result<[u8; 32]> {
        key_digest(&self.tenant, self.identity.kind, &self.id)
    }

    pub(super) fn mutation(&self) -> Result<Mutation> {
        codec::mutation(&self.tenant, &self.id, self.identity)
    }
}

pub(super) fn append(record: &DurableRecord, mutations: &mut Vec<Mutation>) -> Result<()> {
    visit(record, &mut |event| {
        mutations.push(event.mutation()?);
        Ok(())
    })
}

impl LocalAuthoritySnapshot {
    pub(super) fn read_object_identity(
        &self,
        tenant: &str,
        kind: ObjectKind,
        id: &str,
        deadline: Deadline,
    ) -> Result<ObjectIdentity> {
        self.read_identity_at(tenant, kind, id, deadline, false, None)
    }

    pub(in crate::engine::authority) fn read_identity_at(
        &self,
        tenant: &str,
        kind: ObjectKind,
        id: &str,
        deadline: Deadline,
        verified_history: bool,
        prefix_source: Option<[u8; 32]>,
    ) -> Result<ObjectIdentity> {
        deadline.check().map_err(read::authority_read_error)?;
        if !verified_history && self.requested != self.observed_head {
            return Err(Error::Conflict(
                "security identity requires the current snapshot".into(),
            ));
        }
        let digest = key_digest(tenant, kind, id)?;
        if self.requested == 0 {
            return Err(Error::NotFound);
        }
        let source =
            codec::validate_snapshot_coverage(self.objects.as_ref(), self.requested, deadline)?;
        if prefix_source.is_some_and(|expected| source != expected) {
            return Err(corrupt_message(
                "identity source differs from verified WAL prefix",
            ));
        }
        let key = codec::key(digest);
        let row = self
            .objects
            .get_row_with_payload_limit(
                &key,
                codec::IDENTITY_BYTES,
                PointBatchOptions {
                    deadline: Some(deadline),
                    observer: None,
                },
            )
            .map_err(read::authority_read_error)?
            .ok_or(Error::NotFound)?;
        let identity = codec::decode(&row, digest, kind, self.requested)?;
        deadline.check().map_err(read::authority_read_error)?;
        Ok(identity)
    }
}
