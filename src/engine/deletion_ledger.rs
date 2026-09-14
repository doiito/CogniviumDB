//! Durable deletion intent, point-read format, and proof reconciliation.
//!
//! The ledger deliberately does not live in `State`: retention commits write a
//! bounded record to the disk authority and readers resolve it by exact key.

pub(super) mod format;
pub(super) mod hold;
pub(super) mod reconcile;
pub(super) mod retention;
pub(super) mod retry;
pub(super) mod revision;
pub(super) mod schedule;
pub(super) mod selector;
pub(super) mod worker;

use cognivium_deletion_api::{DeletionRecord, validate_deletion_id};
use cognivium_storage_api::StorageEngine;
use cognivium_types::{CommitSeq, TenantId};

use super::{Database, Error, Result, lock_error};
use crate::engine::persistence::{resource_error, storage_error};

impl Database {
    /// Reads one durable deletion revision by exact storage key at a fixed
    /// authority head. No Engine-state or WAL scan is involved.
    pub fn deletion_record(&self, tenant: &str, deletion_id: &str) -> Result<DeletionRecord> {
        TenantId::parse(tenant).map_err(resource_error)?;
        validate_deletion_id(deletion_id).map_err(resource_error)?;
        let _commit_guard = self.lock_commit()?;
        let head = self.state.read().map_err(lock_error)?.commit_seq;
        if self.storage.head().map_err(storage_error)?.0 != head {
            return Err(Error::Conflict(
                "deletion ledger authority requires recovery".into(),
            ));
        }
        let snapshot = self
            .storage
            .snapshot(CommitSeq(head))
            .map_err(storage_error)?;
        let row = snapshot
            .get_row(&format::key(tenant, deletion_id))
            .map_err(storage_error)?
            .ok_or(Error::NotFound)?;
        format::decode(&row, tenant, deletion_id)
    }
}
