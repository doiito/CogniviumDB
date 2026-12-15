//! Test-only raw-record bridge for qualifying the encrypted security tail.
//! Product callers use typed `EncryptedDatabase` planners instead.

use super::{EncryptedDatabaseRuntime, Inner, require_commit_owners};
use crate::engine::Result;
use crate::model::IntegrationRecord;

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn test_commit_security_transaction(
        &self,
        record: IntegrationRecord,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        let mut inner = self.lock()?;
        require_commit_owners(&inner)?;
        let Inner {
            active,
            coordinator,
            transaction_memory,
            replayed,
            ..
        } = &mut *inner;
        coordinator.test_commit_security_transaction(
            &mut *replayed.wal.access()?,
            &replayed.storage,
            &mut replayed.state,
            active,
            transaction_memory,
            record,
        )
    }

    pub(in crate::engine) fn test_commit_integration(
        &self,
        record: IntegrationRecord,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        let mut inner = self.lock()?;
        require_commit_owners(&inner)?;
        let Inner {
            active,
            coordinator,
            transaction_memory,
            replayed,
            ..
        } = &mut *inner;
        coordinator.test_commit_integration(
            &mut *replayed.wal.access()?,
            &replayed.storage,
            &mut replayed.state,
            active,
            transaction_memory,
            record,
        )
    }
}
