//! Read actual authenticated expiry records from one selected failure prefix.
use super::*;
use crate::model::{DurableRecord, ManagementOperation};
use cognivium_types::CommitSeq;

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn test_observation_expiry_committed_prefix(
        &self,
        after: u64,
        tenant: &str,
        cutoff: TimestampMillis,
    ) -> Result<(u64, usize)> {
        let (storage, memory, head) = {
            let inner = self.lock()?;
            inner.coordinator.require_healthy()?;
            let head = inner.replayed.state.commit_seq;
            if head < after || head - after > 2 {
                return Err(Error::InvalidInput(
                    "selected failure exceeds its two-batch diagnostic bound".into(),
                ));
            }
            (
                inner.replayed.storage.clone(),
                inner.transaction_memory.clone(),
                head,
            )
        };
        let _frame = memory.reserve(4096).map_err(storage_error)?;
        let authority = crate::engine::authority::AuthorityRepository::capture_authority(
            storage.as_ref(),
            head,
            head,
        )?;
        let mut reaped = 0usize;
        authority.visit_durable_records(
            CommitSeq(after),
            CommitSeq(head),
            1,
            &memory,
            Deadline::after(Duration::from_secs(30)),
            &mut |record| {
                let DurableRecord::Management(record) = record else {
                    return Err(Error::Conflict(
                        "selected prefix contains a foreign durable kind".into(),
                    ));
                };
                let ManagementOperation::ExpireObservationBatch {
                    cutoff: actual,
                    transitions,
                } = &record.operation
                else {
                    return Err(Error::Conflict(
                        "selected prefix is not an expiry batch".into(),
                    ));
                };
                if record.tenant_id != tenant || *actual != cutoff {
                    return Err(Error::Conflict(
                        "selected expiry prefix identity differs".into(),
                    ));
                }
                crate::engine::observation_quarantine::validate_expiry_batch_request(
                    tenant,
                    cutoff,
                    transitions,
                )?;
                reaped = reaped.checked_add(transitions.len()).ok_or_else(|| {
                    Error::InvalidInput("selected expiry prefix count overflow".into())
                })?;
                Ok(())
            },
        )?;
        Ok((head, reaped))
    }
}
