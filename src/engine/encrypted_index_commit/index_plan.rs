//! Original Index record funding, distinct from its encoded WAL payload fee.
use super::*;
use crate::engine::indexes::generation_metadata::{add, allocation, mul, string};
use std::mem::size_of;

pub(in crate::engine) struct IndexCommitEnvelope {
    account: SharedMemoryBudget,
    charge: MemoryReservation,
}
pub(in crate::engine) struct IndexCommitOwner<O> {
    pub(super) native: O,
    account: SharedMemoryBudget,
    // Native handles/metadata and record fields must be destroyed first.
    _envelope: MemoryReservation,
}
pub(super) struct OwnedIndexRecord<O> {
    pub(super) record: DurableRecord,
    pub(super) owner: IndexCommitOwner<O>,
}

impl IndexCommitEnvelope {
    pub(in crate::engine) fn reserve(
        memory: &SharedMemoryBudget,
        tenant: &str,
        key: &str,
        digest: &str,
    ) -> Result<Self> {
        let charge = memory
            .reserve(envelope_bytes(tenant, key, digest)?)
            .map_err(index_error)?;
        Ok(Self {
            account: memory.clone(),
            charge,
        })
    }

    pub(super) fn bind<O>(self, record: DurableRecord, native: O) -> OwnedIndexRecord<O> {
        OwnedIndexRecord {
            record,
            owner: IndexCommitOwner {
                native,
                account: self.account,
                _envelope: self.charge,
            },
        }
    }
}

impl<O> OwnedIndexRecord<O> {
    pub(super) fn validate_envelope(&self) -> Result<()> {
        let record = integration_record(&self.record)?;
        let digest = record.request_digest.as_deref().ok_or_else(|| {
            Error::InvalidInput("Index commit requires its original request digest".into())
        })?;
        if envelope_bytes(&record.tenant_id, &record.idempotency_key, digest)?
            > self.owner._envelope.bytes()
        {
            return Err(Error::Backpressure {
                code: "ENCRYPTED_INDEX_ENVELOPE_MEMORY".into(),
                message: "Index record identity exceeds its original planning charge".into(),
            });
        }
        Ok(())
    }
    pub(super) fn account(&self) -> &SharedMemoryBudget {
        &self.owner.account
    }
}

impl<C, O> PreparedCommit<C, Option<Deadline>, IndexCommitOwner<O>> {
    pub(in crate::engine) fn original_index_account(&self) -> &SharedMemoryBudget {
        &self._planning.account
    }
    pub(in crate::engine) fn index_request_identity(&self) -> Result<(&str, &str, &str)> {
        let record = integration_record(&self.record)?;
        Ok((
            &record.tenant_id,
            &record.idempotency_key,
            record.request_digest.as_deref().ok_or_else(|| {
                Error::InvalidInput("Index ticket lost its original request digest".into())
            })?,
        ))
    }
}

fn envelope_bytes(tenant: &str, key: &str, digest: &str) -> Result<usize> {
    // Operation-specific metadata/handles retain their original native fee.
    // This header covers Integration/Audit/Outbox, UUIDs and ticket identity;
    // dynamic identity allocations are admitted before any corresponding clone.
    let mut bytes = add(allocation(size_of::<IntegrationRecord>())?, 4096)?;
    bytes = add(
        bytes,
        allocation(size_of::<PreparedCommit<(), Option<Deadline>, ()>>())?,
    )?;
    for (text, copies) in [(tenant, 8), (key, 4), (digest, 2)] {
        bytes = add(bytes, mul(string(text)?, copies)?)?;
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn original_index_envelope_exact_short_parent_and_unwind_keep_one_account() {
        let parent = SharedMemoryBudget::new(4 * 1024 * 1024);
        let key = "租户\\\"key".repeat(8192);
        let fee = IndexCommitEnvelope::reserve(&parent, "system", &key, "abcd").unwrap();
        let charge = parent.usage().used;
        assert!(fee.account.shares_account(&parent) && charge > key.len());
        drop(fee);
        assert_eq!(parent.usage().used, 0);
        let exact = parent.child(charge);
        let fee = IndexCommitEnvelope::reserve(&exact, "system", &key, "abcd").unwrap();
        assert_eq!(parent.usage().used, charge);
        assert!(fee.account.shares_account(&exact));
        drop(fee);
        let short = parent.child(charge - 1);
        assert!(IndexCommitEnvelope::reserve(&short, "system", &key, "abcd").is_err());
        assert_eq!(parent.usage().used, 0);
        let pressure = parent.reserve(parent.usage().limit - charge + 1).unwrap();
        assert!(IndexCommitEnvelope::reserve(&exact, "system", &key, "abcd").is_err());
        assert_eq!(exact.usage().used, 0);
        drop(pressure);
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _fee = IndexCommitEnvelope::reserve(&exact, "system", &key, "abcd").unwrap();
                panic!("original Index envelope unwind");
            }))
            .is_err()
        );
        assert_eq!(exact.usage().used, 0);
        assert_eq!(parent.usage().used, 0);
    }
}
