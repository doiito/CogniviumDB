//! Fixed disk history hints, authenticated by the native chain when consumed.
//! Coverage certifies legacy predecessors only, never a permission or root.
use super::*;
use cognivium_policy_floor::succession::{
    SecurityChainState, SecurityChainStep, advance_security_chain,
};
use cognivium_storage_api::SnapshotRow;
mod backfill;
mod codec;
#[cfg(test)]
mod tests;
pub use backfill::SecurityHistoryBackfillReport;
pub(in crate::engine) use backfill::ensure_security_history;
pub(in crate::engine) use backfill::rebuild;
const LINK_BYTES: usize = 276;
const COVERAGE_BYTES: usize = 88;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct SecurityHistoryLink {
    tenant_key: [u8; 32],
    pub current: SecurityChainState,
    pub previous: Option<SecurityChainState>,
    pub policy_digest: [u8; 32],
    pub record_fingerprint: [u8; 32],
}
impl SecurityHistoryLink {
    pub(in crate::engine) fn new(
        tenant: &str,
        previous: Option<SecurityChainState>,
        current: SecurityChainState,
        policy_digest: [u8; 32],
        record_fingerprint: [u8; 32],
    ) -> Result<Self> {
        let link = Self {
            tenant_key: codec::tenant_key(tenant),
            previous,
            current,
            policy_digest,
            record_fingerprint,
        };
        link.verify(tenant)?;
        Ok(link)
    }
    fn verify(self, tenant: &str) -> Result<()> {
        let step = SecurityChainStep {
            commit_seq: self.current.commit_seq,
            labels_root: self.current.labels_root,
            policy_digest: self.policy_digest,
            record_fingerprint: self.record_fingerprint,
        };
        if self.tenant_key != codec::tenant_key(tenant)
            || advance_security_chain(self.previous, tenant, step)
                .map_err(|_| corrupt_message("security history step is invalid"))?
                != self.current
        {
            return Err(corrupt_message(
                "security history is not in the native chain",
            ));
        }
        Ok(())
    }
}

pub(in crate::engine) fn append(
    batch: &mut MutationBatch,
    link: SecurityHistoryLink,
    source: Option<[u8; 32]>,
) -> Result<()> {
    batch.mutations.push(codec::mutation(link));
    if let Some(source) = source {
        batch
            .mutations
            .push(codec::coverage_mutation(link.current.commit_seq, source)?);
    }
    Ok(())
}

impl LocalAuthoritySnapshot {
    pub(super) fn history_link(
        &self,
        tenant: &str,
        generation: u64,
        deadline: Deadline,
    ) -> Result<Option<SecurityHistoryLink>> {
        deadline.check().map_err(read::authority_read_error)?;
        if self.requested != self.observed_head || generation == 0 {
            return Err(Error::InvalidInput(
                "security history requires a current snapshot and generation".into(),
            ));
        }
        let key = codec::key(codec::tenant_key(tenant), generation);
        let row = self
            .objects
            .get_row_with_payload_limit(
                &key,
                LINK_BYTES,
                PointBatchOptions {
                    deadline: Some(deadline),
                    observer: None,
                },
            )
            .map_err(read::authority_read_error)?;
        deadline.check().map_err(read::authority_read_error)?;
        row.map(|row| codec::decode_row(&row, tenant, generation, self.observed_head))
            .transpose()
    }
}
