use super::super::anchor;
use super::*;

pub(in crate::engine) struct AnchorAdmission {
    previous: Watermark,
    previous_security: ObjectSecurityState,
    revision: u64,
    next_revision: u64,
    next: PersistentMap<[u8; 32], Entry>,
    fingerprint: [u8; 32],
    response: (String, u64),
    _ownership: MemoryReservation,
}
impl AnchorAdmission {
    pub(super) fn history_link(&self, tenant: &str) -> Result<authority::SecurityHistoryLink> {
        history_link(
            tenant,
            Some(self.previous_security),
            &self.next,
            self.fingerprint,
        )
    }
}
impl std::fmt::Debug for AnchorAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnchorAdmission").finish_non_exhaustive()
    }
}
impl PolicyCatalog {
    pub(super) fn prepare_anchor(&self, record: &IntegrationRecord) -> Result<AnchorAdmission> {
        let ownership = anchor::validate_record(record, &self.parent_memory)?;
        let IntegrationOperation::BindObjectSecurityAnchor { binding } = &record.operation else {
            return Err(corrupt_message("unexpected anchor operation"));
        };
        let previous = self
            .watermark(&record.tenant_id)?
            .ok_or_else(|| corrupt_message("anchor binding requires a policy"))?;
        let previous_security = self
            .security_state(&record.tenant_id)?
            .ok_or_else(|| corrupt_message("anchor binding has no predecessor"))?;
        if self.anchor_authority(&record.tenant_id)?.is_some()
            || binding.predecessor != previous_security.predecessor()
            || binding.policy_generation != previous.generation
            || binding.policy_digest != previous.digest
        {
            return Err(corrupt_message(
                "anchor binding predecessor differs or is already bound",
            ));
        }
        let fingerprint = anchor::fingerprint(record)?;
        let security = ObjectSecurityState::advance(
            Some(previous_security),
            &record.tenant_id,
            record.commit_seq,
            previous.digest,
            previous_security.labels_root(),
            fingerprint,
        )?;
        let mut next = self.entries.clone();
        let legacy_link_commit = self
            .entry(&record.tenant_id)?
            .map_or(0, |entry| entry.legacy_link_commit);
        next.try_insert_with(
            *blake3::hash(record.tenant_id.as_bytes()).as_bytes(),
            512,
            || Entry {
                tenant: record.tenant_id.clone(),
                watermark: previous,
                security,
                neutral_epoch: None,
                anchor: Some(anchor::authority_digest(&binding.authority)),
                legacy_link_commit,
            },
        )
        .map_err(validation::memory_error)?;
        let next_revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| corrupt_message("anchor catalog revision exhausted"))?;
        Ok(AnchorAdmission {
            previous,
            previous_security,
            revision: self.revision,
            next_revision,
            next,
            fingerprint,
            response: (anchor::identity(&record.tenant_id, &binding.authority), 1),
            _ownership: ownership,
        })
    }
    pub(super) fn apply_anchor(
        &mut self,
        ready: AnchorAdmission,
        record: &IntegrationRecord,
    ) -> Result<(String, u64)> {
        if !ready.next.budget().shares_account(self.entries.budget())
            || self.revision != ready.revision
            || self.watermark(&record.tenant_id)? != Some(ready.previous)
            || self.security_state(&record.tenant_id)? != Some(ready.previous_security)
            || self.anchor_authority(&record.tenant_id)?.is_some()
            || anchor::fingerprint(record)? != ready.fingerprint
        {
            return Err(corrupt_message(
                "anchor admission no longer matches durable state",
            ));
        }
        self.entries = ready.next;
        self.revision = ready.next_revision;
        Ok(ready.response)
    }
}
