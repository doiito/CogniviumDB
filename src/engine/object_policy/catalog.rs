use super::*;
use cognivium_common::{MemoryReservation, Retained, SharedMemoryBudget};
use cognivium_persistent_map::PersistentMap;
mod anchors;
mod labels;
mod resource_write;
pub(in crate::engine) use labels::SecurityAdmission;
pub(in crate::engine) use resource_write::ResourceWriteAdmission;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Watermark {
    pub generation: u64,
    pub commit_seq: u64,
    pub digest: [u8; 32],
    pub creation_defaults_digest: Option<[u8; 32]>,
    pub source_bytes: usize,
    pub record_bytes: usize,
    pub record_fingerprint: [u8; 32],
}

#[derive(Debug)]
struct Entry {
    tenant: String,
    watermark: Watermark,
    security: ObjectSecurityState,
    neutral_epoch: Option<Arc<Retained<ObjectSecurityState>>>,
    anchor: Option<[u8; 32]>,
    legacy_link_commit: u64,
}
impl Entry {
    fn decision_epoch(&self) -> ObjectSecurityState {
        self.neutral_epoch
            .as_ref()
            .map_or(self.security, |epoch| ***epoch)
    }
}

#[derive(Clone)]
pub(in crate::engine) struct PolicyCatalog {
    entries: PersistentMap<[u8; 32], Entry>,
    revision: u64,
    labels_present: bool,
    pub(super) parent_memory: SharedMemoryBudget,
}

impl std::fmt::Debug for PolicyCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PolicyCatalog")
            .field("tenants", &self.entries.len())
            .field("memory", &self.entries.budget().usage())
            .finish()
    }
}

impl Default for PolicyCatalog {
    fn default() -> Self {
        Self::with_parent(&SharedMemoryBudget::new(128 * 1024 * 1024))
    }
}

impl PolicyCatalog {
    pub(in crate::engine) fn history_shape(&self) -> Result<(u64, u64)> {
        let mut required = 0;
        let mut records = 0_u64;
        for entry in self.entries.cursor() {
            required = required.max(entry.value.legacy_link_commit);
            records = records
                .checked_add(entry.value.security.generation())
                .ok_or_else(|| corrupt_message("security history shape overflows"))?;
        }
        Ok((required, records))
    }
    pub(in crate::engine) fn verify_same_history(&self, other: &Self) -> Result<()> {
        if self.entries.len() != other.entries.len() {
            return Err(corrupt_message("security history tenant set differs"));
        }
        for entry in self.entries.cursor() {
            let expected = &entry.value;
            let actual = other
                .entry(&expected.tenant)?
                .ok_or_else(|| corrupt_message("security history tenant is missing"))?;
            if expected.watermark != actual.watermark
                || expected.security != actual.security
                || expected.decision_epoch() != actual.decision_epoch()
                || expected.anchor != actual.anchor
                || expected.legacy_link_commit != actual.legacy_link_commit
            {
                return Err(corrupt_message("security history catalog differs"));
            }
        }
        Ok(())
    }
    pub(in crate::engine) fn history_link(
        &self,
        tenant: &str,
        previous: Option<ObjectSecurityState>,
        fingerprint: [u8; 32],
    ) -> Result<authority::SecurityHistoryLink> {
        history_link(tenant, previous, &self.entries, fingerprint)
    }
    pub(in crate::engine) fn anchor_authority(&self, tenant: &str) -> Result<Option<[u8; 32]>> {
        Ok(self.entry(tenant)?.and_then(|e| e.anchor))
    }
    pub(in crate::engine) fn governs_resource_writes(&self, tenant: &str) -> Result<bool> {
        Ok(self
            .entry(tenant)?
            .is_some_and(|entry| entry.anchor.is_some()))
    }
    pub(in crate::engine) fn has_labels(&self) -> bool {
        self.labels_present
    }
    pub(in crate::engine) fn visit_security(
        &self,
        visitor: &mut dyn FnMut(&str, ObjectSecurityState) -> Result<()>,
    ) -> Result<()> {
        for entry in self.entries.cursor() {
            visitor(&entry.value.tenant, entry.value.security)?;
        }
        Ok(())
    }
    pub(in crate::engine) fn with_parent(parent: &SharedMemoryBudget) -> Self {
        Self {
            entries: PersistentMap::new(parent.child(CATALOG_MEMORY_BYTES)),
            parent_memory: parent.clone(),
            revision: 0,
            labels_present: false,
        }
    }

    pub(super) fn watermark(&self, tenant: &str) -> Result<Option<Watermark>> {
        Ok(self.entry(tenant)?.map(|e| e.watermark))
    }

    pub(in crate::engine) fn security_state(
        &self,
        tenant: &str,
    ) -> Result<Option<ObjectSecurityState>> {
        Ok(self.entry(tenant)?.map(|e| e.security))
    }

    pub(in crate::engine) fn decision_epoch(
        &self,
        tenant: &str,
    ) -> Result<Option<ObjectSecurityState>> {
        Ok(self.entry(tenant)?.map(Entry::decision_epoch))
    }

    fn entry(&self, tenant: &str) -> Result<Option<&Entry>> {
        let entry = self.entries.get(blake3::hash(tenant.as_bytes()).as_bytes());
        if entry.is_some_and(|e| e.tenant != tenant) {
            return Err(corrupt_message("object-policy tenant key collision"));
        }
        Ok(entry)
    }

    pub(in crate::engine) fn prepare(&self, record: &IntegrationRecord) -> Result<PolicyAdmission> {
        let (mark, ownership) = validation::validate_record(record, &self.parent_memory)?;
        let publication = record
            .operation
            .policy_publication()
            .ok_or_else(|| corrupt_message("unexpected policy admission operation"))?;
        let previous = self.watermark(&record.tenant_id)?;
        let previous_security = self.security_state(&record.tenant_id)?;
        let anchor = self.anchor_authority(&record.tenant_id)?;
        match &record.operation {
            IntegrationOperation::PublishObjectPolicy { .. } if anchor.is_some() => {
                return Err(corrupt_message(
                    "bound security authority forbids unlinked policy publication",
                ));
            }
            IntegrationOperation::PublishLinkedObjectPolicy { publication }
                if anchor.is_none()
                    || previous_security.map(ObjectSecurityState::predecessor)
                        != Some(publication.predecessor) =>
            {
                return Err(corrupt_message(
                    "linked policy security predecessor differs",
                ));
            }
            _ => {}
        }
        if publication.expected_generation != previous.map(|w| w.generation)
            || previous
                .is_some_and(|w| mark.generation <= w.generation || mark.commit_seq <= w.commit_seq)
            || (previous.is_none() && !publication.bootstrap_authority)
        {
            return Err(corrupt_message(
                "object-policy generation predecessor differs",
            ));
        }
        if previous.is_none() && self.entries.len() >= MAXIMUM_TENANTS {
            return Err(Error::Backpressure {
                code: "OBJECT_POLICY_TENANT_LIMIT".into(),
                message: "object-policy tenant capacity exhausted".into(),
            });
        }
        let mut next = self.entries.clone();
        let legacy_link_commit = if matches!(
            record.operation,
            IntegrationOperation::PublishObjectPolicy { .. }
        ) && previous_security.is_some()
        {
            record.commit_seq
        } else {
            self.entry(&record.tenant_id)?
                .map_or(0, |entry| entry.legacy_link_commit)
        };
        let security = ObjectSecurityState::advance(
            previous_security,
            &record.tenant_id,
            mark.commit_seq,
            mark.digest,
            previous_security.map_or_else(
                cognivium_authenticated_map::empty_root,
                ObjectSecurityState::labels_root,
            ),
            mark.record_fingerprint,
        )?;
        // Immutable AVL entries/path nodes and the owned tenant are allocated
        // under the shared parent before WAL. Apply only swaps prepared roots.
        next.try_insert_with(
            *blake3::hash(record.tenant_id.as_bytes()).as_bytes(),
            512,
            || Entry {
                tenant: record.tenant_id.clone(),
                watermark: mark,
                security,
                neutral_epoch: None,
                anchor,
                legacy_link_commit,
            },
        )
        .map_err(validation::memory_error)?;
        let next_revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| corrupt_message("object-policy catalog revision exhausted"))?;
        Ok(PolicyAdmission {
            previous,
            previous_security,
            next,
            fingerprint: mark.record_fingerprint,
            mark,
            catalog_revision: self.revision,
            next_revision,
            _ownership: ownership,
        })
    }

    pub(in crate::engine) fn apply(
        &mut self,
        admission: PolicyAdmission,
        record: &IntegrationRecord,
    ) -> Result<(String, u64)> {
        if !admission
            .next
            .budget()
            .shares_account(self.entries.budget())
            || self.revision != admission.catalog_revision
            || self.watermark(&record.tenant_id)? != admission.previous
            || self.security_state(&record.tenant_id)? != admission.previous_security
            || validation::record_fingerprint(record)? != admission.fingerprint
        {
            return Err(corrupt_message(
                "object-policy admission no longer matches the durable record",
            ));
        }
        self.entries = admission.next;
        self.revision = admission.next_revision;
        Ok((identity(&record.tenant_id), admission.mark.generation))
    }
}

pub(in crate::engine) struct PolicyAdmission {
    previous: Option<Watermark>,
    previous_security: Option<ObjectSecurityState>,
    next: PersistentMap<[u8; 32], Entry>,
    fingerprint: [u8; 32],
    mark: Watermark,
    catalog_revision: u64,
    next_revision: u64,
    _ownership: MemoryReservation,
}

impl std::fmt::Debug for PolicyAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PolicyAdmission")
            .field("generation", &self.mark.generation)
            .finish_non_exhaustive()
    }
}

fn history_link(
    tenant: &str,
    previous: Option<ObjectSecurityState>,
    next: &PersistentMap<[u8; 32], Entry>,
    fingerprint: [u8; 32],
) -> Result<authority::SecurityHistoryLink> {
    let entry = next
        .get(blake3::hash(tenant.as_bytes()).as_bytes())
        .ok_or_else(|| corrupt_message("prepared history target is missing"))?;
    if entry.tenant != tenant {
        return Err(corrupt_message("prepared history tenant differs"));
    }
    authority::SecurityHistoryLink::new(
        tenant,
        previous.map(ObjectSecurityState::chain_state),
        entry.security.chain_state(),
        entry.watermark.digest,
        fingerprint,
    )
}
