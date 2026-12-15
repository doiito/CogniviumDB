//! Paid immutable identity metadata; Evidence bodies belong to disk authority.
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{Deadline, MemoryReservation, SharedMemoryBudget};

use crate::engine::corrupt_message;
use crate::error::{Error, Result};
use crate::model::{ArtifactEvidenceRef, Evidence, TransactionRecord};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

#[derive(Debug)]
pub(in crate::engine) struct EvidenceMetadata {
    pub id: String,
    pub tenant_id: String,
    pub commit_seq: u64,
    pub trust: f32,
    pub artifact_ref: Option<ArtifactEvidenceRef>,
    binding: [u8; 32],
}

impl EvidenceMetadata {
    pub(in crate::engine) fn binds_artifact(&self, uri: &str, hash: &str) -> bool {
        self.binding == artifact_binding(uri, hash)
    }
}

/// Data precedes its owner, including on abandoned preparation/error paths.
#[derive(Debug)]
pub(in crate::engine) struct EvidenceAdmission {
    key: String,
    metadata: EvidenceMetadata,
    fingerprint: [u8; 32],
    directory: u64,
    head: u64,
    owner: MemoryReservation,
}

/// Only prepare_apply can produce this validated, move-only capability.
#[derive(Debug)]
pub(in crate::engine) struct EvidenceApply {
    admission: EvidenceAdmission,
}

/// Aggregate ownership outlives map nodes, unused slots and pending tickets.
#[derive(Debug, Default)]
pub(in crate::engine) struct EvidenceDirectory {
    entries: BTreeMap<String, EvidenceMetadata>,
    pending: Option<EvidenceAdmission>,
    owned: Option<MemoryReservation>,
    memory: Option<SharedMemoryBudget>,
    identity: u64,
    live: bool,
}

impl EvidenceDirectory {
    pub(in crate::engine) fn new(parent: &SharedMemoryBudget) -> Result<Self> {
        let identity = NEXT_DIRECTORY
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| corrupt_message("Evidence directory identity exhausted"))?;
        Ok(Self {
            memory: Some(parent.clone()),
            identity,
            ..Self::default()
        })
    }

    pub(in crate::engine) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(in crate::engine) fn get(&self, id: &str) -> Option<&EvidenceMetadata> {
        self.entries.get(id)
    }

    pub(in crate::engine) fn values(&self) -> impl Iterator<Item = &EvidenceMetadata> {
        self.entries.values()
    }

    fn memory(&self) -> Result<&SharedMemoryBudget> {
        self.memory
            .as_ref()
            .ok_or_else(|| corrupt_message("Evidence directory has no original memory parent"))
    }

    fn charge(source: &Evidence) -> Result<usize> {
        // Locked Rust BTree: eleven slots/twelve edges. Pay sixteen of each
        // per entry, plus headers and the simultaneously prepared ticket.
        let nodes = 16usize
            .checked_mul(std::mem::size_of::<(String, EvidenceMetadata)>())
            .and_then(|n| n.checked_add(16 * std::mem::size_of::<usize>() + 128))
            .and_then(|n| n.checked_add(std::mem::size_of::<EvidenceAdmission>()))
            .ok_or_else(memory_error)?;
        let strings = source
            .id
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(source.tenant_id.len()))
            .and_then(|n| {
                n.checked_add(
                    source
                        .artifact_ref
                        .as_ref()
                        .map_or(0, |r| r.artifact_id.len()),
                )
            })
            .and_then(|n| n.checked_mul(2))
            .ok_or_else(memory_error)?;
        nodes.checked_add(strings).ok_or_else(memory_error)
    }

    pub(in crate::engine) fn prepare(
        &self,
        head: u64,
        record: &TransactionRecord,
        deadline: Option<Deadline>,
    ) -> Result<Option<EvidenceAdmission>> {
        check_deadline(deadline)?;
        if self.pending.is_some() {
            return Err(corrupt_message("Evidence admission already pending"));
        }
        let Some(source) = &record.evidence else {
            return Ok(None);
        };
        if head.checked_add(1) != Some(record.commit_seq)
            || source.commit_seq != record.commit_seq
            || source.tenant_id != record.observation.tenant_id
            || source.id.is_empty()
            || source.tenant_id.is_empty()
            || self.entries.contains_key(&source.id)
        {
            return Err(corrupt_message(
                "Evidence admission identity or sequence differs",
            ));
        }
        // Pay the original parent before cloning even one identity string.
        let owner = self
            .memory()?
            .reserve(Self::charge(source)?)
            .map_err(|_| memory_error())?;
        let Evidence {
            id,
            tenant_id,
            artifact_uri,
            content_hash,
            locator: _,
            trust,
            commit_seq,
            artifact_ref,
        } = source;
        let artifact_ref = artifact_ref.as_ref().map(
            |ArtifactEvidenceRef {
                 artifact_id,
                 artifact_version,
                 artifact_system_from,
             }| ArtifactEvidenceRef {
                artifact_id: artifact_id.clone(),
                artifact_version: *artifact_version,
                artifact_system_from: *artifact_system_from,
            },
        );
        let admission = EvidenceAdmission {
            key: id.clone(),
            metadata: EvidenceMetadata {
                id: id.clone(),
                tenant_id: tenant_id.clone(),
                commit_seq: *commit_seq,
                trust: *trust,
                artifact_ref,
                binding: artifact_binding(artifact_uri, content_hash),
            },
            fingerprint: fingerprint(source),
            directory: self.identity,
            head,
            owner,
        };
        check_deadline(deadline)?;
        Ok(Some(admission))
    }

    pub(in crate::engine) fn install(&mut self, admission: EvidenceAdmission) -> Result<()> {
        if !self.live || self.pending.is_some() || admission.directory != self.identity {
            return Err(corrupt_message(
                "Evidence durable admission belongs to another directory or phase",
            ));
        }
        self.pending = Some(admission);
        Ok(())
    }

    pub(in crate::engine) fn prepare_apply(
        &mut self,
        head: u64,
        record: &TransactionRecord,
    ) -> Result<Option<EvidenceApply>> {
        let pending = self.pending.take();
        let Some(source) = &record.evidence else {
            return if pending.is_some() {
                Err(corrupt_message(
                    "Evidence body missing for pending admission",
                ))
            } else {
                Ok(None)
            };
        };
        let admission = match pending {
            Some(ticket) => ticket,
            None if !self.live => self
                .prepare(head, record, None)?
                .ok_or_else(|| corrupt_message("Evidence recovery admission missing"))?,
            None => {
                return Err(corrupt_message(
                    "Evidence live write lacks pre-WAL admission",
                ));
            }
        };
        let meta = &admission.metadata;
        if admission.directory != self.identity
            || admission.head != head
            || head.checked_add(1) != Some(record.commit_seq)
            || source.commit_seq != record.commit_seq
            || source.tenant_id != record.observation.tenant_id
            || admission.key != source.id
            || meta.id != source.id
            || meta.tenant_id != source.tenant_id
            || meta.commit_seq != source.commit_seq
            || meta.trust.to_bits() != source.trust.to_bits()
            || meta.artifact_ref != source.artifact_ref
            || !meta.binds_artifact(&source.artifact_uri, &source.content_hash)
            || admission.fingerprint != fingerprint(source)
            || self.entries.contains_key(&source.id)
        {
            return Err(corrupt_message(
                "Evidence apply differs from its original durable admission",
            ));
        }
        Ok(Some(EvidenceApply { admission }))
    }

    pub(in crate::engine) fn finish(&mut self, apply: EvidenceApply) -> Result<()> {
        let mut admission = apply.admission;
        if admission.directory != self.identity || self.entries.contains_key(&admission.key) {
            return Err(corrupt_message("Evidence final owner identity differs"));
        }
        if let Some(owned) = self.owned.as_mut() {
            owned
                .absorb_from(&mut admission.owner)
                .map_err(|_| corrupt_message("Evidence admission memory lineage changed"))?;
        } else {
            self.owned = Some(
                admission
                    .owner
                    .split_off(admission.owner.bytes())
                    .map_err(|_| corrupt_message("Evidence ownership transfer failed"))?,
            );
        }
        let EvidenceAdmission { key, metadata, .. } = admission;
        self.entries.insert(key, metadata);
        Ok(())
    }

    pub(in crate::engine) fn activate_live(&mut self) -> Result<()> {
        self.memory()?;
        if self.pending.is_some() {
            return Err(corrupt_message("Evidence recovery left an admission"));
        }
        self.live = true;
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::engine) fn get_mut(&mut self, id: &str) -> Option<&mut EvidenceMetadata> {
        self.entries.get_mut(id)
    }

    #[cfg(test)]
    pub(in crate::engine) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[cfg(test)]
    pub(in crate::engine) fn clear(&mut self) {
        drop(std::mem::take(&mut self.entries));
        drop(self.pending.take());
        drop(self.owned.take());
    }
}

impl std::ops::Index<&str> for EvidenceDirectory {
    type Output = EvidenceMetadata;
    fn index(&self, id: &str) -> &Self::Output {
        &self.entries[id]
    }
}
impl std::ops::Index<&String> for EvidenceDirectory {
    type Output = EvidenceMetadata;
    fn index(&self, id: &String) -> &Self::Output {
        &self.entries[id]
    }
}

fn field(hasher: &mut blake3::Hasher, value: &str) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value.as_bytes());
}

pub(in crate::engine) fn artifact_binding(uri: &str, hash: &str) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_derive_key("CogniviumDB Evidence Artifact binding v1");
    field(&mut hasher, uri);
    field(&mut hasher, hash);
    *hasher.finalize().as_bytes()
}

fn fingerprint(source: &Evidence) -> [u8; 32] {
    let Evidence {
        id,
        tenant_id,
        artifact_uri,
        content_hash,
        locator,
        trust,
        commit_seq,
        artifact_ref,
    } = source;
    let mut hasher = blake3::Hasher::new_derive_key("CogniviumDB Evidence admission v1");
    for value in [id, tenant_id, artifact_uri, content_hash, locator] {
        field(&mut hasher, value);
    }
    hasher.update(&trust.to_bits().to_le_bytes());
    hasher.update(&commit_seq.to_le_bytes());
    match artifact_ref {
        Some(ArtifactEvidenceRef {
            artifact_id,
            artifact_version,
            artifact_system_from,
        }) => {
            hasher.update(&[1]);
            field(&mut hasher, artifact_id);
            hasher.update(&artifact_version.to_le_bytes());
            hasher.update(&artifact_system_from.to_le_bytes());
        }
        None => {
            hasher.update(&[0]);
        }
    }
    *hasher.finalize().as_bytes()
}

fn check_deadline(deadline: Option<Deadline>) -> Result<()> {
    if let Some(deadline) = deadline {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    }
    Ok(())
}

fn memory_error() -> Error {
    Error::Backpressure {
        code: "EVIDENCE_DIRECTORY_MEMORY".into(),
        message: "Evidence directory original parent memory exhausted".into(),
    }
}

#[cfg(test)]
pub(super) mod tests;
