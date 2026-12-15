//! Parent-funded resident lifecycle metadata; business payload stays in authority.
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{Deadline, MemoryReservation, SharedMemoryBudget};

use crate::engine::{corrupt_message, knowledge::PromotionEquality, observation_quarantine};
use crate::error::{Error, Result};
use crate::model::{Observation, ObservationQuarantine, ObservationStatus, TransactionRecord};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

#[derive(Debug)]
#[cfg_attr(test, derive(Clone))]
pub(in crate::engine) struct ObservationMetadata {
    pub id: String,
    pub tenant_id: String,
    pub status: ObservationStatus,
    pub created_at: i64,
    pub commit_seq: u64,
    pub quarantine: Option<ObservationQuarantine>,
    equality: Option<PromotionEquality>,
    charge: usize,
}

impl ObservationMetadata {
    pub(in crate::engine) fn agrees(&self, candidate: PromotionEquality) -> bool {
        self.equality.is_some_and(|prior| prior.agrees(candidate))
    }

    pub(in crate::engine) fn expire(&mut self, commit_seq: u64) {
        self.status = ObservationStatus::Expired;
        self.commit_seq = commit_seq;
        self.quarantine = None;
        self.equality = None;
    }
}

/// Field order keeps all heap data alive under its original reservation.
#[derive(Debug)]
pub(in crate::engine) struct ObservationAdmission {
    key: String,
    metadata: ObservationMetadata,
    candidate_equality: Option<PromotionEquality>,
    idempotency_digest: [u8; 32],
    directory: u64,
    head: u64,
    owner: MemoryReservation,
}

impl ObservationAdmission {
    pub(in crate::engine) fn candidate_equality(&self) -> Option<PromotionEquality> {
        self.candidate_equality
    }
}

/// BTree nodes and their slack are covered until the entire map is dropped.
/// Do not move the owner into each value: nodes outlive their values on drop.
#[derive(Debug, Default)]
pub(in crate::engine) struct ObservationDirectory {
    entries: BTreeMap<String, ObservationMetadata>,
    pending: Option<ObservationAdmission>,
    owned: Option<MemoryReservation>,
    memory: Option<SharedMemoryBudget>,
    identity: u64,
    live: bool,
}

impl ObservationDirectory {
    pub(in crate::engine) fn new(parent: &SharedMemoryBudget) -> Result<Self> {
        let identity = NEXT_DIRECTORY
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| corrupt_message("Observation directory identity exhausted"))?;
        Ok(Self {
            memory: Some(parent.clone()),
            identity,
            ..Self::default()
        })
    }

    pub(in crate::engine) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(in crate::engine) fn get(&self, id: &str) -> Option<&ObservationMetadata> {
        self.entries.get(id)
    }

    pub(in crate::engine) fn get_mut(&mut self, id: &str) -> Option<&mut ObservationMetadata> {
        self.entries.get_mut(id)
    }

    pub(in crate::engine) fn values(&self) -> impl Iterator<Item = &ObservationMetadata> {
        self.entries.values()
    }

    fn memory(&self) -> Result<&SharedMemoryBudget> {
        self.memory
            .as_ref()
            .ok_or_else(|| corrupt_message("Observation directory has no original memory parent"))
    }

    /// Locked Rust's BTree nodes have at most eleven key/value slots and twelve
    /// edges. Pay sixteen slots/edges plus header slack *per entry*, including
    /// the one-entry root and a simultaneous split; no amortized capacity debt.
    fn charge(observation: &Observation) -> Result<usize> {
        let node = 16usize
            .checked_mul(std::mem::size_of::<(String, ObservationMetadata)>())
            .and_then(|n| n.checked_add(16 * std::mem::size_of::<usize>() + 128))
            .and_then(|n| n.checked_add(std::mem::size_of::<ObservationAdmission>()))
            .ok_or_else(memory_error)?;
        let strings = observation
            .id
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(observation.tenant_id.len()))
            .and_then(|n| {
                n.checked_add(
                    observation
                        .quarantine
                        .as_ref()
                        .map_or(0, |q| q.retention_class.len()),
                )
            })
            .and_then(|n| n.checked_mul(2))
            .ok_or_else(memory_error)?;
        node.checked_add(strings).ok_or_else(memory_error)
    }

    pub(in crate::engine) fn capture_equality(
        &self,
        observation: &Observation,
        deadline: Option<Deadline>,
    ) -> Result<PromotionEquality> {
        PromotionEquality::capture(observation, self.memory()?, deadline)
    }

    pub(in crate::engine) fn prepare(
        &self,
        head: u64,
        record: &TransactionRecord,
        deadline: Option<Deadline>,
    ) -> Result<ObservationAdmission> {
        if let Some(deadline) = deadline {
            deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        }
        if self.pending.is_some()
            || head.checked_add(1) != Some(record.commit_seq)
            || record.observation.commit_seq != record.commit_seq
        {
            return Err(corrupt_message(
                "Observation admission parent or sequence differs",
            ));
        }
        observation_quarantine::validate_observation_shape(&record.observation)?;
        let source = &record.observation;
        let charge = Self::charge(source)?;
        // Reserve before cloning even the small identity/retention strings.
        let owner = self.memory()?.reserve(charge).map_err(|_| memory_error())?;
        let equality = if source.status == ObservationStatus::ReviewRequired
            || record.audit.action == "knowledge.promote"
        {
            Some(self.capture_equality(source, deadline)?)
        } else {
            None
        };
        let admission = ObservationAdmission {
            key: source.id.clone(),
            metadata: ObservationMetadata {
                id: source.id.clone(),
                tenant_id: source.tenant_id.clone(),
                status: source.status,
                created_at: source.created_at,
                commit_seq: source.commit_seq,
                // Exhaustive matching prevents a future model field from
                // silently adding business payload to resident metadata.
                quarantine: source.quarantine.as_ref().map(
                    |ObservationQuarantine {
                         retention_class,
                         expires_at,
                         policy_version,
                     }| ObservationQuarantine {
                        retention_class: retention_class.clone(),
                        expires_at: *expires_at,
                        policy_version: *policy_version,
                    },
                ),
                equality: (source.status == ObservationStatus::ReviewRequired)
                    .then_some(equality)
                    .flatten(),
                charge,
            },
            candidate_equality: equality,
            idempotency_digest: *blake3::hash(source.idempotency_key.as_bytes()).as_bytes(),
            directory: self.identity,
            head,
            owner,
        };
        if let Some(deadline) = deadline {
            deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        }
        Ok(admission)
    }

    pub(in crate::engine) fn install(&mut self, admission: ObservationAdmission) -> Result<()> {
        if !self.live || self.pending.is_some() || admission.directory != self.identity {
            return Err(corrupt_message(
                "Observation durable admission belongs to another directory or phase",
            ));
        }
        self.pending = Some(admission);
        Ok(())
    }

    /// Recovery has no online preparation; it must still pay before mutation.
    pub(in crate::engine) fn prepare_apply(
        &mut self,
        head: u64,
        record: &TransactionRecord,
    ) -> Result<ObservationAdmission> {
        let admission = match self.pending.take() {
            Some(admission) => admission,
            None if !self.live => self.prepare(head, record, None)?,
            None => {
                return Err(corrupt_message(
                    "Observation live write lacks pre-WAL admission",
                ));
            }
        };
        let source = &record.observation;
        let meta = &admission.metadata;
        if admission.directory != self.identity
            || admission.head != head
            || head.checked_add(1) != Some(record.commit_seq)
            || meta.id != source.id
            || meta.tenant_id != source.tenant_id
            || meta.commit_seq != source.commit_seq
            || meta.status != source.status
            || meta.created_at != source.created_at
            || meta.quarantine != source.quarantine
            || admission.idempotency_digest
                != *blake3::hash(source.idempotency_key.as_bytes()).as_bytes()
        {
            return Err(corrupt_message(
                "Observation apply differs from its original durable admission",
            ));
        }
        Ok(admission)
    }

    pub(in crate::engine) fn finish(&mut self, mut admission: ObservationAdmission) -> Result<()> {
        if admission.directory != self.identity {
            return Err(corrupt_message(
                "Observation final owner belongs to another directory",
            ));
        }
        if let Some(owned) = self.owned.as_mut() {
            owned
                .absorb_from(&mut admission.owner)
                .map_err(|_| corrupt_message("Observation admission memory lineage changed"))?;
        } else {
            self.owned = Some(
                admission
                    .owner
                    .split_off(admission.owner.bytes())
                    .map_err(|_| {
                        corrupt_message("Observation admission ownership transfer failed")
                    })?,
            );
        }
        let ObservationAdmission { key, metadata, .. } = admission;
        let replaced = self.entries.insert(key, metadata);
        if let Some(old) = replaced {
            let charge = old.charge;
            drop(old);
            self.owned
                .as_mut()
                .expect("new entry is charged")
                .shrink(charge)
                .map_err(|_| corrupt_message("Observation replacement charge underflows"))?;
        }
        Ok(())
    }

    pub(in crate::engine) fn activate_live(&mut self) -> Result<()> {
        self.memory()?;
        if self.pending.is_some() {
            return Err(corrupt_message("Observation recovery left an admission"));
        }
        self.live = true;
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::engine) fn clear(&mut self) {
        drop(std::mem::take(&mut self.entries));
        drop(self.pending.take());
        drop(self.owned.take());
    }

    #[cfg(test)]
    pub(in crate::engine) fn remove(&mut self, id: &str) {
        if let Some(old) = self.entries.remove(id) {
            let charge = old.charge;
            drop(old);
            if self.entries.is_empty() {
                drop(std::mem::take(&mut self.entries));
            }
            self.owned.as_mut().unwrap().shrink(charge).unwrap();
        }
    }
}

impl std::ops::Index<&str> for ObservationDirectory {
    type Output = ObservationMetadata;
    fn index(&self, id: &str) -> &Self::Output {
        &self.entries[id]
    }
}

impl std::ops::Index<&String> for ObservationDirectory {
    type Output = ObservationMetadata;
    fn index(&self, id: &String) -> &Self::Output {
        &self.entries[id]
    }
}

fn memory_error() -> Error {
    Error::Backpressure {
        code: "OBSERVATION_DIRECTORY_MEMORY".into(),
        message: "Observation directory original parent memory exhausted".into(),
    }
}

#[cfg(test)]
mod tests;
