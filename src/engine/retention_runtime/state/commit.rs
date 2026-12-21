//! One paid, instance-bound retention transaction across the durability boundary.
use super::*;
use crate::engine::authority::{AuthorityReadSnapshot, EvidencePointRead};
use crate::engine::retention_projection::delta::{
    AfterProjectionProof, ProjectionRead, project_expected_delta_batch,
    project_expected_with_after_proof, project_verified_delta_batch,
};
use cognivium_common::{MemoryReservation, ResourceBudget, SharedMemoryBudget};
use cognivium_retention_api::delta::{
    RetentionDeltaLineage, RetentionDeltaPublication, retention_delta_preparation_bytes,
};
use std::sync::Mutex;

const METADATA_BYTES: usize = 16 * 1024;

mod owned;
mod switch;
pub(in crate::engine) use owned::{
    CertifiedRetentionCommit, DurableRetentionCommit, OwnedRetentionCommitAdmission,
};
pub(in crate::engine) use switch::{
    DurableRetentionSwitch, OwnedRetentionSwitchAdmission, RetentionSwitchTicket,
    RetiredRetentionSwitch,
};

pub(super) struct PreparedCommit {
    before: Option<Box<dyn AuthorityReadSnapshot>>,
    after_proof: Option<AfterProjectionProof>,
    expected_lineage: Option<RetentionDeltaLineage>,
    publication: Mutex<Option<Box<dyn RetentionDeltaPublication>>>,
    provider: Arc<dyn RetentionMutableProvider>,
    generation: Generation,
    previous: RetentionDeltaLineage,
    digest: [u8; 32],
    commit_seq: CommitSeq,
    maximum_payload_bytes: usize,
    mutations: u64,
    work: ResourceBudget,
    // Refund after all snapshots, working data and provider references drop.
    verification: SharedMemoryBudget,
    _metadata: MemoryReservation,
}

impl std::fmt::Debug for PreparedCommit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedRetentionCommit")
            .field("commit_seq", &self.commit_seq)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(super) struct CommitSlot {
    nonce: u64,
    durable: bool,
    prepared: CommitPreparation,
}

// Preserve the original prepaid inline Delta owner without a new Box or pool.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
enum CommitPreparation {
    Delta(Option<PreparedCommit>),
    Switch(switch::PreparedSwitchSlot),
}

impl CommitPreparation {
    fn as_ref(&self) -> Option<&PreparedCommit> {
        match self {
            Self::Delta(value) => value.as_ref(),
            Self::Switch(_) => None,
        }
    }
    #[cfg(test)]
    fn as_mut(&mut self) -> Option<&mut PreparedCommit> {
        match self {
            Self::Delta(value) => value.as_mut(),
            Self::Switch(_) => None,
        }
    }
    fn take(&mut self) -> Option<PreparedCommit> {
        match self {
            Self::Delta(value) => value.take(),
            Self::Switch(_) => None,
        }
    }
    fn replace_delta(&mut self, prepared: PreparedCommit) -> Result<()> {
        match self {
            Self::Delta(value) => {
                *value = Some(prepared);
                Ok(())
            }
            Self::Switch(_) => Err(commit_error("ordinary delta cannot replace a switch slot")),
        }
    }
}

pub(in crate::engine) struct RetentionCommitAdmission<'a> {
    runtime: &'a ActiveRetentionRuntime,
    nonce: u64,
    installed: bool,
}

impl RetentionCommitAdmission<'_> {
    pub(in crate::engine) fn install(mut self, seq: u64) -> Result<()> {
        let mut state = self.runtime.write()?;
        let slot = state
            .commit
            .as_mut()
            .filter(|slot| slot.nonce == self.nonce)
            .ok_or_else(|| commit_error("prepared retention commit disappeared"))?;
        if slot.durable || slot.prepared.as_ref().map(|p| p.commit_seq.0) != Some(seq) {
            return Err(commit_error("prepared retention commit receipt disagrees"));
        }
        slot.durable = true;
        self.installed = true;
        Ok(())
    }
}

impl Drop for RetentionCommitAdmission<'_> {
    fn drop(&mut self) {
        if self.installed {
            return;
        }
        let retired = {
            let mut state = self
                .runtime
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state
                .commit
                .as_ref()
                .is_some_and(|slot| slot.nonce == self.nonce)
            {
                state.commit.take()
            } else {
                None
            }
        };
        drop(retired);
    }
}

impl ActiveRetentionRuntime {
    pub(in crate::engine) fn prepare_commit<'a>(
        &'a self,
        record: &DurableRecord,
        before: Box<dyn AuthorityReadSnapshot>,
        after_payload: impl FnOnce() -> usize,
        deadline: Option<Deadline>,
    ) -> Result<Option<RetentionCommitAdmission<'a>>> {
        self.prepare_commit_inner(record, before, after_payload, deadline, false)
    }

    fn prepare_commit_inner<'a>(
        &'a self,
        record: &DurableRecord,
        before: Box<dyn AuthorityReadSnapshot>,
        after_payload: impl FnOnce() -> usize,
        deadline: Option<Deadline>,
        owned: bool,
    ) -> Result<Option<RetentionCommitAdmission<'a>>> {
        if let Some(d) = deadline {
            d.check().map_err(runtime_error)?;
        }
        let seq = CommitSeq(record.commit_seq());
        let (provider, generation, nonce) = {
            let mut state = self.write()?;
            if state.fenced_code.is_some() {
                return Err(commit_error("retention runtime is fenced"));
            }
            // Switch participants already prepare and certify the new instance.
            if is_generation_switch(record) || state.installed.is_none() {
                return Ok(None);
            }
            if state.opening.is_some() || state.commit.is_some() {
                return Err(commit_busy());
            }
            let installed = state
                .installed
                .as_ref()
                .expect("checked installed retention");
            if installed.durable_head.0.checked_add(1) != Some(seq.0)
                || installed.provider.watermark().delta_seq != installed.durable_head
            {
                return Err(commit_error(
                    "retention preparation is not at the previous head",
                ));
            }
            let provider = installed.provider.clone();
            let generation = installed.catalog_record.descriptor.generation;
            let nonce = state
                .next_commit
                .checked_add(1)
                .ok_or_else(|| commit_error("retention commit nonce exhausted"))?;
            state.next_commit = nonce;
            state.commit = Some(CommitSlot {
                nonce,
                durable: false,
                prepared: CommitPreparation::Delta(None),
            });
            (provider, generation, nonce)
        };
        let admission = RetentionCommitAdmission {
            runtime: self,
            nonce,
            installed: false,
        };
        let memory = self.registry.memory();
        let metadata = memory
            .reserve(std::mem::size_of::<PreparedCommit>() + METADATA_BYTES)
            .map_err(runtime_error)?;
        let maximum = self.config.maximum_delta_mutations_per_commit;
        let scratch_bytes = projection_scratch_bytes(maximum).map_err(runtime_error)?;
        let points = maximum
            .checked_mul(8)
            .and_then(|n| n.checked_add(8))
            .ok_or_else(|| commit_error("retention work bound overflows"))?;
        let io = u64::try_from(memory.available_bytes())
            .ok()
            .and_then(|n| n.checked_mul(points as u64))
            .ok_or_else(|| commit_error("retention I/O bound overflows"))?;
        // The original transaction ledger spans preparation and verification.
        // Only the pre-durable calls use the original cancellation endpoint.
        let mut work = ResourceBudget::new(points, io, Deadline::unbounded());
        let previous = provider.delta_target().lineage().map_err(runtime_error)?;
        let endpoint = deadline.unwrap_or_else(Deadline::unbounded);
        let (publication, mutations, observed, after_proof, expected_lineage) = {
            let _scratch = memory.reserve(scratch_bytes).map_err(runtime_error)?;
            let mut point = EvidencePointRead {
                memory,
                maximum_payload_bytes: memory.available_bytes(),
                deadline,
                work: &mut work,
            };
            let mut read = ProjectionRead::bounded(&mut point);
            let (batch, after_proof) = if owned {
                let (batch, proof) = project_expected_with_after_proof(
                    record,
                    before.as_ref(),
                    maximum,
                    &mut read,
                    memory,
                    endpoint,
                )?;
                (batch, Some(proof))
            } else {
                (
                    project_expected_delta_batch(record, before.as_ref(), maximum, &mut read)?,
                    None,
                )
            };
            let observed = read.maximum_observed_payload;
            let mutations = batch.mutations.len() as u64;
            let canonical = PreparedRetentionDeltaBatch::prepare(&batch, maximum, memory, endpoint)
                .map_err(runtime_error)?;
            let expected_lineage = owned
                .then(|| previous.advance(&canonical, endpoint))
                .transpose()
                .map_err(runtime_error)?;
            let ticket = provider
                .delta_target()
                .prepare_publication(canonical, endpoint)
                .map_err(runtime_error)?;
            validate_publication(ticket.as_ref(), seq, expected_lineage)?;
            (ticket, mutations, observed, after_proof, expected_lineage)
        };
        // Before bodies were observed through paid point reads; after bodies
        // are already encoded in the final Storage preparation batch. The
        // phases decode one body at a time, so use their maximum, not their sum.
        // Evaluate lazily: inactive commits never scan their mutation batches.
        let actual_after_payload = after_payload();
        let maximum_payload_bytes = observed.max(actual_after_payload);
        let knowledge_points = match record {
            DurableRecord::Knowledge(_) | DurableRecord::Integration(_) => record
                .knowledge_entries()
                .iter()
                .map(|record| {
                    usize::from(record.evidence.is_some()) + usize::from(record.claim.is_some())
                })
                .sum::<usize>(),
            _ => 0,
        };
        let verification_points = points
            .saturating_sub(work.remaining_candidates())
            .checked_mul(2)
            .and_then(|n| n.checked_add(knowledge_points))
            .ok_or_else(|| commit_error("retention verification work overflows"))?;
        if verification_points != 0 && actual_after_payload == 0 {
            return Err(commit_error(
                "retention verification has no prepared after body",
            ));
        }
        work.ensure_candidates(verification_points)
            .map_err(runtime_error)?;
        let verification_io = u64::try_from(maximum_payload_bytes)
            .ok()
            .and_then(|n| n.checked_add(4096))
            .and_then(|n| n.checked_mul(verification_points as u64))
            .ok_or_else(|| commit_error("retention verification I/O overflows"))?;
        work.ensure_io(verification_io).map_err(runtime_error)?;
        let point_bytes = if verification_points == 0 {
            0
        } else {
            maximum_payload_bytes
                .checked_mul(258)
                .and_then(|n| n.checked_add(32 * 1024))
                .ok_or_else(|| commit_error("retention verification memory overflows"))?
        };
        let verification_bytes = point_bytes
            .checked_add(scratch_bytes)
            .and_then(|n| {
                n.checked_add(retention_delta_preparation_bytes(mutations as usize).ok()?)
            })
            .ok_or_else(|| commit_error("retention verification memory overflows"))?;
        let verification = memory
            .reserve(verification_bytes)
            .map_err(runtime_error)?
            .into_prepaid_budget();
        let digest = record_digest(record)?;
        endpoint.check().map_err(runtime_error)?;
        let prepared = PreparedCommit {
            // Keep the original authority pin and its sponsored snapshot
            // metadata through the tail even when the compact proof replaces
            // its second projection pass.
            before: Some(before),
            after_proof,
            expected_lineage,
            publication: Mutex::new(Some(publication)),
            provider,
            generation,
            previous,
            digest,
            commit_seq: seq,
            maximum_payload_bytes,
            mutations,
            work,
            verification,
            _metadata: metadata,
        };
        let mut state = self.write()?;
        let slot = state
            .commit
            .as_mut()
            .filter(|slot| slot.nonce == nonce)
            .ok_or_else(|| commit_error("retention preparation lost its runtime lease"))?;
        slot.prepared.replace_delta(prepared)?;
        drop(state);
        Ok(Some(admission))
    }

    pub(super) fn finish_prepared_commit(
        &self,
        record: &DurableRecord,
        active: &RetentionGenerationRecord,
        repository: &dyn AuthorityRepository,
    ) -> Result<RetentionCommitSync> {
        let (mut prepared, nonce) = {
            let mut state = self.write()?;
            let slot = state
                .commit
                .as_mut()
                .ok_or_else(|| commit_error("active retention commit has no pre-WAL admission"))?;
            if !slot.durable {
                return Err(commit_error("retention commit is not durable"));
            }
            let nonce = slot.nonce;
            (
                slot.prepared
                    .take()
                    .ok_or_else(|| commit_error("retention commit was already consumed"))?,
                nonce,
            )
        };
        let _cleanup = RetentionCommitAdmission {
            runtime: self,
            nonce,
            installed: false,
        };
        {
            let state = self.read()?;
            let installed = state
                .installed
                .as_ref()
                .ok_or_else(|| commit_error("retention runtime disappeared"))?;
            if installed.catalog_record != *active
                || installed.catalog_record.descriptor.generation != prepared.generation
                || !Arc::ptr_eq(&installed.provider, &prepared.provider)
                || installed.durable_head != prepared.previous.watermark()
                || prepared.commit_seq.0 != record.commit_seq()
                || prepared.digest != record_digest(record)?
            {
                return Err(commit_error(
                    "retention prepared record or runtime binding disagrees",
                ));
            }
        }
        let memory = &prepared.verification;
        let _scratch = memory
            .reserve(
                projection_scratch_bytes(self.config.maximum_delta_mutations_per_commit)
                    .map_err(runtime_error)?,
            )
            .map_err(runtime_error)?;
        let after = repository.capture_authority(record.commit_seq(), record.commit_seq())?;
        let mut point = EvidencePointRead {
            memory,
            maximum_payload_bytes: prepared.maximum_payload_bytes,
            deadline: None,
            work: &mut prepared.work,
        };
        let batch = project_verified_delta_batch(
            record,
            prepared.before.as_deref().ok_or_else(|| {
                commit_error("borrowed retention admission has no before authority")
            })?,
            after.as_ref(),
            self.config.maximum_delta_mutations_per_commit,
            &mut ProjectionRead::bounded(&mut point),
        )?;
        if batch.mutations.len() as u64 != prepared.mutations {
            return Err(commit_error(
                "published retention mutation count differs from preparation",
            ));
        }
        let canonical = PreparedRetentionDeltaBatch::prepare(
            &batch,
            self.config.maximum_delta_mutations_per_commit,
            memory,
            Deadline::unbounded(),
        )
        .map_err(runtime_error)?;
        let lineage = prepared
            .previous
            .advance(&canonical, Deadline::unbounded())
            .map_err(runtime_error)?;
        drop(canonical);
        self.publish_prepared(prepared, nonce, lineage)
    }

    fn publish_prepared(
        &self,
        mut prepared: PreparedCommit,
        nonce: u64,
        lineage: RetentionDeltaLineage,
    ) -> Result<RetentionCommitSync> {
        let publication = prepared
            .publication
            .get_mut()
            .map_err(|_| commit_error("retention publication owner is poisoned"))?
            .take()
            .ok_or_else(|| commit_error("retention publication disappeared"))?;
        if lineage != publication.lineage() {
            return Err(commit_error(
                "published authority differs from prepared retention projection",
            ));
        }
        {
            let state = self.read()?;
            require_publication_parent(&state, &prepared, nonce)?;
        }
        // The original commit slot and target writer lease remain exclusive.
        // Neither Runtime nor Engine/WAL locks may enclose SPI callbacks. The
        // caller owns Engine/WAL scope; this shared tail releases Runtime here.
        let published = publication.publish().map_err(runtime_error)?;
        if published != prepared.commit_seq {
            return Err(commit_error(
                "retention publication returned another commit",
            ));
        }
        if prepared
            .provider
            .delta_target()
            .lineage()
            .map_err(runtime_error)?
            != lineage
        {
            return Err(commit_error("retention publication lineage disagrees"));
        }
        let mut state = self.write()?;
        require_publication_parent(&state, &prepared, nonce)?;
        let installed = state.installed.as_mut().expect("checked original instance");
        installed.durable_head = prepared.commit_seq;
        installed.examined_commits = installed.examined_commits.saturating_add(1);
        installed.applied_commits = installed.applied_commits.saturating_add(1);
        installed.applied_mutations = installed
            .applied_mutations
            .saturating_add(prepared.mutations);
        Ok(RetentionCommitSync::Applied)
    }
}

fn require_publication_parent(
    state: &RuntimeState,
    prepared: &PreparedCommit,
    nonce: u64,
) -> Result<()> {
    let installed = state
        .installed
        .as_ref()
        .ok_or_else(|| commit_error("retention runtime disappeared during publication"))?;
    if state.fenced_code.is_some()
        || state.opening.is_some()
        || !state
            .commit
            .as_ref()
            .is_some_and(|slot| slot.nonce == nonce && slot.durable)
        || !Arc::ptr_eq(&installed.provider, &prepared.provider)
        || installed.catalog_record.descriptor.generation != prepared.generation
        || installed.durable_head != prepared.previous.watermark()
    {
        return Err(commit_error(
            "retention publication lost its original instance or slot",
        ));
    }
    Ok(())
}

fn record_digest(record: &DurableRecord) -> Result<[u8; 32]> {
    let mut writer = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(&mut writer, record)?;
    Ok(writer.finish().0)
}
fn validate_publication(
    ticket: &dyn RetentionDeltaPublication,
    seq: CommitSeq,
    expected: Option<RetentionDeltaLineage>,
) -> Result<()> {
    if ticket.expected_previous().0.checked_add(1) != Some(seq.0)
        || ticket.commit_seq() != seq
        || expected.is_some_and(|lineage| lineage != ticket.lineage())
    {
        return Err(commit_error(
            "retention provider returned a foreign publication",
        ));
    }
    Ok(())
}
pub(super) fn commit_busy() -> Error {
    Error::Backpressure {
        code: "RETENTION_COMMIT_BUSY".into(),
        message: "retention runtime has an in-flight operation".into(),
    }
}
fn commit_error(message: &str) -> Error {
    Error::RecoveryRequired {
        code: "RETENTION_COMMIT_ADMISSION".into(),
        message: message.into(),
    }
}
