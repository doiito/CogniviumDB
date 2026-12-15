//! Recovery metadata is borrowed under Engine; all physical work is outside it.
use super::capture::Candidate;
use super::*;
use crate::engine::indexes::generation_metadata::{add, allocation, mul};

pub(super) enum ReplayBudget {
    Initial,
    Existing(ResourceBudget),
}

pub(super) enum ReplayWork {
    Empty,
    Pending(usize),
    Captured(ReplayCapture),
    Held(HeldReplay),
}
pub(super) struct HeldReplay {
    selected: [u64; 4],
    missing: usize,
    work: ResourceBudget,
}
pub(super) struct ReplayCapture {
    candidates: Vec<Candidate>,
    missing: usize,
    total: usize,
    work: ResourceBudget,
    _planning: MemoryReservation,
}
impl ReplayWork {
    pub(super) fn capture_held(
        inner: &Inner,
        id: &IndexId,
        generations: &[u64],
        commit: CommitSeq,
        work: ResourceBudget,
        original_store: &Arc<cognivium_index_artifact_local::EncryptedLocalArtifactStore>,
        claims: &[PreparedEncryptedArtifactReclamation<'_>],
    ) -> Result<Self> {
        if generations.is_empty() {
            return Ok(Self::Empty);
        }
        if !Arc::ptr_eq(original_store, &inner.replayed.artifact_store) {
            return Self::capture(inner, id, generations, ReplayBudget::Existing(work));
        }
        if claims.len() > 256 {
            return Err(Error::Corruption {
                offset: 0,
                reason: "held reclamation claims exceed their original bound".into(),
            });
        }
        let mut selected = [0u64; 4];
        let mut held = 0usize;
        for (position, claim) in claims.iter().enumerate() {
            if &claim.key().index_id != id
                || generations
                    .binary_search(&claim.key().generation.0)
                    .is_err()
            {
                continue;
            }
            let matches = inner
                .replayed
                .state
                .catalog
                .index_catalog
                .visit_generation(id, claim.key().generation, |record| {
                    Ok::<_, Error>(
                        record.state == LifecycleState::Reclaimed
                            && record.reclaimed_at == Some(commit)
                            && record.artifact.as_ref().is_some_and(|artifact| {
                                &artifact.manifest_digest == claim.logical_manifest_digest()
                                    && artifact.encryption.as_deref().is_some_and(|binding| {
                                        binding.format_version == claim.binding().format_version()
                                            && &binding.encrypted_manifest_digest
                                                == claim.encrypted_manifest_digest()
                                    })
                            }),
                    )
                })
                .map_err(index_error)?
                .unwrap_or(Ok(false))?;
            if matches {
                selected[position / 64] |= 1u64 << (position % 64);
                held += 1;
            }
        }
        if held == 0 {
            return Self::capture(inner, id, generations, ReplayBudget::Existing(work));
        }
        #[cfg(test)]
        clock_probe::observe(true, work.deadline());
        // Every original selection attempt has already consumed its candidate
        // credit. Reuse matching prepaid claims; unheld generations remain debt.
        Ok(Self::Held(HeldReplay {
            selected,
            missing: generations.len().saturating_sub(held),
            work,
        }))
    }

    pub(super) fn reconcile_with_claims(
        self,
        store: &cognivium_index_artifact_local::EncryptedLocalArtifactStore,
        claims: Vec<PreparedEncryptedArtifactReclamation<'_>>,
    ) -> PhysicalOutcome {
        let Self::Held(held) = self else {
            drop(claims);
            return self.reconcile(store);
        };
        let mut physical = PhysicalOutcome {
            pending: held.missing,
            ..Default::default()
        };
        for (position, claim) in claims.into_iter().enumerate() {
            if position >= 256 || held.selected[position / 64] & (1u64 << (position % 64)) == 0 {
                drop(claim);
                continue;
            }
            if held.work.deadline().check().is_err() {
                physical.pending = physical.pending.saturating_add(1);
                drop(claim);
                continue;
            }
            match claim
                .quarantine("durable encrypted catalog reclaimed replay using original claim")
            {
                Ok(receipt) => {
                    physical.quarantines = physical.quarantines.saturating_add(1);
                    physical.quarantined_bytes = physical
                        .quarantined_bytes
                        .saturating_add(receipt.moved_bytes);
                }
                Err(_) => physical.pending = physical.pending.saturating_add(1),
            }
        }
        physical
    }
    pub(super) fn capture(
        inner: &Inner,
        id: &IndexId,
        generations: &[u64],
        budget: ReplayBudget,
    ) -> Result<Self> {
        if generations.is_empty() {
            return Ok(Self::Empty);
        }
        // This is the original replay clock's location: after reconstructing
        // the cached list, before recovery work. Never restart it on unlock.
        let work = match budget {
            ReplayBudget::Existing(work) => work,
            ReplayBudget::Initial => ResourceBudget::new(
                generations.len(),
                reclamation_io_bytes(generations.len())?,
                Deadline::after(Duration::from_millis(
                    inner.replayed.config.resources.io.default_wait_millis,
                )),
            ),
        };
        #[cfg(test)]
        clock_probe::observe(true, work.deadline());
        let bytes = add(
            4096,
            allocation(mul(generations.len(), size_of::<Candidate>())?)?,
        )?;
        let Ok(mut planning) = inner
            .replayed
            .artifact_store
            .reserve_reclamation_batch_memory(bytes)
        else {
            return Ok(Self::Pending(generations.len()));
        };
        let mut candidates = bounded_vec(generations.len(), "recovery binding")?;
        let mut missing = 0usize;
        for generation in generations {
            // False means original artifact account pressure. A cached result
            // remains successful, with physical debt as for recovery pressure.
            let copied = inner
                .replayed
                .state
                .catalog
                .index_catalog
                .visit_generation(
                    id,
                    Generation(*generation),
                    |record| -> Result<Option<bool>> {
                        let Some(artifact) = &record.artifact else {
                            return Ok(None);
                        };
                        let Ok(bytes) = Candidate::bytes(id, artifact) else {
                            return Ok(None);
                        };
                        if planning.grow(bytes).is_err() {
                            return Ok(Some(false));
                        }
                        match Candidate::copy(id, record) {
                            Ok(candidate) => {
                                candidates.push(candidate);
                                Ok(Some(true))
                            }
                            Err(_) => Ok(None),
                        }
                    },
                )
                .map_err(index_error)?
                .transpose()?
                .flatten();
            match copied {
                Some(true) => {}
                Some(false) => return Ok(Self::Pending(generations.len())),
                None => missing = missing.saturating_add(1),
            }
        }
        Ok(Self::Captured(ReplayCapture {
            candidates,
            missing,
            total: generations.len(),
            work,
            _planning: planning,
        }))
    }
    pub(super) fn reconcile(
        self,
        store: &cognivium_index_artifact_local::EncryptedLocalArtifactStore,
    ) -> PhysicalOutcome {
        let mut captured = match self {
            Self::Empty => return PhysicalOutcome::default(),
            Self::Pending(pending) => {
                return PhysicalOutcome {
                    pending,
                    ..Default::default()
                };
            }
            Self::Held(held) => {
                return PhysicalOutcome {
                    pending: held.missing.saturating_add(
                        held.selected
                            .iter()
                            .map(|bits| bits.count_ones() as usize)
                            .sum(),
                    ),
                    ..Default::default()
                };
            }
            Self::Captured(captured) => captured,
        };
        let mut session = match store.begin_reclamation_recovery(&mut captured.work) {
            Ok(session) => session,
            Err(_) => {
                return PhysicalOutcome {
                    pending: captured.total,
                    ..Default::default()
                };
            }
        };
        let mut physical = PhysicalOutcome {
            pending: captured.missing,
            ..Default::default()
        };
        for candidate in &captured.candidates {
            match session.reconcile_bound(
                &candidate.key,
                &candidate.artifact.manifest_digest,
                &candidate.binding,
                "durable encrypted catalog reclaimed replay",
            ) {
                Ok(ArtifactReclamationOutcome::Quarantined(receipt)) => {
                    physical.quarantines = physical.quarantines.saturating_add(1);
                    physical.quarantined_bytes = physical
                        .quarantined_bytes
                        .saturating_add(receipt.moved_bytes);
                }
                Ok(ArtifactReclamationOutcome::AbsentAfterBarrier) => {}
                Err(_) => physical.pending = physical.pending.saturating_add(1),
            }
        }
        physical
    }
}

pub(super) fn quarantine(claims: Vec<PreparedEncryptedArtifactReclamation<'_>>) -> PhysicalOutcome {
    let mut physical = PhysicalOutcome::default();
    for claim in claims {
        match claim.quarantine("durable encrypted catalog reclaimed") {
            Ok(receipt) => {
                physical.quarantines = physical.quarantines.saturating_add(1);
                physical.quarantined_bytes = physical
                    .quarantined_bytes
                    .saturating_add(receipt.moved_bytes);
            }
            Err(_) => physical.pending = physical.pending.saturating_add(1),
        }
    }
    physical
}

pub(super) fn finish(
    store: &cognivium_index_artifact_local::EncryptedLocalArtifactStore,
    metrics: &super::super::reclamation_metrics::EncryptedReclamationMetrics,
    mut response: IndexReclaimResponse,
    mut physical: PhysicalOutcome,
    quarantine_grace_seconds: u64,
) -> IndexReclaimResponse {
    let now = u64::try_from(crate::engine::now_millis()).unwrap_or(0);
    let before = now.saturating_sub(quarantine_grace_seconds.saturating_mul(1000));
    let (purged, purged_bytes) = match store.sweep_quarantine(before, 256) {
        Ok(report) => (report.purged, report.purged_bytes),
        Err(_) => {
            physical.pending = physical.pending.saturating_add(1);
            (0, 0)
        }
    };
    metrics.record_physical(
        physical.quarantines,
        physical.quarantined_bytes,
        physical.pending,
        purged,
        purged_bytes,
    );
    response.physical_pending = physical.pending;
    response.quarantined_bytes = physical.quarantined_bytes;
    response.quarantine_purged = purged;
    response.purged_bytes = purged_bytes;
    response
}
