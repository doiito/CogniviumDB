//! The physical publisher owns compensation; this layer owns logical proof.
use cognivium_common::{Digest, ResourceBudget};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactRangeSnapshot, ArtifactWorkspaceProducer,
    ArtifactWorkspacePublishedArtifacts,
};

use super::*;

/// Returned by a trusted physical adapter after its own resource admission.
/// Field order keeps compensation ahead of dropping published metadata.
#[derive(Debug)]
pub struct RetentionWorkspacePublication<P> {
    publication: P,
    artifacts: ArtifactWorkspacePublishedArtifacts,
}

impl<P> RetentionWorkspacePublication<P> {
    pub fn new(publication: P, artifacts: ArtifactWorkspacePublishedArtifacts) -> Self {
        Self {
            publication,
            artifacts,
        }
    }
}

/// Keeps the original construction fee alive through explicit compensation or
/// the transition into a later prepaid commit owner. Clones share one charge.
#[derive(Debug, Clone)]
pub struct RetentionPublicationPlanning {
    _reservation: Arc<MemoryReservation>,
}

impl RetentionPublicationPlanning {
    pub(super) fn shares_plan(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self._reservation, &other._reservation)
    }
    pub(super) fn new(reservation: MemoryReservation) -> Self {
        Self {
            _reservation: Arc::new(reservation),
        }
    }
}

/// Retained by the caller on success, ordinary error, or unwind after publish.
/// Field order compensates before releasing the original construction fee.
#[derive(Debug)]
pub struct RetentionPublicationOwner<P> {
    publication: P,
    planning: RetentionPublicationPlanning,
}

impl<P> RetentionPublicationOwner<P> {
    pub fn publication(&self) -> &P {
        &self.publication
    }
    pub fn into_parts(self) -> (P, RetentionPublicationPlanning) {
        (self.publication, self.planning)
    }
}

pub(super) fn metadata_memory_bytes() -> Result<usize> {
    // Arc's two counters and its value are prepaid before allocation; the
    // existing bounded metadata envelope covers allocator/layout padding.
    (2 * MAX_RETENTION_CONFIG_BYTES + 16 * 1024)
        .checked_add(std::mem::size_of::<MemoryReservation>())
        .and_then(|bytes| bytes.checked_add(2 * std::mem::size_of::<usize>()))
        .ok_or_else(|| limit("retention publication planning fee overflows"))
}

impl PreparedRetentionBuild {
    /// Publishes the actual frozen producer and validates the full final seed
    /// through a read-only physical loader. The trusted adapter retains its
    /// armed owner, admits physical expansion/buffers/sync to the caller's
    /// original accounts, and must not authorize WAL from this result alone.
    /// `publication` must initially be empty and remains populated if final
    /// verification fails or unwinds, so the caller can explicitly compensate
    /// and handle cleanup failure. All callbacks/cleanup run outside Engine.
    pub fn publish_and_open_with_publication<P>(
        self,
        publication: &mut Option<RetentionPublicationOwner<P>>,
        publish: impl FnOnce(
            &ArtifactManifestSeed,
            Box<dyn ArtifactWorkspaceProducer>,
        ) -> Result<RetentionWorkspacePublication<P>>,
        loader: impl FnOnce(
            &P,
            &ArtifactKey,
            &Digest,
            &mut ResourceBudget,
        ) -> Result<ArtifactRangeSnapshot>,
    ) -> Result<VerifiedRetentionBuild> {
        if publication.is_some() {
            return Err(contract("retention publication owner slot is not empty"));
        }
        self.deadline.check()?;
        self.verification.with_budget(|_| Ok(()))?;
        if self.algorithm.plan() != &self.plan
            || self.source.authority() != &self.plan.authority
            || !self.source.shares_parent_memory(&self.memory)
            || !self.algorithm.shares_parent_memory(&self.memory)
        {
            return Err(contract(
                "retention frozen build plan, source, or parent changed",
            ));
        }
        drop(self.memory.reserve(self.operation_memory)?);
        self.source.preflight_replay(self.deadline)?;
        let operation = self.algorithm.into_operation(self.verification.clone())?;
        if operation.producer.plan() != self.plan.workspace {
            return Err(contract("retention producer workspace plan changed"));
        }
        operation.producer.validate_seed(&self.plan.seed)?;
        self.deadline.check()?;
        let published = publish(&self.plan.seed, operation.producer)?;
        let RetentionWorkspacePublication {
            publication: owner,
            artifacts,
        } = published;
        *publication = Some(RetentionPublicationOwner {
            publication: owner,
            planning: self._reservation.clone(),
        });
        self.deadline.check()?;
        let manifest = artifacts.manifest;
        let usage = artifacts.workspace;
        if manifest.body.seed != self.plan.seed
            || manifest.body.total_bytes == 0
            || manifest.body.total_bytes > self.plan.workspace.maximum_final_bytes
            || manifest.body.files.len() != self.plan.workspace.final_file_count as usize
            || usage.workspace_peak_bytes > self.plan.workspace.maximum_workspace_bytes
            || usage.scratch_peak_bytes > self.plan.workspace.maximum_scratch_bytes
            || usage.scratch_peak_entries > self.plan.workspace.maximum_scratch_entries
            || usage.final_written_bytes != manifest.body.total_bytes
        {
            return Err(contract(
                "retention published manifest or workspace violates frozen plan",
            ));
        }
        let staging = artifacts.output.verification.clone();
        staging.validate(self.plan.workspace)?;
        if !staging.full_artifact || staging.checked_bytes == 0 {
            return Err(contract("retention staging proof is incomplete"));
        }
        let proof = operation.normalizer.normalize(artifacts.output)?;
        if proof.authority != self.plan.authority
            || !proof.verification.full_artifact
            || proof.verification.checked_bytes != staging.checked_bytes
            || proof.verification.checked_pages != staging.checked_pages
            || proof.publication_digest != staging.verification_digest
        {
            return Err(contract(
                "retention publication proof disagrees with staging",
            ));
        }
        self.deadline.check()?;
        let opened = self.verification.with_budget(|budget| {
            self.opener.open_with_seed_loader(
                RetentionArtifactOpenBinding {
                    manifest_digest: &manifest.manifest_digest,
                    total_bytes: manifest.body.total_bytes,
                    authority: &proof.authority,
                    verification: &proof.verification,
                },
                budget,
                Some(&self.plan.seed),
                |key, digest, work| {
                    loader(
                        &publication
                            .as_ref()
                            .expect("published owner retained")
                            .publication,
                        key,
                        digest,
                        work,
                    )
                },
            )
        })?;
        if self.source.authority() != &self.plan.authority
            || !self.source.shares_parent_memory(&self.memory)
        {
            return Err(contract(
                "retention source changed before final verification completed",
            ));
        }
        self.deadline.check()?;
        Ok(VerifiedRetentionBuild {
            manifest,
            proof,
            opened,
            _reservation: self._reservation,
        })
    }
}
