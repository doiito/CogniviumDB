//! Ciphertext-only candidate publication from one frozen checkpoint history.

use super::{
    EncryptedPackReadContext, RecoveryPackConfig, RecoveryPackResources, anchor_from_descriptor,
    corrupt_message, directory,
    history::{EncryptedCheckpointHistory, EncryptedCheckpointHistoryRead},
    provider_error,
};
use crate::{
    Result,
    engine::{
        authority,
        recovery::{RecoveryConfig, RecoveryProof, RecoveryProofMemory},
        storage_error,
    },
};
use cognivium_common::{Deadline, Digest, StableError};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_recovery_pack_local::{
    EncryptedPackDescriptor, EncryptedPackWriteContext, PublishedEncryptedPack,
};
use cognivium_storage_api::{SnapshotReader, StorageEngine};
use cognivium_storage_local::LocalStorage;
use cognivium_types::CommitSeq;
use cognivium_wal::{EncryptedWalRetentionPlanMode, WalRetentionAnchor};

pub(in crate::engine) struct EncryptedCheckpointCandidateResources<'a> {
    database_dir: &'a std::path::Path,
    config: &'a RecoveryPackConfig,
    history: RecoveryPackResources<'a>,
    candidate: RecoveryPackResources<'a>,
    read: EncryptedPackReadContext<'a>,
    write: EncryptedPackWriteContext<'a>,
}

impl<'a> EncryptedCheckpointCandidateResources<'a> {
    pub(in crate::engine) const fn new(
        database_dir: &'a std::path::Path,
        config: &'a RecoveryPackConfig,
        history: RecoveryPackResources<'a>,
        candidate: RecoveryPackResources<'a>,
        read: EncryptedPackReadContext<'a>,
        write: EncryptedPackWriteContext<'a>,
    ) -> Self {
        Self {
            database_dir,
            config,
            history,
            candidate,
            read,
            write,
        }
    }
}

pub(in crate::engine) fn publish_verified_candidate(
    history: &EncryptedCheckpointHistory,
    database_dir: &std::path::Path,
    config: &RecoveryPackConfig,
    history_resources: RecoveryPackResources<'_>,
    candidate_resources: RecoveryPackResources<'_>,
    read: EncryptedPackReadContext<'_>,
    write: EncryptedPackWriteContext<'_>,
) -> Result<PublishedEncryptedPack> {
    publish_verified_candidate_until(
        history,
        EncryptedCheckpointCandidateResources::new(
            database_dir,
            config,
            history_resources,
            candidate_resources,
            read,
            write,
        ),
        Deadline::unbounded(),
        &mut || Ok(()),
    )
}

pub(in crate::engine) fn publish_verified_candidate_until(
    history: &EncryptedCheckpointHistory,
    resources: EncryptedCheckpointCandidateResources<'_>,
    deadline: Deadline,
    check: &mut impl FnMut() -> Result<()>,
) -> Result<PublishedEncryptedPack> {
    check()?;
    history
        .plan()
        .validate_candidate_context(
            resources.write.database_id,
            resources.write.security_domain,
            resources.write.generation,
        )
        .map_err(crate::wal::map_error)?;
    history
        .plan()
        .validate_candidate_context(
            resources.read.expected.database_id,
            resources.read.expected.security_domain,
            resources.read.expected.generation,
        )
        .map_err(crate::wal::map_error)?;
    if resources.read.expected.database_id != resources.write.database_id
        || resources.read.expected.security_domain != resources.write.security_domain
        || resources.read.expected.generation != resources.write.generation
        || !resources
            .read
            .expected
            .allowed_key_ids
            .contains(&resources.write.active_key_id)
    {
        return Err(corrupt_message(
            "encrypted checkpoint candidate contexts disagree",
        ));
    }

    let mut source_error = None;
    let published = cognivium_recovery_pack_local::publish_encrypted_with_resources(
        &directory(resources.database_dir),
        resources.config,
        history.head(),
        resources.candidate,
        resources.write,
        |sink| match history.visit_authenticated_records_until(
            deadline,
            EncryptedCheckpointHistoryRead::new(
                resources.database_dir,
                resources.config,
                resources.history,
                resources.read,
            ),
            check,
            |seq, payload| sink(seq, payload).map_err(provider_error),
        ) {
            Ok(head) if head == history.head() => Ok(()),
            Ok(_) => {
                source_error = Some(corrupt_message("encrypted checkpoint source head changed"));
                Err(producer_aborted())
            }
            Err(error) => {
                source_error = Some(error);
                Err(producer_aborted())
            }
        },
    );
    if let Some(error) = source_error {
        return Err(error);
    }
    let published = published.map_err(provider_error)?;
    check()?;
    let inspection = published
        .physical_source()
        .verify_with_resources(
            &published.descriptor,
            resources.config,
            resources.candidate,
            resources.read,
        )
        .map_err(provider_error)?;
    check()?;
    if inspection.descriptor != published.descriptor.logical {
        return Err(corrupt_message(
            "encrypted checkpoint candidate inspection changed",
        ));
    }
    published
        .physical_source()
        .require_namespace_binding(
            &directory(resources.database_dir).join(&published.descriptor.file_name),
            resources.candidate,
        )
        .map_err(provider_error)?;
    check()?;
    Ok(published)
}

fn producer_aborted() -> StableError {
    StableError::new(
        "RECOVERY_PACK_PRODUCER",
        "encrypted checkpoint source traversal failed",
    )
}

/// Storage view pinned at the same head as a WAL retention plan.
pub(in crate::engine) struct EncryptedCheckpointStorageSnapshot {
    head: u64,
    reader: Box<dyn SnapshotReader>,
}

impl EncryptedCheckpointStorageSnapshot {
    pub(in crate::engine) fn capture(storage: &LocalStorage, expected_head: u64) -> Result<Self> {
        let head = storage.head().map_err(storage_error)?.0;
        if head != expected_head {
            return Err(corrupt_message(
                "encrypted checkpoint Storage head differs from WAL plan",
            ));
        }
        let reader = storage
            .snapshot(CommitSeq(expected_head))
            .map_err(storage_error)?;
        Ok(Self {
            head: expected_head,
            reader,
        })
    }
}

/// Phase A evidence captured at one transaction boundary. The owned WAL plan
/// and Storage snapshot remain pinned after foreground commits resume.
pub(in crate::engine) struct EncryptedCheckpointPhaseA {
    history: EncryptedCheckpointHistory,
    storage: EncryptedCheckpointStorageSnapshot,
    pack_admission: Option<super::owned::PackOwnerAdmission>,
}

impl EncryptedCheckpointPhaseA {
    pub(in crate::engine) fn new(
        history: EncryptedCheckpointHistory,
        storage: EncryptedCheckpointStorageSnapshot,
    ) -> Result<Self> {
        if history.head() != storage.head {
            return Err(corrupt_message("encrypted checkpoint Phase A heads differ"));
        }
        Ok(Self {
            history,
            storage,
            pack_admission: None,
        })
    }

    pub(in crate::engine) fn with_pack_admission(
        mut self,
        admission: super::owned::PackOwnerAdmission,
    ) -> Self {
        self.pack_admission = Some(admission);
        self
    }

    pub(in crate::engine) fn take_pack_admission(
        &mut self,
    ) -> Option<super::owned::PackOwnerAdmission> {
        self.pack_admission.take()
    }

    pub(in crate::engine) const fn head(&self) -> u64 {
        self.history.head()
    }

    pub(in crate::engine) fn mode(&self) -> EncryptedWalRetentionPlanMode {
        self.history.plan().mode()
    }

    pub(in crate::engine) fn history(&self) -> &EncryptedCheckpointHistory {
        &self.history
    }

    pub(in crate::engine) fn storage(&self) -> &EncryptedCheckpointStorageSnapshot {
        &self.storage
    }

    pub(in crate::engine) fn validate_candidate(
        &self,
        candidate: &VerifiedEncryptedCheckpointCandidate,
    ) -> Result<()> {
        if self.head() != candidate.head
            || self.history.retention_epoch() != candidate.retention_epoch
        {
            return Err(corrupt_message(
                "encrypted checkpoint proof differs from Phase A",
            ));
        }
        self.history
            .plan()
            .validate_candidate_context(
                candidate.descriptor().database_id,
                candidate.descriptor().security_domain,
                candidate.descriptor().generation,
            )
            .map_err(crate::wal::map_error)
    }
}

pub(in crate::engine) struct EncryptedCheckpointProofResources<'a> {
    pub recovery: &'a RecoveryConfig,
    pub page_codecs: PageCodecRuntime,
    pub proof_memory: RecoveryProofMemory,
    pub pack: RecoveryPackResources<'a>,
    pub read: EncryptedPackReadContext<'a>,
}

/// Opaque evidence that one fully authenticated candidate matches the H-point
/// Storage durable-record rows and authority coverage.
pub(in crate::engine) struct VerifiedEncryptedCheckpointCandidate {
    candidate: CandidatePack,
    anchor: WalRetentionAnchor,
    head: u64,
    retention_epoch: u64,
    projection_source_digest: Digest,
}

// Preserve the publisher's existing stack value; boxing it would allocate
// outside the Root's prepaid persistent-owner admission.
#[allow(clippy::large_enum_variant)]
enum CandidatePack {
    Direct(PublishedEncryptedPack),
    Owned(std::sync::Arc<super::owned::PackVersion>),
}

impl VerifiedEncryptedCheckpointCandidate {
    pub(in crate::engine) fn descriptor(&self) -> &EncryptedPackDescriptor {
        match &self.candidate {
            CandidatePack::Direct(pack) => &pack.descriptor,
            CandidatePack::Owned(owner) => owner.descriptor(),
        }
    }

    pub(in crate::engine) fn retain(
        mut self,
        admission: super::owned::PackOwnerAdmission,
    ) -> Result<Self> {
        let CandidatePack::Direct(pack) = self.candidate else {
            return Err(corrupt_message("checkpoint candidate already has an owner"));
        };
        let (source, descriptor) = pack.into_source_and_descriptor();
        self.candidate = CandidatePack::Owned(admission.finish(
            source,
            descriptor,
            &self.anchor,
            self.retention_epoch,
        )?);
        Ok(self)
    }

    pub(in crate::engine) fn owner(&self) -> Result<&std::sync::Arc<super::owned::PackVersion>> {
        match &self.candidate {
            CandidatePack::Owned(owner) => Ok(owner),
            CandidatePack::Direct(_) => Err(corrupt_message(
                "checkpoint publication lacks its prepaid owner",
            )),
        }
    }

    pub(in crate::engine) fn anchor(&self) -> &WalRetentionAnchor {
        &self.anchor
    }

    pub(in crate::engine) const fn head(&self) -> u64 {
        self.head
    }

    pub(in crate::engine) const fn retention_epoch(&self) -> u64 {
        self.retention_epoch
    }

    pub(in crate::engine) fn projection_source_digest(&self) -> &Digest {
        &self.projection_source_digest
    }
}

pub(in crate::engine) fn prove_candidate(
    history: &EncryptedCheckpointHistory,
    candidate: PublishedEncryptedPack,
    database_dir: &std::path::Path,
    storage: &EncryptedCheckpointStorageSnapshot,
    resources: EncryptedCheckpointProofResources<'_>,
) -> Result<VerifiedEncryptedCheckpointCandidate> {
    prove_candidate_until(
        history,
        candidate,
        database_dir,
        storage,
        resources,
        &mut || Ok(()),
    )
}

pub(in crate::engine) fn prove_candidate_until(
    history: &EncryptedCheckpointHistory,
    candidate: PublishedEncryptedPack,
    database_dir: &std::path::Path,
    storage: &EncryptedCheckpointStorageSnapshot,
    resources: EncryptedCheckpointProofResources<'_>,
    check: &mut impl FnMut() -> Result<()>,
) -> Result<VerifiedEncryptedCheckpointCandidate> {
    check()?;
    let head = history.head();
    if storage.head != head
        || candidate.descriptor.generation != history.retention_epoch()
        || candidate.descriptor.logical.last_commit_seq != head
        || candidate.descriptor.logical.record_count != head
    {
        return Err(corrupt_message(
            "encrypted checkpoint candidate differs from proof plan",
        ));
    }
    history
        .plan()
        .validate_candidate_context(
            resources.read.expected.database_id,
            resources.read.expected.security_domain,
            resources.read.expected.generation,
        )
        .map_err(crate::wal::map_error)?;

    let mut proof = RecoveryProof::new_with_resources(
        resources.recovery,
        resources.page_codecs,
        resources.proof_memory,
    )?;
    let mut projection_source = authority::AuthorityProjectionSourceDigest::empty();
    let mut semantic_error = None;
    let inspection = candidate.physical_source().visit_with_resources(
        &candidate.descriptor,
        &resources.recovery.pack,
        resources.pack,
        resources.read,
        |physical_seq, payload| {
            let result = (|| {
                check()?;
                let record = crate::security_wire::decode_with(payload, |bytes| {
                    resources.read.memory.reserve(bytes)
                })?;
                if record.commit_seq() != physical_seq || !record.supported_format_pair() {
                    return Err(corrupt_message(
                        "encrypted checkpoint candidate record differs from physical sequence",
                    ));
                }
                let digest = proof.append_with_digest(&record)?;
                projection_source.append_digest(physical_seq, digest)?;
                check()
            })();
            match result {
                Ok(()) => Ok(()),
                Err(error) => {
                    semantic_error = Some(error);
                    Err(proof_aborted())
                }
            }
        },
    );
    if let Some(error) = semantic_error {
        return Err(error);
    }
    let inspection = inspection.map_err(provider_error)?;
    check()?;
    if inspection.descriptor != candidate.descriptor.logical || projection_source.head() != head {
        return Err(corrupt_message(
            "encrypted checkpoint candidate proof coverage changed",
        ));
    }
    proof.checkpoint(storage.reader.as_ref(), head)?;
    authority::validate_captured_coverage(
        storage.reader.as_ref(),
        head,
        projection_source.digest(),
    )?;
    check()?;
    candidate
        .physical_source()
        .require_namespace_binding(
            &directory(database_dir).join(&candidate.descriptor.file_name),
            resources.pack,
        )
        .map_err(provider_error)?;
    check()?;
    proof.complete_verification();
    let anchor = anchor_from_descriptor(
        &candidate.descriptor,
        &resources.recovery.pack,
        resources.read.expected,
    )?;
    Ok(VerifiedEncryptedCheckpointCandidate {
        candidate: CandidatePack::Direct(candidate),
        anchor,
        head,
        retention_epoch: history.retention_epoch(),
        projection_source_digest: Digest::from_blake3_bytes(projection_source.digest()),
    })
}

fn proof_aborted() -> StableError {
    StableError::new(
        "RECOVERY_CHECKPOINT_PROOF",
        "encrypted checkpoint candidate proof aborted",
    )
}
