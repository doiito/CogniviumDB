//! Physical WAL v4 current segment owner. The root lock and verified manifest
//! publication remain external; restart never recreates a sealer for old bytes.
use std::{
    fs::File,
    io::{Read, Write},
    path::{Path, PathBuf},
};

use cognivium_common::{
    Deadline, Result,
    publication::{PublicationPhase, RecoveryFence, RecoveryStatus},
};
use cognivium_envelope_crypto::{
    KeyProvider, MAX_HEADER_BYTES, ObjectIdentity, ObjectKind, Sealer,
};
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, IoContext, filesystem_available_bytes,
    stream_io::{GovernedWriter, metadata_operation},
};

use crate::{
    RecoveredFrame, WalConfig, WalRecoveryMemory,
    deadline_io::WalIo,
    encrypted_io::read_header,
    encrypted_manifest::{
        EncryptedManifest, SealedSegment, SegmentIdentity, UnresolvedCommitRange,
    },
    encrypted_manifest_files::{
        EncryptedManifestFiles, ManifestPublicationReceipt, PreparedManifestPublication,
    },
    encrypted_record::{self, RecordPlan},
    encrypted_root_policy::TrustedEncryptedRoot,
    encrypted_segment::{self, SEALED_PRELUDE_BYTES, SegmentPrelude},
    encrypted_witness::{self, WitnessRecord},
    faults::{FaultPoint, Hooks},
    files,
    model::{corrupt, io_error, limit},
    namespace::{self, WalNamespaceCounters},
    publication_error::{PublicationStage as Stage, at},
};

#[cfg(test)]
use crate::encrypted_manifest::Digest32;

mod append_plan;
mod current_durability;
mod transition;
pub(crate) use transition::{PlannedRetentionTransition, ReplacementTransition};
mod prepared;
mod read_current;
mod resident_prefix;
pub(crate) use prepared::PreparedCurrentSegment;
pub use resident_prefix::{AuthenticatedEncryptedWalCurrentPrefix, EncryptedWalCurrentPrefix};
mod authenticated_current;
pub(crate) use authenticated_current::{AuthenticatedCurrent, RecheckedCurrent};
mod backup_history;
mod range;
mod retirement;
pub(crate) use backup_history::SealedBackupProof;
pub(crate) use range::EncryptedRangeVisitSummary;

pub(crate) struct ReplacementCapacity {
    segment: DeviceCapacityPermit,
    control: DeviceCapacityPermit,
}

// The sealers already live on the caller's bounded stack. Boxing the prepared
// variant would introduce an additional unaccounted allocation on every rotation.
#[allow(clippy::large_enum_variant)]
enum ReplacementPublication {
    Prepared(PreparedReplacementPublication),
    Fresh(Option<ReplacementCapacity>),
}

struct PreparedReplacementPublication {
    current: PreparedCurrentSegment,
    manifest: PreparedManifestPublication,
    authenticated: Option<RecheckedCurrent>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SegmentSeed {
    pub id: u64,
    pub generation: u64,
    pub first_commit_seq: u64,
}

impl SegmentSeed {
    fn validate(self) -> Result<()> {
        if self.id == 0 || self.generation == 0 || self.first_commit_seq == 0 {
            return Err(corrupt("encrypted WAL segment seed is zero"));
        }
        Ok(())
    }

    fn prelude(self) -> SegmentPrelude {
        SegmentPrelude {
            segment_id: self.id,
            generation: self.generation,
            first_commit_seq: self.first_commit_seq,
        }
    }
}

pub(crate) struct EncryptedSegmentFiles<'a> {
    directory: PathBuf,
    config: &'a WalConfig,
    governor: &'a DeviceIoGovernor,
    memory: &'a WalRecoveryMemory,
    provider: &'a dyn KeyProvider,
    root: TrustedEncryptedRoot<'a>,
    namespace: WalNamespaceCounters,
    deadline: Option<Deadline>,
}

impl<'a> EncryptedSegmentFiles<'a> {
    pub(crate) fn new(
        directory: &Path,
        config: &'a WalConfig,
        governor: &'a DeviceIoGovernor,
        memory: &'a WalRecoveryMemory,
        provider: &'a dyn KeyProvider,
        root: TrustedEncryptedRoot<'a>,
    ) -> Result<Self> {
        Self::new_with_deadline(directory, config, governor, memory, provider, root, None)
    }

    pub(crate) fn new_until(
        directory: &Path,
        config: &'a WalConfig,
        governor: &'a DeviceIoGovernor,
        memory: &'a WalRecoveryMemory,
        provider: &'a dyn KeyProvider,
        root: TrustedEncryptedRoot<'a>,
        deadline: Deadline,
    ) -> Result<Self> {
        Self::new_with_deadline(
            directory,
            config,
            governor,
            memory,
            provider,
            root,
            Some(deadline),
        )
    }

    pub(crate) fn new_with_deadline(
        directory: &Path,
        config: &'a WalConfig,
        governor: &'a DeviceIoGovernor,
        memory: &'a WalRecoveryMemory,
        provider: &'a dyn KeyProvider,
        root: TrustedEncryptedRoot<'a>,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        config.validate()?;
        memory.validate_limit(config.recovery_memory_hard_bytes)?;
        root.validate()?;
        let namespace = WalNamespaceCounters::default();
        let io = WalIo::with_optional_deadline(governor, IoContext::commit_recovery(), deadline);
        namespace::encrypted_inventory_io(directory, config.max_directory_entries, io, &namespace)?;
        if namespace::path_exists_io(&directory.join(files::MANIFEST_NAME), io, &namespace)? {
            return Err(corrupt(
                "encrypted and plaintext WAL manifests cannot coexist",
            ));
        }
        Ok(Self {
            directory: directory.to_owned(),
            config,
            governor,
            memory,
            provider,
            root,
            namespace,
            deadline,
        })
    }

    pub(super) fn io(&self, context: IoContext) -> WalIo<'_> {
        WalIo::with_optional_deadline(self.governor, context, self.deadline)
    }

    /// Called only while the root lock excludes writers and no v4 reader or
    /// backup lease can retain a retired object. Authenticate every live byte
    /// before deleting files absent from the published manifest.
    pub(crate) fn reconcile_unreferenced(
        &self,
        manifest: &EncryptedManifest,
        manifests: &EncryptedManifestFiles<'a>,
        hooks: &Hooks,
    ) -> Result<namespace::EncryptedReclaimReport> {
        self.reconcile_unreferenced_pinned(manifest, manifests, hooks, |_| false)
    }

    pub(crate) fn reconcile_unreferenced_pinned(
        &self,
        manifest: &EncryptedManifest,
        manifests: &EncryptedManifestFiles<'a>,
        hooks: &Hooks,
        is_pinned: impl Fn(u64) -> bool,
    ) -> Result<namespace::EncryptedReclaimReport> {
        if !manifests.confirms_published(&self.directory, manifest)? {
            return Err(corrupt(
                "encrypted WAL reclaim manifest differs from publisher",
            ));
        }
        let (_, on_disk) = EncryptedManifestFiles::reopen_with_deadline(
            &self.directory,
            self.config,
            self.governor,
            self.memory,
            self.provider,
            self.root,
            self.deadline,
        )?;
        if on_disk != *manifest {
            return Err(corrupt("encrypted WAL reclaim disk manifest differs"));
        }
        self.visit_recovered_writable(manifest, &mut |_| Ok(()))?;
        namespace::encrypted_reconcile(
            &self.directory,
            namespace::EncryptedReconcileSelection {
                manifest,
                is_pinned,
            },
            self.config,
            self.governor,
            IoContext::maintenance(),
            &self.namespace,
            hooks,
        )
    }

    /// A failed creation can leave an orphan numeric ID. The next attempt must
    /// use an ID greater than the largest file the inventory still observes.
    pub(crate) fn create_current(
        &self,
        seed: SegmentSeed,
        hooks: &Hooks,
    ) -> Result<CurrentSegmentWriter> {
        let prepared = self.prepare_current(seed)?;
        self.create_current_with_prepared(prepared, hooks)
    }

    /// Consume the old writer before sealing. A failed rotation never gives
    /// the caller its old sealer back, even if the new manifest stayed old.
    #[cfg(test)]
    pub(crate) fn rotate_current(
        &self,
        current: CurrentSegmentWriter,
        manifest: &EncryptedManifest,
        manifests: &mut EncryptedManifestFiles<'a>,
        hooks: &Hooks,
    ) -> Result<(CurrentSegmentWriter, EncryptedManifest)> {
        self.rotate_current_inner(
            current,
            manifest,
            manifests,
            ReplacementTransition::Rotate,
            ReplacementPublication::Fresh(None),
            hooks,
        )
    }

    pub(crate) fn reserve_replacement_capacity(
        &self,
        manifests: &EncryptedManifestFiles<'_>,
    ) -> Result<ReplacementCapacity> {
        Ok(ReplacementCapacity {
            segment: self.reserve_current_bytes()?,
            control: manifests.reserve_replacement_control()?,
        })
    }

    pub(crate) fn rotate_current_reserved(
        &self,
        current: CurrentSegmentWriter,
        manifest: &EncryptedManifest,
        manifests: &mut EncryptedManifestFiles<'a>,
        transition: ReplacementTransition,
        capacity: ReplacementCapacity,
        hooks: &Hooks,
    ) -> Result<(CurrentSegmentWriter, EncryptedManifest)> {
        self.rotate_current_inner(
            current,
            manifest,
            manifests,
            transition,
            ReplacementPublication::Fresh(Some(capacity)),
            hooks,
        )
    }

    pub(crate) fn rotate_current_prepared(
        &self,
        current: CurrentSegmentWriter,
        manifest: &EncryptedManifest,
        manifests: &mut EncryptedManifestFiles<'a>,
        transition: ReplacementTransition,
        prepared: (PreparedCurrentSegment, PreparedManifestPublication),
        hooks: &Hooks,
    ) -> Result<(CurrentSegmentWriter, EncryptedManifest)> {
        let (prepared_current, prepared_manifest) = prepared;
        self.rotate_current_inner(
            current,
            manifest,
            manifests,
            transition,
            ReplacementPublication::Prepared(PreparedReplacementPublication {
                current: prepared_current,
                manifest: prepared_manifest,
                authenticated: None,
            }),
            hooks,
        )
    }

    fn rotate_current_inner(
        &self,
        current: CurrentSegmentWriter,
        manifest: &EncryptedManifest,
        manifests: &mut EncryptedManifestFiles<'a>,
        transition: ReplacementTransition,
        mut prepared: ReplacementPublication,
        hooks: &Hooks,
    ) -> Result<(CurrentSegmentWriter, EncryptedManifest)> {
        manifest.validate(
            self.config,
            self.root.database_id,
            self.root.security_domain,
        )?;
        if !current.active
            || !current.fence.is_healthy()
            || current.sealer.is_none()
            || current.witness_sealer.is_none()
            || current.directory != self.directory
            || current.database_id != self.root.database_id
            || current.security_domain != self.root.security_domain
            || current.identity != manifest.current
        {
            return Err(corrupt(
                "encrypted WAL rotation owner differs from manifest",
            ));
        }
        let context = IoContext::commit_recovery();
        let io = self.io(context);
        current.synchronize_before_rotation(io)?;
        let authenticated = match &mut prepared {
            ReplacementPublication::Prepared(keys) => keys.authenticated.take(),
            ReplacementPublication::Fresh(_) => None,
        };
        let (witness, verified, _authenticated_owner) = match authenticated {
            Some(rechecked) => {
                let AuthenticatedCurrent {
                    witness,
                    verified,
                    _owner,
                    ..
                } = rechecked.into_current();
                (witness, Some(verified), Some(_owner))
            }
            None => {
                let witness = self
                    .read_witness(&manifest.current)
                    .map_err(at(Stage::CurrentVerify))?;
                (witness, None, None)
            }
        };
        if witness.latest != current.witness {
            return Err(corrupt(
                "encrypted WAL witness writer state differs from disk",
            ));
        }
        let verified = match verified {
            Some(verified) => verified,
            None => self
                .scan_segment_with(&manifest.current, Some(witness), &mut |_| Ok(()))
                .map_err(at(Stage::CurrentVerify))?,
        };
        if verified.observed_bytes != current.bytes
            || verified.frame_count != current.frame_count
            || verified.next_commit_seq != current.next_commit_seq
            || verified.next_frame_index
                != current
                    .sealer
                    .as_ref()
                    .expect("checked present")
                    .next_frame_index()
            || current.witness.commit_seq.checked_add(1) != Some(current.next_commit_seq)
            || current.witness.file_bytes != current.bytes
            || current.witness.frame_count != current.frame_count
            || current.witness.file_digest != verified.file_digest
            || current.witness.file_digest != *current.file_hash.finalize().as_bytes()
        {
            return Err(corrupt(
                "encrypted WAL current writer state differs from disk",
            ));
        }
        if transition.requires_sealed_verification() {
            self.verify_sealed(manifest)
                .map_err(at(Stage::SealedVerify))?;
        }
        drop(current);
        self.publish_replacement_with_prepared(
            manifest, manifests, verified, transition, prepared, hooks,
        )
    }

    /// Retire an authenticated current after the caller has staged replay and
    /// acquired the exclusive root lock. No old sealer is reconstructed.
    pub(crate) fn restart_writable(
        &self,
        manifest: &EncryptedManifest,
        manifests: &mut EncryptedManifestFiles<'a>,
        staged: RecoveryVisitSummary,
        hooks: &Hooks,
    ) -> Result<(CurrentSegmentWriter, EncryptedManifest, RestartCoverage)> {
        self.verify_sealed(manifest)?;
        let mut witness_observation =
            self.observe_witness(&manifest.current, WitnessTailMode::RepairIncomplete)?;
        let witness = witness_observation.chain;
        let mut verified = self.scan_segment_with_mode(
            &manifest.current,
            Some(witness),
            &mut |_| Ok(()),
            TailMode::RepairIncomplete,
        )?;
        if staged.next_commit_seq != verified.next_commit_seq
            || staged.witnessed_head != witness.latest.commit_seq
            || staged.sealed_segments != manifest.sealed.len()
            || staged.current_bytes != verified.observed_bytes
            || staged.physical_current_bytes != verified.physical_bytes
            || staged.current_digest != verified.file_digest
            || staged.physical_witness_bytes != witness_observation.physical_bytes
            || staged.complete_witness_bytes != witness_observation.complete_bytes
            || staged.witness_digest != witness_observation.digest
        {
            return Err(corrupt("encrypted WAL staged restart differs from disk"));
        }
        let coverage = RestartCoverage {
            witnessed_head: witness.latest.commit_seq,
            recovered_head: verified
                .next_commit_seq
                .checked_sub(1)
                .ok_or_else(|| corrupt("encrypted WAL restart head underflow"))?,
            discarded_partial_bytes: verified.physical_bytes - verified.observed_bytes,
        };
        if !manifests.confirms_published(&self.directory, manifest)? {
            return Err(corrupt(
                "encrypted WAL source manifest differs from publisher",
            ));
        }
        if verified.next_commit_seq > manifest.current.first_commit_seq
            && manifest.sealed.len() >= self.config.max_sealed_segments
        {
            return Err(limit("encrypted WAL sealed segment capacity exhausted"));
        }
        let file = verified
            .repair_file
            .take()
            .ok_or_else(|| corrupt("encrypted WAL restart file was not retained"))?;
        let context = IoContext::commit_recovery();
        let io = self.io(context);
        let observed_len = io.metadata_result(|| {
            file.metadata()
                .map(|metadata| metadata.len())
                .map_err(io_error)
        })?;
        if observed_len != verified.physical_bytes {
            return Err(corrupt("encrypted WAL tail changed before restart sync"));
        }
        if coverage.discarded_partial_bytes > 0 {
            hooks.hit(FaultPoint::V4TailBeforeTruncate)?;
            io.metadata(|| file.set_len(verified.observed_bytes))?;
            hooks.hit(FaultPoint::V4TailTruncated)?;
        }
        io.metadata(|| file.sync_all())?;
        if coverage.discarded_partial_bytes > 0 {
            hooks.hit(FaultPoint::V4TailFileSynced)?;
        }
        hooks.hit(FaultPoint::V4RestartSegmentSynced)?;
        let witness_file = witness_observation
            .repair_file
            .take()
            .ok_or_else(|| corrupt("encrypted WAL restart witness was not retained"))?;
        let witness_len = io.metadata_result(|| {
            witness_file
                .metadata()
                .map(|metadata| metadata.len())
                .map_err(io_error)
        })?;
        if witness_len != witness_observation.physical_bytes {
            return Err(corrupt("encrypted WAL witness changed before restart sync"));
        }
        if witness_observation.complete_bytes < witness_observation.physical_bytes {
            hooks.hit(FaultPoint::V4WitnessTailBeforeTruncate)?;
            io.metadata(|| witness_file.set_len(witness_observation.complete_bytes))?;
            hooks.hit(FaultPoint::V4WitnessTailTruncated)?;
        }
        io.metadata(|| witness_file.sync_all())?;
        if witness_observation.complete_bytes < witness_observation.physical_bytes {
            hooks.hit(FaultPoint::V4WitnessTailFileSynced)?;
        }
        hooks.hit(FaultPoint::V4RestartWitnessSynced)?;
        namespace::sync_directory_io(&self.directory, io, &self.namespace)?;
        hooks.hit(FaultPoint::V4RestartDirectorySynced)?;
        let refreshed_witness = self.observe_witness(&manifest.current, WitnessTailMode::Strict)?;
        if refreshed_witness.physical_bytes != witness_observation.complete_bytes
            || refreshed_witness.chain.initial != witness.initial
            || refreshed_witness.chain.latest != witness.latest
        {
            return Err(corrupt("encrypted WAL witness changed during restart sync"));
        }
        let unresolved = coverage
            .has_uncertain_tail()
            .then_some(UnresolvedCommitRange {
                segment_id: manifest.current.id,
                first_commit_seq: coverage.witnessed_head + 1,
                last_commit_seq: coverage.recovered_head,
            });
        let transition = unresolved.map_or(ReplacementTransition::Rotate, |range| {
            ReplacementTransition::RecoveredUnresolved(range)
        });
        let (replacement, next) =
            self.publish_replacement(manifest, manifests, verified, transition, hooks)?;
        Ok((replacement, next, coverage))
    }

    fn publish_replacement(
        &self,
        manifest: &EncryptedManifest,
        manifests: &mut EncryptedManifestFiles<'a>,
        verified: RecoveredCurrent,
        transition: ReplacementTransition,
        hooks: &Hooks,
    ) -> Result<(CurrentSegmentWriter, EncryptedManifest)> {
        self.publish_replacement_with_prepared(
            manifest,
            manifests,
            verified,
            transition,
            ReplacementPublication::Fresh(None),
            hooks,
        )
    }

    fn publish_replacement_with_prepared(
        &self,
        manifest: &EncryptedManifest,
        manifests: &mut EncryptedManifestFiles<'a>,
        verified: RecoveredCurrent,
        transition: ReplacementTransition,
        prepared: ReplacementPublication,
        hooks: &Hooks,
    ) -> Result<(CurrentSegmentWriter, EncryptedManifest)> {
        if !manifests.confirms_published(&self.directory, manifest)? {
            return Err(corrupt(
                "encrypted WAL source manifest differs from publisher",
            ));
        }
        let mut next = manifest.clone();
        let retention_epoch = transition.apply(&mut next, manifest, &verified, self.config)?;
        let generation = manifest
            .generation
            .checked_add(1)
            .ok_or_else(|| limit("encrypted WAL manifest generation exhausted"))?;
        if let Some(epoch) = retention_epoch {
            if epoch == 0 || epoch <= manifest.retention_generation.unwrap_or(0) {
                return Err(corrupt("encrypted WAL retention epoch is invalid"));
            }
            next.retention_generation = Some(epoch);
        }
        let mut control_capacity = None;
        let (mut replacement, prepared_manifest) = match prepared {
            ReplacementPublication::Prepared(keys) => {
                let seed = keys.current.seed();
                if seed.generation != generation
                    || seed.first_commit_seq != verified.next_commit_seq
                {
                    return Err(corrupt("encrypted WAL prepared replacement seed changed"));
                }
                (
                    self.create_current_with_prepared(keys.current, hooks)?,
                    Some(keys.manifest),
                )
            }
            ReplacementPublication::Fresh(capacity) => {
                let segment_capacity = capacity.map(|capacity| {
                    control_capacity = Some(capacity.control);
                    capacity.segment
                });
                let keys = self.prepare_next_current_with_capacity(
                    generation,
                    verified.next_commit_seq,
                    segment_capacity,
                )?;
                (self.create_current_with_prepared(keys, hooks)?, None)
            }
        };
        next.generation = generation;
        next.current = replacement.identity().clone();
        let receipt = if let Some(prepared_manifest) = prepared_manifest {
            manifests.publish_with_prepared(&next, prepared_manifest, hooks)?
        } else {
            manifests.publish_with_capacity(&next, hooks, control_capacity)?
        };
        let context = IoContext::commit_recovery();
        self.io(context)
            .check()
            .map_err(at(Stage::ReplacementActivate))?;
        replacement
            .activate(&receipt)
            .map_err(at(Stage::ReplacementActivate))?;
        self.io(context)
            .check()
            .map_err(at(Stage::ReplacementActivate))?;
        Ok((replacement, next))
    }
}

pub(crate) struct CurrentSegmentWriter {
    directory: PathBuf,
    file: File,
    witness_file: File,
    identity: SegmentIdentity,
    sealer: Option<Sealer>,
    witness_sealer: Option<Sealer>,
    witness: WitnessRecord,
    witness_bytes: u64,
    file_hash: blake3::Hasher,
    config: WalConfig,
    governor: DeviceIoGovernor,
    fence: RecoveryFence,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    next_commit_seq: u64,
    bytes: u64,
    frame_count: u64,
    // This instance completed both file syncs for its entire owned prefix.
    // Never inferred from reads, digests, another writer, or a recovered head.
    prefix_synced: bool,
    active: bool,
    control: Option<std::sync::Arc<crate::encrypted_manifest_files::ResidentControlVersion>>,
}

fn append_capacity_bytes(plan: RecordPlan) -> Result<u64> {
    plan.encoded_bytes
        .checked_add(encrypted_witness::FRAME_BYTES as u64)
        .ok_or_else(|| limit("encrypted WAL append capacity overflow"))
}

impl CurrentSegmentWriter {
    pub(crate) fn publication_file_lengths(&self) -> (u64, u64) {
        (self.bytes, self.witness_bytes)
    }
    pub(crate) fn identity(&self) -> &SegmentIdentity {
        &self.identity
    }

    pub(crate) fn recovery_status(&self) -> RecoveryStatus {
        self.fence.status()
    }

    pub(crate) fn publication_fingerprint(&self) -> [u8; 32] {
        let mut digest = blake3::Hasher::new();
        digest.update(b"cognivium.encrypted.wal.current-publication.v1\0");
        digest.update(&self.identity.id.to_le_bytes());
        digest.update(&self.identity.generation.to_le_bytes());
        digest.update(&self.identity.object_id);
        digest.update(&(self.identity.key_id.len() as u64).to_le_bytes());
        digest.update(self.identity.key_id.as_bytes());
        digest.update(&self.identity.first_commit_seq.to_le_bytes());
        digest.update(&self.identity.header_digest.blake3_bytes());
        digest.update(&self.identity.witness_header_digest.blake3_bytes());
        for value in [
            self.next_commit_seq,
            self.bytes,
            self.frame_count,
            self.witness_bytes,
            self.witness.commit_seq,
            self.witness.file_bytes,
            self.witness.frame_count,
        ] {
            digest.update(&value.to_le_bytes());
        }
        digest.update(&self.witness.file_digest);
        digest.update(self.file_hash.finalize().as_bytes());
        digest.update(
            &self
                .sealer
                .as_ref()
                .map_or(u64::MAX, Sealer::next_frame_index)
                .to_le_bytes(),
        );
        digest.update(
            &self
                .witness_sealer
                .as_ref()
                .map_or(u64::MAX, Sealer::next_frame_index)
                .to_le_bytes(),
        );
        digest.update(&[u8::from(self.active), u8::from(self.fence.is_healthy())]);
        *digest.finalize().as_bytes()
    }

    /// Only a receipt from a completed manifest pointer sync can activate the
    /// newly created object. The external root lock excludes later publishers.
    pub(crate) fn activate(&mut self, receipt: &ManifestPublicationReceipt) -> Result<()> {
        if self.active
            || !receipt.expects_current(self.database_id, self.security_domain, &self.identity)
        {
            return Err(corrupt("encrypted WAL segment publication receipt differs"));
        }
        let control =
            receipt.control_version(self.database_id, self.security_domain, &self.identity)?;
        self.control = Some(control);
        self.active = true;
        Ok(())
    }

    pub(crate) fn control_version(
        &self,
    ) -> Result<std::sync::Arc<crate::encrypted_manifest_files::ResidentControlVersion>> {
        if !self.active || !self.fence.is_healthy() {
            return Err(corrupt("encrypted WAL Control owner is inactive"));
        }
        self.control
            .as_ref()
            .map(std::sync::Arc::clone)
            .ok_or_else(|| corrupt("encrypted WAL Control version is missing"))
    }

    pub(crate) fn reserve_append_capacity(
        &self,
        plan: RecordPlan,
        deadline: Option<Deadline>,
    ) -> Result<DeviceCapacityPermit> {
        let available =
            WalIo::with_optional_deadline(&self.governor, IoContext::commit_recovery(), deadline)
                .metadata_result(|| filesystem_available_bytes(&self.directory))?;
        self.governor.reserve_capacity(
            available,
            append_capacity_bytes(plan)?,
            self.config.capacity_emergency_reserve_bytes,
        )
    }

    #[cfg(test)]
    pub(crate) fn append(&mut self, commit_seq: u64, payload: &[u8], hooks: &Hooks) -> Result<()> {
        self.append_with_capacity(commit_seq, payload, hooks, None, None)
    }

    pub(crate) fn append_with_capacity(
        &mut self,
        commit_seq: u64,
        payload: &[u8],
        hooks: &Hooks,
        reserved: Option<DeviceCapacityPermit>,
        deadline: Option<Deadline>,
    ) -> Result<()> {
        let append_plan::AppendPlan {
            record: plan,
            next_bytes,
            next_witness_bytes,
            next_frame_count,
            next_commit_seq,
        } = self.plan_append(commit_seq, payload.len() as u64)?;
        let context = IoContext::commit_recovery();
        let _capacity = match reserved {
            Some(permit) if permit.reserved_bytes() == append_capacity_bytes(plan)? => permit,
            Some(_) => return Err(corrupt("encrypted WAL append reservation size differs")),
            None => match self.reserve_append_capacity(plan, deadline) {
                Err(error) if error.code == "IO_ADMISSION_TIMEOUT" => {
                    if let Some(deadline) = deadline {
                        deadline.check()?;
                    }
                    return Err(error);
                }
                other => other?,
            },
        };
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let mut attempt = self.fence.begin_io(PublicationPhase::DataWrite)?;
        self.prefix_synced = false;
        let sealer = self.sealer.take().expect("checked present");
        let mut witness_sealer = self.witness_sealer.take().expect("checked present");
        let mut writer = HashingWriter::new(
            GovernedWriter::new(&mut self.file, self.governor.clone(), context),
            self.file_hash.clone(),
        );
        let sealer =
            encrypted_record::seal_record_to(sealer, commit_seq, payload, plan, &mut writer)?;
        let (file_hash, written) = writer.finish();
        if written != plan.encoded_bytes {
            return Err(corrupt("encrypted WAL record write length differs"));
        }
        hooks.hit(FaultPoint::V4RecordWritten)?;
        attempt.at(PublicationPhase::DataSync);
        metadata_operation(&self.governor, context, || self.file.sync_all())?;
        hooks.hit(FaultPoint::V4RecordFileSynced)?;
        let next_witness = WitnessRecord {
            commit_seq,
            file_bytes: next_bytes,
            frame_count: next_frame_count,
            file_digest: *file_hash.finalize().as_bytes(),
            ..self.witness
        };
        let frame = encrypted_witness::seal_next(&mut witness_sealer, self.witness, next_witness)?;
        let mut witness_writer =
            GovernedWriter::new(&mut self.witness_file, self.governor.clone(), context);
        witness_writer.write_all(&frame).map_err(io_error)?;
        drop(witness_writer);
        hooks.hit(FaultPoint::V4WitnessFrameWritten)?;
        metadata_operation(&self.governor, context, || self.witness_file.sync_all())?;
        hooks.hit(FaultPoint::V4WitnessFrameSynced)?;
        attempt.at(PublicationPhase::MemoryInstall);
        hooks.hit(FaultPoint::V4RecordBeforeInstall)?;
        self.sealer = Some(sealer);
        self.witness_sealer = Some(witness_sealer);
        self.witness = next_witness;
        self.witness_bytes = next_witness_bytes;
        self.file_hash = file_hash;
        self.next_commit_seq = next_commit_seq;
        self.bytes = next_bytes;
        self.frame_count = next_frame_count;
        self.prefix_synced = true;
        attempt.complete();
        Ok(())
    }
}

/// Records stay private until the complete observed current file has passed
/// prelude, per-record trailer and exact EOF verification.
pub(crate) struct RecoveredCurrent {
    pub frames: Vec<RecoveredFrame>,
    pub observed_bytes: u64,
    pub physical_bytes: u64,
    pub frame_count: u64,
    pub next_commit_seq: u64,
    pub next_frame_index: u64,
    pub file_digest: [u8; 32],
    repair_file: Option<File>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RecoveryVisitSummary {
    pub next_commit_seq: u64,
    pub witnessed_head: u64,
    pub records: u64,
    pub sealed_segments: usize,
    pub current_bytes: u64,
    pub physical_current_bytes: u64,
    pub current_digest: [u8; 32],
    pub physical_witness_bytes: u64,
    pub complete_witness_bytes: u64,
    pub witness_digest: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RestartCoverage {
    pub witnessed_head: u64,
    pub recovered_head: u64,
    pub discarded_partial_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TailMode {
    Strict,
    StageIncomplete,
    RepairIncomplete,
}

impl RestartCoverage {
    pub(crate) fn has_uncertain_tail(self) -> bool {
        self.recovered_head > self.witnessed_head
    }
}

#[derive(Clone, Copy)]
struct WitnessChain {
    initial: WitnessRecord,
    latest: WitnessRecord,
}

struct WitnessObservation {
    chain: WitnessChain,
    physical_bytes: u64,
    complete_bytes: u64,
    digest: [u8; 32],
    repair_file: Option<File>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum WitnessTailMode {
    Strict,
    StageIncomplete,
    RepairIncomplete,
}

impl std::fmt::Debug for RecoveredCurrent {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RecoveredCurrent")
            .field("records", &self.frames.len())
            .field("observed_bytes", &self.observed_bytes)
            .field("frame_count", &self.frame_count)
            .finish_non_exhaustive()
    }
}

impl EncryptedSegmentFiles<'_> {
    fn read_witness(&self, current: &SegmentIdentity) -> Result<WitnessChain> {
        Ok(self
            .observe_witness(current, WitnessTailMode::Strict)?
            .chain)
    }

    /// A recovered object is read-only. A writable restart must create and
    /// publish a new object ID/DEK instead of reconstructing its old sealer.
    pub(crate) fn recover_current(&self, manifest: &EncryptedManifest) -> Result<RecoveredCurrent> {
        self.verify_sealed(manifest)?;
        let witness = self.read_witness(&manifest.current)?;
        let mut frames = Vec::new();
        let mut recovered =
            self.scan_segment_with(&manifest.current, Some(witness), &mut |frame| {
                self.memory.push_frame(&mut frames, frame)
            })?;
        recovered.frames = frames;
        for _ in &recovered.frames {
            self.memory.delivered();
        }
        Ok(recovered)
    }

    /// The visitor may only stage recoverable state. A later sealed digest,
    /// current trailer or callback can still fail after earlier visits.
    pub(crate) fn visit_recovered(
        &self,
        manifest: &EncryptedManifest,
        visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<RecoveryVisitSummary> {
        self.visit_recovered_with(manifest, visitor, TailMode::Strict, false)
    }

    pub(crate) fn visit_backup_recovered(
        &self,
        manifest: &EncryptedManifest,
        visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<RecoveryVisitSummary> {
        self.visit_recovered_with(manifest, visitor, TailMode::Strict, true)
    }

    /// Writable staging may omit only one structurally incomplete final
    /// record beyond the last authenticated witness. It never mutates files.
    pub(crate) fn visit_recovered_writable(
        &self,
        manifest: &EncryptedManifest,
        visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<RecoveryVisitSummary> {
        self.visit_recovered_with(manifest, visitor, TailMode::StageIncomplete, false)
    }

    fn visit_recovered_with(
        &self,
        manifest: &EncryptedManifest,
        visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
        current_tail: TailMode,
        backup: bool,
    ) -> Result<RecoveryVisitSummary> {
        manifest.validate(
            self.config,
            self.root.database_id,
            self.root.security_domain,
        )?;
        let mut records = 0_u64;
        for sealed in &manifest.sealed {
            let witness = if backup {
                Some(self.observe_backup_witness(sealed, manifest)?.chain)
            } else {
                None
            };
            let scan = self.scan_segment_with(&sealed.identity, witness, &mut |frame| {
                visitor(frame)?;
                self.memory.delivered();
                Ok(())
            })?;
            if !sealed_matches_scan(sealed, &scan) {
                return Err(corrupt(
                    "encrypted WAL sealed segment differs from manifest",
                ));
            }
            records = records
                .checked_add(scan.next_commit_seq - sealed.identity.first_commit_seq)
                .ok_or_else(|| corrupt("encrypted WAL recovered record count overflow"))?;
        }
        let witness_observation = self.observe_witness(
            &manifest.current,
            if current_tail == TailMode::Strict {
                WitnessTailMode::Strict
            } else {
                WitnessTailMode::StageIncomplete
            },
        )?;
        let witness = witness_observation.chain;
        let current = self.scan_segment_with_mode(
            &manifest.current,
            Some(witness),
            &mut |frame| {
                visitor(frame)?;
                self.memory.delivered();
                Ok(())
            },
            current_tail,
        )?;
        records = records
            .checked_add(current.next_commit_seq - manifest.current.first_commit_seq)
            .ok_or_else(|| corrupt("encrypted WAL recovered record count overflow"))?;
        Ok(RecoveryVisitSummary {
            next_commit_seq: current.next_commit_seq,
            witnessed_head: witness.latest.commit_seq,
            records,
            sealed_segments: manifest.sealed.len(),
            current_bytes: current.observed_bytes,
            physical_current_bytes: current.physical_bytes,
            current_digest: current.file_digest,
            physical_witness_bytes: witness_observation.physical_bytes,
            complete_witness_bytes: witness_observation.complete_bytes,
            witness_digest: witness_observation.digest,
        })
    }

    /// Verify every immutable sealed file before a caller can replay WAL.
    /// Each record is decrypted and discarded after authentication, keeping
    /// this preflight bounded by one record plus the shared recovery budget.
    pub(crate) fn verify_sealed(&self, manifest: &EncryptedManifest) -> Result<()> {
        manifest.validate(
            self.config,
            self.root.database_id,
            self.root.security_domain,
        )?;
        for sealed in &manifest.sealed {
            let recovered = self.scan_segment_with(&sealed.identity, None, &mut |_| Ok(()))?;
            if !sealed_matches_scan(sealed, &recovered) {
                return Err(corrupt(
                    "encrypted WAL sealed segment differs from manifest",
                ));
            }
        }
        Ok(())
    }

    /// Reauthenticate only an owner-captured immutable prefix. This never
    /// opens the manifest's live current or any suffix segment outside the
    /// supplied slice.
    pub(crate) fn visit_sealed_prefix(
        &self,
        predecessor_head: u64,
        sealed: &[SealedSegment],
        visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<u64> {
        let mut head = predecessor_head;
        for segment in sealed {
            if head.checked_add(1) != Some(segment.identity.first_commit_seq) {
                return Err(corrupt(
                    "encrypted WAL frozen prefix sequence is not contiguous",
                ));
            }
            let recovered = self.scan_segment_with(&segment.identity, None, &mut |frame| {
                visitor(frame)?;
                self.memory.delivered();
                Ok(())
            })?;
            if !sealed_matches_scan(segment, &recovered) {
                return Err(corrupt(
                    "encrypted WAL frozen prefix segment differs from plan",
                ));
            }
            head = segment.last_commit_seq;
        }
        Ok(head)
    }
}

fn sealed_matches_scan(sealed: &SealedSegment, scan: &RecoveredCurrent) -> bool {
    scan.observed_bytes == sealed.bytes
        && scan.physical_bytes == sealed.bytes
        && scan.frame_count == sealed.frame_count
        && scan.next_commit_seq.checked_sub(1) == Some(sealed.last_commit_seq)
        && sealed.digest.matches_blake3(scan.file_digest)
}

struct DigestReader<R> {
    reader: R,
    hasher: blake3::Hasher,
}

struct HashingWriter<W> {
    writer: W,
    hash: blake3::Hasher,
    bytes: u64,
}

impl<W> HashingWriter<W> {
    fn new(writer: W, hash: blake3::Hasher) -> Self {
        Self {
            writer,
            hash,
            bytes: 0,
        }
    }

    fn finish(self) -> (blake3::Hasher, u64) {
        (self.hash, self.bytes)
    }
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written = self.writer.write(bytes)?;
        self.hash.update(&bytes[..written]);
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush()
    }
}

impl<R> DigestReader<R> {
    fn new(reader: R) -> Self {
        Self {
            reader,
            hasher: blake3::Hasher::new(),
        }
    }

    fn digest_now(&self) -> [u8; 32] {
        *self.hasher.finalize().as_bytes()
    }
}

impl<R: Read> Read for DigestReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let length = self.reader.read(buffer)?;
        self.hasher.update(&buffer[..length]);
        Ok(length)
    }
}

struct CountingReader<R> {
    reader: R,
    bytes: u64,
}

impl<R> CountingReader<R> {
    fn new(reader: R) -> Self {
        Self { reader, bytes: 0 }
    }
}

impl<R: Read> Read for CountingReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let length = self.reader.read(buffer)?;
        self.bytes += length as u64;
        Ok(length)
    }
}

#[cfg(test)]
mod tests {
    use cognivium_common::StableError;
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[cfg(unix)]
    use std::{
        os::unix::process::ExitStatusExt, panic::AssertUnwindSafe, path::PathBuf, process::Command,
    };

    use cognivium_envelope_crypto::{
        GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError, MAX_FRAME_PLAINTEXT_BYTES,
    };
    use cognivium_resource_governor::DeviceIoOperationLimits;
    #[cfg(unix)]
    use cognivium_testkit::process::{
        ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker,
    };
    use zeroize::Zeroizing;

    use super::*;
    use crate::{FaultAction, IoGovernorConfig, encrypted_manifest_files::EncryptedManifestFiles};

    const DATABASE: [u8; 16] = [11; 16];
    const DOMAIN: [u8; 16] = [12; 16];
    const KEY: &str = "arn:aws:kms:local:key/segment";
    #[cfg(unix)]
    const PROCESS_WORKER: &str = "encrypted_segment_files::tests::process_segment_worker";
    #[cfg(unix)]
    const PROCESS_POINTS: [FaultPoint; 11] = [
        FaultPoint::V4SegmentCreated,
        FaultPoint::V4SegmentFileSynced,
        FaultPoint::V4SegmentDirectorySynced,
        FaultPoint::V4WitnessCreated,
        FaultPoint::V4WitnessFileSynced,
        FaultPoint::V4WitnessDirectorySynced,
        FaultPoint::V4RecordWritten,
        FaultPoint::V4RecordFileSynced,
        FaultPoint::V4WitnessFrameWritten,
        FaultPoint::V4WitnessFrameSynced,
        FaultPoint::V4RecordBeforeInstall,
    ];
    #[cfg(unix)]
    const ROTATION_WORKER: &str = "encrypted_segment_files::tests::process_rotation_worker";
    #[cfg(unix)]
    const SETTLEMENT_WORKER: &str = "encrypted_segment_files::tests::process_settlement_worker";
    #[cfg(unix)]
    const RESTART_WORKER: &str = "encrypted_segment_files::tests::process_restart_worker";
    #[cfg(unix)]
    const ROTATION_POINTS: [FaultPoint; 13] = [
        FaultPoint::V4SegmentCreated,
        FaultPoint::V4SegmentFileSynced,
        FaultPoint::V4SegmentDirectorySynced,
        FaultPoint::V4WitnessCreated,
        FaultPoint::V4WitnessFileSynced,
        FaultPoint::V4WitnessDirectorySynced,
        FaultPoint::V4SlotFileSynced,
        FaultPoint::V4SlotReplaced,
        FaultPoint::V4SlotDirectorySynced,
        FaultPoint::V4HeadFileSynced,
        FaultPoint::V4HeadReplaced,
        FaultPoint::V4HeadDirectorySynced,
        FaultPoint::V4BeforeMemoryInstall,
    ];
    fn trusted_root() -> TrustedEncryptedRoot<'static> {
        TrustedEncryptedRoot {
            database_id: DATABASE,
            security_domain: DOMAIN,
            key_id: KEY,
            historical_key_ids: &[],
        }
    }

    #[derive(Default)]
    struct FakeProvider {
        generates: AtomicUsize,
        decrypts: AtomicUsize,
    }

    impl KeyProvider for FakeProvider {
        fn generate_data_key(
            &self,
            expected_key_id: &str,
            _context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            if expected_key_id != KEY {
                return Err(KeyProviderError::AccessDenied);
            }
            self.generates.fetch_add(1, Ordering::SeqCst);
            let mut key = [0_u8; 32];
            getrandom::fill(&mut key).map_err(|_| KeyProviderError::Unavailable)?;
            GeneratedDataKey::new(KEY.to_owned(), key.to_vec(), Zeroizing::new(key))
        }

        fn decrypt_data_key(
            &self,
            expected_key_id: &str,
            wrapped_key: &[u8],
            _context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            self.decrypts.fetch_add(1, Ordering::SeqCst);
            if expected_key_id != KEY || wrapped_key.len() != 32 {
                return Err(KeyProviderError::AccessDenied);
            }
            let mut key = [0_u8; 32];
            key.copy_from_slice(wrapped_key);
            Ok(Zeroizing::new(key))
        }
    }

    include!("encrypted_segment_files/test_support.rs");
    include!("encrypted_segment_files/current_durability_tests.rs");

    fn fixture() -> (
        tempfile::TempDir,
        WalConfig,
        DeviceIoGovernor,
        WalRecoveryMemory,
        FakeProvider,
    ) {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("wal")).unwrap();
        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        (root, config, governor, memory, FakeProvider::default())
    }

    fn seed(id: u64) -> SegmentSeed {
        SegmentSeed {
            id,
            generation: 1,
            first_commit_seq: 1,
        }
    }

    fn manifest(identity: SegmentIdentity) -> EncryptedManifest {
        EncryptedManifest {
            format_version: 4,
            generation: 1,
            database_id: DATABASE,
            security_domain: DOMAIN,
            sealed: Vec::new(),
            unresolved_commits: Vec::new(),
            settlement: None,
            current: identity,
            durable_head: 0,
            retention_anchor: None,
            retention_generation: None,
        }
    }

    fn planned_anchor(commit_seq: u64, name: &str) -> crate::WalRetentionAnchor {
        crate::WalRetentionAnchor {
            commit_seq,
            provider: "cognivium.recovery-pack.local.v2".into(),
            artifact_path: format!("recovery-encrypted/PACK-{name}.cvpack.enc"),
            artifact_format_version: 2,
            artifact_bytes: 128,
            artifact_digest: cognivium_common::Digest::blake3(name.as_bytes()),
            first_commit_seq: 1,
            last_commit_seq: commit_seq,
            record_count: commit_seq,
            provider_descriptor: serde_json::json!({"candidate": name}),
        }
    }

    #[test]
    fn real_segment_prelude_manifest_receipt_append_and_reopen() {
        let (root, config, governor, memory, provider) = fixture();
        let directory = root.path().join("wal");
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut current = segments.create_current(seed(1), &Hooks::default()).unwrap();
        assert_eq!(provider.generates.load(Ordering::SeqCst), 2);
        let expected = manifest(current.identity().clone());
        assert_eq!(
            current
                .append(1, b"before-manifest", &Hooks::default())
                .unwrap_err()
                .code,
            "RECOVERY_REQUIRED"
        );
        let receipt = manifests.publish(&expected, &Hooks::default()).unwrap();
        current.activate(&receipt).unwrap();
        let generated_before_appends = provider.generates.load(Ordering::SeqCst);
        current.append(1, b"first", &Hooks::default()).unwrap();
        let second = vec![9_u8; MAX_FRAME_PLAINTEXT_BYTES + 17];
        current.append(2, &second, &Hooks::default()).unwrap();
        assert_eq!(
            provider.generates.load(Ordering::SeqCst),
            generated_before_appends
        );
        drop(current);
        drop(manifests);

        let (_, published) = EncryptedManifestFiles::reopen(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let recovered = segments.recover_current(&published).unwrap();
        assert_eq!(recovered.frames.len(), 2);
        assert_eq!(recovered.frames[0].commit_seq, 1);
        assert_eq!(recovered.frames[0].payload, b"first");
        assert_eq!(recovered.frames[1].commit_seq, 2);
        assert_eq!(recovered.frames[1].payload, second);
        assert_eq!(recovered.next_commit_seq, 3);
        assert_eq!(recovered.frame_count, 6);
        assert_eq!(recovered.next_frame_index, 6);
        assert_eq!(
            recovered.observed_bytes,
            std::fs::metadata(files::encrypted_segment_path(&directory, 1))
                .unwrap()
                .len()
        );
    }

    #[test]
    fn orphan_id_and_failed_append_fence_prevent_nonce_reuse() {
        let (root, config, governor, memory, provider) = fixture();
        let directory = root.path().join("wal");
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let hooks = Hooks::default();
        hooks
            .controller
            .arm(FaultPoint::V4SegmentCreated, 1, FaultAction::Error)
            .unwrap();
        assert!(segments.create_current(seed(4), &hooks).is_err());
        assert!(files::encrypted_segment_path(&directory, 4).exists());
        let before = provider.decrypts.load(Ordering::SeqCst);
        assert!(segments.create_current(seed(4), &Hooks::default()).is_err());
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), before);
        let mut current = segments.create_current(seed(5), &Hooks::default()).unwrap();
        let mut unpublished = segments.create_current(seed(6), &Hooks::default()).unwrap();
        let receipt = manifests
            .publish(&manifest(current.identity().clone()), &Hooks::default())
            .unwrap();
        assert!(unpublished.activate(&receipt).is_err());
        assert_eq!(
            unpublished
                .append(1, b"wrong-receipt", &Hooks::default())
                .unwrap_err()
                .code,
            "RECOVERY_REQUIRED"
        );
        current.activate(&receipt).unwrap();
        let hooks = Hooks::default();
        hooks
            .controller
            .arm(FaultPoint::V4RecordWritten, 1, FaultAction::Error)
            .unwrap();
        assert_eq!(
            current.append(1, b"uncertain", &hooks).unwrap_err().code,
            "INJECTED_IO_ERROR"
        );
        assert!(current.recovery_status().recovery_required);
        assert_eq!(
            current
                .append(1, b"retry", &Hooks::default())
                .unwrap_err()
                .code,
            "RECOVERY_REQUIRED"
        );
    }

    #[test]
    fn segment_header_and_record_tamper_fail_closed() {
        let (root, config, governor, memory, provider) = fixture();
        let directory = root.path().join("wal");
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut current = segments.create_current(seed(1), &Hooks::default()).unwrap();
        let expected = manifest(current.identity().clone());
        let receipt = manifests.publish(&expected, &Hooks::default()).unwrap();
        current.activate(&receipt).unwrap();
        current.append(1, b"committed", &Hooks::default()).unwrap();
        drop(current);
        let path = files::encrypted_segment_path(&directory, 1);
        let original = std::fs::read(&path).unwrap();
        let before = provider.decrypts.load(Ordering::SeqCst);
        let mut changed = original.clone();
        changed[68] ^= 1;
        std::fs::write(&path, &changed).unwrap();
        assert!(segments.recover_current(&expected).is_err());
        let after_witness = before + 1;
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), after_witness);
        std::fs::write(&path, &original).unwrap();
        let mut wrong = expected.clone();
        wrong.current.key_id = "arn:aws:kms:local:key/untrusted".into();
        assert!(segments.recover_current(&wrong).is_err());
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), after_witness);
        let mut wrong = expected.clone();
        wrong.generation = 2;
        wrong.current.generation = 2;
        assert!(segments.recover_current(&wrong).is_err());
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), after_witness);
        let mut wrong = expected.clone();
        wrong.current.id = 2;
        assert!(segments.recover_current(&wrong).is_err());
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), after_witness);
        let mut wrong = expected.clone();
        wrong.security_domain = [98; 16];
        assert!(segments.recover_current(&wrong).is_err());
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), after_witness);
        let mut changed = original.clone();
        let prelude_offset = crate::encrypted_io::header_slice(&original).unwrap().len();
        changed[prelude_offset + SEALED_PRELUDE_BYTES - 1] ^= 1;
        std::fs::write(&path, &changed).unwrap();
        assert!(segments.recover_current(&expected).is_err());
        let mut changed = original.clone();
        *changed.last_mut().unwrap() ^= 1;
        std::fs::write(&path, &changed).unwrap();
        assert!(segments.recover_current(&expected).is_err());
        let mut extended = original.clone();
        extended.push(0);
        std::fs::write(&path, &extended).unwrap();
        assert!(segments.recover_current(&expected).is_err());
        let shortened = original.len() - 1;
        std::fs::write(&path, &original[..shortened]).unwrap();
        assert!(segments.recover_current(&expected).is_err());
        let prefix_bytes =
            crate::encrypted_io::header_slice(&original).unwrap().len() + SEALED_PRELUDE_BYTES;
        std::fs::write(&path, &original[..prefix_bytes]).unwrap();
        assert!(
            segments.recover_current(&expected).is_err(),
            "complete deletion of the witnessed current record must fail"
        );
        std::fs::write(&path, &original).unwrap();
        let mut wrong = expected.clone();
        wrong.database_id = [99; 16];
        let before = provider.decrypts.load(Ordering::SeqCst);
        assert!(segments.recover_current(&wrong).is_err());
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), before);
        assert_eq!(segments.recover_current(&expected).unwrap().frames.len(), 1);
    }

    #[test]
    fn witness_header_frame_and_eof_tamper_fail_closed() {
        let (root, config, governor, memory, provider) = fixture();
        let directory = root.path().join("wal");
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut current = segments.create_current(seed(1), &Hooks::default()).unwrap();
        let expected = manifest(current.identity().clone());
        let receipt = manifests.publish(&expected, &Hooks::default()).unwrap();
        current.activate(&receipt).unwrap();
        current.append(1, b"committed", &Hooks::default()).unwrap();
        drop(current);
        let path = files::encrypted_witness_path(&directory, 1);
        let original = std::fs::read(&path).unwrap();
        let before = provider.decrypts.load(Ordering::SeqCst);
        let mut changed = original.clone();
        changed[68] ^= 1;
        std::fs::write(&path, &changed).unwrap();
        assert!(segments.recover_current(&expected).is_err());
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), before);
        let mut changed = original.clone();
        *changed.last_mut().unwrap() ^= 1;
        std::fs::write(&path, &changed).unwrap();
        assert!(segments.recover_current(&expected).is_err());
        std::fs::write(&path, &original[..original.len() - 1]).unwrap();
        assert!(segments.recover_current(&expected).is_err());
        let mut extended = original.clone();
        extended.push(0);
        std::fs::write(&path, &extended).unwrap();
        assert!(segments.recover_current(&expected).is_err());
        std::fs::remove_file(&path).unwrap();
        assert!(segments.recover_current(&expected).is_err());
        std::fs::write(&path, &original).unwrap();
        assert_eq!(segments.recover_current(&expected).unwrap().frames.len(), 1);
    }

    #[test]
    fn witness_write_error_fences_current_without_retrying_nonces() {
        let (root, config, governor, memory, provider) = fixture();
        let directory = root.path().join("wal");
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut current = segments.create_current(seed(1), &Hooks::default()).unwrap();
        let expected = manifest(current.identity().clone());
        let receipt = manifests.publish(&expected, &Hooks::default()).unwrap();
        current.activate(&receipt).unwrap();
        let hooks = Hooks::default();
        hooks
            .controller
            .arm(FaultPoint::V4WitnessFrameWritten, 1, FaultAction::Error)
            .unwrap();
        assert_eq!(
            current.append(1, b"uncertain", &hooks).unwrap_err().code,
            "INJECTED_IO_ERROR"
        );
        assert!(current.recovery_status().recovery_required);
        assert_eq!(
            current
                .append(1, b"retry", &Hooks::default())
                .unwrap_err()
                .code,
            "RECOVERY_REQUIRED"
        );
        drop(current);
        assert_eq!(segments.recover_current(&expected).unwrap().frames.len(), 1);
    }

    #[test]
    fn plaintext_manifest_and_segment_names_reject_mixed_namespace() {
        let (root, config, governor, memory, provider) = fixture();
        let directory = root.path().join("wal");
        std::fs::write(directory.join(files::MANIFEST_NAME), b"{}").unwrap();
        assert!(
            EncryptedSegmentFiles::new(
                &directory,
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .is_err()
        );
        std::fs::remove_file(directory.join(files::MANIFEST_NAME)).unwrap();
        std::fs::write(directory.join("WAL-000001.log"), b"old").unwrap();
        assert!(
            EncryptedSegmentFiles::new(
                &directory,
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .is_err()
        );
        assert!(!files::encrypted_segment_path(&directory, 2).exists());
        std::fs::remove_file(directory.join("WAL-000001.log")).unwrap();
        std::fs::write(directory.join("WITNESS-2.log"), b"bad").unwrap();
        assert!(
            EncryptedSegmentFiles::new(
                &directory,
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .is_err()
        );
        std::fs::remove_file(directory.join("WITNESS-2.log")).unwrap();
        std::fs::write(files::encrypted_witness_path(&directory, 4), b"orphan").unwrap();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        assert!(segments.create_current(seed(4), &Hooks::default()).is_err());
        assert!(!files::encrypted_segment_path(&directory, 4).exists());
    }

    #[test]
    fn sealed_rotation_verifies_full_file_and_retires_even_empty_current() {
        let (root, config, governor, memory, provider) = fixture();
        let directory = root.path().join("wal");
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut first = segments.create_current(seed(1), &Hooks::default()).unwrap();
        let first_manifest = manifest(first.identity().clone());
        let receipt = manifests
            .publish(&first_manifest, &Hooks::default())
            .unwrap();
        first.activate(&receipt).unwrap();
        let payload = vec![9_u8; MAX_FRAME_PLAINTEXT_BYTES + 17];
        first.append(1, &payload, &Hooks::default()).unwrap();
        let (second, second_manifest) = segments
            .rotate_current(first, &first_manifest, &mut manifests, &Hooks::default())
            .unwrap();
        assert_eq!(second_manifest.generation, 2);
        assert_eq!(second_manifest.current.id, 2);
        assert_eq!(second_manifest.current.first_commit_seq, 2);
        assert_eq!(second_manifest.sealed.len(), 1);
        assert_eq!(second_manifest.sealed[0].last_commit_seq, 1);
        assert_eq!(second_manifest.sealed[0].frame_count, 4);
        segments.verify_sealed(&second_manifest).unwrap();
        assert_eq!(memory.snapshot().frames_delivered_total, 0);
        let (_, published) = EncryptedManifestFiles::reopen(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        assert_eq!(published, second_manifest);
        let (mut third, third_manifest) = segments
            .rotate_current(second, &second_manifest, &mut manifests, &Hooks::default())
            .unwrap();
        assert_eq!(third_manifest.generation, 3);
        assert_eq!(third_manifest.current.id, 3);
        assert_eq!(third_manifest.current.first_commit_seq, 2);
        assert_eq!(third_manifest.sealed.len(), 1);
        assert!(files::encrypted_segment_path(&directory, 2).exists());
        third.append(2, b"after-empty", &Hooks::default()).unwrap();
        assert_eq!(
            segments.recover_current(&third_manifest).unwrap().frames[0].payload,
            b"after-empty"
        );
        let sealed_path = files::encrypted_segment_path(&directory, 1);
        let original = std::fs::read(&sealed_path).unwrap();
        std::fs::write(&sealed_path, &original[..original.len() - 1]).unwrap();
        assert!(segments.verify_sealed(&third_manifest).is_err());
        assert!(segments.recover_current(&third_manifest).is_err());
        let mut extended = original.clone();
        extended.push(0);
        std::fs::write(&sealed_path, &extended).unwrap();
        assert!(segments.verify_sealed(&third_manifest).is_err());
        std::fs::write(&sealed_path, &original).unwrap();
        segments.verify_sealed(&third_manifest).unwrap();
        let hooks = Hooks::default();
        hooks
            .controller
            .arm(FaultPoint::V4SegmentCreated, 1, FaultAction::Error)
            .unwrap();
        assert_eq!(
            segments
                .rotate_current(third, &third_manifest, &mut manifests, &hooks)
                .err()
                .unwrap()
                .code,
            "INJECTED_IO_ERROR"
        );
        let (_, unchanged) = EncryptedManifestFiles::reopen(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        assert_eq!(unchanged, third_manifest);
        assert!(files::encrypted_segment_path(&directory, 4).exists());
        assert!(segments.create_current(seed(4), &Hooks::default()).is_err());
    }

    #[test]
    fn writable_restart_retires_old_sealer_and_reports_uncertain_tail() {
        for case in ["empty", "witnessed", "uncertain"] {
            let (root, config, governor, memory, provider) = fixture();
            let root = RetainedControlConsumerRoot(Some(root));
            let directory = root.path().join("wal");
            let mut manifests = EncryptedManifestFiles::initialize(
                &directory,
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .unwrap();
            let segments = EncryptedSegmentFiles::new(
                &directory,
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .unwrap();
            let mut old = segments.create_current(seed(1), &Hooks::default()).unwrap();
            let initial = manifest(old.identity().clone());
            old.activate(&manifests.publish(&initial, &Hooks::default()).unwrap())
                .unwrap();
            if case != "empty" {
                old.append(1, b"one", &Hooks::default()).unwrap();
            }
            if case == "uncertain" {
                old.append(2, b"two", &Hooks::default()).unwrap();
            }
            drop(old);
            drop(manifests);
            if case == "uncertain" {
                let path = files::encrypted_witness_path(&directory, 1);
                let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
                let shorter =
                    file.metadata().unwrap().len() - encrypted_witness::FRAME_BYTES as u64;
                file.set_len(shorter).unwrap();
                file.sync_all().unwrap();
            }
            let (mut manifests, reopened) = EncryptedManifestFiles::reopen(
                &directory,
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .unwrap();
            assert_eq!(reopened, initial);
            let mut forged = reopened.clone();
            forged.current.header_digest = Digest32::blake3([7; 32]);
            assert!(!manifests.confirms_published(&directory, &forged).unwrap());
            assert!(
                !manifests
                    .confirms_published(root.path(), &reopened)
                    .unwrap()
            );
            let mut staged = Vec::new();
            let summary = segments
                .visit_recovered(&reopened, &mut |frame| {
                    staged.push((frame.commit_seq, frame.payload));
                    Ok(())
                })
                .unwrap();
            let expected_count = match case {
                "empty" => 0,
                "witnessed" => 1,
                _ => 2,
            };
            assert_eq!(staged.len(), expected_count);
            let mut stale = summary;
            stale.current_digest[0] ^= 1;
            assert!(
                segments
                    .restart_writable(&reopened, &mut manifests, stale, &Hooks::default())
                    .is_err()
            );
            let (mut replacement, next, coverage) = segments
                .restart_writable(&reopened, &mut manifests, summary, &Hooks::default())
                .unwrap();
            assert_eq!(next.generation, 2);
            assert_eq!(next.current.id, 2);
            assert_ne!(next.current.object_id, reopened.current.object_id);
            assert_eq!(next.sealed.len(), usize::from(expected_count != 0));
            assert_eq!(
                next.unresolved_commits.len(),
                usize::from(case == "uncertain")
            );
            if case == "uncertain" {
                assert_eq!(
                    next.unresolved_commits[0],
                    UnresolvedCommitRange {
                        segment_id: 1,
                        first_commit_seq: 2,
                        last_commit_seq: 2,
                    }
                );
            }
            assert_eq!(coverage.recovered_head, expected_count as u64);
            assert_eq!(
                coverage.witnessed_head,
                u64::from(case == "witnessed" || case == "uncertain")
            );
            assert_eq!(coverage.has_uncertain_tail(), case == "uncertain");
            replacement
                .append(
                    coverage.recovered_head + 1,
                    b"after-restart",
                    &Hooks::default(),
                )
                .unwrap();
            let recovered = segments.recover_current(&next).unwrap();
            assert_eq!(recovered.frames.len(), 1);
            assert_eq!(recovered.frames[0].payload, b"after-restart");
            let (_, published) = EncryptedManifestFiles::reopen(
                &directory,
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .unwrap();
            assert_eq!(published, next);
            drop(recovered);
            assert_eq!(
                memory.snapshot().memory.used,
                crate::encrypted_manifest_files::resident_control_charge_bytes()
            );
            if case == "uncertain" {
                replacement
                    .append(4, b"second-uncertain", &Hooks::default())
                    .unwrap();
                drop(replacement);
                drop(manifests);
                let path = files::encrypted_witness_path(&directory, 2);
                let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
                let shorter =
                    file.metadata().unwrap().len() - encrypted_witness::FRAME_BYTES as u64;
                file.set_len(shorter).unwrap();
                file.sync_all().unwrap();
                let (mut reopened_owner, current) = EncryptedManifestFiles::reopen(
                    &directory,
                    &config,
                    &governor,
                    &memory,
                    &provider,
                    trusted_root(),
                )
                .unwrap();
                assert_eq!(current.unresolved_commits.len(), 1);
                let staged = segments.visit_recovered(&current, &mut |_| Ok(())).unwrap();
                assert_eq!(staged.witnessed_head, 3);
                let (third_writer, third, coverage) = segments
                    .restart_writable(&current, &mut reopened_owner, staged, &Hooks::default())
                    .unwrap();
                assert_eq!((coverage.witnessed_head, coverage.recovered_head), (3, 4));
                assert_eq!(third.unresolved_commits.len(), 2);
                assert_eq!(
                    third.unresolved_commits[1],
                    UnresolvedCommitRange {
                        segment_id: 2,
                        first_commit_seq: 4,
                        last_commit_seq: 4,
                    }
                );
                let (_, persisted) = EncryptedManifestFiles::reopen(
                    &directory,
                    &config,
                    &governor,
                    &memory,
                    &provider,
                    trusted_root(),
                )
                .unwrap();
                assert_eq!(persisted, third);
                let (_, fourth) = segments
                    .rotate_current(third_writer, &third, &mut reopened_owner, &Hooks::default())
                    .unwrap();
                assert_eq!(fourth.unresolved_commits, third.unresolved_commits);
                let (_, persisted) = EncryptedManifestFiles::reopen(
                    &directory,
                    &config,
                    &governor,
                    &memory,
                    &provider,
                    trusted_root(),
                )
                .unwrap();
                assert_eq!(persisted, fourth);
                let mut forget = fourth.clone();
                forget.unresolved_commits.clear();
                forget.generation += 1;
                forget.current.id += 1;
                forget.current.generation += 1;
                forget.current.object_id = [55; 16];
                assert_eq!(
                    reopened_owner
                        .publish(&forget, &Hooks::default())
                        .err()
                        .unwrap()
                        .code,
                    "WAL_CORRUPT"
                );
                let (_, unchanged) = EncryptedManifestFiles::reopen(
                    &directory,
                    &config,
                    &governor,
                    &memory,
                    &provider,
                    trusted_root(),
                )
                .unwrap();
                assert_eq!(unchanged, fourth);
                assert_eq!(memory.snapshot().memory.used, 0);
            } else {
                drop(replacement);
            }
            assert_eq!(memory.snapshot().memory.used, 0);
        }
    }

    #[test]
    fn visitor_replays_sealed_and_current_in_order_and_requires_staging() {
        let (root, config, governor, memory, provider) = fixture();
        let root = RetainedControlConsumerRoot(Some(root));
        let directory = root.path().join("wal");
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut first = segments.create_current(seed(1), &Hooks::default()).unwrap();
        let first_manifest = manifest(first.identity().clone());
        let receipt = manifests
            .publish(&first_manifest, &Hooks::default())
            .unwrap();
        first.activate(&receipt).unwrap();
        first.append(1, b"first", &Hooks::default()).unwrap();
        let (mut second, second_manifest) = segments
            .rotate_current(first, &first_manifest, &mut manifests, &Hooks::default())
            .unwrap();
        let large = vec![4_u8; MAX_FRAME_PLAINTEXT_BYTES + 17];
        second.append(2, &large, &Hooks::default()).unwrap();
        let (mut third, third_manifest) = segments
            .rotate_current(second, &second_manifest, &mut manifests, &Hooks::default())
            .unwrap();
        third.append(3, b"third", &Hooks::default()).unwrap();
        let mut staged = Vec::new();
        let summary = segments
            .visit_recovered(&third_manifest, &mut |frame| {
                staged.push((frame.segment_id, frame.commit_seq, frame.payload.len()));
                Ok(())
            })
            .unwrap();
        assert_eq!(staged, [(1, 1, 5), (2, 2, large.len()), (3, 3, 5)]);
        assert_eq!(summary.next_commit_seq, 4);
        assert_eq!(summary.records, 3);
        assert_eq!(summary.sealed_segments, 2);
        assert_eq!(
            memory.snapshot().memory.used,
            2 * crate::encrypted_manifest_files::resident_control_charge_bytes()
        );

        let mut wrong_digest = third_manifest.clone();
        wrong_digest.sealed[1].digest = Digest32::blake3([7; 32]);
        staged.clear();
        let result = segments.visit_recovered(&wrong_digest, &mut |frame| {
            staged.push((frame.segment_id, frame.commit_seq, frame.payload.len()));
            Ok(())
        });
        assert!(result.is_err());
        assert_eq!(staged.len(), 2);
        staged.clear();
        assert!(staged.is_empty());
        assert_eq!(
            memory.snapshot().memory.used,
            2 * crate::encrypted_manifest_files::resident_control_charge_bytes()
        );

        let mut visited = Vec::new();
        let result = segments.visit_recovered(&third_manifest, &mut |frame| {
            visited.push(frame.commit_seq);
            if frame.commit_seq == 2 {
                Err(StableError::new("STAGE_REJECTED", "staging failed"))
            } else {
                Ok(())
            }
        });
        assert_eq!(result.unwrap_err().code, "STAGE_REJECTED");
        assert_eq!(visited, [1, 2]);
        assert_eq!(
            memory.snapshot().memory.used,
            2 * crate::encrypted_manifest_files::resident_control_charge_bytes()
        );
        drop(receipt);
        assert_eq!(
            memory.snapshot().memory.used,
            crate::encrypted_manifest_files::resident_control_charge_bytes()
        );
        drop(third);
        assert_eq!(memory.snapshot().memory.used, 0);
    }

    /// The child mutates files only when launched by the matrix parent.
    #[test]
    #[cfg(unix)]
    fn process_segment_worker() {
        let Some(root) = std::env::var_os("COGNIVIUM_V4_SEGMENT_PROCESS_ROOT") else {
            return;
        };
        let root = PathBuf::from(root);
        let point_index: usize = std::env::var("COGNIVIUM_V4_SEGMENT_PROCESS_POINT")
            .unwrap()
            .parse()
            .unwrap();
        let mode = std::env::var("COGNIVIUM_V4_SEGMENT_PROCESS_MODE").unwrap();
        let point = PROCESS_POINTS[point_index];
        let directory = root.join("wal");
        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let provider = FakeProvider::default();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let hooks = Hooks::default();
        let record_point = point_index >= 6;
        let mut current = if record_point {
            let mut current = segments.create_current(seed(1), &Hooks::default()).unwrap();
            let receipt = manifests
                .publish(&manifest(current.identity().clone()), &Hooks::default())
                .unwrap();
            current.activate(&receipt).unwrap();
            Some(current)
        } else {
            None
        };
        match mode.as_str() {
            "panic" => hooks.controller.arm(point, 1, FaultAction::Panic).unwrap(),
            "exit" => hooks.controller.arm(point, 1, FaultAction::Exit).unwrap(),
            "pause" => hooks
                .controller
                .arm_pause(point, 1, root.join("segment-pause"), b"paused".to_vec())
                .unwrap(),
            _ => panic!("unknown segment fault mode"),
        }
        if mode == "panic" {
            let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                if let Some(current) = current.as_mut() {
                    current.append(1, b"process-record", &hooks)
                } else {
                    segments.create_current(seed(1), &hooks).map(|_| ())
                }
            }));
            assert!(result.is_err());
            assert!(hooks.controller.was_triggered());
            if let Some(current) = current {
                assert!(current.recovery_status().recovery_required);
            }
            std::process::exit(87);
        }
        if let Some(current) = current.as_mut() {
            current.append(1, b"process-record", &hooks).unwrap();
        } else {
            segments.create_current(seed(1), &hooks).unwrap();
        }
        panic!("segment process fault did not trigger");
    }

    #[test]
    #[cfg(unix)]
    fn process_segment_fault_matrix() {
        for (point_index, point) in PROCESS_POINTS.iter().enumerate() {
            for mode in ["panic", "exit", "term", "kill"] {
                let (root, config, governor, memory, provider) = fixture();
                let canonical_root = root.path().canonicalize().unwrap();
                let mut command = Command::new(std::env::current_exe().unwrap());
                command
                    .arg("--exact")
                    .arg(PROCESS_WORKER)
                    .arg("--test-threads=1")
                    .env("COGNIVIUM_V4_SEGMENT_PROCESS_ROOT", &canonical_root)
                    .env(
                        "COGNIVIUM_V4_SEGMENT_PROCESS_POINT",
                        point_index.to_string(),
                    )
                    .env(
                        "COGNIVIUM_V4_SEGMENT_PROCESS_MODE",
                        if matches!(mode, "term" | "kill") {
                            "pause"
                        } else {
                            mode
                        },
                    );
                let mut child = ChildGuard::start(&mut command).unwrap();
                let status = match mode {
                    "term" | "kill" => {
                        wait_for_pause_marker(&mut child, &canonical_root.join("segment-pause"))
                            .unwrap();
                        let signal = if mode == "term" {
                            ChildSignal::Terminate
                        } else {
                            ChildSignal::Kill
                        };
                        signal_and_wait(&mut child, signal).unwrap()
                    }
                    _ => child.wait().unwrap(),
                };
                match mode {
                    "panic" => assert_eq!(status.code(), Some(87), "{point:?}/{mode}"),
                    "exit" => assert_eq!(status.code(), Some(86), "{point:?}/{mode}"),
                    "term" => assert_eq!(status.signal(), Some(15), "{point:?}/{mode}"),
                    "kill" => assert_eq!(status.signal(), Some(9), "{point:?}/{mode}"),
                    _ => unreachable!(),
                }
                let directory = root.path().join("wal");
                let path = files::encrypted_segment_path(&directory, 1);
                assert!(path.exists(), "{point:?}/{mode}");
                let segments = EncryptedSegmentFiles::new(
                    &directory,
                    &config,
                    &governor,
                    &memory,
                    &provider,
                    trusted_root(),
                )
                .unwrap();
                assert!(
                    segments.create_current(seed(1), &Hooks::default()).is_err(),
                    "{point:?}/{mode} reused an orphan numeric ID"
                );
                if point_index < 6 {
                    assert!(
                        !directory.join("MANIFEST.head").exists(),
                        "{point:?}/{mode}"
                    );
                } else {
                    let (_, published) = EncryptedManifestFiles::reopen(
                        &directory,
                        &config,
                        &governor,
                        &memory,
                        &provider,
                        trusted_root(),
                    )
                    .unwrap();
                    let recovered = segments.recover_current(&published).unwrap();
                    assert_eq!(recovered.frames.len(), 1, "{point:?}/{mode}");
                    assert_eq!(recovered.frames[0].payload, b"process-record");
                }
                assert!(!directory.join(files::MANIFEST_NAME).exists());
            }
        }
    }

    #[test]
    #[cfg(unix)]
    fn process_restart_worker() {
        let Some(root) = std::env::var_os("COGNIVIUM_V4_RESTART_PROCESS_ROOT") else {
            return;
        };
        let root = PathBuf::from(root);
        let index: usize = std::env::var("COGNIVIUM_V4_RESTART_PROCESS_POINT")
            .unwrap()
            .parse()
            .unwrap();
        let mode = std::env::var("COGNIVIUM_V4_RESTART_PROCESS_MODE").unwrap();
        let repair = std::env::var_os("COGNIVIUM_V4_RESTART_REPAIR").is_some();
        let point = if repair {
            REPAIR_POINTS[index]
        } else {
            ROTATION_POINTS[index]
        };
        let directory = root.join("wal");
        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let provider = FakeProvider::default();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut old = segments.create_current(seed(1), &Hooks::default()).unwrap();
        let original = manifest(old.identity().clone());
        old.activate(&manifests.publish(&original, &Hooks::default()).unwrap())
            .unwrap();
        old.append(1, b"before-restart", &Hooks::default()).unwrap();
        old.append(2, b"unwitnessed", &Hooks::default()).unwrap();
        if repair {
            old.append(3, b"partial", &Hooks::default()).unwrap();
        }
        drop(old);
        drop(manifests);
        let path = files::encrypted_witness_path(&directory, 1);
        let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        let shorter = file.metadata().unwrap().len()
            - (if repair { 2 } else { 1 }) * encrypted_witness::FRAME_BYTES as u64;
        file.set_len(shorter).unwrap();
        file.sync_all().unwrap();
        if repair {
            let path = files::encrypted_segment_path(&directory, 1);
            let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
            file.set_len(file.metadata().unwrap().len() - 1).unwrap();
            file.sync_all().unwrap();
        }
        let (mut manifests, recovered) = EncryptedManifestFiles::reopen(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let staged = if repair {
            segments.visit_recovered_writable(&recovered, &mut |_| Ok(()))
        } else {
            segments.visit_recovered(&recovered, &mut |_| Ok(()))
        }
        .unwrap();
        let hooks = Hooks::default();
        match mode.as_str() {
            "error" => hooks.controller.arm(point, 1, FaultAction::Error).unwrap(),
            "panic" => hooks.controller.arm(point, 1, FaultAction::Panic).unwrap(),
            "exit" => hooks.controller.arm(point, 1, FaultAction::Exit).unwrap(),
            "pause" => hooks
                .controller
                .arm_pause(point, 1, root.join("restart-pause"), b"paused".to_vec())
                .unwrap(),
            _ => panic!("unknown restart fault mode"),
        }
        if mode == "panic" {
            let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                segments.restart_writable(&recovered, &mut manifests, staged, &hooks)
            }));
            assert!(result.is_err());
            assert!(hooks.controller.was_triggered());
            if index >= if repair { 12 } else { 6 } {
                assert!(manifests.recovery_status().recovery_required);
            }
            std::process::exit(87);
        }
        let result = segments.restart_writable(&recovered, &mut manifests, staged, &hooks);
        if mode == "error" {
            assert_eq!(result.err().unwrap().code, "INJECTED_IO_ERROR");
            assert!(hooks.controller.was_triggered());
            if index >= if repair { 12 } else { 6 } {
                assert!(manifests.recovery_status().recovery_required);
            }
            std::process::exit(88);
        }
        result.unwrap();
        panic!("restart process fault did not trigger");
    }

    #[test]
    #[cfg(unix)]
    fn process_restart_fault_matrix() {
        for (index, point) in ROTATION_POINTS.iter().enumerate() {
            for mode in ["error", "panic", "exit", "term", "kill"] {
                let (root, config, governor, memory, provider) = fixture();
                let canonical_root = root.path().canonicalize().unwrap();
                let mut command = Command::new(std::env::current_exe().unwrap());
                command
                    .arg("--exact")
                    .arg(RESTART_WORKER)
                    .arg("--test-threads=1")
                    .env("COGNIVIUM_V4_RESTART_PROCESS_ROOT", &canonical_root)
                    .env("COGNIVIUM_V4_RESTART_PROCESS_POINT", index.to_string())
                    .env(
                        "COGNIVIUM_V4_RESTART_PROCESS_MODE",
                        if matches!(mode, "term" | "kill") {
                            "pause"
                        } else {
                            mode
                        },
                    );
                let mut child = ChildGuard::start(&mut command).unwrap();
                let status = match mode {
                    "term" | "kill" => {
                        wait_for_pause_marker(&mut child, &canonical_root.join("restart-pause"))
                            .unwrap_or_else(|error| {
                                panic!("restart pause at {point:?}/{mode}: {error}")
                            });
                        let signal = if mode == "term" {
                            ChildSignal::Terminate
                        } else {
                            ChildSignal::Kill
                        };
                        signal_and_wait(&mut child, signal).unwrap()
                    }
                    _ => child.wait().unwrap(),
                };
                match mode {
                    "error" => assert_eq!(status.code(), Some(88), "{point:?}/{mode}"),
                    "panic" => assert_eq!(status.code(), Some(87), "{point:?}/{mode}"),
                    "exit" => assert_eq!(status.code(), Some(86), "{point:?}/{mode}"),
                    "term" => assert_eq!(status.signal(), Some(15), "{point:?}/{mode}"),
                    "kill" => assert_eq!(status.signal(), Some(9), "{point:?}/{mode}"),
                    _ => unreachable!(),
                }
                let directory = root.path().join("wal");
                let (_, published) = EncryptedManifestFiles::reopen(
                    &directory,
                    &config,
                    &governor,
                    &memory,
                    &provider,
                    trusted_root(),
                )
                .unwrap();
                let segments = EncryptedSegmentFiles::new(
                    &directory,
                    &config,
                    &governor,
                    &memory,
                    &provider,
                    trusted_root(),
                )
                .unwrap();
                if index < 10 {
                    assert_eq!(published.generation, 1, "{point:?}/{mode}");
                    assert!(published.unresolved_commits.is_empty());
                    assert_eq!(
                        segments.recover_current(&published).unwrap().frames.len(),
                        2
                    );
                } else {
                    assert_eq!(published.generation, 2, "{point:?}/{mode}");
                    assert_eq!(published.sealed.len(), 1);
                    assert_eq!(
                        published.unresolved_commits,
                        [UnresolvedCommitRange {
                            segment_id: 1,
                            first_commit_seq: 2,
                            last_commit_seq: 2,
                        }]
                    );
                    assert!(
                        segments
                            .recover_current(&published)
                            .unwrap()
                            .frames
                            .is_empty()
                    );
                }
                assert!(segments.create_current(seed(2), &Hooks::default()).is_err());
            }
        }
    }

    #[test]
    #[cfg(unix)]
    fn process_rotation_worker() {
        let Some(root) = std::env::var_os("COGNIVIUM_V4_ROTATION_PROCESS_ROOT") else {
            return;
        };
        let root = PathBuf::from(root);
        let point_index: usize = std::env::var("COGNIVIUM_V4_ROTATION_PROCESS_POINT")
            .unwrap()
            .parse()
            .unwrap();
        let mode = std::env::var("COGNIVIUM_V4_ROTATION_PROCESS_MODE").unwrap();
        let point = ROTATION_POINTS[point_index];
        let directory = root.join("wal");
        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let provider = FakeProvider::default();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut current = segments.create_current(seed(1), &Hooks::default()).unwrap();
        let old = manifest(current.identity().clone());
        let receipt = manifests.publish(&old, &Hooks::default()).unwrap();
        current.activate(&receipt).unwrap();
        current
            .append(1, b"before-rotation", &Hooks::default())
            .unwrap();
        let hooks = Hooks::default();
        match mode.as_str() {
            "panic" => hooks.controller.arm(point, 1, FaultAction::Panic).unwrap(),
            "exit" => hooks.controller.arm(point, 1, FaultAction::Exit).unwrap(),
            "pause" => hooks
                .controller
                .arm_pause(point, 1, root.join("rotation-pause"), b"paused".to_vec())
                .unwrap(),
            _ => panic!("unknown rotation fault mode"),
        }
        if mode == "panic" {
            let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                segments.rotate_current(current, &old, &mut manifests, &hooks)
            }));
            assert!(result.is_err());
            assert!(hooks.controller.was_triggered());
            if point_index >= 6 {
                assert!(manifests.recovery_status().recovery_required);
            }
            std::process::exit(87);
        }
        segments
            .rotate_current(current, &old, &mut manifests, &hooks)
            .unwrap();
        panic!("rotation process fault did not trigger");
    }

    #[test]
    #[cfg(unix)]
    fn process_rotation_fault_matrix() {
        for (point_index, point) in ROTATION_POINTS.iter().enumerate() {
            for mode in ["panic", "exit", "term", "kill"] {
                let (root, config, governor, memory, provider) = fixture();
                let canonical_root = root.path().canonicalize().unwrap();
                let mut command = Command::new(std::env::current_exe().unwrap());
                command
                    .arg("--exact")
                    .arg(ROTATION_WORKER)
                    .arg("--test-threads=1")
                    .env("COGNIVIUM_V4_ROTATION_PROCESS_ROOT", &canonical_root)
                    .env(
                        "COGNIVIUM_V4_ROTATION_PROCESS_POINT",
                        point_index.to_string(),
                    )
                    .env(
                        "COGNIVIUM_V4_ROTATION_PROCESS_MODE",
                        if matches!(mode, "term" | "kill") {
                            "pause"
                        } else {
                            mode
                        },
                    );
                let mut child = ChildGuard::start(&mut command).unwrap();
                let status = match mode {
                    "term" | "kill" => {
                        wait_for_pause_marker(&mut child, &canonical_root.join("rotation-pause"))
                            .unwrap();
                        let signal = if mode == "term" {
                            ChildSignal::Terminate
                        } else {
                            ChildSignal::Kill
                        };
                        signal_and_wait(&mut child, signal).unwrap()
                    }
                    _ => child.wait().unwrap(),
                };
                match mode {
                    "panic" => assert_eq!(status.code(), Some(87), "{point:?}/{mode}"),
                    "exit" => assert_eq!(status.code(), Some(86), "{point:?}/{mode}"),
                    "term" => assert_eq!(status.signal(), Some(15), "{point:?}/{mode}"),
                    "kill" => assert_eq!(status.signal(), Some(9), "{point:?}/{mode}"),
                    _ => unreachable!(),
                }
                let directory = root.path().join("wal");
                let (_, published) = EncryptedManifestFiles::reopen(
                    &directory,
                    &config,
                    &governor,
                    &memory,
                    &provider,
                    trusted_root(),
                )
                .unwrap();
                let segments = EncryptedSegmentFiles::new(
                    &directory,
                    &config,
                    &governor,
                    &memory,
                    &provider,
                    trusted_root(),
                )
                .unwrap();
                assert!(
                    segments.create_current(seed(2), &Hooks::default()).is_err(),
                    "{point:?}/{mode} reused the replacement ID"
                );
                if point_index < 10 {
                    assert_eq!(published.generation, 1, "{point:?}/{mode}");
                    assert_eq!(published.sealed.len(), 0);
                    let current = segments.recover_current(&published).unwrap();
                    assert_eq!(current.frames.len(), 1);
                    assert_eq!(current.frames[0].payload, b"before-rotation");
                } else {
                    assert_eq!(published.generation, 2, "{point:?}/{mode}");
                    assert_eq!(published.sealed.len(), 1);
                    segments.verify_sealed(&published).unwrap();
                    assert!(
                        segments
                            .recover_current(&published)
                            .unwrap()
                            .frames
                            .is_empty()
                    );
                }
                assert!(!directory.join(files::MANIFEST_NAME).exists());
            }
        }
    }
    include!("encrypted_segment_files/recovery_handoff_tests.rs");
    include!("encrypted_segment_files/prepared_freeze_tests.rs");
    include!("encrypted_segment_files/authenticated_freeze_tests.rs");
    include!("encrypted_segment_files/append_preflight_tests.rs");
    include!("encrypted_segment_files/optional_deadline_tests.rs");
    include!("encrypted_segment_files/retirement_tests.rs");
    include!("encrypted_segment_files/tail_repair_tests.rs");
    include!("encrypted_segment_files/reclaim_tests.rs");
    include!("encrypted_segment_files/witness_tail_tests.rs");
    include!("encrypted_segment_files/stream_input_tests.rs");
    include!("encrypted_segment_files/resident_prefix_tests.rs");
    include!("encrypted_segment_files/control_version_tests.rs");
    include!("encrypted_segment_files/provider_deadline_tests.rs");
    include!("encrypted_segment_files/history_lease_tests.rs");
    include!("encrypted_segment_files/history_key_tests.rs");
    include!("encrypted_segment_files/backup_snapshot_tests.rs");
}
