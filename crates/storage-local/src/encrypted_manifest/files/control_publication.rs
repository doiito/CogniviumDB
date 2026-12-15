//! Original Control work split before provider-free durable publication.
mod keys;
mod namespace;
mod resources;
pub(super) use keys::ControlKeys;
pub(super) use resources::{ControlPhaseFees, ControlWork, PrepaidControlResources};

use super::immutable_writer::PreparedDataOutputs;
use super::*;
use crate::physical_metrics::FileBytes;
use cognivium_common::publication::IoAttempt;
use cognivium_common::{Deadline, MemoryReservation};
use cognivium_resource_governor::DeviceCapacityPermit;
use std::io::Write;

/// Linear proof: no candidate copy, replacement account or fresh operation clock.
pub(crate) struct PreparedControlPublication<'m> {
    next: &'m EncryptedManifest,
    origin: Arc<PhysicalMetrics>,
    parent: Option<[u8; 32]>,
    account: SharedMemoryBudget,
    slot_bytes: Vec<u8>,
    head_bytes: Vec<u8>,
    new_head: head::ManifestHead,
    next_view: Arc<FileReadView>,
    control: resident_control::PendingControlVersion,
    head_digest: [u8; 32],
    slot_progress: FileBytes,
    head_progress: FileBytes,
    slot: u8,
    slot_temp: PathBuf,
    head_temp: PathBuf,
    slot_dest: PathBuf,
    head_dest: PathBuf,
    context: IoContext,
    retirement: Option<Box<super::retirement::RetirementBatch>>,
    // Retain original charges through the last owned buffer and capacity use.
    _capacity: DeviceCapacityPermit,
    _payload_memory: MemoryReservation,
    _metadata_memory: MemoryReservation,
    reusable_seal: Option<(stream::SealWorkspace, usize)>,
    namespace: namespace::SlotDirectoryObligation,
    coalesce_control_writes: bool,
}

impl PreparedControlPublication<'_> {
    pub(crate) fn file_view(&self) -> Arc<FileReadView> {
        self.next_view.clone()
    }
}

impl EncryptedManifestFiles<'_> {
    pub(crate) fn control_parent(&self) -> Option<[u8; 32]> {
        self.head.as_ref().map(resident_control::head_binding)
    }

    pub(crate) fn prepare_control_publication<'m>(
        &mut self,
        previous: Option<&EncryptedManifest>,
        next: &'m EncryptedManifest,
        metadata_budget: Option<&SharedMemoryBudget>,
    ) -> Result<PreparedControlPublication<'m>> {
        let retirement = self.admit_retirement_for_next(previous, next)?;
        self.prepare_control_with_retirement(previous, next, metadata_budget, retirement)
    }

    pub(crate) fn prepare_control_publication_with_outputs<'m>(
        &mut self,
        previous: Option<&EncryptedManifest>,
        next: &'m EncryptedManifest,
        metadata_budget: Option<&SharedMemoryBudget>,
        outputs: PreparedDataOutputs<'_>,
    ) -> Result<PreparedControlPublication<'m>> {
        let retirement = self.admit_retirement_for_next(previous, next)?;
        self.prepare_control_with_data_outputs(previous, next, metadata_budget, retirement, outputs)
    }

    pub(super) fn prepare_control_with_retirement<'m>(
        &mut self,
        previous: Option<&EncryptedManifest>,
        next: &'m EncryptedManifest,
        metadata_budget: Option<&SharedMemoryBudget>,
        retirement: super::RetirementAdmission,
    ) -> Result<PreparedControlPublication<'m>> {
        self.prepare_control_with_data_outputs(
            previous,
            next,
            metadata_budget,
            retirement,
            PreparedDataOutputs::default(),
        )
    }

    pub(super) fn prepare_control_with_data_outputs<'m>(
        &mut self,
        previous: Option<&EncryptedManifest>,
        next: &'m EncryptedManifest,
        metadata_budget: Option<&SharedMemoryBudget>,
        retirement: super::RetirementAdmission,
        outputs: PreparedDataOutputs<'_>,
    ) -> Result<PreparedControlPublication<'m>> {
        let retirement = retirement.into_batch(self, next)?;
        self.prepare_control_admitted_with_outputs(
            previous,
            next,
            metadata_budget,
            retirement,
            None,
            outputs,
        )
    }

    pub(in crate::encrypted_manifest::files) fn prepare_control_admitted<'m>(
        &mut self,
        previous: Option<&EncryptedManifest>,
        next: &'m EncryptedManifest,
        metadata_budget: Option<&SharedMemoryBudget>,
        retirement: Option<Box<super::retirement::RetirementBatch>>,
        prepaid: Option<PrepaidControlResources>,
    ) -> Result<PreparedControlPublication<'m>> {
        self.prepare_control_admitted_with_outputs(
            previous,
            next,
            metadata_budget,
            retirement,
            prepaid,
            PreparedDataOutputs::default(),
        )
    }

    fn prepare_control_admitted_with_outputs<'m>(
        &mut self,
        previous: Option<&EncryptedManifest>,
        next: &'m EncryptedManifest,
        metadata_budget: Option<&SharedMemoryBudget>,
        retirement: Option<Box<super::retirement::RetirementBatch>>,
        prepaid: Option<PrepaidControlResources>,
        outputs: PreparedDataOutputs<'_>,
    ) -> Result<PreparedControlPublication<'m>> {
        let (control, payload, paths, metadata, progress, seal, keys) = match prepaid {
            Some(PrepaidControlResources { work, phase, keys }) => (
                Some(phase.control),
                Some(work.payload),
                Some(work.paths),
                Some(phase.metadata),
                Some((phase.slot, phase.head)),
                Some((work.seal, work.payload_capacity)),
                keys,
            ),
            None => (None, None, None, None, None, None, None),
        };
        if seal
            .as_ref()
            .is_some_and(|(work, _)| !work.matches(self.memory))
        {
            return Err(corrupt());
        }
        let context = IoContext::commit_recovery();
        let parent = self.control_parent();
        let account = self.memory.clone();
        let _context = context.enter()?;
        if !self.fence.is_healthy() {
            return Err(StableError::new(
                "RECOVERY_REQUIRED",
                "encrypted Storage owner is fenced",
            ));
        }
        let control = match control {
            Some(control) if control.matches(self) => control,
            Some(_) => return Err(corrupt()),
            None => resident_control::PendingControlVersion::new(self)?,
        };
        self.reclaim_ready = false;
        self.root.validate_disk(&self.database_dir, self.governor)?;
        let mut payload_memory = match payload {
            Some(memory) => memory,
            None => reserve_memory(
                self.memory,
                self.config.max_manifest_bytes.saturating_mul(2),
            )?,
        };
        let payload = Zeroizing::new(if let Some((_, capacity)) = &seal {
            next.encode_plaintext_bounded(
                self.config,
                self.root.database_id,
                self.root.security_domain,
                &self.allowed_keys,
                *capacity,
            )?
        } else {
            next.encode_plaintext(
                self.config,
                self.root.database_id,
                self.root.security_domain,
                &self.allowed_keys,
            )?
        });
        self.validate_transition(previous, next)?;
        let metadata_budget = metadata_budget
            .or_else(|| {
                self.current_view
                    .as_ref()
                    .and_then(|view| view.metadata_owner.as_ref())
                    .map(|owner| &owner.budget)
            })
            .unwrap_or(self.memory);
        if !metadata_budget.shares_account(self.memory) {
            return Err(corrupt());
        }
        let metadata_owner = Some(match metadata {
            Some(owner) if owner.budget.shares_account(metadata_budget) => owner,
            Some(_) => return Err(corrupt()),
            None => crate::read_view::MetadataOwner::reserve(&next.logical, metadata_budget)?,
        });
        let verified_files =
            self.verify_and_sync_new_files(previous, next, context, metadata_owner, outputs)?;
        let capacity_bytes = (self.config.max_manifest_bytes as u64)
            .checked_add(head::MAX_FILE_BYTES as u64)
            .and_then(|bytes| bytes.checked_add(FILE_METADATA_ALLOWANCE))
            .ok_or_else(limit)?;
        let available = metadata_result_operation(self.governor, context, || {
            filesystem_available_bytes(&self.directory)
        })?;
        let capacity = self.governor.reserve_capacity(
            available,
            capacity_bytes,
            self.config.storage_capacity_emergency_reserve_bytes,
        )?;
        let identity =
            self.control_identity(next, next.generation, keys.as_ref().map(|k| k.object_id()))?;
        let object_id = identity.object_id;
        let path_capacity = self
            .directory
            .as_os_str()
            .len()
            .checked_add(65)
            .ok_or_else(limit)?;
        let metadata_memory = match paths {
            Some(memory) => memory,
            None => reserve_memory(
                self.memory,
                resources::path_bytes(&self.directory, self.root.active_key_id.len())?,
            )?,
        };
        let (slot_progress, head_progress) = match progress {
            Some(progress) => progress,
            None => (
                self.physical_metrics.track_file()?,
                self.physical_metrics.track_file()?,
            ),
        };
        let pair = match keys {
            Some(pair) => {
                self.governor
                    .write_operation_deadline(Deadline::unbounded())?;
                *pair
            }
            None => ControlKeys::generate(self, identity)?,
        };
        let (sealer, head_sealer) = pair.into_sealers(self, identity)?;
        let slot = self.head.as_ref().map_or(0, |head| 1 - head.slot);
        let nonce = u128::from_le_bytes(object_id);
        let path = |name: &str| {
            let mut path = PathBuf::with_capacity(path_capacity);
            path.push(&self.directory);
            path.push(name);
            path
        };
        let slot_temp = path(&format!(".MANIFEST-{slot}.tmp-{nonce:032x}"));
        let head_temp = path(&format!(".MANIFEST.head.tmp-{nonce:032x}"));
        let slot_dest = path(SLOT_NAMES[slot as usize]);
        let head_dest = path(HEAD_NAME);
        let slot_len = stream::sealed_file_bytes(
            &sealer,
            payload.len(),
            self.config.max_manifest_bytes,
            self.config.max_manifest_bytes,
        )?;
        if payload
            .capacity()
            .checked_add(slot_len)
            .is_none_or(|n| n > payload_memory.bytes())
        {
            return Err(limit());
        }
        let mut slot_bytes = Vec::new();
        slot_bytes
            .try_reserve_exact(slot_len)
            .map_err(|_| limit())?;
        let sealed = if let Some((workspace, _)) = &seal {
            stream::seal_prepaid_to(
                sealer,
                identity,
                &payload,
                self.config.max_manifest_bytes,
                self.config.max_manifest_bytes,
                workspace,
                &mut slot_bytes,
            )?
        } else {
            stream::seal_to(
                sealer,
                identity,
                &payload,
                self.config.max_manifest_bytes,
                self.config.max_manifest_bytes,
                self.memory,
                &mut slot_bytes,
            )?
        };
        if slot_bytes.len() != slot_len {
            return Err(corrupt());
        }
        drop(payload);
        let new_head = head::ManifestHead {
            slot,
            generation: next.generation,
            object_id,
            key_id: self.root.active_key_id.to_owned(),
            file_bytes: sealed.file_bytes,
            header_digest: sealed.header_digest,
            file_digest: sealed.file_digest,
            payload_digest: sealed.payload_digest,
            durable_head: next.logical.durable_delta_watermark.0,
            data_frames: sealed.data_frames,
        };
        let head_len = head::sealed_file_bytes(&head_sealer, &new_head)?;
        let retained_bytes = slot_bytes
            .capacity()
            .checked_add(head_len)
            .and_then(|n| n.checked_add(8 * std::mem::size_of::<usize>()))
            .ok_or_else(limit)?;
        if retained_bytes > payload_memory.bytes() {
            return Err(limit());
        }
        let mut head_bytes = Vec::new();
        head_bytes
            .try_reserve_exact(head_len)
            .map_err(|_| limit())?;
        if let Some((workspace, _)) = &seal {
            head::seal_head_prepaid_to(
                head_sealer,
                &self.head_policy(),
                &new_head,
                workspace,
                &mut head_bytes,
            )?;
        } else {
            head::seal_head_to(head_sealer, &self.head_policy(), &new_head, &mut head_bytes)?;
        }
        if head_bytes.len() != head_len {
            return Err(corrupt());
        }
        // Only unused admission is returned: plaintext and crypto workspaces
        // are gone. The actual original lineage moves with both ciphertexts.
        let retained_bytes = slot_bytes
            .capacity()
            .checked_add(head_bytes.capacity())
            .and_then(|n| n.checked_add(8 * std::mem::size_of::<usize>()))
            .ok_or_else(limit)?;
        let buffer_memory = if seal.is_some() {
            payload_memory
        } else {
            let retained = payload_memory.split_off(retained_bytes)?;
            drop(payload_memory);
            retained
        };
        self.governor
            .write_operation_deadline(Deadline::unbounded())?;
        let head_digest = *blake3::hash(&head_bytes).as_bytes();
        Ok(PreparedControlPublication {
            next,
            origin: self.physical_metrics.clone(),
            parent,
            account,
            slot_bytes,
            head_bytes,
            new_head,
            next_view: verified_files.view,
            control,
            head_digest,
            slot_progress,
            head_progress,
            slot,
            slot_temp,
            head_temp,
            slot_dest,
            head_dest,
            context,
            retirement,
            _capacity: capacity,
            _payload_memory: buffer_memory,
            _metadata_memory: metadata_memory,
            reusable_seal: seal,
            namespace: namespace::SlotDirectoryObligation::new(&self.directory),
            coalesce_control_writes: verified_files.coalesce_control_writes,
        })
    }

    pub(crate) fn publish_prepared_control(
        &mut self,
        prepared: PreparedControlPublication<'_>,
        hook: &dyn Fn(FaultPoint) -> Result<()>,
    ) -> Result<VerifiedPublication> {
        self.publish_prepared_control_reusing(prepared, hook)
            .map(|(publication, _)| publication)
    }

    pub(in crate::encrypted_manifest::files) fn publish_prepared_control_reusing(
        &mut self,
        prepared: PreparedControlPublication<'_>,
        hook: &dyn Fn(FaultPoint) -> Result<()>,
    ) -> Result<(VerifiedPublication, Option<ControlWork>)> {
        if !Arc::ptr_eq(&prepared.origin, &self.physical_metrics)
            || prepared.parent != self.control_parent()
            || !prepared.account.shares_account(self.memory)
            || !prepared.control.matches(self)
        {
            return Err(StableError::new(
                "STORAGE_CONTROL_STALE",
                "prepared Control lost its original owner, parent or account",
            ));
        }
        let PreparedControlPublication {
            next,
            slot_bytes,
            head_bytes,
            new_head,
            next_view,
            control,
            head_digest,
            slot_progress,
            head_progress,
            slot,
            slot_temp,
            head_temp,
            slot_dest,
            head_dest,
            context,
            retirement,
            _payload_memory: payload_memory,
            _metadata_memory: metadata_memory,
            reusable_seal,
            namespace,
            coalesce_control_writes,
            ..
        } = prepared;
        // Charges stay in the partially moved parameter until all local buffers
        // and files have dropped. Final I/O performs no crypto admission/KMS.
        let _context = context.enter()?;
        let mut attempt = self.fence.begin_io(PublicationPhase::FileCreate)?;
        let mut slot_file = ControlWriter::new(
            create_new(&slot_temp, self.governor, context)?,
            slot_progress,
        );
        attempt.at(PublicationPhase::DataWrite);
        for chunk in slot_bytes.chunks(cognivium_envelope_crypto::MAX_FRAME_PLAINTEXT_BYTES) {
            GovernedWriter::new(&mut slot_file, self.governor.clone(), context)
                .write_all(chunk)
                .map_err(stream::io_error)?;
        }
        slot_file.bytes.confirm_length(slot_bytes.len() as u64);
        // Data output admission covers both temporary Control names. Without
        // that bound authority, preserve the original sequential peak (notably
        // prepaid online reclamation and Control-only updates).
        let (head_file, head_progress) = if coalesce_control_writes {
            (
                Some(self.stage_control_head(
                    &head_temp,
                    &head_bytes,
                    head_progress,
                    context,
                    &mut attempt,
                )?),
                None,
            )
        } else {
            (None, Some(head_progress))
        };
        attempt.at(PublicationPhase::FileSync);
        sync_file(&slot_file, self.governor, context)?;
        hook(FaultPoint::SlotFileSynced)?;
        attempt.at(PublicationPhase::PointerReplace);
        metadata_io::rename(&slot_temp, &slot_dest, self.governor, context)?;
        slot_file.bytes.replaced(ControlFile::slot(slot)?);
        hook(FaultPoint::SlotReplaced)?;
        attempt.at(PublicationPhase::DirectorySync);
        // This barrier covers the renamed slot AND every verified private
        // data name in this directory, before the selected head can change.
        let namespace = namespace.synchronize(&self.directory, self.governor, context)?;
        hook(FaultPoint::SlotDirectorySynced)?;
        let head_file = match head_file {
            Some(file) => file,
            None => self.stage_control_head(
                &head_temp,
                &head_bytes,
                head_progress.ok_or_else(corrupt)?,
                context,
                &mut attempt,
            )?,
        };
        attempt.at(PublicationPhase::FileSync);
        sync_file(&head_file, self.governor, context)?;
        hook(FaultPoint::HeadFileSynced)?;
        attempt.at(PublicationPhase::PointerReplace);
        namespace.replace_head(&head_temp, &head_dest, self.governor, context)?;
        head_file.bytes.replaced(ControlFile::Head);
        hook(FaultPoint::HeadReplaced)?;
        attempt.at(PublicationPhase::DirectorySync);
        metadata_io::sync_directory(&self.directory, self.governor, context)?;
        hook(FaultPoint::HeadDirectorySynced)?;
        attempt.at(PublicationPhase::MemoryInstall);
        let active_bytes = next.physical.iter().try_fold(
            head_file
                .bytes
                .length()
                .checked_add(new_head.file_bytes)
                .ok_or_else(limit)?,
            |total, file| total.checked_add(file.physical_bytes).ok_or_else(limit),
        )?;
        self.physical_metrics.publish_active(active_bytes);
        self.control = Some(control.complete(
            &new_head,
            resident_control::ControlFile::new(
                head_file.into_file(),
                head_bytes.len() as u64,
                head_digest,
            ),
            resident_control::ControlFile::new(
                slot_file.into_file(),
                new_head.file_bytes,
                new_head.file_digest,
            ),
            None, // New Control always uses the independently trusted active key.
        ));
        self.head = Some(new_head);
        self.current_view = Some(next_view);
        let pending = self.retired.install(retirement)?;
        self.physical_metrics.publish_retired_pending(pending);
        attempt.complete();
        drop((
            slot_bytes, head_bytes, slot_temp, head_temp, slot_dest, head_dest,
        ));
        let work = reusable_seal.map(|(seal, payload_capacity)| ControlWork {
            payload: payload_memory,
            paths: metadata_memory,
            seal,
            payload_capacity,
        });
        Ok((
            VerifiedPublication {
                generation: next.generation,
                durable_head: next.logical.durable_delta_watermark.0,
                slot,
            },
            work,
        ))
    }

    fn stage_control_head(
        &self,
        path: &Path,
        bytes: &[u8],
        progress: FileBytes,
        context: IoContext,
        attempt: &mut IoAttempt<'_>,
    ) -> Result<ControlWriter> {
        attempt.at(PublicationPhase::FileCreate);
        let mut file = ControlWriter::new(create_new(path, self.governor, context)?, progress);
        attempt.at(PublicationPhase::DataWrite);
        GovernedWriter::new(&mut file, self.governor.clone(), context)
            .write_all(bytes)
            .map_err(head::io_error)?;
        Ok(file)
    }
}
