//! One-use Control sealers prepared outside the runtime publication section.

use std::fmt;

use cognivium_common::{Result, StableError};
use cognivium_envelope_crypto::{ObjectIdentity, ObjectKind, Sealer, new_sealer_for};
use cognivium_resource_governor::{DeviceCapacityPermit, IoContext, filesystem_available_bytes};

use super::resident_control::PendingControlVersion;
use super::{
    EncryptedManifestFiles, FILE_METADATA_ALLOWANCE, SLOT_NAMES, same_sequence_refresh,
    unresolved_digest,
};
use crate::{
    encrypted_manifest::EncryptedManifest,
    encrypted_manifest_head,
    encrypted_root_policy::key_error,
    model::{corrupt, limit},
    namespace,
};

/// Fresh manifest-slot and fixed-head sealers for one exact parent generation.
/// The key and object facts are intentionally absent from Debug.
pub(crate) struct PreparedManifestPublication {
    pub(super) capacity: Option<DeviceCapacityPermit>,
    generation: u64,
    slot: u8,
    object_id: [u8; 16],
    sealer: Sealer,
    head_sealer: Sealer,
    control: PendingControlVersion,
}

impl fmt::Debug for PreparedManifestPublication {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedManifestPublication")
            .finish_non_exhaustive()
    }
}

impl PreparedManifestPublication {
    pub(super) fn shares_account(&self, memory: &crate::WalRecoveryMemory) -> bool {
        self.control.shares_account(memory)
    }
    pub(super) fn into_parts(self) -> ([u8; 16], Sealer, Sealer, PendingControlVersion) {
        (self.object_id, self.sealer, self.head_sealer, self.control)
    }
}

impl EncryptedManifestFiles<'_> {
    pub(super) fn validate_publication_transition(
        &self,
        manifest: &EncryptedManifest,
    ) -> Result<()> {
        if !self.fence.is_healthy() {
            return Err(StableError::new(
                "RECOVERY_REQUIRED",
                "encrypted WAL publication needs recovery",
            ));
        }
        let expected_generation = self
            .head
            .as_ref()
            .map_or(1, |head| head.generation.checked_add(1).unwrap_or(0));
        if manifest.generation != expected_generation
            || self
                .head
                .as_ref()
                .is_some_and(|head| manifest.durable_head < head.durable_head)
        {
            return Err(corrupt(
                "encrypted WAL manifest generation or head regressed",
            ));
        }
        if let Some(expected) = self.published_unresolved_digest
            && (manifest.unresolved_commits.len() < self.published_unresolved_count
                || unresolved_digest(
                    &manifest.unresolved_commits[..self.published_unresolved_count],
                ) != expected)
        {
            return Err(corrupt(
                "encrypted WAL unresolved commit evidence was removed",
            ));
        }
        let anchor_published = match (&self.published_anchor, &manifest.retention_anchor) {
            (None, None) => false,
            (Some(previous), Some(next)) if previous == next => false,
            (None, Some(_)) => true,
            (Some(previous), Some(next))
                if next.commit_seq > previous.commit_seq
                    || same_sequence_refresh(previous, next) =>
            {
                true
            }
            _ => {
                return Err(corrupt(
                    "encrypted WAL retention anchor regressed or changed",
                ));
            }
        };
        let epoch_advanced = manifest
            .retention_generation
            .is_some_and(|epoch| epoch > self.published_anchor_generation.unwrap_or(0));
        if (anchor_published && !epoch_advanced)
            || (!anchor_published
                && manifest.retention_generation != self.published_anchor_generation)
        {
            return Err(corrupt("encrypted WAL retention publication epoch changed"));
        }
        if anchor_published
            && (self.head.is_none()
                || manifest
                    .retention_anchor
                    .as_ref()
                    .is_none_or(|anchor| anchor.commit_seq > manifest.durable_head)
                || manifest.unresolved_commits.len() != self.published_unresolved_count
                || self
                    .published_settlement
                    .as_ref()
                    .map_or(0, |proof| proof.covered_range_count)
                    < self.published_unresolved_count as u64)
        {
            return Err(corrupt(
                "encrypted WAL retention lacks complete settled head coverage",
            ));
        }
        let settlement_transition_valid = match (&self.published_settlement, &manifest.settlement) {
            (None, None) => true,
            (None, Some(next)) => next.predecessor.is_none(),
            (Some(previous), Some(next)) if previous == next => true,
            (Some(previous), Some(next)) => {
                next.covered_range_count > previous.covered_range_count
                    && next.covered_head > previous.covered_head
                    && next.predecessor.as_ref() == Some(&previous.identity_digest())
            }
            (Some(_), None) => false,
        };
        if !settlement_transition_valid {
            return Err(corrupt(
                "encrypted WAL settlement proof regressed or changed",
            ));
        }
        Ok(())
    }

    /// Legacy publisher preparation when the exact target model is already built.
    pub(crate) fn prepare_publication(
        &self,
        manifest: &EncryptedManifest,
    ) -> Result<PreparedManifestPublication> {
        self.prepare_publication_with_capacity(manifest, None)
    }

    pub(super) fn prepare_publication_with_capacity(
        &self,
        manifest: &EncryptedManifest,
        held: Option<DeviceCapacityPermit>,
    ) -> Result<PreparedManifestPublication> {
        manifest.validate(self.config, self.database_id, self.security_domain)?;
        let expected_generation = self.expected_next_generation()?;
        if manifest.generation != expected_generation {
            return Err(corrupt(
                "encrypted WAL prepared manifest generation differs",
            ));
        }
        self.prepare_publication_inner(expected_generation, manifest, None, 0, held)
    }

    /// Prepared-key path: bind keys to the authenticated parent and account
    /// for the two segment files that publication will create first.
    pub(crate) fn prepare_next_publication(
        &self,
        parent: &EncryptedManifest,
        replacement_object_id: [u8; 16],
    ) -> Result<PreparedManifestPublication> {
        parent.validate(self.config, self.database_id, self.security_domain)?;
        let generation = self.expected_next_generation()?;
        if parent.generation.checked_add(1) != Some(generation)
            || replacement_object_id == [0; 16]
            || self
                .head
                .as_ref()
                .is_some_and(|head| head.object_id == replacement_object_id)
            || parent.current.object_id == replacement_object_id
            || parent
                .sealed
                .iter()
                .any(|sealed| sealed.identity.object_id == replacement_object_id)
        {
            return Err(corrupt("encrypted WAL prepared manifest parent differs"));
        }
        self.prepare_publication_inner(generation, parent, Some(replacement_object_id), 2, None)
    }

    fn prepare_publication_inner(
        &self,
        generation: u64,
        protected: &EncryptedManifest,
        replacement_object_id: Option<[u8; 16]>,
        pending_entries: usize,
        held: Option<DeviceCapacityPermit>,
    ) -> Result<PreparedManifestPublication> {
        let slot = self.head.as_ref().map_or(0, |head| 1 - head.slot);
        let control = PendingControlVersion::new(self.memory)?;
        let keep = held.is_some();
        let capacity =
            keep.then_some(self.reserve_publication_capacity(slot, pending_entries, held)?);
        let mut object_id = [0_u8; 16];
        getrandom::fill(&mut object_id).map_err(|_| {
            StableError::new(
                "WAL_ENCRYPTION_ERROR",
                "encrypted WAL object identity unavailable",
            )
        })?;
        if object_id == [0; 16]
            || replacement_object_id == Some(object_id)
            || self
                .head
                .as_ref()
                .is_some_and(|head| object_id == head.object_id)
            || object_id == protected.current.object_id
            || protected
                .sealed
                .iter()
                .any(|sealed| object_id == sealed.identity.object_id)
        {
            return Err(corrupt("encrypted WAL object identity collision"));
        }
        let identity = ObjectIdentity {
            database_id: self.database_id,
            security_domain: self.security_domain,
            object_id,
            generation,
            kind: ObjectKind::Control,
        };
        let io = self.io(IoContext::commit_recovery());
        io.check()?;
        let sealer = new_sealer_for(self.provider, self.key_id, identity).map_err(key_error)?;
        io.check()?;
        let head_sealer = new_sealer_for(
            self.provider,
            self.key_id,
            encrypted_manifest_head::head_identity(self.database_id, self.security_domain)?,
        )
        .map_err(key_error)?;
        io.check()?;
        Ok(PreparedManifestPublication {
            capacity,
            generation,
            slot,
            object_id,
            sealer,
            head_sealer,
            control,
        })
    }

    pub(crate) fn validate_prepared_publication(
        &self,
        prepared: &PreparedManifestPublication,
        manifest: &EncryptedManifest,
    ) -> Result<bool> {
        let expected_generation = self.expected_next_generation()?;
        let expected_slot = self.head.as_ref().map_or(0, |head| 1 - head.slot);
        let identity = ObjectIdentity {
            database_id: self.database_id,
            security_domain: self.security_domain,
            object_id: prepared.object_id,
            generation: expected_generation,
            kind: ObjectKind::Control,
        };
        let head_identity =
            encrypted_manifest_head::head_identity(self.database_id, self.security_domain)?;
        Ok(prepared.generation == expected_generation
            && prepared.control.shares_account(self.memory)
            && manifest.generation == expected_generation
            && prepared.slot == expected_slot
            && prepared.object_id != [0; 16]
            && self
                .head
                .as_ref()
                .is_none_or(|head| head.object_id != prepared.object_id)
            && manifest.current.object_id != prepared.object_id
            && !manifest
                .sealed
                .iter()
                .any(|sealed| sealed.identity.object_id == prepared.object_id)
            && prepared.sealer.next_frame_index() == 0
            && prepared.head_sealer.next_frame_index() == 0
            && prepared.sealer.header().identity() == identity
            && prepared.head_sealer.header().identity() == head_identity
            && prepared.sealer.header().key_id() == self.key_id
            && prepared.head_sealer.header().key_id() == self.key_id)
    }

    pub(crate) fn admit_prepared_next_publication(
        &self,
        prepared: &mut PreparedManifestPublication,
        parent: &EncryptedManifest,
        replacement_object_id: [u8; 16],
    ) -> Result<bool> {
        let expected_generation = self.expected_next_generation()?;
        let expected_slot = self.head.as_ref().map_or(0, |head| 1 - head.slot);
        let identity = ObjectIdentity {
            database_id: self.database_id,
            security_domain: self.security_domain,
            object_id: prepared.object_id,
            generation: expected_generation,
            kind: ObjectKind::Control,
        };
        let head_identity =
            encrypted_manifest_head::head_identity(self.database_id, self.security_domain)?;
        let valid = parent.generation.checked_add(1) == Some(expected_generation)
            && prepared.generation == expected_generation
            && prepared.slot == expected_slot
            && prepared.object_id != [0; 16]
            && replacement_object_id != [0; 16]
            && prepared.object_id != replacement_object_id
            && self.head.as_ref().is_none_or(|head| {
                head.object_id != prepared.object_id && head.object_id != replacement_object_id
            })
            && parent.current.object_id != prepared.object_id
            && parent.current.object_id != replacement_object_id
            && !parent.sealed.iter().any(|sealed| {
                sealed.identity.object_id == prepared.object_id
                    || sealed.identity.object_id == replacement_object_id
            })
            && prepared.sealer.next_frame_index() == 0
            && prepared.head_sealer.next_frame_index() == 0
            && prepared.sealer.header().identity() == identity
            && prepared.head_sealer.header().identity() == head_identity
            && prepared.sealer.header().key_id() == self.key_id
            && prepared.head_sealer.header().key_id() == self.key_id;
        if valid {
            prepared.capacity = Some(self.reserve_publication_capacity(
                expected_slot,
                2,
                prepared.capacity.take(),
            )?);
        }
        Ok(valid)
    }

    fn expected_next_generation(&self) -> Result<u64> {
        self.head.as_ref().map_or(Ok(1), |head| {
            head.generation
                .checked_add(1)
                .ok_or_else(|| limit("encrypted WAL manifest generation exhausted"))
        })
    }

    pub(crate) fn reserve_replacement_control(&self) -> Result<DeviceCapacityPermit> {
        let slot = self.head.as_ref().map_or(0, |head| 1 - head.slot);
        self.reserve_publication_capacity(slot, 2, None)
    }

    pub(super) fn reserve_publication_capacity(
        &self,
        slot: u8,
        pending_entries: usize,
        held: Option<DeviceCapacityPermit>,
    ) -> Result<DeviceCapacityPermit> {
        let context = IoContext::commit_recovery();
        let io = self.io(context);
        let entries = namespace::count_regular_entries_io(
            &self.directory,
            self.config.max_directory_entries,
            io,
            &self.namespace,
        )?;
        let new_slot = !namespace::path_exists_io(
            &self.directory.join(SLOT_NAMES[slot as usize]),
            io,
            &self.namespace,
        )?;
        let additional_entries = if new_slot { 2 } else { 1 };
        if entries
            .checked_add(pending_entries)
            .and_then(|count| count.checked_add(additional_entries))
            .is_none_or(|total| total > self.config.max_directory_entries)
        {
            return Err(limit("encrypted WAL directory lacks publication entries"));
        }
        if let Some(permit) = held {
            return Ok(permit);
        }
        let capacity_bytes = (self.config.max_manifest_bytes as u64)
            .checked_add(encrypted_manifest_head::MAX_FILE_BYTES as u64)
            .and_then(|bytes| bytes.checked_add(FILE_METADATA_ALLOWANCE))
            .ok_or_else(|| limit("encrypted WAL publication capacity overflow"))?;
        let available = io.metadata_result(|| filesystem_available_bytes(&self.directory))?;
        self.governor.reserve_capacity(
            available,
            capacity_bytes,
            self.config.capacity_emergency_reserve_bytes,
        )
    }
}
