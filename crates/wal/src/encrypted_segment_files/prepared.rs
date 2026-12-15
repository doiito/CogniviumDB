//! One-use key material prepared before the runtime publication critical section.

use std::{fmt, io::Write};

use cognivium_common::{Result, StableError};
use cognivium_envelope_crypto::{
    MAX_HEADER_BYTES, ObjectIdentity, ObjectKind, Sealer, new_sealer_for,
};
use cognivium_resource_governor::{DeviceCapacityPermit, IoContext, filesystem_available_bytes};

use super::{CurrentSegmentWriter, EncryptedSegmentFiles, SegmentSeed};
use crate::{
    encrypted_manifest::{Digest32, SegmentIdentity},
    encrypted_root_policy::key_error,
    encrypted_segment::{self, SEALED_PRELUDE_BYTES},
    encrypted_witness::{self, WitnessRecord},
    faults::{FaultPoint, Hooks},
    files,
    model::{corrupt, io_error, limit},
    namespace,
    publication_error::{PublicationStage as Stage, at},
};

const METADATA_ALLOWANCE_BYTES: u64 = 64 * 1024;

/// Fresh segment and witness sealers bound to one exact replacement seed.
/// This authority is deliberately single-use and its Debug output is redacted.
pub(crate) struct PreparedCurrentSegment {
    capacity: Option<DeviceCapacityPermit>,
    seed: SegmentSeed,
    object_id: [u8; 16],
    sealer: Sealer,
    witness_sealer: Sealer,
}

impl fmt::Debug for PreparedCurrentSegment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedCurrentSegment")
            .finish_non_exhaustive()
    }
}

impl PreparedCurrentSegment {
    pub(crate) const fn seed(&self) -> SegmentSeed {
        self.seed
    }

    pub(crate) const fn object_id(&self) -> [u8; 16] {
        self.object_id
    }
}

impl EncryptedSegmentFiles<'_> {
    pub(crate) fn prepare_current(&self, seed: SegmentSeed) -> Result<PreparedCurrentSegment> {
        seed.validate()?;
        let context = IoContext::commit_recovery();
        let inventory = namespace::encrypted_inventory_io(
            &self.directory,
            self.config.max_directory_entries,
            self.io(context),
            &self.namespace,
        )?;
        if seed.id <= inventory.maximum_segment_id {
            return Err(corrupt(
                "encrypted WAL segment ID would reuse a visible file",
            ));
        }
        self.prepare_current_after_inventory(seed, inventory.entries, None)
    }

    /// Select the next numeric ID from a bounded inventory before contacting KMS.
    pub(crate) fn prepare_next_current(
        &self,
        generation: u64,
        first_commit_seq: u64,
    ) -> Result<PreparedCurrentSegment> {
        self.prepare_next_current_with_capacity(generation, first_commit_seq, None)
    }

    pub(super) fn prepare_next_current_with_capacity(
        &self,
        generation: u64,
        first_commit_seq: u64,
        held: Option<DeviceCapacityPermit>,
    ) -> Result<PreparedCurrentSegment> {
        let context = IoContext::commit_recovery();
        let inventory = namespace::encrypted_inventory_io(
            &self.directory,
            self.config.max_directory_entries,
            self.io(context),
            &self.namespace,
        )?;
        let id = inventory
            .maximum_segment_id
            .checked_add(1)
            .ok_or_else(|| limit("encrypted WAL segment ID exhausted"))?;
        let seed = SegmentSeed {
            id,
            generation,
            first_commit_seq,
        };
        seed.validate()?;
        self.prepare_current_after_inventory(seed, inventory.entries, held)
    }

    fn prepare_current_after_inventory(
        &self,
        seed: SegmentSeed,
        entries: usize,
        held: Option<DeviceCapacityPermit>,
    ) -> Result<PreparedCurrentSegment> {
        // Standalone preparation releases its provisional check before KMS.
        // A direct rotation already owns capacity for the operation.
        let keep = held.is_some();
        let capacity = keep.then_some(self.reserve_current_capacity(entries, held)?);
        let mut object_id = [0_u8; 16];
        getrandom::fill(&mut object_id).map_err(|_| {
            StableError::new(
                "WAL_ENCRYPTION_ERROR",
                "encrypted WAL object identity unavailable",
            )
        })?;
        if object_id == [0; 16] {
            return Err(corrupt("encrypted WAL object identity is zero"));
        }
        let identity = ObjectIdentity {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            object_id,
            generation: seed.generation,
            kind: ObjectKind::Wal,
        };
        let io = self.io(IoContext::commit_recovery());
        io.check()?;
        let sealer =
            new_sealer_for(self.provider, self.root.key_id, identity).map_err(key_error)?;
        io.check()?;
        let witness_identity = encrypted_witness::witness_identity(
            self.root.database_id,
            self.root.security_domain,
            object_id,
            seed.generation,
        )?;
        let witness_sealer =
            new_sealer_for(self.provider, self.root.key_id, witness_identity).map_err(key_error)?;
        io.check()?;
        Ok(PreparedCurrentSegment {
            capacity,
            seed,
            object_id,
            sealer,
            witness_sealer,
        })
    }

    /// Retain the segment and witness allowance before transferring the live writer.
    /// Recheck the namespace again at creation without charging the same owner twice.
    pub(crate) fn admit_prepared_current(
        &self,
        prepared: &mut PreparedCurrentSegment,
    ) -> Result<bool> {
        prepared.seed.validate()?;
        let context = IoContext::commit_recovery();
        let inventory = namespace::encrypted_inventory_io(
            &self.directory,
            self.config.max_directory_entries,
            self.io(context),
            &self.namespace,
        )?;
        prepared.capacity =
            Some(self.reserve_current_capacity(inventory.entries, prepared.capacity.take())?);
        let expected_segment = ObjectIdentity {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            object_id: prepared.object_id,
            generation: prepared.seed.generation,
            kind: ObjectKind::Wal,
        };
        let expected_witness = encrypted_witness::witness_identity(
            self.root.database_id,
            self.root.security_domain,
            prepared.object_id,
            prepared.seed.generation,
        )?;
        Ok(prepared.seed.id > inventory.maximum_segment_id
            && prepared.object_id != [0; 16]
            && prepared.sealer.next_frame_index() == 0
            && prepared.witness_sealer.next_frame_index() == 0
            && prepared.sealer.header().identity() == expected_segment
            && prepared.witness_sealer.header().identity() == expected_witness
            && prepared.sealer.header().key_id() == self.root.key_id
            && prepared.witness_sealer.header().key_id() == self.root.key_id)
    }

    fn reserve_current_capacity(
        &self,
        entries: usize,
        held: Option<DeviceCapacityPermit>,
    ) -> Result<DeviceCapacityPermit> {
        if entries
            .checked_add(2)
            .is_none_or(|count| count > self.config.max_directory_entries)
        {
            return Err(limit("encrypted WAL directory lacks segment entries"));
        }
        if let Some(permit) = held {
            return Ok(permit);
        }
        self.reserve_current_bytes()
    }

    pub(super) fn reserve_current_bytes(&self) -> Result<DeviceCapacityPermit> {
        let context = IoContext::commit_recovery();
        let available = self
            .io(context)
            .metadata_result(|| filesystem_available_bytes(&self.directory))?;
        let required =
            (MAX_HEADER_BYTES * 2 + SEALED_PRELUDE_BYTES + encrypted_witness::FRAME_BYTES) as u64
                + METADATA_ALLOWANCE_BYTES;
        self.governor.reserve_capacity(
            available,
            required,
            self.config.capacity_emergency_reserve_bytes,
        )
    }

    pub(crate) fn create_current_with_prepared(
        &self,
        mut prepared: PreparedCurrentSegment,
        hooks: &Hooks,
    ) -> Result<CurrentSegmentWriter> {
        if !self
            .admit_prepared_current(&mut prepared)
            .map_err(at(Stage::ReplacementAdmission))?
        {
            return Err(corrupt("encrypted WAL prepared current changed"));
        }
        let PreparedCurrentSegment {
            capacity: _capacity,
            seed,
            object_id,
            sealer,
            witness_sealer,
        } = prepared;
        let header = sealer.header().encoded().to_vec();
        let (sealer, prelude) = encrypted_segment::seal_prelude(sealer, seed.prelude())?;
        let witness_header = witness_sealer.header().encoded().to_vec();
        let bytes = header
            .len()
            .checked_add(prelude.len())
            .ok_or_else(|| limit("encrypted WAL segment prefix length overflow"))?;
        if bytes as u64 >= self.config.segment_bytes {
            return Err(limit(
                "encrypted WAL segment prefix exhausts segment target",
            ));
        }
        let witness_bytes = witness_header
            .len()
            .checked_add(encrypted_witness::FRAME_BYTES)
            .ok_or_else(|| limit("encrypted WAL witness prefix length overflow"))?;
        if witness_bytes as u64 >= self.config.segment_bytes {
            return Err(limit(
                "encrypted WAL witness prefix exhausts segment target",
            ));
        }
        let mut file_hash = blake3::Hasher::new();
        file_hash.update(&header);
        file_hash.update(&prelude);
        let witness = WitnessRecord {
            segment_id: seed.id,
            generation: seed.generation,
            segment_object_id: object_id,
            first_commit_seq: seed.first_commit_seq,
            commit_seq: seed.first_commit_seq - 1,
            file_bytes: bytes as u64,
            frame_count: 1,
            file_digest: *file_hash.finalize().as_bytes(),
        };
        let (witness_sealer, witness_frame) =
            encrypted_witness::seal_initial(witness_sealer, witness)?;
        let segment_identity = SegmentIdentity {
            id: seed.id,
            generation: seed.generation,
            object_id,
            key_id: self.root.key_id.to_owned(),
            first_commit_seq: seed.first_commit_seq,
            header_digest: Digest32::blake3(*blake3::hash(&header).as_bytes()),
            witness_header_digest: Digest32::blake3(*blake3::hash(&witness_header).as_bytes()),
        };
        let context = IoContext::commit_recovery();
        let io = self.io(context);
        let path = files::encrypted_segment_path(&self.directory, seed.id);
        let mut file = namespace::create_new_file_io(&path, true, true, io, &self.namespace)
            .map_err(at(Stage::SegmentCreate))?;
        hooks
            .hit(FaultPoint::V4SegmentCreated)
            .map_err(at(Stage::SegmentCreate))?;
        let mut writer = io.writer(&mut file);
        writer
            .write_all(&header)
            .map_err(io_error)
            .map_err(at(Stage::SegmentWrite))?;
        writer
            .write_all(&prelude)
            .map_err(io_error)
            .map_err(at(Stage::SegmentWrite))?;
        drop(writer);
        io.metadata(|| file.sync_all())
            .map_err(at(Stage::SegmentSync))?;
        hooks
            .hit(FaultPoint::V4SegmentFileSynced)
            .map_err(at(Stage::SegmentSync))?;
        namespace::sync_directory_io(&self.directory, io, &self.namespace)
            .map_err(at(Stage::SegmentDirectorySync))?;
        hooks
            .hit(FaultPoint::V4SegmentDirectorySynced)
            .map_err(at(Stage::SegmentDirectorySync))?;
        let witness_path = files::encrypted_witness_path(&self.directory, seed.id);
        let mut witness_file =
            namespace::create_new_file_io(&witness_path, true, true, io, &self.namespace)
                .map_err(at(Stage::WitnessCreate))?;
        hooks
            .hit(FaultPoint::V4WitnessCreated)
            .map_err(at(Stage::WitnessCreate))?;
        let mut witness_writer = io.writer(&mut witness_file);
        witness_writer
            .write_all(&witness_header)
            .map_err(io_error)
            .map_err(at(Stage::WitnessWrite))?;
        witness_writer
            .write_all(&witness_frame)
            .map_err(io_error)
            .map_err(at(Stage::WitnessWrite))?;
        drop(witness_writer);
        io.metadata(|| witness_file.sync_all())
            .map_err(at(Stage::WitnessSync))?;
        hooks
            .hit(FaultPoint::V4WitnessFileSynced)
            .map_err(at(Stage::WitnessSync))?;
        namespace::sync_directory_io(&self.directory, io, &self.namespace)
            .map_err(at(Stage::WitnessDirectorySync))?;
        hooks
            .hit(FaultPoint::V4WitnessDirectorySynced)
            .map_err(at(Stage::WitnessDirectorySync))?;
        Ok(CurrentSegmentWriter {
            directory: self.directory.clone(),
            file,
            witness_file,
            identity: segment_identity,
            sealer: Some(sealer),
            witness_sealer: Some(witness_sealer),
            witness,
            witness_bytes: witness_bytes as u64,
            file_hash,
            config: self.config.clone(),
            governor: self.governor.clone(),
            fence: cognivium_common::publication::RecoveryFence::default(),
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            next_commit_seq: seed.first_commit_seq,
            bytes: bytes as u64,
            frame_count: 1,
            prefix_synced: true,
            active: false,
            control: None,
        })
    }
}
