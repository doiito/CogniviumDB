//! Owned committed current prefixes; authentication never reopens a pathname.
use std::{fmt, io, sync::Arc};

use cognivium_common::{MemoryReservation, positioned_io::PositionedRead};

use super::*;
use crate::EncryptedWalResources;

/// Original committed current/witness inputs. Capture performs no physical
/// I/O or provider calls. Keep the original runtime, active key policy and
/// database root lock alive until dropped. A root lock alone is not a key pin.
pub struct EncryptedWalCurrentPrefix {
    identity: SegmentIdentity,
    data: PrefixFile,
    witness: PrefixFile,
    record: WitnessRecord,
    head: u64,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    config: WalConfig,
    governor: DeviceIoGovernor,
    memory: WalRecoveryMemory,
    provider: Arc<dyn KeyProvider>,
    _owner: MemoryReservation,
}

/// AEAD-verified exact committed prefixes and their physical BLAKE3 digests.
/// No opener, plaintext collection, repair or write authority is retained.
pub struct AuthenticatedEncryptedWalCurrentPrefix {
    source: EncryptedWalCurrentPrefix,
    witness_digest: [u8; 32],
}

impl fmt::Debug for EncryptedWalCurrentPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedWalCurrentPrefix")
            .field("head", &self.head)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for AuthenticatedEncryptedWalCurrentPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthenticatedEncryptedWalCurrentPrefix")
            .field("head", &self.source.head)
            .finish_non_exhaustive()
    }
}

impl CurrentSegmentWriter {
    pub(crate) fn capture_prefix(
        &self,
        resources: &EncryptedWalResources,
        head: u64,
    ) -> Result<EncryptedWalCurrentPrefix> {
        if !self.active
            || !self.fence.is_healthy()
            || self.identity.key_id != resources.root.key_id
            || self.database_id != resources.root.database_id
            || self.security_domain != resources.root.security_domain
            || head.checked_add(1) != Some(self.next_commit_seq)
            || self.witness.commit_seq != head
            || self.witness.file_bytes != self.bytes
            || self.witness.frame_count != self.frame_count
            || self.witness.file_digest != *self.file_hash.finalize().as_bytes()
        {
            return Err(corrupt("encrypted WAL current capture owner differs"));
        }
        // Preserve the same optional account and TLS deadline, including an
        // unobserved maintenance scope. Do not upgrade read-only observers.
        let governor = match resources.governor.capture_required_operation() {
            Ok(governor) => governor,
            Err(error) if error.code == "IO_OPERATION_REQUIRED" => {
                resources.governor.capture_write_operation()?
            }
            Err(error) => return Err(error),
        };
        // Only the key ID is heap-backed in the captured segment identity.
        let bytes = size_of::<AuthenticatedEncryptedWalCurrentPrefix>()
            .checked_add(size_of::<[usize; 8]>())
            .and_then(|n| n.checked_add(self.identity.key_id.capacity()))
            .ok_or_else(|| limit("encrypted WAL current capture memory overflow"))?;
        let owner = resources.memory.reserve_adapter_decode(bytes)?;
        let identity = self.identity.try_clone()?;
        // dup retains the original inode, even across later rename/unlink.
        // Both inputs use read_at, never the shared open-file-description cursor.
        let data = PrefixFile {
            file: self.file.try_clone().map_err(io_error)?,
            bytes: self.bytes,
        };
        let witness = PrefixFile {
            file: self.witness_file.try_clone().map_err(io_error)?,
            bytes: self.witness_bytes,
        };
        Ok(EncryptedWalCurrentPrefix {
            identity,
            data,
            witness,
            record: self.witness,
            head,
            database_id: self.database_id,
            security_domain: self.security_domain,
            config: resources.config.clone(),
            governor,
            memory: resources.memory.clone(),
            provider: Arc::clone(&resources.provider),
            _owner: owner,
        })
    }
}

impl EncryptedWalCurrentPrefix {
    pub(crate) fn matches_control(
        &self,
        version: &crate::encrypted_manifest_files::ResidentControlVersion,
        resources: &EncryptedWalResources,
    ) -> bool {
        self.memory.shares_account(&resources.memory)
            && self.governor.shares_domain(&resources.governor)
            && Arc::ptr_eq(&self.provider, &resources.provider)
            && self.identity.key_id == resources.root.key_id
            && version.matches_current(self.database_id, self.security_domain, &self.identity)
    }
    pub(crate) fn matches_manifest(
        &self,
        manifest: &EncryptedManifest,
        memory: &WalRecoveryMemory,
    ) -> bool {
        self.identity == manifest.current
            && self.database_id == manifest.database_id
            && self.security_domain == manifest.security_domain
            && self.memory.shares_account(memory)
            && self.head >= manifest.durable_head
    }
    pub const fn head(&self) -> u64 {
        self.head
    }

    /// Authenticate the exact captured H without borrowing the live runtime.
    /// A visitor may precede a later error; stage all semantic side effects
    /// until this returns successfully, as with the ordinary WAL visitor.
    pub fn authenticate(
        self,
        mut visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<AuthenticatedEncryptedWalCurrentPrefix> {
        self.governor.operation_deadline(Deadline::unbounded())?;
        self.config.validate()?;
        self.memory
            .validate_limit(self.config.recovery_memory_hard_bytes)?;
        let root = TrustedEncryptedRoot {
            database_id: self.database_id,
            security_domain: self.security_domain,
            key_id: &self.identity.key_id,
            historical_key_ids: &[],
        };
        root.validate()?;
        // This decoder owns no namespace authority. Every read below comes
        // from the two original bounded inputs, not a namespace constructor.
        let decoder = EncryptedSegmentFiles {
            directory: PathBuf::new(),
            config: &self.config,
            governor: &self.governor,
            memory: &self.memory,
            provider: self.provider.as_ref(),
            root,
            namespace: WalNamespaceCounters::default(),
            deadline: None,
        };
        let witness = decoder.observe_witness_stream(
            &self.identity,
            WitnessTailMode::Strict,
            &mut PrefixCursor::new(&self.witness),
            self.witness.bytes,
        )?;
        if witness.chain.latest != self.record
            || witness.complete_bytes != self.witness.bytes
            || witness.repair_file.is_some()
        {
            return Err(corrupt("encrypted WAL captured witness differs"));
        }
        let recovered = decoder.scan_segment_stream(
            &self.identity,
            Some(witness.chain),
            &mut visitor,
            TailMode::Strict,
            &mut PrefixCursor::new(&self.data),
            self.data.bytes,
        )?;
        if recovered.next_commit_seq.checked_sub(1) != Some(self.head)
            || recovered.observed_bytes != self.data.bytes
            || recovered.physical_bytes != self.data.bytes
            || recovered.file_digest != self.record.file_digest
            || recovered.frame_count != self.record.frame_count
            || !recovered.frames.is_empty()
            || recovered.repair_file.is_some()
        {
            return Err(corrupt("encrypted WAL captured segment differs"));
        }
        self.governor.operation_deadline(Deadline::unbounded())?;
        Ok(AuthenticatedEncryptedWalCurrentPrefix {
            source: self,
            witness_digest: witness.digest,
        })
    }
}

impl AuthenticatedEncryptedWalCurrentPrefix {
    pub const fn head(&self) -> u64 {
        self.source.head
    }
    pub const fn segment_bytes(&self) -> u64 {
        self.source.data.bytes
    }
    pub const fn witness_bytes(&self) -> u64 {
        self.source.witness.bytes
    }
    pub const fn segment_digest(&self) -> [u8; 32] {
        self.source.record.file_digest
    }
    pub const fn witness_digest(&self) -> [u8; 32] {
        self.witness_digest
    }
    pub fn segment_source(&self) -> &impl PositionedRead {
        &self.source.data
    }
    pub fn witness_source(&self) -> &impl PositionedRead {
        &self.source.witness
    }
}

struct PrefixFile {
    file: File,
    bytes: u64,
}
impl fmt::Debug for PrefixFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedWalPrefixInput")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}
impl PositionedRead for PrefixFile {
    fn physical_len(&self) -> io::Result<u64> {
        PositionedRead::physical_len(&self.file)
    }

    fn read_at(&self, output: &mut [u8], offset: u64) -> io::Result<usize> {
        let limit = self.bytes.saturating_sub(offset).min(output.len() as u64) as usize;
        if limit == 0 {
            return Ok(0);
        }
        PositionedRead::read_at(&self.file, &mut output[..limit], offset)
    }
}

struct PrefixCursor<'a> {
    input: &'a PrefixFile,
    offset: u64,
}
impl<'a> PrefixCursor<'a> {
    const fn new(input: &'a PrefixFile) -> Self {
        Self { input, offset: 0 }
    }
}
impl Read for PrefixCursor<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let bytes = self.input.read_at(output, self.offset)?;
        self.offset += bytes as u64;
        Ok(bytes)
    }
}
