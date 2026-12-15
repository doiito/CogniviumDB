//! Original durable Control descriptors and their pre-admitted version owner.
use std::{fs::File, io, sync::Arc};

use cognivium_common::{MemoryReservation, positioned_io::PositionedRead};

use super::*;

pub(super) struct PendingControlVersion(Arc<ResidentControlVersion>);

pub(crate) struct ResidentControlVersion {
    memory: WalRecoveryMemory,
    data: Option<ControlVersionData>,
    _owner: MemoryReservation,
}

pub(super) struct ControlVersionData {
    pub(super) database_id: [u8; 16],
    pub(super) security_domain: [u8; 16],
    pub(super) key_digest: [u8; 32],
    pub(super) current_digest: [u8; 32],
    pub(super) generation: u64,
    pub(super) durable_head: u64,
    pub(super) slot: u8,
    pub(super) slot_object_id: [u8; 16],
    pub(super) slot_header_digest: [u8; 32],
    pub(super) model_digest: [u8; 32],
    pub(super) head: ControlFile,
    pub(super) manifest: ControlFile,
}

pub(crate) struct ControlFile {
    file: File,
    pub(crate) bytes: u64,
    pub(crate) digest: [u8; 32],
}

pub(crate) const fn resident_control_charge_bytes() -> usize {
    size_of::<ResidentControlVersion>() + 2 * size_of::<usize>() + size_of::<[usize; 8]>()
}

impl PendingControlVersion {
    pub(super) fn new(memory: &WalRecoveryMemory) -> Result<Self> {
        let owner = memory.reserve_adapter_decode(resident_control_charge_bytes())?;
        Ok(Self(Arc::new(ResidentControlVersion {
            memory: memory.clone(),
            data: None,
            _owner: owner,
        })))
    }

    pub(super) fn shares_account(&self, memory: &WalRecoveryMemory) -> bool {
        self.0.memory.shares_account(memory)
    }

    pub(super) fn complete(mut self, data: ControlVersionData) -> Arc<ResidentControlVersion> {
        // Pending is private, single-use and never cloned. Publication's final
        // memory install neither allocates nor waits for another owner.
        Arc::get_mut(&mut self.0)
            .expect("unshared pending Control version")
            .data = Some(data);
        self.0
    }
}

impl ControlFile {
    pub(super) const fn new(file: File, bytes: u64, digest: [u8; 32]) -> Self {
        Self {
            file,
            bytes,
            digest,
        }
    }
}

impl std::fmt::Debug for ControlFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedWalControlInput")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl PositionedRead for ControlFile {
    fn physical_len(&self) -> io::Result<u64> {
        PositionedRead::physical_len(&self.file)
    }

    fn read_at(&self, output: &mut [u8], offset: u64) -> io::Result<usize> {
        // Complete-file semantics: expose a real extra EOF byte. Control is
        // immutable after publish; unlike current, no later suffix is valid.
        PositionedRead::read_at(&self.file, output, offset)
    }
}

pub(crate) fn current_identity_digest(current: &SegmentIdentity) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(b"cognivium.wal.control-current.v1\0");
    for value in [
        current.id,
        current.generation,
        current.first_commit_seq,
        current.key_id.len() as u64,
    ] {
        h.update(&value.to_le_bytes());
    }
    h.update(&current.object_id);
    h.update(current.key_id.as_bytes());
    h.update(&current.header_digest.blake3_bytes());
    h.update(&current.witness_header_digest.blake3_bytes());
    *h.finalize().as_bytes()
}

impl ResidentControlVersion {
    fn data(&self) -> &ControlVersionData {
        self.data
            .as_ref()
            .expect("durable Control version installed")
    }

    pub(crate) fn matches_current(
        &self,
        database: [u8; 16],
        domain: [u8; 16],
        current: &SegmentIdentity,
    ) -> bool {
        let d = self.data();
        d.database_id == database
            && d.security_domain == domain
            && d.generation == current.generation
            && d.durable_head.checked_add(1) == Some(current.first_commit_seq)
            && d.current_digest == current_identity_digest(current)
    }

    pub(crate) fn matches_resources(&self, resources: &crate::EncryptedWalResources) -> bool {
        let d = self.data();
        d.database_id == resources.root.database_id
            && d.security_domain == resources.root.security_domain
            && d.key_digest == *blake3::hash(resources.root.key_id.as_bytes()).as_bytes()
            && self.memory.shares_account(&resources.memory)
    }

    pub(crate) fn generation(&self) -> u64 {
        self.data().generation
    }
    pub(crate) fn head(&self) -> &ControlFile {
        &self.data().head
    }
    pub(crate) fn manifest(&self) -> &ControlFile {
        &self.data().manifest
    }
    pub(crate) fn slot_name(&self) -> &'static str {
        SLOT_NAMES[self.data().slot as usize]
    }

    pub(crate) fn authenticate(
        &self,
        resources: &crate::EncryptedWalResources,
        root: TrustedManifestRoot<'_>,
    ) -> Result<super::VerifiedControlModel> {
        if !self.matches_resources(resources) {
            return Err(corrupt("encrypted WAL captured Control resources differ"));
        }
        let d = self.data();
        let reader = super::read_control::ControlReader {
            config: &resources.config,
            governor: &resources.governor,
            memory: &resources.memory,
            provider: resources.provider.as_ref(),
            root,
            deadline: None,
        };
        let (head, _) = reader.read_head_input(
            ControlCursor::new(&d.head),
            d.head.bytes,
            Some(d.head.digest),
        )?;
        if head.slot != d.slot
            || head.generation != d.generation
            || head.durable_head != d.durable_head
            || head.object_id != d.slot_object_id
            || head.key_id != resources.root.key_id
            || head.file_bytes != d.manifest.bytes
            || head.file_digest != d.manifest.digest
            || head.header_digest != d.slot_header_digest
        {
            return Err(corrupt("encrypted WAL captured Control head differs"));
        }
        let verified = reader.read_manifest_input(
            ControlCursor::new(&d.manifest),
            d.manifest.bytes,
            &head,
            Some(d.model_digest),
        )?;
        if current_identity_digest(&verified.manifest.current) != d.current_digest {
            return Err(corrupt("encrypted WAL captured Control current differs"));
        }
        Ok(verified)
    }
}

struct ControlCursor<'a> {
    input: &'a ControlFile,
    offset: u64,
}
impl<'a> ControlCursor<'a> {
    const fn new(input: &'a ControlFile) -> Self {
        Self { input, offset: 0 }
    }
}
impl Read for ControlCursor<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let n = self.input.read_at(output, self.offset)?;
        self.offset = self.offset.checked_add(n as u64).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "Control cursor offset overflow",
            )
        })?;
        Ok(n)
    }
}
impl Seek for ControlCursor<'_> {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let offset = match from {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::Current(delta) => self.offset.checked_add_signed(delta),
            SeekFrom::End(delta) => self.input.bytes.checked_add_signed(delta),
        }
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "Control cursor seek overflow")
        })?;
        self.offset = offset;
        Ok(offset)
    }
}
