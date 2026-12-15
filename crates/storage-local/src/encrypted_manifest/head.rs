//! Authenticated bootstrap pointer for two Storage v7 manifest slots. The
//! caller must derive its identity from a checked deployment root before KMS.

use std::fmt;
use std::io::{ErrorKind, Read, Write};

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::{
    CryptoError, MAX_HEADER_BYTES, MAX_KEY_ID_BYTES, ObjectIdentity, ObjectKind, Opener,
    SEALED_FRAME_OVERHEAD_BYTES, Sealer,
};
use zeroize::Zeroizing;

use super::stream::ControlExpectation;

const ROLE: &[u8] = b"cogniviumdb-storage-manifest-head-v1";
const MAGIC: [u8; 8] = *b"CGVSHD07";
const VERSION: u16 = 7;
const FIXED_BYTES: usize = 160;
const MAX_PLAINTEXT_BYTES: usize = FIXED_BYTES + MAX_KEY_ID_BYTES;
const MIN_MANIFEST_FILE_BYTES: u64 = 80 + (32 + 24) + (1 + 24) + (64 + 24);
pub(crate) const MAX_FILE_BYTES: usize =
    MAX_HEADER_BYTES + MAX_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES;

/// Trusted deployment values, supplied before the head envelope is unwrapped.
pub(crate) struct HeadPolicy<'a> {
    pub database_id: [u8; 16],
    pub security_domain: [u8; 16],
    pub head_key_ids: &'a [&'a str],
    pub slot_key_ids: &'a [&'a str],
    pub max_manifest_file_bytes: usize,
    pub memory: &'a SharedMemoryBudget,
}

impl fmt::Debug for HeadPolicy<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HeadPolicy")
            .field("max_manifest_file_bytes", &self.max_manifest_file_bytes)
            .finish_non_exhaustive()
    }
}

pub(crate) fn head_identity(
    database_id: [u8; 16],
    security_domain: [u8; 16],
) -> Result<ObjectIdentity> {
    if database_id == [0; 16] {
        return Err(corrupt());
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(ROLE);
    hasher.update(&database_id);
    hasher.update(&security_domain);
    let mut object_id = [0; 16];
    object_id.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    object_id[0] |= 0x80;
    Ok(ObjectIdentity {
        database_id,
        security_domain,
        object_id,
        generation: 1,
        kind: ObjectKind::Control,
    })
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct ManifestHead {
    pub slot: u8,
    pub generation: u64,
    pub object_id: [u8; 16],
    pub key_id: String,
    pub file_bytes: u64,
    pub header_digest: [u8; 32],
    pub file_digest: [u8; 32],
    pub payload_digest: [u8; 32],
    pub durable_head: u64,
    pub data_frames: u32,
}

impl fmt::Debug for ManifestHead {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ManifestHead")
            .field("slot", &self.slot)
            .field("generation", &self.generation)
            .field("file_bytes", &self.file_bytes)
            .field("durable_head", &self.durable_head)
            .field("data_frames", &self.data_frames)
            .finish_non_exhaustive()
    }
}

impl ManifestHead {
    fn validate(&self, max_manifest_file_bytes: usize, allowed_key_ids: &[&str]) -> Result<()> {
        if self.slot > 1
            || self.generation == 0
            || self.object_id == [0; 16]
            || self.key_id.is_empty()
            || self.key_id.len() > MAX_KEY_ID_BYTES
            || !self.key_id.bytes().all(|byte| byte.is_ascii_graphic())
            || !allowed_key_ids.contains(&self.key_id.as_str())
            || self.file_bytes < MIN_MANIFEST_FILE_BYTES
            || self.file_bytes > max_manifest_file_bytes as u64
            || self.header_digest == [0; 32]
            || self.file_digest == [0; 32]
            || self.payload_digest == [0; 32]
            || self.data_frames == 0
        {
            return Err(corrupt());
        }
        Ok(())
    }

    fn encode(&self, max_manifest_file_bytes: usize, allowed_key_ids: &[&str]) -> Result<Vec<u8>> {
        self.validate(max_manifest_file_bytes, allowed_key_ids)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(FIXED_BYTES + self.key_id.len())
            .map_err(|_| allocation_failed())?;
        bytes.resize(FIXED_BYTES + self.key_id.len(), 0);
        bytes[..8].copy_from_slice(&MAGIC);
        bytes[8..10].copy_from_slice(&VERSION.to_le_bytes());
        bytes[10] = self.slot;
        bytes[16..24].copy_from_slice(&self.generation.to_le_bytes());
        bytes[24..40].copy_from_slice(&self.object_id);
        bytes[40..48].copy_from_slice(&self.file_bytes.to_le_bytes());
        bytes[48..80].copy_from_slice(&self.header_digest);
        bytes[80..112].copy_from_slice(&self.file_digest);
        bytes[112..144].copy_from_slice(&self.payload_digest);
        bytes[144..152].copy_from_slice(&self.durable_head.to_le_bytes());
        bytes[152..156].copy_from_slice(&self.data_frames.to_le_bytes());
        bytes[156..158].copy_from_slice(&(self.key_id.len() as u16).to_le_bytes());
        bytes[FIXED_BYTES..].copy_from_slice(self.key_id.as_bytes());
        Ok(bytes)
    }

    fn decode(
        bytes: &[u8],
        max_manifest_file_bytes: usize,
        allowed_key_ids: &[&str],
    ) -> Result<Self> {
        if bytes.len() < FIXED_BYTES
            || bytes.len() > MAX_PLAINTEXT_BYTES
            || bytes[..8] != MAGIC
            || bytes[8..10] != VERSION.to_le_bytes()
            || bytes[11..16] != [0; 5]
            || bytes[158..160] != [0; 2]
        {
            return Err(corrupt());
        }
        let key_len = usize::from(u16::from_le_bytes([bytes[156], bytes[157]]));
        if key_len == 0 || key_len > MAX_KEY_ID_BYTES || bytes.len() != FIXED_BYTES + key_len {
            return Err(corrupt());
        }
        let mut object_id = [0; 16];
        object_id.copy_from_slice(&bytes[24..40]);
        let mut header_digest = [0; 32];
        header_digest.copy_from_slice(&bytes[48..80]);
        let mut file_digest = [0; 32];
        file_digest.copy_from_slice(&bytes[80..112]);
        let mut payload_digest = [0; 32];
        payload_digest.copy_from_slice(&bytes[112..144]);
        let head = Self {
            slot: bytes[10],
            generation: u64::from_le_bytes(bytes[16..24].try_into().expect("fixed slice")),
            object_id,
            key_id: std::str::from_utf8(&bytes[FIXED_BYTES..])
                .map_err(|_| corrupt())?
                .to_owned(),
            file_bytes: u64::from_le_bytes(bytes[40..48].try_into().expect("fixed slice")),
            header_digest,
            file_digest,
            payload_digest,
            durable_head: u64::from_le_bytes(bytes[144..152].try_into().expect("fixed slice")),
            data_frames: u32::from_le_bytes(bytes[152..156].try_into().expect("fixed slice")),
        };
        head.validate(max_manifest_file_bytes, allowed_key_ids)?;
        Ok(head)
    }

    pub(crate) fn control_expectation<'a>(
        &'a self,
        policy: &HeadPolicy<'_>,
    ) -> Result<ControlExpectation<'a>> {
        self.validate(policy.max_manifest_file_bytes, policy.slot_key_ids)?;
        if policy.database_id == [0; 16] {
            return Err(corrupt());
        }
        Ok(ControlExpectation {
            identity: ObjectIdentity {
                database_id: policy.database_id,
                security_domain: policy.security_domain,
                object_id: self.object_id,
                generation: self.generation,
                kind: ObjectKind::Control,
            },
            key_id: &self.key_id,
            file_bytes: self.file_bytes,
            file_digest: self.file_digest,
            header_digest: self.header_digest,
            payload_digest: self.payload_digest,
            data_frames: self.data_frames,
            max_payload_bytes: policy.max_manifest_file_bytes,
            max_file_bytes: policy.max_manifest_file_bytes,
        })
    }
}

/// The physical owner must reserve KMS/IO resources and mint a new DEK before
/// calling this codec. A partially written head is never reusable.
pub(super) fn sealed_file_bytes(sealer: &Sealer, head: &ManifestHead) -> Result<usize> {
    sealer
        .header()
        .encoded()
        .len()
        .checked_add(FIXED_BYTES)
        .and_then(|n| n.checked_add(head.key_id.len()))
        .and_then(|n| n.checked_add(SEALED_FRAME_OVERHEAD_BYTES))
        .filter(|n| *n <= MAX_FILE_BYTES)
        .ok_or_else(limit)
}

pub(crate) fn seal_head_to(
    sealer: Sealer,
    policy: &HeadPolicy<'_>,
    head: &ManifestHead,
    writer: &mut impl Write,
) -> Result<usize> {
    let _memory = reserve(policy.memory)?;
    seal_head_inner(sealer, policy, head, writer)
}

pub(super) fn seal_head_prepaid_to(
    sealer: Sealer,
    policy: &HeadPolicy<'_>,
    head: &ManifestHead,
    workspace: &super::stream::SealWorkspace,
    writer: &mut impl Write,
) -> Result<usize> {
    if !workspace.matches(policy.memory) {
        return Err(corrupt());
    }
    seal_head_inner(sealer, policy, head, writer)
}

fn seal_head_inner(
    mut sealer: Sealer,
    policy: &HeadPolicy<'_>,
    head: &ManifestHead,
    writer: &mut impl Write,
) -> Result<usize> {
    if sealer.header().identity() != head_identity(policy.database_id, policy.security_domain)?
        || !policy.head_key_ids.contains(&sealer.header().key_id())
        || sealer.next_frame_index() != 0
    {
        return Err(corrupt());
    }
    let plaintext =
        Zeroizing::new(head.encode(policy.max_manifest_file_bytes, policy.slot_key_ids)?);
    let header = sealer.header().encoded();
    let bytes = header
        .len()
        .checked_add(plaintext.len() + SEALED_FRAME_OVERHEAD_BYTES)
        .ok_or_else(limit)?;
    if bytes > MAX_FILE_BYTES {
        return Err(limit());
    }
    writer.write_all(header).map_err(io_error)?;
    let frame = sealer.seal_next(&plaintext).map_err(seal_error)?;
    writer.write_all(&frame).map_err(io_error)?;
    Ok(bytes)
}

/// The caller must construct `opener` from an independently checked head
/// identity and deployment-allowed head key before this function is called.
pub(crate) fn open_head_from(
    opener: &Opener,
    policy: &HeadPolicy<'_>,
    reader: &mut impl Read,
    observed_file_bytes: usize,
) -> Result<ManifestHead> {
    if opener.header().identity() != head_identity(policy.database_id, policy.security_domain)?
        || !policy.head_key_ids.contains(&opener.header().key_id())
    {
        return Err(corrupt());
    }
    let header = opener.header().encoded();
    if observed_file_bytes > MAX_FILE_BYTES
        || observed_file_bytes < header.len() + FIXED_BYTES + SEALED_FRAME_OVERHEAD_BYTES
    {
        return Err(corrupt());
    }
    let _memory = reserve(policy.memory)?;
    let mut file = [0_u8; MAX_FILE_BYTES];
    reader
        .read_exact(&mut file[..observed_file_bytes])
        .map_err(|error| {
            if error.kind() == ErrorKind::UnexpectedEof {
                corrupt()
            } else {
                io_error(error)
            }
        })?;
    let mut extra = [0_u8; 1];
    if reader.read(&mut extra).map_err(io_error)? != 0 || &file[..header.len()] != header {
        return Err(corrupt());
    }
    let plaintext = Zeroizing::new(
        opener
            .open_frame(0, &file[header.len()..observed_file_bytes])
            .map_err(open_error)?,
    );
    ManifestHead::decode(
        &plaintext,
        policy.max_manifest_file_bytes,
        policy.slot_key_ids,
    )
}

fn reserve(memory: &SharedMemoryBudget) -> Result<MemoryReservation> {
    memory.reserve(2 * MAX_FILE_BYTES).map_err(|_| StableError {
        code: "STORAGE_MANIFEST_MEMORY".into(),
        message: "encrypted Storage head memory budget exhausted".into(),
        retryable: true,
    })
}

fn seal_error(error: CryptoError) -> StableError {
    if error == CryptoError::AllocationFailed {
        allocation_failed()
    } else {
        StableError::new("STORAGE_ENCRYPTION_ERROR", "Storage head sealing failed")
    }
}

fn open_error(error: CryptoError) -> StableError {
    if error == CryptoError::AllocationFailed {
        allocation_failed()
    } else {
        corrupt()
    }
}

pub(super) fn io_error(error: std::io::Error) -> StableError {
    if let Some(stable) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        return stable.clone();
    }
    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) {
        StableError {
            code: "IO_ADMISSION_TIMEOUT".into(),
            message: "encrypted Storage head I/O not admitted".into(),
            retryable: true,
        }
    } else {
        StableError::new("IO_ERROR", "encrypted Storage head I/O failed")
    }
}

fn corrupt() -> StableError {
    StableError::new("STORAGE_CORRUPT", "encrypted Storage head is invalid")
}

fn limit() -> StableError {
    StableError::new("STORAGE_LIMIT", "encrypted Storage head exceeds limit")
}

fn allocation_failed() -> StableError {
    StableError::new(
        "MEMORY_ALLOCATION_FAILED",
        "encrypted Storage head allocation failed",
    )
}

#[cfg(test)]
mod tests;
