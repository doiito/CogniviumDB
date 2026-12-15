//! Storage v7 authenticated Control transport. The caller owns trusted root
//! selection, KMS admission, governed I/O, and durable two-slot publication.

use std::fmt;
use std::io::{ErrorKind, Read, Write};

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::{
    CryptoError, MAX_FRAME_PLAINTEXT_BYTES, MAX_HEADER_BYTES, ObjectIdentity, ObjectKind, Opener,
    SEALED_FRAME_OVERHEAD_BYTES, Sealer,
};
use zeroize::Zeroizing;

const HEADER_MAGIC: [u8; 8] = *b"CGVSM007";
const TRAILER_MAGIC: [u8; 8] = *b"CGVST007";
const VERSION: u16 = 7;
const HEADER_BYTES: usize = 32;
const TRAILER_BYTES: usize = 64;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) struct SealedControlFile {
    pub file_bytes: u64,
    pub file_digest: [u8; 32],
    pub header_digest: [u8; 32],
    pub payload_digest: [u8; 32],
    pub data_frames: u32,
}

#[derive(Clone, Copy, Debug)]
struct Plan {
    payload_bytes: usize,
    data_frames: u32,
    encoded_bytes: usize,
}

impl Plan {
    fn new(
        payload_bytes: usize,
        envelope_header_bytes: usize,
        max_payload_bytes: usize,
        max_file_bytes: usize,
    ) -> Result<Self> {
        if payload_bytes == 0
            || payload_bytes > max_payload_bytes
            || envelope_header_bytes > MAX_HEADER_BYTES
        {
            return Err(limit());
        }
        let frames = payload_bytes.div_ceil(MAX_FRAME_PLAINTEXT_BYTES);
        let data_frames = u32::try_from(frames).map_err(|_| limit())?;
        if data_frames == u32::MAX {
            return Err(limit());
        }
        let encoded_bytes = envelope_header_bytes
            .checked_add(HEADER_BYTES + SEALED_FRAME_OVERHEAD_BYTES)
            .and_then(|bytes| bytes.checked_add(payload_bytes))
            .and_then(|bytes| {
                frames
                    .checked_mul(SEALED_FRAME_OVERHEAD_BYTES)
                    .and_then(|overhead| bytes.checked_add(overhead))
            })
            .and_then(|bytes| bytes.checked_add(TRAILER_BYTES + SEALED_FRAME_OVERHEAD_BYTES))
            .ok_or_else(limit)?;
        if encoded_bytes > max_file_bytes {
            return Err(limit());
        }
        Ok(Self {
            payload_bytes,
            data_frames,
            encoded_bytes,
        })
    }

    fn header(self) -> [u8; HEADER_BYTES] {
        let mut bytes = [0_u8; HEADER_BYTES];
        bytes[..8].copy_from_slice(&HEADER_MAGIC);
        bytes[8..10].copy_from_slice(&VERSION.to_le_bytes());
        bytes[16..24].copy_from_slice(&(self.payload_bytes as u64).to_le_bytes());
        bytes[24..28].copy_from_slice(&self.data_frames.to_le_bytes());
        bytes
    }

    fn trailer(self, digest: [u8; 32]) -> [u8; TRAILER_BYTES] {
        let mut bytes = [0_u8; TRAILER_BYTES];
        bytes[..8].copy_from_slice(&TRAILER_MAGIC);
        bytes[8..16].copy_from_slice(&(self.payload_bytes as u64).to_le_bytes());
        bytes[16..20].copy_from_slice(&self.data_frames.to_le_bytes());
        bytes[20..52].copy_from_slice(&digest);
        bytes
    }
}

pub(super) fn sealed_file_bytes(
    sealer: &Sealer,
    payload_bytes: usize,
    max_payload: usize,
    max_file: usize,
) -> Result<usize> {
    Ok(Plan::new(
        payload_bytes,
        sealer.header().encoded().len(),
        max_payload,
        max_file,
    )?
    .encoded_bytes)
}

/// Provider-independent upper bound, including the largest allowed envelope.
pub(super) fn maximum_sealed_file_bytes(payload_bytes: usize) -> Result<usize> {
    Ok(Plan::new(payload_bytes, MAX_HEADER_BYTES, usize::MAX, usize::MAX)?.encoded_bytes)
}

/// Seal one complete, nonempty payload with a fresh caller-provided sealer.
/// Any partial write consumes the sealer and must abandon this object.
pub(crate) fn seal_to(
    sealer: Sealer,
    expected_identity: ObjectIdentity,
    payload: &[u8],
    max_payload_bytes: usize,
    max_file_bytes: usize,
    memory: &SharedMemoryBudget,
    writer: &mut impl Write,
) -> Result<SealedControlFile> {
    let workspace = SealWorkspace::new(memory)?;
    seal_prepaid_to(
        sealer,
        expected_identity,
        payload,
        max_payload_bytes,
        max_file_bytes,
        &workspace,
        writer,
    )
}

/// One original-account charge can cover sequential Control and head sealing.
pub(super) struct SealWorkspace {
    account: SharedMemoryBudget,
    _memory: MemoryReservation,
}

impl SealWorkspace {
    pub(super) fn new(memory: &SharedMemoryBudget) -> Result<Self> {
        let bytes = (2 * MAX_FRAME_PLAINTEXT_BYTES + MAX_HEADER_BYTES + 256)
            .max(2 * super::head::MAX_FILE_BYTES);
        Ok(Self {
            account: memory.clone(),
            _memory: reserve(memory, bytes)?,
        })
    }

    pub(super) fn matches(&self, memory: &SharedMemoryBudget) -> bool {
        self.account.shares_account(memory)
    }
}

pub(super) fn seal_prepaid_to(
    mut sealer: Sealer,
    expected_identity: ObjectIdentity,
    payload: &[u8],
    max_payload_bytes: usize,
    max_file_bytes: usize,
    _workspace: &SealWorkspace,
    writer: &mut impl Write,
) -> Result<SealedControlFile> {
    if expected_identity.kind != ObjectKind::Control
        || sealer.header().identity() != expected_identity
        || sealer.next_frame_index() != 0
    {
        return Err(corrupt());
    }
    let header = sealer.header().encoded();
    let plan = Plan::new(
        payload.len(),
        header.len(),
        max_payload_bytes,
        max_file_bytes,
    )?;
    let mut file_hasher = blake3::Hasher::new();
    let header_digest = *blake3::hash(header).as_bytes();
    write_hashed(writer, &mut file_hasher, header)?;
    let first = sealer.seal_next(&plan.header()).map_err(seal_error)?;
    write_hashed(writer, &mut file_hasher, &first)?;
    let mut payload_hasher = blake3::Hasher::new();
    for chunk in payload.chunks(MAX_FRAME_PLAINTEXT_BYTES) {
        payload_hasher.update(chunk);
        let frame = sealer.seal_next(chunk).map_err(seal_error)?;
        write_hashed(writer, &mut file_hasher, &frame)?;
    }
    let payload_digest = *payload_hasher.finalize().as_bytes();
    let last = sealer
        .seal_next(&plan.trailer(payload_digest))
        .map_err(seal_error)?;
    write_hashed(writer, &mut file_hasher, &last)?;
    Ok(SealedControlFile {
        file_bytes: plan.encoded_bytes as u64,
        file_digest: *file_hasher.finalize().as_bytes(),
        header_digest,
        payload_digest,
        data_frames: plan.data_frames,
    })
}

pub(crate) struct VerifiedPayload {
    pub bytes: Zeroizing<Vec<u8>>,
    _memory: MemoryReservation,
}

/// Values supplied by an authenticated head and independent deployment root.
pub(crate) struct ControlExpectation<'a> {
    pub identity: ObjectIdentity,
    pub key_id: &'a str,
    pub file_bytes: u64,
    pub file_digest: [u8; 32],
    pub header_digest: [u8; 32],
    pub payload_digest: [u8; 32],
    pub data_frames: u32,
    pub max_payload_bytes: usize,
    pub max_file_bytes: usize,
}

impl fmt::Debug for ControlExpectation<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ControlExpectation")
            .field("file_bytes", &self.file_bytes)
            .field("max_payload_bytes", &self.max_payload_bytes)
            .field("max_file_bytes", &self.max_file_bytes)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for VerifiedPayload {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VerifiedPayload")
            .field("bytes", &self.bytes.len())
            .finish_non_exhaustive()
    }
}

/// Return no plaintext until every frame, authenticated trailer, whole-file
/// digest, and exact EOF match the independent pointer expectations.
pub(crate) fn open_from(
    opener: &Opener,
    expected: &ControlExpectation<'_>,
    memory: &SharedMemoryBudget,
    reader: &mut impl Read,
) -> Result<VerifiedPayload> {
    if expected.identity.kind != ObjectKind::Control
        || opener.header().identity() != expected.identity
        || opener.header().key_id() != expected.key_id
        || expected.file_bytes == 0
        || expected.file_bytes > expected.max_file_bytes as u64
    {
        return Err(corrupt());
    }
    let header = opener.header().encoded();
    if header.len() > MAX_HEADER_BYTES || *blake3::hash(header).as_bytes() != expected.header_digest
    {
        return Err(corrupt());
    }
    let mut file_hasher = blake3::Hasher::new();
    let mut observed_header = [0_u8; MAX_HEADER_BYTES];
    read_hashed(
        reader,
        &mut file_hasher,
        &mut observed_header[..header.len()],
    )?;
    if &observed_header[..header.len()] != header {
        return Err(corrupt());
    }
    let mut first_frame = [0_u8; HEADER_BYTES + SEALED_FRAME_OVERHEAD_BYTES];
    read_hashed(reader, &mut file_hasher, &mut first_frame)?;
    let first = Zeroizing::new(opener.open_frame(0, &first_frame).map_err(open_error)?);
    if first.len() != HEADER_BYTES {
        return Err(corrupt());
    }
    let payload_bytes = u64::from_le_bytes(first[16..24].try_into().expect("fixed slice"));
    let plan = Plan::new(
        usize::try_from(payload_bytes).map_err(|_| limit())?,
        header.len(),
        expected.max_payload_bytes,
        expected.max_file_bytes,
    )?;
    let valid = first.as_slice() == plan.header().as_slice()
        && plan.data_frames == expected.data_frames
        && plan.encoded_bytes as u64 == expected.file_bytes;
    if !valid {
        return Err(corrupt());
    }
    let largest = plan.payload_bytes.min(MAX_FRAME_PLAINTEXT_BYTES);
    let reserved_bytes = plan
        .payload_bytes
        .checked_add(2 * largest + SEALED_FRAME_OVERHEAD_BYTES + TRAILER_BYTES + MAX_HEADER_BYTES)
        .ok_or_else(limit)?;
    let reservation = reserve(memory, reserved_bytes)?;
    let mut payload = Zeroizing::new(Vec::new());
    payload
        .try_reserve_exact(plan.payload_bytes)
        .map_err(|_| allocation_failed())?;
    let mut scratch = Zeroizing::new(Vec::new());
    scratch
        .try_reserve_exact(largest + SEALED_FRAME_OVERHEAD_BYTES)
        .map_err(|_| allocation_failed())?;
    scratch.resize(largest + SEALED_FRAME_OVERHEAD_BYTES, 0);
    let mut payload_hasher = blake3::Hasher::new();
    for ordinal in 0..plan.data_frames {
        let chunk_bytes = (plan.payload_bytes - payload.len()).min(MAX_FRAME_PLAINTEXT_BYTES);
        let frame_bytes = chunk_bytes + SEALED_FRAME_OVERHEAD_BYTES;
        read_hashed(reader, &mut file_hasher, &mut scratch[..frame_bytes])?;
        let opened = Zeroizing::new(
            opener
                .open_frame(ordinal + 1, &scratch[..frame_bytes])
                .map_err(open_error)?,
        );
        if opened.len() != chunk_bytes {
            return Err(corrupt());
        }
        payload_hasher.update(&opened);
        payload.extend_from_slice(&opened);
    }
    let mut last_frame = [0_u8; TRAILER_BYTES + SEALED_FRAME_OVERHEAD_BYTES];
    read_hashed(reader, &mut file_hasher, &mut last_frame)?;
    let last = Zeroizing::new(
        opener
            .open_frame(plan.data_frames + 1, &last_frame)
            .map_err(open_error)?,
    );
    let payload_digest = *payload_hasher.finalize().as_bytes();
    let trailer_valid = last.as_slice() == plan.trailer(payload_digest);
    let mut extra = [0_u8; 1];
    let exact_eof = reader.read(&mut extra).map_err(io_error)? == 0;
    if !trailer_valid
        || !exact_eof
        || payload_digest != expected.payload_digest
        || *file_hasher.finalize().as_bytes() != expected.file_digest
    {
        return Err(corrupt());
    }
    Ok(VerifiedPayload {
        bytes: payload,
        _memory: reservation,
    })
}

fn write_hashed(writer: &mut impl Write, hasher: &mut blake3::Hasher, bytes: &[u8]) -> Result<()> {
    writer.write_all(bytes).map_err(io_error)?;
    hasher.update(bytes);
    Ok(())
}

fn read_hashed(
    reader: &mut impl Read,
    hasher: &mut blake3::Hasher,
    bytes: &mut [u8],
) -> Result<()> {
    reader.read_exact(bytes).map_err(|error| {
        if error.kind() == ErrorKind::UnexpectedEof {
            corrupt()
        } else {
            io_error(error)
        }
    })?;
    hasher.update(bytes);
    Ok(())
}

fn reserve(memory: &SharedMemoryBudget, bytes: usize) -> Result<MemoryReservation> {
    memory.reserve(bytes).map_err(|_| StableError {
        code: "STORAGE_MANIFEST_MEMORY".into(),
        message: "encrypted Storage manifest memory budget exhausted".into(),
        retryable: true,
    })
}

fn seal_error(error: CryptoError) -> StableError {
    if error == CryptoError::AllocationFailed {
        allocation_failed()
    } else {
        StableError::new("STORAGE_ENCRYPTION_ERROR", "Storage Control sealing failed")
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
            message: "encrypted Storage Control I/O not admitted".into(),
            retryable: true,
        }
    } else {
        StableError::new("IO_ERROR", "encrypted Storage Control I/O failed")
    }
}

fn corrupt() -> StableError {
    StableError::new(
        "STORAGE_CORRUPT",
        "encrypted Storage Control file is invalid",
    )
}

fn limit() -> StableError {
    StableError::new(
        "STORAGE_LIMIT",
        "encrypted Storage Control file exceeds limit",
    )
}

fn allocation_failed() -> StableError {
    StableError::new(
        "MEMORY_ALLOCATION_FAILED",
        "encrypted Storage Control allocation failed",
    )
}

#[cfg(test)]
mod tests;
