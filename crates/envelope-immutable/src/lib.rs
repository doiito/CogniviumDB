//! Fixed-frame authenticated immutable files for seekable Storage encoders.
//!
//! This is an internal physical format owner. Publication, capacity admission,
//! trusted root selection, and manifest binding belong to the Storage layer.

mod frame_scope;
mod reader;
mod reencrypt;
mod source;
mod spool;
mod writer;

use std::io::{self, ErrorKind, Read, Seek, SeekFrom};

use cognivium_envelope_crypto::{
    CryptoError, KeyError, KeyProviderError, MAX_HEADER_BYTES, SEALED_FRAME_OVERHEAD_BYTES,
};

pub use frame_scope::{
    EncryptedFrameReadScope, FrameReadScopePolicy, maximum_frame_scope_memory_bytes,
};
pub use reader::EncryptedReader;
pub use reencrypt::{
    REENCRYPT_MEMORY_BYTES, ReencryptRequest, reencrypt_immutable, reencrypt_immutable_until,
};
pub use source::PhysicalReadAt;
pub use spool::{EncryptedAppendSpool, EncryptedSpoolReader};
pub use writer::EncryptedSink;

pub const CHUNK_BYTES: usize = 64 * 1024;
const MAGIC: &[u8; 8] = b"CGVIMM01";
const VERSION: u16 = 1;
const PREFIX_BYTES: u64 = 14;
const END_MAGIC: &[u8; 8] = b"CGVIMEND";
const END_BYTES: usize = 8 + 8 + 4 + 32;
const STRIDE: u64 = (CHUNK_BYTES + SEALED_FRAME_OVERHEAD_BYTES) as u64;
const WRITER_MEMORY_BYTES: usize =
    5 * CHUNK_BYTES + 3 * MAX_HEADER_BYTES + SEALED_FRAME_OVERHEAD_BYTES + 128;
const READER_STEADY_MEMORY_BYTES: usize = 2 * MAX_HEADER_BYTES + 128;
const READER_OPEN_MEMORY_BYTES: usize =
    3 * CHUNK_BYTES + MAX_HEADER_BYTES + SEALED_FRAME_OVERHEAD_BYTES;
const READER_READ_MEMORY_BYTES: usize = 2 * CHUNK_BYTES + SEALED_FRAME_OVERHEAD_BYTES;

/// Hard upper bound for one writer or one fully authenticated reader open.
/// Callers should allocate a separate child budget per concurrent immutable
/// operation instead of charging this working set to an unrelated cache.
pub const ENCRYPTED_IO_MEMORY_HARD_BYTES: usize = {
    let reader_peak =
        READER_STEADY_MEMORY_BYTES + READER_OPEN_MEMORY_BYTES + READER_READ_MEMORY_BYTES;
    if WRITER_MEMORY_BYTES > reader_peak {
        WRITER_MEMORY_BYTES
    } else {
        reader_peak
    }
};

/// Exact writer charge, including the declared bounded rewrite tail.
/// Uses the same validation and arithmetic as the actual sink admission.
pub fn maximum_writer_memory_bytes(
    max_logical_bytes: u64,
    rewrite_lag_bytes: u64,
) -> io::Result<usize> {
    if max_logical_bytes > (u64::from(u32::MAX) - 1) * CHUNK_BYTES as u64 {
        return Err(limit());
    }
    layout(max_logical_bytes)?;
    writer::writer_memory_bytes(
        rewrite_lag_bytes.min(max_logical_bytes.saturating_sub(CHUNK_BYTES as u64)),
    )
}

/// Largest valid physical file for a logical length, allowing the maximum
/// envelope header. Admission can use this before reading the untrusted file.
pub fn maximum_physical_bytes(logical_bytes: u64) -> io::Result<u64> {
    let (body_frames, _, _) = layout(logical_bytes)?;
    let data_frames = u64::from(body_frames) + 1;
    PREFIX_BYTES
        .checked_add(MAX_HEADER_BYTES as u64)
        .and_then(|bytes| bytes.checked_add(logical_bytes))
        .and_then(|bytes| {
            data_frames
                .checked_mul(SEALED_FRAME_OVERHEAD_BYTES as u64)
                .and_then(|overhead| bytes.checked_add(overhead))
        })
        .and_then(|bytes| bytes.checked_add((END_BYTES + SEALED_FRAME_OVERHEAD_BYTES) as u64))
        .ok_or_else(limit)
}

/// This binding must come from an authenticated parent manifest, never from
/// the untrusted file being opened.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ImmutableBinding {
    pub logical_bytes: u64,
    pub logical_digest: [u8; 32],
    pub physical_bytes: u64,
    pub physical_digest: [u8; 32],
    pub header_digest: [u8; 32],
    pub terminal_digest: [u8; 32],
    pub data_frames: u32,
}

fn corrupt() -> io::Error {
    io::Error::new(
        ErrorKind::InvalidData,
        "encrypted immutable file is invalid",
    )
}

fn limit() -> io::Error {
    io::Error::new(
        ErrorKind::InvalidInput,
        "encrypted immutable file limit exceeded",
    )
}

fn key_error(error: KeyError) -> io::Error {
    let kind = match error {
        KeyError::Provider(KeyProviderError::Unavailable) => ErrorKind::WouldBlock,
        KeyError::Provider(KeyProviderError::AccessDenied) => ErrorKind::PermissionDenied,
        KeyError::Crypto(CryptoError::RandomUnavailable | CryptoError::AllocationFailed) => {
            ErrorKind::Other
        }
        _ => ErrorKind::InvalidData,
    };
    io::Error::new(kind, "encrypted immutable key operation failed")
}

fn digest_reader<R: Read + Seek>(reader: &mut R) -> io::Result<(u64, [u8; 32])> {
    let length = reader.seek(SeekFrom::End(0))?;
    reader.seek(SeekFrom::Start(0))?;
    let mut hasher = blake3::Hasher::new();
    let mut remaining = length;
    let mut buffer = [0u8; CHUNK_BYTES];
    while remaining > 0 {
        let count = usize::try_from(remaining.min(CHUNK_BYTES as u64)).map_err(|_| limit())?;
        reader.read_exact(&mut buffer[..count])?;
        hasher.update(&buffer[..count]);
        remaining -= count as u64;
    }
    Ok((length, *hasher.finalize().as_bytes()))
}

fn layout(logical_bytes: u64) -> io::Result<(u32, usize, usize)> {
    let prefix_len = usize::try_from(logical_bytes.min(CHUNK_BYTES as u64)).map_err(|_| limit())?;
    let rest = logical_bytes.saturating_sub(CHUNK_BYTES as u64);
    let body = rest.div_ceil(CHUNK_BYTES as u64);
    if body > u64::from(u32::MAX) - 2 {
        return Err(limit());
    }
    let last_body_len = if body == 0 {
        0
    } else {
        usize::try_from(rest - (body - 1) * CHUNK_BYTES as u64).map_err(|_| limit())?
    };
    Ok((body as u32, prefix_len, last_body_len))
}
