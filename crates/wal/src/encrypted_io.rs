//! Shared bounded envelope-header input for WAL v4 physical owners.
use std::io::Read;

use cognivium_common::Result;
use cognivium_envelope_crypto::{MAX_HEADER_BYTES, MAX_KEY_ID_BYTES, MAX_WRAPPED_KEY_BYTES};

use crate::model::{corrupt, io_error};

const FIXED_HEADER_BYTES: usize = 80;

pub(crate) fn verify_file_digest(
    path: &std::path::Path,
    expected_bytes: u64,
    expected_digest: [u8; 32],
    memory: &crate::WalRecoveryMemory,
    io: crate::deadline_io::WalIo<'_>,
    namespace: &crate::namespace::WalNamespaceCounters,
) -> Result<()> {
    const BUFFER_BYTES: usize = 8192;
    let _buffer_owner = memory.reserve_adapter_decode(BUFFER_BYTES)?;
    let opened = crate::namespace::verified_open_io(path, false, io, namespace)?;
    if opened.bytes != expected_bytes {
        return Err(corrupt("encrypted WAL authenticated file length differs"));
    }
    let mut reader = io.reader(opened.file);
    let mut remaining = expected_bytes;
    let mut buffer = [0_u8; BUFFER_BYTES];
    let mut hash = blake3::Hasher::new();
    while remaining != 0 {
        let chunk = remaining.min(BUFFER_BYTES as u64) as usize;
        reader.read_exact(&mut buffer[..chunk]).map_err(io_error)?;
        hash.update(&buffer[..chunk]);
        remaining -= chunk as u64;
    }
    if reader.read(&mut buffer[..1]).map_err(io_error)? != 0
        || *hash.finalize().as_bytes() != expected_digest
    {
        return Err(corrupt("encrypted WAL authenticated ciphertext differs"));
    }
    io.check()
}

fn header_length(prefix: &[u8; FIXED_HEADER_BYTES]) -> Result<usize> {
    let key_bytes = u16::from_le_bytes([prefix[76], prefix[77]]) as usize;
    let wrapped_bytes = u16::from_le_bytes([prefix[78], prefix[79]]) as usize;
    let length = FIXED_HEADER_BYTES
        .checked_add(key_bytes)
        .and_then(|bytes| bytes.checked_add(wrapped_bytes))
        .ok_or_else(|| corrupt("encrypted WAL envelope header length overflow"))?;
    if key_bytes == 0
        || key_bytes > MAX_KEY_ID_BYTES
        || wrapped_bytes == 0
        || wrapped_bytes > MAX_WRAPPED_KEY_BYTES
        || length > MAX_HEADER_BYTES
    {
        return Err(corrupt("encrypted WAL envelope header length is invalid"));
    }
    Ok(length)
}

pub(crate) fn header_slice(bytes: &[u8]) -> Result<&[u8]> {
    let prefix: &[u8; FIXED_HEADER_BYTES] = bytes
        .get(..FIXED_HEADER_BYTES)
        .ok_or_else(|| corrupt("encrypted WAL envelope header is incomplete"))?
        .try_into()
        .expect("fixed slice");
    let length = header_length(prefix)?;
    bytes
        .get(..length)
        .ok_or_else(|| corrupt("encrypted WAL envelope header is incomplete"))
}

pub(crate) fn read_header(reader: &mut impl Read) -> Result<Vec<u8>> {
    let mut fixed = [0; FIXED_HEADER_BYTES];
    reader.read_exact(&mut fixed).map_err(io_error)?;
    let length = header_length(&fixed)?;
    let mut bytes = vec![0; length];
    bytes[..FIXED_HEADER_BYTES].copy_from_slice(&fixed);
    reader
        .read_exact(&mut bytes[FIXED_HEADER_BYTES..])
        .map_err(io_error)?;
    Ok(bytes)
}

pub(crate) fn read_exact_file(reader: &mut impl Read, length: usize) -> Result<Vec<u8>> {
    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes).map_err(io_error)?;
    let mut extra = [0; 1];
    if reader.read(&mut extra).map_err(io_error)? != 0 {
        return Err(corrupt("encrypted WAL file grew during read"));
    }
    Ok(bytes)
}
