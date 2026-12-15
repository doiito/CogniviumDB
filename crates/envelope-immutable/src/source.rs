use std::fmt;
use std::fs::File;
use std::io::{self, Cursor, ErrorKind};
use std::sync::Arc;

use cognivium_common::positioned_io;
use cognivium_envelope_crypto::MAX_HEADER_BYTES;

use crate::{CHUNK_BYTES, MAGIC, PREFIX_BYTES, VERSION, corrupt, limit};

/// Fixed-length physical object with independent, cursor-free complete reads.
/// Storage supplies a device-governed implementation for production files.
pub trait PhysicalReadAt: fmt::Debug + Send + Sync {
    fn physical_len(&self) -> io::Result<u64>;
    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()>;
}

#[cfg(unix)]
impl PhysicalReadAt for File {
    fn physical_len(&self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        positioned_io::read_exact_at(self, offset, output)
            .map(|_| ())
            .map_err(|error| error.into_io_error())
    }
}

impl PhysicalReadAt for Cursor<Vec<u8>> {
    fn physical_len(&self) -> io::Result<u64> {
        u64::try_from(self.get_ref().len()).map_err(|_| limit())
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start = usize::try_from(offset).map_err(|_| {
            io::Error::new(ErrorKind::UnexpectedEof, "physical read exceeds length")
        })?;
        let end = start.checked_add(output.len()).ok_or_else(|| {
            io::Error::new(ErrorKind::UnexpectedEof, "physical read exceeds length")
        })?;
        let bytes = self.get_ref().get(start..end).ok_or_else(|| {
            io::Error::new(ErrorKind::UnexpectedEof, "physical read exceeds length")
        })?;
        output.copy_from_slice(bytes);
        Ok(())
    }
}

impl<T: PhysicalReadAt + ?Sized> PhysicalReadAt for &T {
    fn physical_len(&self) -> io::Result<u64> {
        (**self).physical_len()
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        (**self).read_exact_at(offset, output)
    }
}

impl<T: PhysicalReadAt + ?Sized> PhysicalReadAt for &mut T {
    fn physical_len(&self) -> io::Result<u64> {
        (**self).physical_len()
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        (**self).read_exact_at(offset, output)
    }
}

impl<T: PhysicalReadAt + ?Sized> PhysicalReadAt for Arc<T> {
    fn physical_len(&self) -> io::Result<u64> {
        (**self).physical_len()
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        (**self).read_exact_at(offset, output)
    }
}

pub(crate) fn digest_source<S: PhysicalReadAt>(source: &S, length: u64) -> io::Result<[u8; 32]> {
    let mut hasher = blake3::Hasher::new();
    let mut offset = 0u64;
    let mut buffer = [0u8; CHUNK_BYTES];
    while offset < length {
        let count = (length - offset).min(CHUNK_BYTES as u64) as usize;
        source.read_exact_at(offset, &mut buffer[..count])?;
        hasher.update(&buffer[..count]);
        offset += count as u64;
    }
    Ok(*hasher.finalize().as_bytes())
}

pub(crate) fn read_header<S: PhysicalReadAt>(source: &S) -> io::Result<(Vec<u8>, u64)> {
    let mut prefix = [0u8; PREFIX_BYTES as usize];
    source.read_exact_at(0, &mut prefix)?;
    if &prefix[..8] != MAGIC || u16::from_le_bytes([prefix[8], prefix[9]]) != VERSION {
        return Err(corrupt());
    }
    let length = u32::from_le_bytes(prefix[10..14].try_into().map_err(|_| corrupt())?) as usize;
    if length == 0 || length > MAX_HEADER_BYTES {
        return Err(corrupt());
    }
    let mut header = vec![0u8; length];
    source.read_exact_at(PREFIX_BYTES, &mut header)?;
    Ok((header, PREFIX_BYTES + length as u64))
}
