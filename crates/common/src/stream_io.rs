//! Provider-neutral bounded streaming integrity and complete vectored writes.
use crate::{Deadline, Digest, StableError};
use std::io::{self, IoSlice, Read, Seek, SeekFrom, Write};
mod borrowed_buffer;
pub use borrowed_buffer::BorrowedBufWriter;
#[cfg(test)]
mod copy_tests;

/// Checks one monotonic deadline before every delegated read or seek.
///
/// Place this outside a reader that already caps individual backend requests;
/// expiration is then observed between those bounded requests without a
/// hidden thread, timer or cancellation mechanism.
#[derive(Debug)]
pub struct DeadlineReader<R> {
    inner: R,
    deadline: Deadline,
}

impl<R> DeadlineReader<R> {
    pub const fn new(inner: R, deadline: Deadline) -> Self {
        Self { inner, deadline }
    }

    pub fn into_inner(self) -> R {
        self.inner
    }

    fn check(&self) -> io::Result<()> {
        self.deadline.check().map_err(deadline_io_error)
    }
}

fn deadline_io_error(error: StableError) -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, error)
}

impl<R: Read> Read for DeadlineReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.check()?;
        self.inner.read(buffer)
    }
}

impl<R: Seek> Seek for DeadlineReader<R> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.check()?;
        self.inner.seek(position)
    }
}

/// Hash-only serialization sink: never retains serialized payload bytes.
#[derive(Debug, Default)]
pub struct DigestWriter {
    hasher: blake3::Hasher,
    bytes: u64,
}

/// Forwarding writer that hashes exactly the bytes accepted by its destination.
/// A short/erroring write only hashes the reported committed prefix.
#[derive(Debug)]
pub struct DigestingWriter<W> {
    inner: W,
    hasher: blake3::Hasher,
    bytes: u64,
}

impl<W> DigestingWriter<W> {
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            hasher: blake3::Hasher::new(),
            bytes: 0,
        }
    }
    pub fn finish(self) -> (W, [u8; 32], u64) {
        (self.inner, *self.hasher.finalize().as_bytes(), self.bytes)
    }
}

impl<W: Write> Write for DigestingWriter<W> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.bytes
            .checked_add(buffer.len() as u64)
            .ok_or_else(|| io::Error::other("stream byte count overflow"))?;
        let count = self.inner.write(buffer)?;
        if count > buffer.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "writer exceeded supplied buffer",
            ));
        }
        self.bytes += count as u64;
        self.hasher.update(&buffer[..count]);
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl DigestWriter {
    pub fn finish(self) -> ([u8; 32], u64) {
        (*self.hasher.finalize().as_bytes(), self.bytes)
    }
}

impl Write for DigestWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let bytes = self
            .bytes
            .checked_add(buffer.len() as u64)
            .ok_or_else(|| io::Error::other("stream byte count overflow"))?;
        self.hasher.update(buffer);
        self.bytes = bytes;
        Ok(buffer.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileIntegrity {
    pub bytes: u64,
    pub digest: Digest,
}

/// One bounded source pass; callers own destination synchronization and publication.
/// A failure can leave a partial destination and must never publish it as complete.
pub fn blake3_copy_exact(
    reader: &mut impl Read,
    writer: &mut impl Write,
    bytes: u64,
) -> io::Result<FileIntegrity> {
    let mut reader = DigestReader::new(reader);
    let mut buffer = [0_u8; 64 * 1024];
    let mut remaining = bytes;
    while remaining > 0 {
        let count = remaining.min(buffer.len() as u64) as usize;
        reader.read_exact(&mut buffer[..count])?;
        writer.write_all(&buffer[..count])?;
        remaining -= count as u64;
    }
    require_eof(&mut reader)?;
    let (_, digest, bytes) = reader.finish();
    Ok(FileIntegrity { bytes, digest })
}

fn require_eof(reader: &mut impl Read) -> io::Result<()> {
    loop {
        match reader.read(&mut [0; 1]) {
            Ok(0) => return Ok(()),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "stream exceeds declared length",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
}

#[derive(Debug)]
pub struct DigestReader<R> {
    inner: R,
    hasher: blake3::Hasher,
    bytes: u64,
}

impl<R> DigestReader<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            hasher: blake3::Hasher::new(),
            bytes: 0,
        }
    }
    pub fn finish(self) -> (R, Digest, u64) {
        let digest = Digest {
            algorithm: "blake3".into(),
            value: self.hasher.finalize().to_hex().to_string(),
        };
        (self.inner, digest, self.bytes)
    }
}

impl<R: Read> Read for DigestReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = self.inner.read(buffer)?;
        self.bytes = self
            .bytes
            .checked_add(count as u64)
            .ok_or_else(|| io::Error::other("stream byte count overflow"))?;
        self.hasher.update(&buffer[..count]);
        Ok(count)
    }
}

/// Exact-length bounded digest, including rejection of unexpected trailing bytes.
pub fn blake3_read_exact(reader: &mut impl Read, bytes: u64) -> io::Result<Digest> {
    let mut reader = DigestReader::new(reader);
    let mut buffer = [0_u8; 64 * 1024];
    let mut remaining = bytes;
    while remaining > 0 {
        let count = remaining.min(buffer.len() as u64) as usize;
        reader.read_exact(&mut buffer[..count])?;
        remaining -= count as u64;
    }
    require_eof(&mut reader)?;
    Ok(reader.finish().1)
}

/// No concatenated payload copy; retries Interrupted and handles arbitrary shorts.
pub fn write_all_vectored(
    writer: &mut impl Write,
    mut buffers: &mut [IoSlice<'_>],
) -> io::Result<()> {
    let mut remaining = buffers
        .iter()
        .try_fold(0usize, |total, buffer| total.checked_add(buffer.len()))
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "vectored byte count overflow")
        })?;
    while remaining > 0 {
        match writer.write_vectored(buffers) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "incomplete vectored write",
                ));
            }
            Ok(count) if count <= remaining => {
                remaining -= count;
                IoSlice::advance_slices(&mut buffers, count);
            }
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "writer exceeded supplied buffers",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deadline_reader_preserves_stable_expiration_before_io() {
        let mut expired = DeadlineReader::new(
            io::Cursor::new(b"payload".to_vec()),
            Deadline::after(std::time::Duration::ZERO),
        );
        let error = expired.read(&mut [0_u8; 1]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(
            error
                .get_ref()
                .and_then(|source| source.downcast_ref::<StableError>())
                .unwrap()
                .code,
            "DEADLINE_EXCEEDED"
        );

        let mut live = DeadlineReader::new(
            io::Cursor::new(b"payload".to_vec()),
            Deadline::after(std::time::Duration::from_secs(1)),
        );
        let mut byte = [0_u8; 1];
        live.read_exact(&mut byte).unwrap();
        assert_eq!(byte, [b'p']);
        live.seek(SeekFrom::Start(6)).unwrap();
        live.read_exact(&mut byte).unwrap();
        assert_eq!(byte, [b'd']);
    }
    #[test]
    fn digest_writer_matches_complete_bytes_across_chunks_and_overflow() {
        for len in [0, 1, 63, 64, 65, 1024, 65536, 65537] {
            let bytes: Vec<u8> = (0..len).map(|n| (n % 251) as u8).collect();
            for chunk in [1, 7, 64, 4096, 65536] {
                let mut writer = DigestWriter::default();
                for part in bytes.chunks(chunk) {
                    writer.write_all(part).unwrap();
                }
                writer.flush().unwrap();
                assert_eq!(
                    writer.finish(),
                    (*blake3::hash(&bytes).as_bytes(), len as u64)
                );
            }
        }
        let mut writer = DigestWriter {
            bytes: u64::MAX,
            ..Default::default()
        };
        assert!(writer.write(b"x").is_err());
        assert_eq!(writer.finish(), (*blake3::hash(b"").as_bytes(), u64::MAX));
    }

    #[test]
    fn forwarding_digest_tracks_only_destination_accepted_bytes_and_errors() {
        let mut output = ShortWriter {
            bytes: Vec::new(),
            max: 3,
            interrupted: false,
            stop: None,
        };
        let mut writer = DigestingWriter::new(&mut output);
        writer.write_all(b"abcdefgh").unwrap();
        writer.flush().unwrap();
        let (_, digest, count) = writer.finish();
        assert_eq!((digest, count), (*blake3::hash(b"abcdefgh").as_bytes(), 8));
        assert_eq!(output.bytes, b"abcdefgh");

        let mut output = ShortWriter {
            bytes: Vec::new(),
            max: 2,
            interrupted: false,
            stop: Some(2),
        };
        let mut writer = DigestingWriter::new(&mut output);
        assert!(writer.write_all(b"abcdef").is_err());
        let (_, digest, count) = writer.finish();
        assert_eq!((digest, count), (*blake3::hash(b"ab").as_bytes(), 2));
    }
    struct ShortWriter {
        bytes: Vec<u8>,
        max: usize,
        interrupted: bool,
        stop: Option<usize>,
    }
    impl Write for ShortWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.write_vectored(&[IoSlice::new(bytes)])
        }
        fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
            if !self.interrupted {
                self.interrupted = true;
                return Err(io::ErrorKind::Interrupted.into());
            }
            if self.stop.is_some_and(|stop| self.bytes.len() >= stop) {
                return Ok(0);
            }
            let mut count = 0;
            for buffer in buffers {
                let next = (self.max - count).min(buffer.len());
                self.bytes.extend_from_slice(&buffer[..next]);
                count += next;
                if count == self.max {
                    break;
                }
            }
            Ok(count)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    #[test]
    fn vectored_bytes_survive_every_short_boundary_interrupt_and_zero() {
        let parts: [&[u8]; 5] = [b"", b"header", b"payloadpayload", b"", b"marker"];
        let expected = parts.concat();
        for max in 1..=expected.len() + 1 {
            let mut writer = ShortWriter {
                bytes: Vec::new(),
                max,
                interrupted: false,
                stop: None,
            };
            write_all_vectored(&mut writer, &mut parts.map(IoSlice::new)).unwrap();
            assert_eq!(writer.bytes, expected);
        }
        let mut writer = ShortWriter {
            bytes: Vec::new(),
            max: 1,
            interrupted: true,
            stop: Some(4),
        };
        assert_eq!(
            write_all_vectored(&mut writer, &mut parts.map(IoSlice::new))
                .unwrap_err()
                .kind(),
            io::ErrorKind::WriteZero
        );
        assert_eq!(writer.bytes, &expected[..4]);
        write_all_vectored(&mut writer, &mut [IoSlice::new(b"")]).unwrap();
    }
    #[test]
    fn streaming_digest_matches_authority_and_rejects_length_mismatch() {
        for length in [0, 1, 65535, 65536, 65537, 131101] {
            let input: Vec<_> = (0..length).map(|i| (i * 17) as u8).collect();
            assert_eq!(
                blake3_read_exact(&mut input.as_slice(), length as u64).unwrap(),
                Digest::blake3(&input)
            );
            assert!(blake3_read_exact(&mut input.as_slice(), length as u64 + 1).is_err());
            if length > 0 {
                assert!(blake3_read_exact(&mut input.as_slice(), length as u64 - 1).is_err());
            }
        }
    }

    #[test]
    fn streaming_digest_handles_repeated_short_reads_interruptions_and_io_failure() {
        struct ShortReader<'a> {
            input: &'a [u8],
            maximum: usize,
            interrupt: bool,
            fail: bool,
        }
        impl Read for ShortReader<'_> {
            fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
                if self.interrupt {
                    self.interrupt = false;
                    return Err(io::ErrorKind::Interrupted.into());
                }
                self.interrupt = true;
                if self.fail && self.input.len() < 100 {
                    return Err(io::Error::other("read failure"));
                }
                let length = output.len().min(self.maximum);
                self.input.read(&mut output[..length])
            }
        }
        let input: Vec<_> = (0..131101).map(|i| (i * 17) as u8).collect();
        for maximum in [1, 7, 65536] {
            let mut reader = ShortReader {
                input: &input,
                maximum,
                interrupt: true,
                fail: false,
            };
            assert_eq!(
                blake3_read_exact(&mut reader, input.len() as u64).unwrap(),
                Digest::blake3(&input)
            );
        }
        let mut reader = ShortReader {
            input: &input,
            maximum: 7,
            interrupt: true,
            fail: true,
        };
        assert_eq!(
            blake3_read_exact(&mut reader, input.len() as u64)
                .unwrap_err()
                .kind(),
            io::ErrorKind::Other
        );
    }
}
