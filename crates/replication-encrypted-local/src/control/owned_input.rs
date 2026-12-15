//! Fixed, original-inode inputs owned by the existing prepaid resident Arc.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};

use cognivium_common::positioned_io::PositionedRead;

use crate::framed_object::FramedObjectBinding;

pub(super) struct ControlFile {
    file: File,
    pub(super) binding: FramedObjectBinding,
}

impl ControlFile {
    pub(super) const fn new(file: File, binding: FramedObjectBinding) -> Self {
        Self { file, binding }
    }

    pub(super) fn physical_bytes(&self) -> io::Result<u64> {
        PositionedRead::physical_len(&self.file)
    }

    pub(super) const fn cursor(&self) -> ControlCursor<'_> {
        ControlCursor::new(&self.file)
    }
}

impl std::fmt::Debug for ControlFile {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedReplicationControlInput")
            .field("bytes", &self.binding.physical_bytes)
            .finish_non_exhaustive()
    }
}

impl PositionedRead for ControlFile {
    fn physical_len(&self) -> io::Result<u64> {
        self.physical_bytes()
    }

    fn read_at(&self, output: &mut [u8], offset: u64) -> io::Result<usize> {
        // Bare I/O only. The caller's original GovernedReader owns accounting,
        // deadlines and cancellation, exactly once, for every actual attempt.
        PositionedRead::read_at(&self.file, output, offset)
    }
}

pub(super) struct ControlCursor<'a> {
    file: &'a File,
    offset: u64,
}

impl<'a> ControlCursor<'a> {
    pub(super) const fn new(file: &'a File) -> Self {
        Self { file, offset: 0 }
    }
}

impl Read for ControlCursor<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let read = PositionedRead::read_at(self.file, output, self.offset)?;
        self.offset = self.offset.checked_add(read as u64).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "Control read offset overflows")
        })?;
        Ok(read)
    }
}

impl Seek for ControlCursor<'_> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let offset = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::Current(delta) => self.offset.checked_add_signed(delta),
            // Use the actual inode length, never the captured binding as an
            // artificial EOF. GovernedReader charges this metadata operation.
            SeekFrom::End(delta) => self.file.metadata()?.len().checked_add_signed(delta),
        }
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Control seek overflows"))?;
        self.offset = offset;
        Ok(offset)
    }
}
