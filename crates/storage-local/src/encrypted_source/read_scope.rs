//! Borrowed parser-only frame reuse on the original governed source.
use std::{fmt, io, sync::Arc};

use cognivium_common::Result;
use cognivium_envelope_immutable::{
    EncryptedFrameReadScope, FrameReadScopePolicy, maximum_frame_scope_memory_bytes,
};
use cognivium_storage_columnar::{
    ByteSource, ByteSourceUsage, PhysicalBackupInput, SourceReadMemory,
};

use super::{EncryptedStorageByteSource, encrypted_error};
use crate::file_source::FileByteSource;

struct ScopedSource<'a> {
    frames: EncryptedFrameReadScope<'a, Arc<FileByteSource>>,
    source: &'a EncryptedStorageByteSource,
}

pub(super) fn create<'a>(
    source: &'a EncryptedStorageByteSource,
    memory: SourceReadMemory<'_>,
    policy: FrameReadScopePolicy,
) -> Result<Box<dyn ByteSource + 'a>> {
    let owner_bytes = size_of::<ScopedSource<'_>>();
    let bytes = maximum_frame_scope_memory_bytes(source.len(), policy, owner_bytes)
        .map_err(encrypted_error)?;
    let reservation = memory.reserve_owned(bytes)?;
    let frames = source
        .reader
        .frame_read_scope(policy, owner_bytes, reservation)
        .map_err(encrypted_error)?;
    Ok(Box::new(ScopedSource { frames, source }))
}

impl fmt::Debug for ScopedSource<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedEncryptedSource")
            .field("frames", &self.frames)
            .finish_non_exhaustive()
    }
}

impl ByteSource for ScopedSource<'_> {
    fn len(&self) -> u64 {
        self.frames.len()
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let result = (|| {
            self.source.physical.check_read_operation()?;
            self.frames.read_exact_at(offset, output)?;
            self.source.physical.check_read_operation()
        })();
        if result.is_err() {
            output.fill(0);
        }
        result
    }

    fn usage(&self) -> ByteSourceUsage {
        self.source.usage()
    }

    fn backend_name(&self) -> &'static str {
        self.source.backend_name()
    }

    fn physical_backup_input(&self) -> Option<PhysicalBackupInput<'_>> {
        self.source.physical_backup_input()
    }
}

#[cfg(test)]
mod tests;
