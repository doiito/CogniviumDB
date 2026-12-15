//! Verify the exact inactive ciphertext through one original positioned FD.
use super::*;
use crate::encrypted_manifest::retired::RetirementRecord;
use crate::file_source::FileByteSource;
use cognivium_storage_columnar::ByteSource;
use std::fs::File;

impl EncryptedManifestFiles<'_> {
    pub(in crate::encrypted_manifest::files) fn verify_retired_input(
        &self,
        record: &RetirementRecord,
    ) -> Result<File> {
        let bytes = self
            .directory
            .as_os_str()
            .len()
            .checked_add(record.name.len())
            .and_then(|n| n.checked_add(1 + 4 * size_of::<usize>()))
            .ok_or_else(limit)?;
        let _memory = reserve_memory(self.memory, bytes)?;
        let path = self.directory.join(&record.name);
        self.verify_retired_at(record, &path)
    }

    pub(in crate::encrypted_manifest::files) fn verify_retired_at(
        &self,
        record: &RetirementRecord,
        path: &std::path::Path,
    ) -> Result<File> {
        let context = cognivium_resource_governor::current_io_context();
        if !crate::metadata_io::symlink_metadata(path, self.governor, context)?
            .file_type()
            .is_file()
        {
            return Err(corrupt());
        }
        let source = FileByteSource::open(path, self.governor.clone())?;
        if source.len() != record.physical.physical_bytes {
            return Err(corrupt());
        }
        let mut digest = blake3::Hasher::new();
        let mut buffer = [0u8; 8192];
        let mut position = 0u64;
        while position < source.len() {
            let count = usize::try_from((source.len() - position).min(buffer.len() as u64))
                .map_err(|_| limit())?;
            source
                .read_exact_at(position, &mut buffer[..count])
                .map_err(super::super::source_error)?;
            digest.update(&buffer[..count]);
            position += count as u64;
        }
        if digest.finalize().as_bytes() != &record.physical.physical_digest {
            return Err(corrupt());
        }
        let (file, _) = source.into_file();
        let opened = crate::metadata_io::file_metadata(&file, self.governor, context)?;
        let named = crate::metadata_io::symlink_metadata(path, self.governor, context)?;
        if !opened.file_type().is_file()
            || !named.file_type().is_file()
            || opened.len() != record.physical.physical_bytes
            || named.len() != opened.len()
        {
            return Err(corrupt());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if opened.dev() != named.dev() || opened.ino() != named.ino() {
                return Err(corrupt());
            }
        }
        Ok(file)
    }
}
