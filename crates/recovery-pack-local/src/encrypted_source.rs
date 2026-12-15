//! A fixed-size owner of one original recovery-pack inode, with no path fallback.
use std::{
    fs::File,
    io::{self, Write},
    path::Path,
};

use cognivium_common::{Result, positioned_io::PositionedRead, stream_io::DigestWriter};

use crate::{
    EncryptedPackDescriptor, EncryptedPackReadContext, PackInspection, RecoveryPackConfig,
    RecoveryPackResources, encrypted_reader, format,
};

/// An original physical version returned only by publication or authenticated
/// open. The caller retains the independently authenticated parent descriptor
/// and root lock. Moving this value adds no Arc, descriptor clone or new FD.
/// A coordinator placing it in a persistent Arc must prepay that owner from
/// its original metadata parent before allocation.
pub struct EncryptedPackPhysicalSource {
    file: File,
    descriptor_binding: [u8; 32],
    physical_bytes: u64,
    physical_digest: [u8; 32],
}

impl std::fmt::Debug for EncryptedPackPhysicalSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedPackPhysicalSource")
            .field("physical_bytes", &self.physical_bytes)
            .finish_non_exhaustive()
    }
}

impl EncryptedPackPhysicalSource {
    pub(crate) fn new(file: File, descriptor: &EncryptedPackDescriptor) -> Result<Self> {
        Ok(Self {
            file,
            descriptor_binding: descriptor_binding(descriptor)?,
            physical_bytes: descriptor.physical_bytes,
            physical_digest: descriptor.physical_digest,
        })
    }

    /// The complete bare physical input. It does no admission itself, shares
    /// no seek cursor, and exposes real EOF including any later extra bytes.
    pub fn physical_input(&self) -> &dyn PositionedRead {
        self
    }

    pub const fn physical_bytes(&self) -> u64 {
        self.physical_bytes
    }

    pub const fn physical_digest(&self) -> [u8; 32] {
        self.physical_digest
    }

    /// A prepaid coordinator can validate a descriptor handoff before adopting
    /// a persistent owner. This checks no namespace and calls no provider.
    pub fn require_descriptor_binding(&self, descriptor: &EncryptedPackDescriptor) -> Result<()> {
        if descriptor_binding(descriptor)? != self.descriptor_binding {
            return Err(format::corrupt(
                "encrypted pack source descriptor binding changed",
            ));
        }
        Ok(())
    }

    /// Publication-only name validation after full source authentication.
    /// Retaining a valid old inode does not authorize another inode at `path`.
    /// The caller keeps its original root/maintenance exclusion through actual
    /// publication. Snapshot copying deliberately does not require this check.
    pub fn require_namespace_binding(
        &self,
        path: &Path,
        resources: RecoveryPackResources<'_>,
    ) -> Result<()> {
        resources.io().check_deadline()?;
        crate::namespace::require_original_file(
            path,
            &self.file,
            self.physical_bytes,
            resources.io(),
        )
    }

    pub fn verify_with_resources(
        &self,
        descriptor: &EncryptedPackDescriptor,
        config: &RecoveryPackConfig,
        resources: RecoveryPackResources<'_>,
        read: EncryptedPackReadContext<'_>,
    ) -> Result<PackInspection> {
        self.visit_with_resources(descriptor, config, resources, read, |_, _| Ok(()))
    }

    /// Full independent-parent, ciphertext, AEAD and logical-record validation
    /// over the original File. No namespace or provider is consulted before
    /// refusing a descriptor different from this source's original binding.
    pub fn visit_with_resources(
        &self,
        descriptor: &EncryptedPackDescriptor,
        config: &RecoveryPackConfig,
        resources: RecoveryPackResources<'_>,
        read: EncryptedPackReadContext<'_>,
        visitor: impl FnMut(u64, &[u8]) -> Result<()>,
    ) -> Result<PackInspection> {
        encrypted_reader::visit_original_file(
            &self.file,
            self.descriptor_binding,
            descriptor,
            config,
            resources,
            read,
            visitor,
        )
    }
}

impl PositionedRead for EncryptedPackPhysicalSource {
    fn read_at(&self, output: &mut [u8], offset: u64) -> io::Result<usize> {
        // Bare read: the copying coordinator admits and charges its original
        // operation once. Keeping this wrapper also keeps Debug path/FD-free.
        PositionedRead::read_at(&self.file, output, offset)
    }
    fn physical_len(&self) -> io::Result<u64> {
        PositionedRead::physical_len(&self.file)
    }
}

/// Authenticate the complete independently bound pack, then retain that same
/// verified-open File. Failure never returns a source or opens a second File.
pub fn open_encrypted_source_with_resources(
    directory: &Path,
    descriptor: &EncryptedPackDescriptor,
    config: &RecoveryPackConfig,
    resources: RecoveryPackResources<'_>,
    read: EncryptedPackReadContext<'_>,
) -> Result<(EncryptedPackPhysicalSource, PackInspection)> {
    open_encrypted_source_and_visit_with_resources(
        directory,
        descriptor,
        config,
        resources,
        read,
        |_, _| Ok(()),
    )
}

/// Visit and authenticate once, transferring that same File on success. The
/// coordinator can adopt its already-required replay pass without rescanning.
pub fn open_encrypted_source_and_visit_with_resources(
    directory: &Path,
    descriptor: &EncryptedPackDescriptor,
    config: &RecoveryPackConfig,
    resources: RecoveryPackResources<'_>,
    read: EncryptedPackReadContext<'_>,
    visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<(EncryptedPackPhysicalSource, PackInspection)> {
    let (inspection, file) = encrypted_reader::visit_path_retaining_file(
        directory, descriptor, config, resources, read, visitor,
    )?;
    Ok((
        EncryptedPackPhysicalSource::new(file, descriptor)?,
        inspection,
    ))
}

// Exhaustive destructuring forces every future descriptor field/codec to be
// considered. Hash fixed fields and length-prefixed strings without allocating
// JSON, a descriptor clone or temporary digest/key strings.
pub(crate) fn descriptor_binding(descriptor: &EncryptedPackDescriptor) -> Result<[u8; 32]> {
    let EncryptedPackDescriptor {
        format_version,
        file_name,
        logical,
        database_id,
        security_domain,
        object_id,
        generation,
        key_id,
        logical_bytes,
        logical_digest,
        physical_bytes,
        physical_digest,
        header_digest,
        terminal_digest,
        data_frames,
    } = descriptor;
    let crate::PackDescriptor {
        format_version: logical_version,
        file_name: logical_name,
        bytes,
        digest,
        first_commit_seq,
        last_commit_seq,
        record_count,
        page_decoded_bytes,
        page_count,
        raw_pages,
        compressed_pages,
        compression,
    } = logical;
    let cognivium_common::Digest { algorithm, value } = digest;
    let mut hash = DigestWriter::default();
    update(&mut hash, b"cognivium.recovery-pack.physical-source.v1\0")?;
    update(&mut hash, &format_version.to_le_bytes())?;
    string(&mut hash, file_name)?;
    update(&mut hash, &logical_version.to_le_bytes())?;
    string(&mut hash, logical_name)?;
    update(&mut hash, &bytes.to_le_bytes())?;
    string(&mut hash, algorithm)?;
    string(&mut hash, value)?;
    for number in [
        *first_commit_seq,
        *last_commit_seq,
        *record_count,
        *page_decoded_bytes as u64,
        *page_count,
        *raw_pages,
        *compressed_pages,
    ] {
        update(&mut hash, &number.to_le_bytes())?;
    }
    update(
        &mut hash,
        &[match compression {
            crate::PackCompression::Raw => 0,
            crate::PackCompression::AdaptiveZstdLevel1 => 1,
            crate::PackCompression::AdaptiveLz4Fast => 2,
        }],
    )?;
    update(&mut hash, database_id)?;
    update(&mut hash, security_domain)?;
    update(&mut hash, object_id)?;
    update(&mut hash, &generation.to_le_bytes())?;
    string(&mut hash, key_id)?;
    update(&mut hash, &logical_bytes.to_le_bytes())?;
    update(&mut hash, logical_digest)?;
    update(&mut hash, &physical_bytes.to_le_bytes())?;
    update(&mut hash, physical_digest)?;
    update(&mut hash, header_digest)?;
    update(&mut hash, terminal_digest)?;
    update(&mut hash, &data_frames.to_le_bytes())?;
    Ok(hash.finish().0)
}

fn update(hash: &mut DigestWriter, value: &[u8]) -> Result<()> {
    hash.write_all(value)
        .map_err(|_| format::limit("recovery pack descriptor binding exceeds u64"))
}

fn string(hash: &mut DigestWriter, value: &str) -> Result<()> {
    update(hash, &(value.len() as u64).to_le_bytes())?;
    update(hash, value.as_bytes())
}
