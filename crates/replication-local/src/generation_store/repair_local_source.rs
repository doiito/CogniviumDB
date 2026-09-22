use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
};

use cognivium_common::{Deadline, Digest, Result};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, stream_io::GovernedReader};

use crate::{
    GenerationRepairFileIdentity, LocalReplicationConfig, error, integrity_sidecar_path,
    io as local_io,
};

use super::{
    LocalGenerationReader,
    file_identity::{FileIdentity, open_frozen, verify_frozen},
    load_generation_manifest,
    repair_source::{
        GenerationRepairExtentMember, GenerationRepairExtentRequest,
        GenerationRepairExtentResponse, GenerationRepairExtentSource,
        GenerationRepairExtentSourceIdentity,
    },
    validate_generation_name,
};

const RANGE_DIGEST_BUFFER_BYTES: usize = 64 * 1024;

/// A server-side, transport-neutral extent source. Each opened reader pins the
/// managed root against installation and reclamation until EOF or drop.
#[derive(Debug)]
pub struct LocalGenerationRepairExtentSource {
    root: PathBuf,
    generation_name: String,
    identity: GenerationRepairExtentSourceIdentity,
    governor: DeviceIoGovernor,
    config: LocalReplicationConfig,
}

impl LocalGenerationRepairExtentSource {
    pub fn new(
        root: impl Into<PathBuf>,
        generation_name: impl Into<String>,
        identity: GenerationRepairExtentSourceIdentity,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
    ) -> Result<Self> {
        let generation_name = generation_name.into();
        validate_generation_name(&generation_name)?;
        identity.validate()?;
        Ok(Self {
            root: root.into(),
            generation_name,
            identity,
            governor,
            config: config.validate()?,
        })
    }
}

impl GenerationRepairExtentSource for LocalGenerationRepairExtentSource {
    fn open_extent(
        &self,
        request: &GenerationRepairExtentRequest,
    ) -> Result<GenerationRepairExtentResponse> {
        request.validate()?;
        if request.identity.source != self.identity {
            return Err(source_conflict("repair extent source identity differs"));
        }
        let pin = LocalGenerationReader::open_verification(
            &self.root,
            self.governor.clone(),
            self.config,
        )?;
        let installed = load_generation_manifest(
            &pin.generations,
            &self.generation_name,
            &pin.governor,
            pin.context,
            pin.config,
        )?;
        if installed.manifest.generation_digest != request.identity.source.generation_digest
            || installed.manifest.receiver_state_digest
                != request.identity.source.receiver_state_digest
        {
            return Err(source_conflict(
                "repair extent generation authority differs",
            ));
        }
        let ordinal = usize::try_from(request.identity.source_file_ordinal)
            .map_err(|_| source_invalid("repair extent ordinal exceeds usize"))?;
        let member = installed
            .manifest
            .files
            .get(ordinal)
            .ok_or_else(|| source_invalid("repair extent ordinal is absent"))?;
        if member.relative_path != request.identity.relative_path
            || GenerationRepairFileIdentity::from_file(member) != request.identity.file
        {
            return Err(source_conflict(
                "repair extent file identity differs from manifest",
            ));
        }
        let relative = match request.identity.member {
            GenerationRepairExtentMember::Payload => member.relative_path.clone(),
            GenerationRepairExtentMember::Sidecar => {
                if member.merkle.is_none() {
                    return Err(source_invalid("repair flat member has no sidecar"));
                }
                integrity_sidecar_path(request.identity.source_file_ordinal)
            }
        };
        let path = require_real_parent(&installed.path, &relative, &pin.governor, pin.context)?;
        let member_bytes = request.identity.member_bytes()?;
        let (mut file, frozen) = open_frozen(&path, member_bytes, &pin.governor, pin.context)?;
        let digest = if request.identity.leaves.is_some() {
            let digest = hash_range(
                &mut file,
                request.identity.offset,
                request.identity.bytes,
                &pin.governor,
                pin.context,
                request.deadline,
            )?;
            verify_frozen(&path, &file, frozen, &pin.governor, pin.context)?;
            digest
        } else {
            request.identity.member_digest()?.clone()
        };
        let mut reader = GovernedReader::new(file, pin.governor.clone(), pin.context);
        reader
            .seek(SeekFrom::Start(request.identity.offset))
            .map_err(crate::io_error)?;
        request.deadline.check()?;
        Ok(GenerationRepairExtentResponse::new(
            request.identity.clone(),
            request.identity.bytes,
            digest.clone(),
            0,
            Box::new(LocalExtentReader {
                reader,
                _pin: pin,
                path,
                frozen,
                remaining: request.identity.bytes,
                expected_digest: digest,
                hasher: blake3::Hasher::new(),
                deadline: request.deadline,
                verified: false,
            }),
        ))
    }
}

fn require_real_parent(
    root: &Path,
    relative: &str,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<PathBuf> {
    let mut path = root.to_path_buf();
    let mut parts = relative.split('/').peekable();
    while let Some(part) = parts.next() {
        path.push(part);
        if parts.peek().is_some() {
            local_io::require_real_directory(&path, governor, context)?;
        }
    }
    Ok(path)
}

fn hash_range(
    file: &mut File,
    offset: u64,
    bytes: u64,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<Digest> {
    let mut reader = GovernedReader::new(file, governor.clone(), context);
    reader
        .seek(SeekFrom::Start(offset))
        .map_err(crate::io_error)?;
    let mut remaining = bytes;
    let mut buffer = [0_u8; RANGE_DIGEST_BUFFER_BYTES];
    let mut hasher = blake3::Hasher::new();
    while remaining != 0 {
        deadline.check()?;
        let length = usize::try_from(remaining.min(buffer.len() as u64))
            .map_err(|_| source_invalid("repair extent range exceeds usize"))?;
        reader
            .read_exact(&mut buffer[..length])
            .map_err(crate::io_error)?;
        hasher.update(&buffer[..length]);
        remaining -= length as u64;
    }
    deadline.check()?;
    Ok(Digest::from_blake3_bytes(*hasher.finalize().as_bytes()))
}

#[derive(Debug)]
struct LocalExtentReader {
    reader: GovernedReader<File>,
    _pin: LocalGenerationReader,
    path: PathBuf,
    frozen: FileIdentity,
    remaining: u64,
    expected_digest: Digest,
    hasher: blake3::Hasher,
    deadline: Deadline,
    verified: bool,
}

impl LocalExtentReader {
    fn finish(&mut self) -> io::Result<()> {
        verify_frozen(
            &self.path,
            self.reader.as_inner(),
            self.frozen,
            &self._pin.governor,
            self._pin.context,
        )
        .map_err(io::Error::other)?;
        let actual = Digest::from_blake3_bytes(*self.hasher.finalize().as_bytes());
        if actual != self.expected_digest {
            return Err(io::Error::other(source_conflict(
                "repair extent body digest differs from declaration",
            )));
        }
        self.verified = true;
        Ok(())
    }
}

impl Read for LocalExtentReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        if self.verified {
            return Ok(0);
        }
        self.deadline.check().map_err(io::Error::other)?;
        if self.remaining == 0 {
            self.finish()?;
            return Ok(0);
        }
        let length = usize::try_from(self.remaining.min(buffer.len() as u64))
            .map_err(|_| io::Error::other("repair extent read length exceeds usize"))?;
        let read = self.reader.read(&mut buffer[..length])?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "repair extent body ended before its declared length",
            ));
        }
        self.hasher.update(&buffer[..read]);
        self.remaining -= read as u64;
        if self.remaining == 0 {
            self.finish()?;
        }
        Ok(read)
    }
}

fn source_invalid(message: impl Into<String>) -> cognivium_common::StableError {
    error("REPLICA_REPAIR_SOURCE_INVALID", message)
}

fn source_conflict(message: impl Into<String>) -> cognivium_common::StableError {
    error("REPLICA_REPAIR_SOURCE_CONFLICT", message)
}
