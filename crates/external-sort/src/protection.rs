//! Authenticated storage for owned sort runs. Block encoding and merge use the
//! same logical byte stream in both modes.
use std::fmt;
use std::fs::File;
use std::io::{self, IoSlice, Read, Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex};

use cognivium_common::{Deadline, MemoryReservation, Result, SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::{KeyProvider, MAX_KEY_ID_BYTES, ObjectIdentity, ObjectKind};
use cognivium_envelope_immutable::{
    CHUNK_BYTES, ENCRYPTED_IO_MEMORY_HARD_BYTES, EncryptedReader, EncryptedSink, ImmutableBinding,
    PhysicalReadAt, maximum_physical_bytes,
};
use cognivium_resource_governor::stream_io::{
    GovernedReader, GovernedWriter, metadata_operation, metadata_operation_until,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use zeroize::Zeroizing;

use crate::plan::{RUN_FOOTER_BYTES, RUN_HEADER_BYTES};
use crate::telemetry::{MeteredReader, MeteredWriter};
use crate::{ExternalSortIoTelemetry, SortPlan, corrupt, invalid, io_error, limit};

const CONTAINER_SLOT_BYTES: usize = ENCRYPTED_IO_MEMORY_HARD_BYTES + CHUNK_BYTES + 1024;
type PhysicalWriter = MeteredWriter<GovernedWriter<File>>;
type PhysicalReader = MeteredReader<GovernedReader<File>>;

/// The trusted database and key context for one private scratch operation.
#[derive(Clone)]
pub struct ScratchEncryption {
    provider: Arc<dyn KeyProvider>,
    key_id: Arc<str>,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    generation: u64,
}

impl fmt::Debug for ScratchEncryption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScratchEncryption").finish_non_exhaustive()
    }
}

impl ScratchEncryption {
    pub fn new(
        provider: Arc<dyn KeyProvider>,
        key_id: &str,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        generation: u64,
    ) -> Result<Self> {
        if database_id == [0; 16]
            || generation == 0
            || key_id.is_empty()
            || key_id.len() > MAX_KEY_ID_BYTES
            || !key_id.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(invalid("invalid external sort scratch encryption context"));
        }
        Ok(Self {
            provider,
            key_id: key_id.into(),
            database_id,
            security_domain,
            generation,
        })
    }

    /// The physical live-byte ceiling, before filesystem allocation rounding.
    pub fn maximum_scratch_bytes(&self, plan: SortPlan) -> Result<u64> {
        encrypted_scratch_bytes(plan.validate()?)
    }

    /// Additional live memory for the writer and bounded concurrent readers.
    /// The sorter debits this exact quote to its caller's original account.
    pub fn maximum_memory_bytes(&self, plan: SortPlan) -> Result<usize> {
        let plan = plan.validate()?;
        if plan.initial_runs == 0 {
            return Ok(0);
        }
        CONTAINER_SLOT_BYTES
            .checked_mul(usize::from(plan.policy.fan_in) + 1)
            .ok_or_else(|| limit("encrypted external sort memory plan overflows"))
    }

    pub const fn generation(&self) -> u64 {
        self.generation
    }

    /// Retains the same trusted key/database context for another generation.
    /// No KMS call, allocation or new memory account is introduced.
    pub fn for_generation(&self, generation: u64) -> Result<Self> {
        if generation == 0 {
            return Err(invalid("invalid external sort scratch generation"));
        }
        Ok(Self {
            generation,
            ..self.clone()
        })
    }
}

pub(super) fn encrypted_scratch_bytes(plan: SortPlan) -> Result<u64> {
    let files = u64::from(plan.maximum_live_files);
    if files == 0 {
        return Ok(0);
    }
    // Splitting the logical total over another file costs at most the empty
    // container overhead, including one additional frame from rounding.
    let overhead = maximum_physical_bytes(0).map_err(protection_error)?;
    maximum_physical_bytes(plan.maximum_scratch_bytes)
        .map_err(protection_error)?
        .checked_add(
            overhead
                .checked_mul(files - 1)
                .ok_or_else(|| limit("encrypted external sort file overhead overflows"))?,
        )
        .ok_or_else(|| limit("encrypted external sort capacity overflows"))
}

#[derive(Debug)]
pub(super) struct EncryptedWorkspace {
    encryption: ScratchEncryption,
    memory: SharedMemoryBudget,
}

impl EncryptedWorkspace {
    pub(super) fn admit(
        encryption: ScratchEncryption,
        plan: SortPlan,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        let bytes = encryption.maximum_memory_bytes(plan)?;
        Ok(Self {
            encryption,
            memory: memory.reserve(bytes)?.into_prepaid_budget(),
        })
    }

    pub(super) fn admit_next(&self, plan: SortPlan, memory: &SharedMemoryBudget) -> Result<Self> {
        Self::admit(self.encryption.clone(), plan, memory)
    }

    fn slot(&self) -> Result<SharedMemoryBudget> {
        Ok(self
            .memory
            .reserve(CONTAINER_SLOT_BYTES)?
            .into_prepaid_budget())
    }

    fn identity(&self, workspace: uuid::Uuid, ordinal: u64) -> ObjectIdentity {
        let mut hash =
            blake3::Hasher::new_derive_key("CogniviumDB external sort Scratch object v1");
        hash.update(workspace.as_bytes());
        hash.update(&ordinal.to_le_bytes());
        let mut object_id = [0; 16];
        object_id.copy_from_slice(&hash.finalize().as_bytes()[..16]);
        ObjectIdentity {
            database_id: self.encryption.database_id,
            security_domain: self.encryption.security_domain,
            object_id,
            generation: self.encryption.generation,
            kind: ObjectKind::Scratch,
        }
    }

    pub(super) fn writer(
        &self,
        file: PhysicalWriter,
        workspace: uuid::Uuid,
        ordinal: u64,
        plan: SortPlan,
    ) -> Result<RunWriter> {
        let slot = self.slot()?;
        let sink = EncryptedSink::new(
            file,
            self.encryption.provider.as_ref(),
            &self.encryption.key_id,
            self.identity(workspace, ordinal),
            maximum_logical_run(plan)?,
            &slot,
        )
        .map_err(protection_error)?;
        Ok(RunWriter::Encrypted(Box::new(sink)))
    }

    pub(super) fn reader(
        &self,
        file: File,
        io: RunIo,
        workspace: uuid::Uuid,
        ordinal: u64,
        plan: SortPlan,
        binding: ImmutableBinding,
    ) -> Result<RunReader> {
        let slot = self.slot()?;
        let cache_memory = slot.reserve(CHUNK_BYTES)?;
        let source = Arc::new(EncryptedSource {
            file: Mutex::new((io.reader(file), Some(0))),
            io,
        });
        let reader = EncryptedReader::open(
            source.clone(),
            self.encryption.provider.as_ref(),
            &self.encryption.key_id,
            self.identity(workspace, ordinal),
            binding,
            maximum_logical_run(plan)?,
            &slot,
        )
        .map_err(protection_error)?;
        let mut cache = Zeroizing::new(Vec::new());
        cache
            .try_reserve_exact(CHUNK_BYTES)
            .map_err(|_| limit("encrypted scratch frame allocation failed"))?;
        if cache.capacity() > CHUNK_BYTES {
            return Err(limit(
                "encrypted scratch frame allocation exceeds its admission",
            ));
        }
        Ok(RunReader::Encrypted(Box::new(CachedReader {
            reader,
            source,
            position: 0,
            cached_offset: None,
            cache,
            _cache_memory: cache_memory,
        })))
    }
}

fn maximum_logical_run(plan: SortPlan) -> Result<u64> {
    (RUN_HEADER_BYTES + RUN_FOOTER_BYTES)
        .checked_add(plan.maximum_run_body_bytes)
        .map(|bytes| bytes.min(plan.maximum_scratch_bytes))
        .ok_or_else(|| limit("encrypted external sort run length overflows"))
}

#[derive(Debug, Clone)]
pub(super) struct RunIo {
    pub(super) governor: DeviceIoGovernor,
    pub(super) context: IoContext,
    pub(super) deadline: Option<Deadline>,
    pub(super) telemetry: ExternalSortIoTelemetry,
}

impl RunIo {
    pub(super) fn metadata<T>(&self, f: impl FnOnce() -> io::Result<T>) -> Result<T> {
        if let Some(deadline) = self.deadline {
            metadata_operation_until(&self.governor, self.context, deadline, f)
        } else {
            metadata_operation(&self.governor, self.context, f)
        }
    }

    pub(super) fn reader(&self, file: File) -> PhysicalReader {
        let reader = match self.deadline {
            Some(deadline) => {
                GovernedReader::with_deadline(file, self.governor.clone(), self.context, deadline)
            }
            None => GovernedReader::new(file, self.governor.clone(), self.context),
        };
        MeteredReader::new(reader, self.telemetry.clone())
    }

    pub(super) fn writer(&self, file: File) -> PhysicalWriter {
        let writer = match self.deadline {
            Some(deadline) => {
                GovernedWriter::with_deadline(file, self.governor.clone(), self.context, deadline)
            }
            None => GovernedWriter::new(file, self.governor.clone(), self.context),
        };
        MeteredWriter::new(writer, self.telemetry.clone())
    }
}

#[derive(Debug)]
pub(super) enum RunWriter {
    Plain(PhysicalWriter),
    Encrypted(Box<EncryptedSink<PhysicalWriter>>),
}

impl RunWriter {
    pub(super) fn finish(self) -> Result<(File, Option<ImmutableBinding>)> {
        match self {
            Self::Plain(writer) => Ok((writer.into_inner().into_inner(), None)),
            Self::Encrypted(writer) => {
                let (writer, binding) = writer.finish().map_err(protection_error)?;
                Ok((writer.into_inner().into_inner(), Some(binding)))
            }
        }
    }
}

impl Write for RunWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(writer) => writer.write(buffer),
            Self::Encrypted(writer) => writer.write(buffer),
        }
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        match self {
            Self::Plain(writer) => writer.write_vectored(buffers),
            Self::Encrypted(writer) => writer.write_vectored(buffers),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(writer) => writer.flush(),
            Self::Encrypted(writer) => writer.flush(),
        }
    }
}

impl Seek for RunWriter {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        match self {
            Self::Plain(writer) => writer.seek(position),
            Self::Encrypted(writer) => writer.seek(position),
        }
    }
}

#[derive(Debug)]
pub(super) enum RunReader {
    Plain(PhysicalReader),
    Encrypted(Box<CachedReader>),
}

impl RunReader {
    pub(super) fn physical_len(self, io: &RunIo) -> Result<u64> {
        match self {
            Self::Plain(reader) => io.telemetry.metadata(|| {
                let file = reader.into_inner().into_inner();
                io.metadata(|| file.metadata().map(|metadata| metadata.len()))
            }),
            Self::Encrypted(reader) => reader.source.physical_len().map_err(protection_error),
        }
    }
}

impl Read for RunReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(reader) => reader.read(buffer),
            Self::Encrypted(reader) => reader.read(buffer),
        }
    }
}

impl Seek for RunReader {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        match self {
            Self::Plain(reader) => reader.seek(position),
            Self::Encrypted(reader) => reader.seek(position),
        }
    }
}

#[derive(Debug)]
struct EncryptedSource {
    file: Mutex<(PhysicalReader, Option<u64>)>,
    io: RunIo,
}

impl PhysicalReadAt for EncryptedSource {
    fn physical_len(&self) -> io::Result<u64> {
        let file = self
            .file
            .lock()
            .map_err(|_| io::Error::other("scratch reader lock poisoned"))?;
        self.io
            .telemetry
            .metadata(|| {
                self.io
                    .metadata(|| file.0.inner_ref().as_inner().metadata().map(|m| m.len()))
            })
            .map_err(io::Error::other)
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let mut file = self
            .file
            .lock()
            .map_err(|_| io::Error::other("scratch reader lock poisoned"))?;
        let (reader, position) = &mut *file;
        if position.take() != Some(offset) {
            reader.seek(SeekFrom::Start(offset))?;
        }
        reader.read_exact(output)?;
        *position = offset.checked_add(output.len() as u64);
        Ok(())
    }
}

pub(super) struct CachedReader {
    reader: EncryptedReader<Arc<EncryptedSource>>,
    source: Arc<EncryptedSource>,
    position: u64,
    cached_offset: Option<u64>,
    cache: Zeroizing<Vec<u8>>,
    _cache_memory: MemoryReservation,
}

impl fmt::Debug for CachedReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedScratchReader")
            .finish_non_exhaustive()
    }
}

impl Read for CachedReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() || self.position >= self.reader.len() {
            return Ok(0);
        }
        let offset = self.position / CHUNK_BYTES as u64 * CHUNK_BYTES as u64;
        if self.cached_offset != Some(offset) {
            self.cached_offset = None;
            // Clear the old length before a short final frame reduces it.
            self.cache.fill(0);
            self.cache.resize(
                (self.reader.len() - offset).min(CHUNK_BYTES as u64) as usize,
                0,
            );
            self.reader.read_exact_at(offset, &mut self.cache)?;
            self.cached_offset = Some(offset);
        }
        let within = (self.position - offset) as usize;
        let bytes = buffer.len().min(self.cache.len() - within);
        buffer[..bytes].copy_from_slice(&self.cache[within..within + bytes]);
        self.position += bytes as u64;
        Ok(bytes)
    }
}

impl Seek for CachedReader {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.position = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
            SeekFrom::End(offset) => self.reader.len().checked_add_signed(offset),
        }
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid scratch run seek"))?;
        Ok(self.position)
    }
}

pub(super) fn protection_error(error: io::Error) -> StableError {
    if let Some(error) = error
        .get_ref()
        .and_then(|cause| cause.downcast_ref::<StableError>())
    {
        return error.clone();
    }
    match error.kind() {
        io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof => {
            corrupt("encrypted external sort run is invalid")
        }
        io::ErrorKind::PermissionDenied => StableError::new(
            "EXTERNAL_SORT_SCRATCH_KEY",
            "encrypted scratch key access denied",
        ),
        _ => io_error(error),
    }
}
