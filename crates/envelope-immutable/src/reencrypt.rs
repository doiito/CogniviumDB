use std::fmt;
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};

use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_envelope_crypto::{KeyProvider, MAX_KEY_ID_BYTES, ObjectIdentity, ObjectKind};
use zeroize::Zeroizing;

use crate::{
    CHUNK_BYTES, EncryptedReader, EncryptedSink, ImmutableBinding, PhysicalReadAt,
    READER_OPEN_MEMORY_BYTES, READER_READ_MEMORY_BYTES, READER_STEADY_MEMORY_BYTES,
    WRITER_MEMORY_BYTES,
};

const OPEN_PEAK_BYTES: usize = READER_STEADY_MEMORY_BYTES + READER_OPEN_MEMORY_BYTES;
const WRITER_WITH_DEQUE_BYTES: usize =
    WRITER_MEMORY_BYTES + std::mem::size_of::<Zeroizing<Vec<u8>>>();
const TRANSFER_PEAK_BYTES: usize =
    READER_STEADY_MEMORY_BYTES + READER_READ_MEMORY_BYTES + WRITER_WITH_DEQUE_BYTES;

/// Fixed caller admission required for one immutable key-rotation copy. The
/// charge covers the reader/writer overlap and one zeroized transfer block.
pub const REENCRYPT_MEMORY_BYTES: usize = CHUNK_BYTES
    + if OPEN_PEAK_BYTES > TRANSFER_PEAK_BYTES {
        OPEN_PEAK_BYTES
    } else {
        TRANSFER_PEAK_BYTES
    };

/// Independently trusted expectations for one key-rotation copy. The source
/// binding must come from an authenticated parent manifest; the target remains
/// unpublished until its physical owner commits the returned binding.
pub struct ReencryptRequest<'a> {
    pub source_key_id: &'a str,
    pub source_identity: ObjectIdentity,
    pub source_binding: ImmutableBinding,
    pub target_key_id: &'a str,
    pub target_identity: ObjectIdentity,
    pub max_logical_bytes: u64,
}

impl fmt::Debug for ReencryptRequest<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReencryptRequest")
            .field("object_kind", &self.source_identity.kind)
            .field("generation", &self.source_identity.generation)
            .field("logical_bytes", &self.source_binding.logical_bytes)
            .finish_non_exhaustive()
    }
}

/// Fully authenticate an immutable source, then stream its plaintext directly
/// into a fresh encrypted staging object. No binding is returned unless the
/// target has the exact source logical length and digest.
pub fn reencrypt_immutable<R, F>(
    source: R,
    target: F,
    provider: &dyn KeyProvider,
    request: ReencryptRequest<'_>,
    memory: &SharedMemoryBudget,
) -> io::Result<(F, ImmutableBinding)>
where
    R: PhysicalReadAt,
    F: Read + Write + Seek,
{
    reencrypt_immutable_until(
        source,
        target,
        provider,
        request,
        memory,
        Deadline::unbounded(),
    )
}

/// Reencrypts one immutable object while observing one absolute deadline
/// before and after provider work and between every fixed-size transfer block.
/// The deadline cannot interrupt an in-flight provider or backend call; those
/// owners retain their own per-operation timeouts.
pub fn reencrypt_immutable_until<R, F>(
    source: R,
    mut target: F,
    provider: &dyn KeyProvider,
    request: ReencryptRequest<'_>,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> io::Result<(F, ImmutableBinding)>
where
    R: PhysicalReadAt,
    F: Read + Write + Seek,
{
    validate_request(&request)?;
    check_deadline(deadline)?;
    let operation_memory = memory
        .reserve(REENCRYPT_MEMORY_BYTES)
        .map_err(|_| memory_exceeded())?
        .into_prepaid_budget();
    let _transfer_memory = operation_memory
        .reserve(CHUNK_BYTES)
        .map_err(|_| memory_exceeded())?;

    if target.seek(SeekFrom::End(0))? != 0 {
        return Err(invalid_request());
    }
    target.seek(SeekFrom::Start(0))?;
    check_deadline(deadline)?;

    let reader = EncryptedReader::open(
        DeadlineSource {
            inner: source,
            deadline,
        },
        provider,
        request.source_key_id,
        request.source_identity,
        request.source_binding,
        request.max_logical_bytes,
        &operation_memory,
    )?;
    check_deadline(deadline)?;
    let mut sink = EncryptedSink::new(
        target,
        provider,
        request.target_key_id,
        request.target_identity,
        request.source_binding.logical_bytes,
        &operation_memory,
    )?;
    check_deadline(deadline)?;
    let mut buffer = Zeroizing::new([0u8; CHUNK_BYTES]);
    let mut offset = 0u64;
    while offset < reader.len() {
        check_deadline(deadline)?;
        let count = usize::try_from((reader.len() - offset).min(CHUNK_BYTES as u64))
            .map_err(|_| invalid_request())?;
        reader.read_exact_at(offset, &mut buffer[..count])?;
        check_deadline(deadline)?;
        sink.write_all(&buffer[..count])?;
        check_deadline(deadline)?;
        buffer[..count].fill(0);
        offset = offset
            .checked_add(count as u64)
            .ok_or_else(invalid_request)?;
    }
    check_deadline(deadline)?;
    let (target, binding) = sink.finish()?;
    check_deadline(deadline)?;
    if binding.logical_bytes != request.source_binding.logical_bytes
        || binding.logical_digest != request.source_binding.logical_digest
    {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "reencrypted immutable logical binding differs",
        ));
    }
    Ok((target, binding))
}

#[derive(Debug)]
struct DeadlineSource<R> {
    inner: R,
    deadline: Deadline,
}

impl<R: PhysicalReadAt> PhysicalReadAt for DeadlineSource<R> {
    fn physical_len(&self) -> io::Result<u64> {
        check_deadline(self.deadline)?;
        let length = self.inner.physical_len()?;
        check_deadline(self.deadline)?;
        Ok(length)
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        check_deadline(self.deadline)?;
        self.inner.read_exact_at(offset, output)?;
        check_deadline(self.deadline)
    }
}

fn check_deadline(deadline: Deadline) -> io::Result<()> {
    deadline
        .check()
        .map_err(|error| io::Error::new(ErrorKind::TimedOut, error))
}

fn validate_request(request: &ReencryptRequest<'_>) -> io::Result<()> {
    let source = request.source_identity;
    let target = request.target_identity;
    let supported = matches!(
        source.kind,
        ObjectKind::Storage | ObjectKind::Delta | ObjectKind::Index | ObjectKind::RecoveryPack
    );
    if !supported
        || source.database_id == [0; 16]
        || source.object_id == [0; 16]
        || source.generation == 0
        || target.database_id != source.database_id
        || target.security_domain != source.security_domain
        || target.kind != source.kind
        || target.generation != source.generation
        || target.object_id == [0; 16]
        || target.object_id == source.object_id
        || !valid_key_id(request.source_key_id)
        || !valid_key_id(request.target_key_id)
        || request.source_key_id == request.target_key_id
        || request.source_binding.logical_bytes > request.max_logical_bytes
    {
        return Err(invalid_request());
    }
    Ok(())
}

fn valid_key_id(key_id: &str) -> bool {
    !key_id.is_empty()
        && key_id.len() <= MAX_KEY_ID_BYTES
        && key_id.bytes().all(|byte| byte.is_ascii_graphic())
}

fn invalid_request() -> io::Error {
    io::Error::new(
        ErrorKind::InvalidInput,
        "encrypted immutable reencryption request is invalid",
    )
}

fn memory_exceeded() -> io::Error {
    io::Error::new(
        ErrorKind::WouldBlock,
        "encrypted immutable reencryption memory budget exceeded",
    )
}
