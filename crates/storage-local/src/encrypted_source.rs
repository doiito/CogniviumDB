//! Device-governed bridge from authenticated immutable physical files to
//! Columnar/Delta logical offsets. The caller supplies a trusted manifest
//! binding and expected root identity; this module does not publish objects.

use std::io::{self, ErrorKind};
use std::path::Path;
use std::sync::Arc;

use cognivium_common::{Result, SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::{KeyProvider, ObjectIdentity};
use cognivium_envelope_immutable::{EncryptedReader, ImmutableBinding};
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_storage_columnar::{ByteSource, ByteSourceUsage};

use crate::file_source::FileByteSource;

/// All values must come from an authenticated manifest and independently
/// trusted deployment configuration, not from the ciphertext header.
pub struct EncryptedSourceExpectation<'a> {
    pub provider: &'a dyn KeyProvider,
    pub expected_key_id: &'a str,
    pub expected_identity: ObjectIdentity,
    pub binding: ImmutableBinding,
    pub max_logical_bytes: u64,
    pub max_physical_bytes: u64,
    pub memory: &'a SharedMemoryBudget,
}

impl std::fmt::Debug for EncryptedSourceExpectation<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedSourceExpectation")
            .field("max_logical_bytes", &self.max_logical_bytes)
            .field("max_physical_bytes", &self.max_physical_bytes)
            .finish_non_exhaustive()
    }
}

/// Logical plaintext view over a physically encrypted Base or Run. Physical
/// reads retain FileByteSource's per-request device governor and I/O context.
#[derive(Debug)]
pub struct EncryptedStorageByteSource {
    physical: Arc<FileByteSource>,
    reader: EncryptedReader<Arc<FileByteSource>>,
    _historical_key: Option<Arc<crate::historical_keys::HistoricalKeyLease>>,
}

impl EncryptedStorageByteSource {
    pub fn open(
        path: &Path,
        governor: DeviceIoGovernor,
        expected: EncryptedSourceExpectation<'_>,
    ) -> Result<Self> {
        if expected.binding.physical_bytes > expected.max_physical_bytes {
            return Err(StableError::new(
                "STORAGE_LIMIT",
                "encrypted storage physical file exceeds configured limit",
            ));
        }
        let physical = Arc::new(FileByteSource::open(path, governor)?);
        let reader = EncryptedReader::open(
            physical.clone(),
            expected.provider,
            expected.expected_key_id,
            expected.expected_identity,
            expected.binding,
            expected.max_logical_bytes,
            expected.memory,
        )
        .map_err(encrypted_error)?;
        Ok(Self {
            physical,
            reader,
            _historical_key: None,
        })
    }

    pub(crate) fn with_historical_key(
        mut self,
        lease: Option<Arc<crate::historical_keys::HistoricalKeyLease>>,
    ) -> Self {
        self._historical_key = lease;
        self
    }
}

impl ByteSource for EncryptedStorageByteSource {
    #[cfg(feature = "metadata-read-scope")]
    fn read_scope<'a>(
        &'a self,
        memory: cognivium_storage_columnar::SourceReadMemory<'_>,
    ) -> Result<Option<Box<dyn ByteSource + 'a>>> {
        read_scope::create(
            self,
            memory,
            cognivium_envelope_immutable::FrameReadScopePolicy::SingleFrame,
        )
        .map(Some)
    }

    fn physical_backup_input(&self) -> Option<cognivium_storage_columnar::PhysicalBackupInput<'_>> {
        Some(self.physical.physical_backup_input())
    }

    fn len(&self) -> u64 {
        self.reader.len()
    }

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.reader.read_exact_at(offset, buffer)
    }

    fn backend_name(&self) -> &'static str {
        "encrypted-file-positioned"
    }

    fn usage(&self) -> ByteSourceUsage {
        ByteSource::usage(self.physical.as_ref())
    }
}

fn encrypted_error(error: io::Error) -> StableError {
    // Physical reads carry the original governor's typed refusal through io.
    // Do not recategorize that deadline/capacity error as a permanent failure.
    if let Some(stable) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        return stable.clone();
    }
    match error.kind() {
        ErrorKind::WouldBlock => StableError {
            code: "STORAGE_ENCRYPTION_RETRY".into(),
            message: "encrypted storage source is temporarily unavailable".into(),
            retryable: true,
        },
        ErrorKind::PermissionDenied => StableError::new(
            "STORAGE_KEY_DENIED",
            "encrypted storage key access was denied",
        ),
        ErrorKind::InvalidData | ErrorKind::UnexpectedEof => StableError::new(
            "STORAGE_CORRUPT",
            "encrypted storage source does not match its trusted binding",
        ),
        ErrorKind::InvalidInput => StableError::new(
            "STORAGE_LIMIT",
            "encrypted storage source exceeds configured limits",
        ),
        _ => StableError::new("IO_ERROR", "encrypted storage source I/O failed"),
    }
}

#[cfg(test)]
mod tests;

#[cfg(feature = "metadata-read-scope")]
mod read_scope;

#[cfg(all(
    test,
    feature = "metadata-read-scope",
    feature = "metadata-tail-validation"
))]
mod cost_comparison;
