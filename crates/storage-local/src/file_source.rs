use std::fs::File;
use std::io::{Error, ErrorKind};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::positioned_io::{PositionedReadReceipt, read_exact_at};
use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_common::{Digest, Result, StableError};
use cognivium_envelope_immutable::PhysicalReadAt;
use cognivium_resource_governor::{DeviceIoGovernor, IoOutcome, IoRequest, current_io_context};
use cognivium_storage_columnar::{ByteSource, ByteSourceUsage};

use crate::metadata_io;

const VERIFY_BUFFER_BYTES: usize = 128 * 1024;

#[derive(Debug)]
pub(crate) struct FileByteSource {
    file: File,
    length: u64,
    device_io: DeviceIoGovernor,
    read_calls: AtomicU64,
    read_bytes: AtomicU64,
    read_errors: AtomicU64,
    backend_calls: AtomicU64,
    backend_interrupts: AtomicU64,
    backend_short_progress: AtomicU64,
}

impl FileByteSource {
    #[cfg(feature = "metadata-read-scope")]
    pub(crate) fn check_read_operation(&self) -> std::io::Result<()> {
        self.device_io
            .check_operation_available()
            .map_err(governor_error)
    }

    pub(crate) fn physical_backup_input(
        &self,
    ) -> cognivium_storage_columnar::PhysicalBackupInput<'_> {
        cognivium_storage_columnar::PhysicalBackupInput {
            input: &self.file,
            bytes: self.length,
        }
    }

    /// Transfers the exact verified-open descriptor without reopening its name.
    pub(crate) fn into_file(self) -> (File, u64) {
        (self.file, self.length)
    }

    pub(crate) fn open(path: &Path, device_io: DeviceIoGovernor) -> Result<Self> {
        let context = current_io_context();
        let path_metadata = metadata_io::symlink_metadata(path, &device_io, context)?;
        if !path_metadata.file_type().is_file() {
            return Err(corrupt("storage byte source is not a regular file"));
        }
        let file = metadata_io::open_read(path, &device_io, context)?;
        let metadata = metadata_io::file_metadata(&file, &device_io, context)?;
        if !metadata.file_type().is_file() {
            return Err(corrupt("opened storage byte source is not a regular file"));
        }
        Ok(Self {
            file,
            length: metadata.len(),
            device_io,
            read_calls: AtomicU64::new(0),
            read_bytes: AtomicU64::new(0),
            read_errors: AtomicU64::new(0),
            backend_calls: AtomicU64::new(0),
            backend_interrupts: AtomicU64::new(0),
            backend_short_progress: AtomicU64::new(0),
        })
    }

    fn read_exact_at_inner(
        &self,
        offset: u64,
        buffer: &mut [u8],
        observer: Option<&ReadOperationObserver>,
    ) -> std::io::Result<()> {
        increment(&self.read_calls, 1);
        let requested = buffer.len();
        let requested_u64 = u64::try_from(requested)
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "file source length overflow"))?;
        let mut operation = PositionedReadReceipt::default();
        let result = self.read_chunks(offset, buffer, requested_u64, &mut operation);
        if let Some(observer) = observer {
            observer.record_source(requested, operation.bytes, result.is_err(), Some(operation));
        }
        result
    }

    fn read_chunks(
        &self,
        offset: u64,
        mut buffer: &mut [u8],
        requested: u64,
        operation: &mut PositionedReadReceipt,
    ) -> std::io::Result<()> {
        if offset
            .checked_add(requested)
            .is_none_or(|end| end > self.length)
        {
            return self.fail(Error::new(
                ErrorKind::UnexpectedEof,
                "file source range exceeds its fixed length",
            ));
        }
        let mut position = offset;
        while !buffer.is_empty() {
            let chunk_length = buffer
                .len()
                .min(self.device_io.config().max_request_bytes as usize);
            let context = current_io_context();
            let permit = match self
                .device_io
                .acquire_default(IoRequest::read(
                    context.class,
                    context.workload,
                    chunk_length as u64,
                ))
                .map_err(governor_error)
            {
                Ok(permit) => permit,
                Err(error) => return self.fail(error),
            };
            let (chunk, rest) = buffer.split_at_mut(chunk_length);
            let (receipt, result) = match read_exact_at(&self.file, position, chunk) {
                Ok(receipt) => (receipt, Ok(())),
                Err(error) => {
                    let receipt = error.receipt();
                    (receipt, Err(error.into_io_error()))
                }
            };
            merge_receipt(operation, receipt);
            self.record_receipt(receipt);
            let outcome = if result.is_ok() {
                IoOutcome::Success
            } else {
                IoOutcome::Failed
            };
            permit
                .finish(receipt.bytes, outcome)
                .map_err(governor_error)
                .or_else(|error| self.fail(error))?;
            result.or_else(|error| self.fail(error))?;
            position = position.checked_add(chunk_length as u64).ok_or_else(|| {
                Error::new(ErrorKind::InvalidInput, "file source offset overflow")
            })?;
            buffer = rest;
        }
        Ok(())
    }

    fn fail(&self, error: Error) -> std::io::Result<()> {
        increment(&self.read_errors, 1);
        Err(error)
    }

    fn record_receipt(&self, receipt: PositionedReadReceipt) {
        increment(&self.read_bytes, receipt.bytes);
        increment(&self.backend_calls, receipt.backend_calls);
        increment(&self.backend_interrupts, receipt.interrupts);
        increment(&self.backend_short_progress, receipt.short_progress);
    }
}

impl ByteSource for FileByteSource {
    fn len(&self) -> u64 {
        self.length
    }

    fn contiguous_scan_limit(&self) -> usize {
        usize::try_from(self.device_io.config().max_request_bytes).unwrap_or(usize::MAX)
    }

    fn check_buffered_scan_group(&self) -> std::io::Result<()> {
        self.device_io
            .check_operation_available()
            .map_err(governor_error)
    }

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        self.read_exact_at_inner(offset, buffer, None)
    }

    fn read_exact_at_observed(
        &self,
        offset: u64,
        buffer: &mut [u8],
        observer: &ReadOperationObserver,
    ) -> std::io::Result<()> {
        self.read_exact_at_inner(offset, buffer, Some(observer))
    }

    fn backend_name(&self) -> &'static str {
        "file-positioned"
    }

    fn usage(&self) -> ByteSourceUsage {
        ByteSourceUsage {
            read_calls: self.read_calls.load(Ordering::Relaxed),
            read_bytes: self.read_bytes.load(Ordering::Relaxed),
            read_errors: self.read_errors.load(Ordering::Relaxed),
            backend_calls: self.backend_calls.load(Ordering::Relaxed),
            backend_interrupts: self.backend_interrupts.load(Ordering::Relaxed),
            backend_short_progress: self.backend_short_progress.load(Ordering::Relaxed),
        }
    }
}

impl PhysicalReadAt for FileByteSource {
    fn physical_len(&self) -> std::io::Result<u64> {
        Ok(self.length)
    }

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        ByteSource::read_exact_at(self, offset, buffer)
    }
}

fn merge_receipt(total: &mut PositionedReadReceipt, value: PositionedReadReceipt) {
    total.backend_calls = total.backend_calls.saturating_add(value.backend_calls);
    total.bytes = total.bytes.saturating_add(value.bytes);
    total.interrupts = total.interrupts.saturating_add(value.interrupts);
    total.short_progress = total.short_progress.saturating_add(value.short_progress);
}

fn increment(counter: &AtomicU64, amount: u64) {
    if amount == 0 {
        return;
    }
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}

#[cfg(test)]
pub(crate) fn open_verified(
    path: &Path,
    expected_bytes: u64,
    expected_digest: &Digest,
    expected_crc32: u32,
    maximum_bytes: usize,
) -> Result<Arc<dyn ByteSource>> {
    let governor = DeviceIoGovernor::new(Default::default())?;
    open_verified_with_governor(
        path,
        expected_bytes,
        expected_digest,
        expected_crc32,
        maximum_bytes,
        &governor,
    )
}

pub(crate) fn open_verified_with_governor(
    path: &Path,
    expected_bytes: u64,
    expected_digest: &Digest,
    expected_crc32: u32,
    maximum_bytes: usize,
    governor: &DeviceIoGovernor,
) -> Result<Arc<dyn ByteSource>> {
    let _context = cognivium_resource_governor::IoContext::commit_recovery().enter()?;
    let source = open_bounded_with_governor(path, expected_bytes, maximum_bytes, governor)?;
    let mut hasher = blake3::Hasher::new();
    let mut crc = cognivium_common::checksum::Hasher::new();
    let mut offset = 0u64;
    let mut buffer = vec![0u8; VERIFY_BUFFER_BYTES.min(maximum_bytes.max(1))];
    while offset < source.len() {
        let remaining = source.len() - offset;
        let requested = buffer
            .len()
            .min(usize::try_from(remaining).map_err(|_| limit("storage file length overflow"))?);
        source
            .read_exact_at(offset, &mut buffer[..requested])
            .map_err(io_error)?;
        hasher.update(&buffer[..requested]);
        crc.update(&buffer[..requested]);
        offset = offset
            .checked_add(requested as u64)
            .ok_or_else(|| limit("storage checksum offset overflow"))?;
    }
    let actual_digest = Digest {
        algorithm: "blake3".into(),
        value: hasher.finalize().to_hex().to_string(),
    };
    if &actual_digest != expected_digest || crc.finalize() != expected_crc32 {
        return Err(corrupt("storage file checksum does not match its binding"));
    }
    Ok(source)
}

#[cfg(test)]
pub(crate) fn open_bounded(
    path: &Path,
    expected_bytes: u64,
    maximum_bytes: usize,
) -> Result<Arc<dyn ByteSource>> {
    let governor = DeviceIoGovernor::new(Default::default())?;
    open_bounded_with_governor(path, expected_bytes, maximum_bytes, &governor)
}

pub(crate) fn open_bounded_with_governor(
    path: &Path,
    expected_bytes: u64,
    maximum_bytes: usize,
    governor: &DeviceIoGovernor,
) -> Result<Arc<dyn ByteSource>> {
    let source = Arc::new(FileByteSource::open(path, governor.clone())?);
    if source.len() != expected_bytes
        || usize::try_from(source.len())
            .ok()
            .is_none_or(|length| length > maximum_bytes)
    {
        return Err(corrupt("storage file size does not match its binding"));
    }
    Ok(source)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_LIMIT", message)
}

fn io_error(error: std::io::Error) -> StableError {
    StableError::new("IO_ERROR", error.to_string())
}

fn governor_error(error: StableError) -> Error {
    let kind = match error.code.as_str() {
        "IO_ADMISSION_TIMEOUT" => ErrorKind::TimedOut,
        "IO_REQUEST_LIMIT" => ErrorKind::InvalidInput,
        _ if error.retryable => ErrorKind::WouldBlock,
        _ => ErrorKind::Other,
    };
    Error::new(kind, error)
}

#[cfg(test)]
mod performance;
#[cfg(test)]
mod scan_tests;

#[cfg(test)]
mod tests {
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::sync::Arc;
    use std::thread;

    use cognivium_storage_columnar::read_source_bytes;

    use super::*;

    #[test]
    fn observed_file_request_reports_exact_chunked_backend_progress() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("observed.segment");
        let bytes = vec![0x5a; 8_192];
        fs::write(&path, &bytes).unwrap();
        let governor = DeviceIoGovernor::new(cognivium_resource_governor::IoGovernorConfig {
            max_request_bytes: 1_024,
            ..Default::default()
        })
        .unwrap();
        let source = FileByteSource::open(&path, governor).unwrap();
        let success = ReadOperationObserver::new();
        let mut output = vec![0; 4_096];
        source
            .read_exact_at_observed(512, &mut output, &success)
            .unwrap();
        assert_eq!(output, bytes[512..4_608]);
        let receipt = success.receipt();
        assert_eq!(receipt.source_calls, 1);
        assert_eq!(receipt.source_requested_bytes, 4_096);
        assert_eq!(receipt.source_completed_bytes, 4_096);
        assert_eq!(receipt.backend.unwrap().backend_calls, 4);
        assert_eq!(receipt.backend.unwrap().bytes, 4_096);

        let failure = ReadOperationObserver::new();
        assert_eq!(
            source
                .read_exact_at_observed(8_000, &mut [0; 512], &failure)
                .unwrap_err()
                .kind(),
            ErrorKind::UnexpectedEof
        );
        let receipt = failure.receipt();
        assert_eq!(receipt.source_errors, 1);
        assert_eq!(receipt.source_completed_bytes, 0);
        assert_eq!(receipt.backend.unwrap(), PositionedReadReceipt::default());
    }

    #[test]
    fn positioned_source_is_concurrent_and_pins_the_opened_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("active.segment");
        let pinned_path = directory.path().join("pinned.segment");
        let bytes = (0..200_000)
            .map(|value| (value % 251) as u8)
            .collect::<Vec<_>>();
        fs::write(&path, &bytes).unwrap();
        let governor = DeviceIoGovernor::new(cognivium_resource_governor::IoGovernorConfig {
            max_inflight_operations: 4,
            max_inflight_bytes: 4 * 1024,
            max_request_bytes: 1024,
            ..Default::default()
        })
        .unwrap();
        let source = open_verified_with_governor(
            &path,
            bytes.len() as u64,
            &Digest::blake3(&bytes),
            cognivium_common::checksum::hash(&bytes),
            bytes.len(),
            &governor,
        )
        .unwrap();
        assert_eq!(source.backend_name(), "file-positioned");
        let verified = governor.snapshot().unwrap();
        assert_eq!(
            verified.classes[&cognivium_resource_governor::IoClass::CommitRecovery]
                .completed_bytes_total,
            bytes.len() as u64
        );

        let mut threads = Vec::new();
        for index in 0..8usize {
            let source = Arc::clone(&source);
            let expected = bytes.clone();
            threads.push(thread::spawn(move || {
                let offset = index * 997;
                let actual = read_source_bytes(source.as_ref(), offset as u64, 4_096).unwrap();
                assert_eq!(&*actual, &expected[offset..offset + 4_096]);
            }));
        }
        for handle in threads {
            handle.join().unwrap();
        }

        fs::rename(&path, &pinned_path).unwrap();
        fs::write(&path, vec![0xff; bytes.len()]).unwrap();
        assert_eq!(
            &*read_source_bytes(source.as_ref(), 0, 4_096).unwrap(),
            &bytes[..4_096]
        );
        let source_usage = source.usage();
        assert!(source_usage.read_calls >= 10);
        assert!(source_usage.backend_calls > source_usage.read_calls);
        assert_eq!(source_usage.backend_interrupts, 0);
        assert_eq!(source_usage.backend_short_progress, 0);
        assert_eq!(source_usage.read_errors, 0);

        OpenOptions::new()
            .write(true)
            .open(&pinned_path)
            .unwrap()
            .set_len(16)
            .unwrap();
        assert_eq!(
            source.read_exact_at(32, &mut [0; 64]).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        assert_eq!(source.usage().read_errors, 1);
        assert_eq!(source.usage().backend_calls, source_usage.backend_calls + 1);
        let usage = governor.snapshot().unwrap();
        let interactive = &usage.classes[&cognivium_resource_governor::IoClass::Interactive];
        assert!(interactive.completed_total >= 36);
        assert_eq!(interactive.failed_total, 1);
        assert_eq!(usage.inflight_operations, 0);
        assert_eq!(usage.inflight_bytes, 0);
    }

    #[test]
    fn verification_rejects_symlink_size_and_checksum_changes() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("artifact");
        let bytes = b"verified artifact bytes";
        fs::write(&path, bytes).unwrap();
        let digest = Digest::blake3(bytes);
        let crc = cognivium_common::checksum::hash(bytes);
        assert_eq!(
            open_verified(&path, bytes.len() as u64 + 1, &digest, crc, 1_000)
                .unwrap_err()
                .code,
            "STORAGE_CORRUPT"
        );
        assert_eq!(
            open_verified(
                &path,
                bytes.len() as u64,
                &Digest::blake3(b"other"),
                crc,
                1_000
            )
            .unwrap_err()
            .code,
            "STORAGE_CORRUPT"
        );

        let link = directory.path().join("artifact-link");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert_eq!(
            open_verified(&link, bytes.len() as u64, &digest, crc, 1_000)
                .unwrap_err()
                .code,
            "STORAGE_CORRUPT"
        );

        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"changed").unwrap();
        assert_eq!(
            open_verified(&path, bytes.len() as u64, &digest, crc, 1_000)
                .unwrap_err()
                .code,
            "STORAGE_CORRUPT"
        );
    }
}
