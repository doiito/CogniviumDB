use std::fs::{self, File};
use std::io::{Error, ErrorKind};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::positioned_io::{PositionedReadReceipt, read_exact_at};
use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{ArtifactByteSource, ArtifactSourceUsage};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, IoOutcome, IoRequest, current_io_context_or,
};

use crate::range_metrics::ArtifactRangeReadMetrics;
use crate::{error, io, io_error};

pub(crate) const VERIFY_BUFFER_BYTES: usize = 128 * 1024;
pub(crate) const VERIFY_WORKING_MEMORY_BYTES: usize = 2 * VERIFY_BUFFER_BYTES;

#[derive(Debug)]
pub(crate) struct GovernedArtifactSource {
    _owner: Option<Arc<dyn std::fmt::Debug + Send + Sync>>,
    file: File,
    length: u64,
    device_io: DeviceIoGovernor,
    fallback_context: IoContext,
    range_metrics: ArtifactRangeReadMetrics,
    read_calls: AtomicU64,
    read_bytes: AtomicU64,
    read_errors: AtomicU64,
    backend_calls: AtomicU64,
    backend_interrupts: AtomicU64,
    backend_short_progress: AtomicU64,
}

impl GovernedArtifactSource {
    pub(crate) fn open(
        path: &Path,
        expected_length: u64,
        device_io: DeviceIoGovernor,
        fallback_context: IoContext,
        range_metrics: ArtifactRangeReadMetrics,
    ) -> Result<Self> {
        let path_metadata =
            io::metadata(&device_io, fallback_context, || fs::symlink_metadata(path))?;
        if path_metadata.file_type().is_symlink()
            || !path_metadata.file_type().is_file()
            || path_metadata.len() != expected_length
        {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "range artifact source type or length does not match its manifest",
            ));
        }
        let file = io::metadata(&device_io, fallback_context, || File::open(path))?;
        let opened = io::metadata(&device_io, fallback_context, || file.metadata())?;
        if !opened.file_type().is_file() || opened.len() != expected_length {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "opened range artifact source changed before verification",
            ));
        }
        Ok(Self {
            _owner: None,
            file,
            length: expected_length,
            device_io,
            fallback_context,
            range_metrics,
            read_calls: AtomicU64::new(0),
            read_bytes: AtomicU64::new(0),
            read_errors: AtomicU64::new(0),
            backend_calls: AtomicU64::new(0),
            backend_interrupts: AtomicU64::new(0),
            backend_short_progress: AtomicU64::new(0),
        })
    }

    pub(crate) fn with_owner<T: std::fmt::Debug + Send + Sync + 'static>(
        mut self,
        owner: Arc<T>,
    ) -> Self {
        self._owner = Some(owner);
        self
    }

    pub(crate) fn verify_digest(&self, expected: &Digest) -> Result<()> {
        let mut buffer = vec![
            0_u8;
            VERIFY_BUFFER_BYTES.min(
                usize::try_from(self.length)
                    .unwrap_or(VERIFY_BUFFER_BYTES)
                    .max(1),
            )
        ];
        let mut hasher = blake3::Hasher::new();
        let mut offset = 0_u64;
        while offset < self.length {
            let remaining = self.length - offset;
            let requested =
                buffer.len().min(usize::try_from(remaining).map_err(|_| {
                    error("ARTIFACT_LIMIT", "artifact length exceeds address space")
                })?);
            self.read_exact_at(offset, &mut buffer[..requested])
                .map_err(io_error)?;
            hasher.update(&buffer[..requested]);
            offset = offset
                .checked_add(requested as u64)
                .ok_or_else(|| error("ARTIFACT_LIMIT", "artifact digest offset overflow"))?;
        }
        let actual = Digest {
            algorithm: "blake3".into(),
            value: hasher.finalize().to_hex().to_string(),
        };
        if &actual != expected {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "range artifact source digest does not match its manifest",
            ));
        }
        Ok(())
    }

    fn read_inner(&self, offset: u64, mut output: &mut [u8]) -> std::io::Result<()> {
        let requested = u64::try_from(output.len())
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "artifact read length overflow"))?;
        if offset
            .checked_add(requested)
            .is_none_or(|end| end > self.length)
        {
            return Err(Error::new(
                ErrorKind::UnexpectedEof,
                "artifact read range exceeds its fixed length",
            ));
        }
        let mut position = offset;
        while !output.is_empty() {
            let chunk_length = output
                .len()
                .min(self.device_io.config().max_request_bytes as usize);
            let context = current_io_context_or(self.fallback_context);
            let permit = self
                .device_io
                .acquire_default(IoRequest::read(
                    context.class,
                    context.workload,
                    chunk_length as u64,
                ))
                .map_err(governor_error)?;
            let (chunk, rest) = output.split_at_mut(chunk_length);
            let (receipt, result) = match read_exact_at(&self.file, position, chunk) {
                Ok(receipt) => (receipt, Ok(())),
                Err(error) => {
                    let receipt = error.receipt();
                    (receipt, Err(error.into_io_error()))
                }
            };
            self.record_receipt(receipt, result.is_err());
            let outcome = if result.is_ok() {
                IoOutcome::Success
            } else {
                IoOutcome::Failed
            };
            permit
                .finish(receipt.bytes, outcome)
                .map_err(governor_error)?;
            result?;
            position = position.checked_add(chunk_length as u64).ok_or_else(|| {
                Error::new(ErrorKind::InvalidInput, "artifact read offset overflow")
            })?;
            output = rest;
        }
        Ok(())
    }

    fn record_receipt(&self, receipt: PositionedReadReceipt, failed: bool) {
        increment(&self.read_bytes, receipt.bytes);
        increment(&self.backend_calls, receipt.backend_calls);
        increment(&self.backend_interrupts, receipt.interrupts);
        increment(&self.backend_short_progress, receipt.short_progress);
        self.range_metrics.record_backend(receipt, failed);
    }
}

impl ArtifactByteSource for GovernedArtifactSource {
    fn len(&self) -> u64 {
        self.length
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> std::io::Result<()> {
        increment(&self.read_calls, 1);
        self.range_metrics.record_logical_call();
        self.read_inner(offset, output).inspect_err(|_| {
            increment(&self.read_errors, 1);
            self.range_metrics.record_logical_error();
        })
    }

    fn backend_name(&self) -> &'static str {
        "governed_file_positioned"
    }

    fn usage(&self) -> ArtifactSourceUsage {
        ArtifactSourceUsage {
            read_calls: self.read_calls.load(Ordering::Relaxed),
            read_bytes: self.read_bytes.load(Ordering::Relaxed),
            read_errors: self.read_errors.load(Ordering::Relaxed),
            backend_calls: self.backend_calls.load(Ordering::Relaxed),
            backend_interrupts: self.backend_interrupts.load(Ordering::Relaxed),
            backend_short_progress: self.backend_short_progress.load(Ordering::Relaxed),
        }
    }
}

fn increment(counter: &AtomicU64, amount: u64) {
    if amount == 0 {
        return;
    }
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}

fn governor_error(value: StableError) -> Error {
    let kind = match value.code.as_str() {
        "IO_ADMISSION_TIMEOUT" => ErrorKind::TimedOut,
        "IO_REQUEST_LIMIT" => ErrorKind::InvalidInput,
        _ if value.retryable => ErrorKind::WouldBlock,
        _ => ErrorKind::Other,
    };
    Error::new(kind, value)
}

#[cfg(test)]
mod tests {
    use cognivium_resource_governor::{IoClass, IoGovernorConfig, WorkloadId};

    use super::*;

    #[test]
    fn governed_artifact_source_reports_logical_backend_and_device_layers() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("artifact.bin");
        let bytes = (0..5_000)
            .map(|value| (value % 251) as u8)
            .collect::<Vec<_>>();
        fs::write(&path, &bytes).unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig {
            max_inflight_operations: 2,
            max_inflight_bytes: 2_048,
            max_request_bytes: 1_024,
            ..IoGovernorConfig::default()
        })
        .unwrap();
        let range_metrics = ArtifactRangeReadMetrics::default();
        let source = GovernedArtifactSource::open(
            &path,
            bytes.len() as u64,
            governor.clone(),
            IoContext::interactive(WorkloadId(7)),
            range_metrics.clone(),
        )
        .unwrap();
        let before = governor.snapshot().unwrap();
        let mut output = vec![0; 4_096];
        source.read_exact_at(128, &mut output).unwrap();
        assert_eq!(&output, &bytes[128..128 + 4_096]);
        assert_eq!(
            source.usage(),
            ArtifactSourceUsage {
                read_calls: 1,
                read_bytes: 4_096,
                read_errors: 0,
                backend_calls: 4,
                backend_interrupts: 0,
                backend_short_progress: 0,
            }
        );
        let device = governor.snapshot().unwrap();
        assert_eq!(
            device.classes[&IoClass::Interactive]
                .completed_total
                .saturating_sub(before.classes[&IoClass::Interactive].completed_total),
            4
        );
        assert_eq!(
            device.classes[&IoClass::Interactive]
                .completed_bytes_total
                .saturating_sub(before.classes[&IoClass::Interactive].completed_bytes_total),
            4_096
        );
        assert_eq!(device.inflight_operations, 0);
        assert_eq!(device.inflight_bytes, 0);
        assert_eq!(
            range_metrics.snapshot(),
            crate::ArtifactRangeReadSnapshot {
                logical_calls: 1,
                logical_bytes: 4_096,
                logical_errors: 0,
                backend_calls: 4,
                backend_interrupts: 0,
                backend_short_progress: 0,
                backend_failures: 0,
            }
        );

        assert_eq!(
            source
                .read_exact_at(bytes.len() as u64, &mut [0; 1])
                .unwrap_err()
                .kind(),
            ErrorKind::UnexpectedEof
        );
        assert_eq!(
            range_metrics.snapshot(),
            crate::ArtifactRangeReadSnapshot {
                logical_calls: 2,
                logical_bytes: 4_096,
                logical_errors: 1,
                backend_calls: 4,
                backend_interrupts: 0,
                backend_short_progress: 0,
                backend_failures: 0,
            }
        );

        File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(16)
            .unwrap();
        let before_failure = governor.snapshot().unwrap();
        assert_eq!(
            source.read_exact_at(32, &mut [0; 64]).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        let usage = source.usage();
        assert_eq!(usage.read_errors, 2);
        assert_eq!(usage.backend_calls, 5);
        assert_eq!(usage.read_bytes, 4_096);
        assert_eq!(
            range_metrics.snapshot(),
            crate::ArtifactRangeReadSnapshot {
                logical_calls: 3,
                logical_bytes: 4_096,
                logical_errors: 2,
                backend_calls: 5,
                backend_interrupts: 0,
                backend_short_progress: 0,
                backend_failures: 1,
            }
        );
        assert_eq!(
            governor.snapshot().unwrap().classes[&IoClass::Interactive]
                .failed_total
                .saturating_sub(before_failure.classes[&IoClass::Interactive].failed_total),
            1
        );
        drop(source);
        assert_eq!(range_metrics.snapshot().backend_calls, 5);
    }

    #[test]
    fn governor_rejection_is_not_reported_as_a_backend_failure() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("artifact.bin");
        fs::write(&path, [7_u8; 32]).unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig {
            max_inflight_operations: 1,
            max_inflight_bytes: 1_024,
            max_request_bytes: 1_024,
            max_queued_operations: 1,
            default_wait_millis: 1,
            ..IoGovernorConfig::default()
        })
        .unwrap();
        let range_metrics = ArtifactRangeReadMetrics::default();
        let source = GovernedArtifactSource::open(
            &path,
            32,
            governor.clone(),
            IoContext::interactive(WorkloadId(9)),
            range_metrics.clone(),
        )
        .unwrap();
        let blocker = governor
            .acquire_default(IoRequest::new(IoClass::Interactive, WorkloadId(8), 1_024))
            .unwrap();
        assert_eq!(
            source.read_exact_at(0, &mut [0; 1]).unwrap_err().kind(),
            ErrorKind::TimedOut
        );
        assert_eq!(
            range_metrics.snapshot(),
            crate::ArtifactRangeReadSnapshot {
                logical_calls: 1,
                logical_bytes: 0,
                logical_errors: 1,
                backend_calls: 0,
                backend_interrupts: 0,
                backend_short_progress: 0,
                backend_failures: 0,
            }
        );
        drop(blocker);
    }
}
