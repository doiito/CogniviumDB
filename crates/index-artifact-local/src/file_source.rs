use std::fs::{self, File};
use std::io::{Error, ErrorKind};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{ArtifactByteSource, ArtifactSourceUsage};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, IoOutcome, IoRequest, current_io_context_or,
};

use crate::{error, io, io_error};

pub(crate) const VERIFY_BUFFER_BYTES: usize = 128 * 1024;
pub(crate) const VERIFY_WORKING_MEMORY_BYTES: usize = 2 * VERIFY_BUFFER_BYTES;

#[derive(Debug)]
pub(crate) struct GovernedArtifactSource {
    file: File,
    length: u64,
    device_io: DeviceIoGovernor,
    fallback_context: IoContext,
    read_calls: AtomicU64,
    read_bytes: AtomicU64,
    read_errors: AtomicU64,
}

impl GovernedArtifactSource {
    pub(crate) fn open(
        path: &Path,
        expected_length: u64,
        device_io: DeviceIoGovernor,
        fallback_context: IoContext,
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
            file,
            length: expected_length,
            device_io,
            fallback_context,
            read_calls: AtomicU64::new(0),
            read_bytes: AtomicU64::new(0),
            read_errors: AtomicU64::new(0),
        })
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
                .acquire_default(IoRequest::new(
                    context.class,
                    context.workload,
                    chunk_length as u64,
                ))
                .map_err(governor_error)?;
            let (chunk, rest) = output.split_at_mut(chunk_length);
            let mut remaining = chunk;
            let mut actual = 0_u64;
            let result = loop {
                match self.file.read_at(remaining, position) {
                    Ok(0) => {
                        break Err(Error::new(
                            ErrorKind::UnexpectedEof,
                            "artifact source was truncated after open",
                        ));
                    }
                    Ok(read) => {
                        actual = actual.saturating_add(read as u64);
                        self.read_bytes.fetch_add(read as u64, Ordering::Relaxed);
                        position = position.checked_add(read as u64).ok_or_else(|| {
                            Error::new(ErrorKind::InvalidInput, "artifact read offset overflow")
                        })?;
                        remaining = &mut remaining[read..];
                        if remaining.is_empty() {
                            break Ok(());
                        }
                    }
                    Err(value) if value.kind() == ErrorKind::Interrupted => {}
                    Err(value) => break Err(value),
                }
            };
            let outcome = if result.is_ok() {
                IoOutcome::Success
            } else {
                IoOutcome::Failed
            };
            permit.finish(actual, outcome).map_err(governor_error)?;
            result?;
            output = rest;
        }
        Ok(())
    }
}

impl ArtifactByteSource for GovernedArtifactSource {
    fn len(&self) -> u64 {
        self.length
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> std::io::Result<()> {
        self.read_calls.fetch_add(1, Ordering::Relaxed);
        self.read_inner(offset, output).inspect_err(|_| {
            self.read_errors.fetch_add(1, Ordering::Relaxed);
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
        }
    }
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
