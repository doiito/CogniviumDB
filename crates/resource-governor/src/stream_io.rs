//! Format-neutral, bounded synchronous I/O helpers.
use std::io::{self, IoSlice, Read, Seek, SeekFrom, Write};

use cognivium_common::{Deadline, Result, StableError, io_errors::stable_io_error as map_io_error};

use crate::{DeviceIoGovernor, IoContext, IoOutcome, IoRequest};

mod deadline_io;
#[cfg(test)]
mod deadline_tests;

#[derive(Debug)]
pub struct GovernedReader<R> {
    inner: R,
    governor: DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
}

#[derive(Debug)]
pub struct GovernedWriter<W> {
    inner: W,
    governor: DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
}

impl<W> GovernedWriter<W> {
    pub fn new(inner: W, governor: DeviceIoGovernor, context: IoContext) -> Self {
        Self {
            inner,
            governor,
            context,
            deadline: None,
        }
    }

    /// Uses one absolute deadline for every write, read, seek, flush and EINTR
    /// retry performed through this staged writable owner. A blocking inner
    /// syscall cannot be interrupted; its work is accounted and a late result
    /// is never returned as timely success.
    pub fn with_deadline(
        inner: W,
        governor: DeviceIoGovernor,
        context: IoContext,
        deadline: Deadline,
    ) -> Self {
        Self {
            inner,
            governor,
            context,
            deadline: Some(deadline),
        }
    }

    pub fn as_inner(&self) -> &W {
        &self.inner
    }

    pub fn into_inner(self) -> W {
        self.inner
    }
}

impl<W: Write> Write for GovernedWriter<W> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let maximum = io_request_limit(&self.governor)?;
        let length = buffer.len().min(maximum);
        let permit = deadline_io::acquire(
            &self.governor,
            IoRequest::write(self.context.class, self.context.workload, length as u64),
            self.deadline,
        )
        .map_err(stable_io_error)?;
        let result = loop {
            if let Err(error) = deadline_io::check(&self.governor, self.deadline) {
                break Err(stable_io_error(error));
            }
            match self.inner.write(&buffer[..length]) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                result => break result,
            }
        };
        let written = finish_write_call(permit, length, result)?;
        deadline_io::check(&self.governor, self.deadline).map_err(stable_io_error)?;
        Ok(written)
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        let maximum = io_request_limit(&self.governor)?;
        let available = buffers.iter().try_fold(0usize, |total, buffer| {
            total.checked_add(buffer.len()).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "vectored byte count overflow")
            })
        })?;
        if available == 0 {
            return Ok(0);
        }
        let length = available.min(maximum);
        let window = iovec_window(buffers, length);
        let permit = deadline_io::acquire(
            &self.governor,
            IoRequest::write(self.context.class, self.context.workload, length as u64),
            self.deadline,
        )
        .map_err(stable_io_error)?;
        let result = loop {
            if let Err(error) = deadline_io::check(&self.governor, self.deadline) {
                break Err(stable_io_error(error));
            }
            match self.inner.write_vectored(&window) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                result => break result,
            }
        };
        let written = finish_write_call(permit, length, result)?;
        deadline_io::check(&self.governor, self.deadline).map_err(stable_io_error)?;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        deadline_io::check(&self.governor, self.deadline).map_err(stable_io_error)?;
        self.governor
            .require_write_allowed()
            .map_err(stable_io_error)?;
        self.inner.flush()?;
        deadline_io::check(&self.governor, self.deadline).map_err(stable_io_error)
    }
}

impl<W: Read> Read for GovernedWriter<W> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let maximum = io_request_limit(&self.governor)?;
        let length = buffer.len().min(maximum);
        let permit = deadline_io::acquire(
            &self.governor,
            IoRequest::read(self.context.class, self.context.workload, length as u64),
            self.deadline,
        )
        .map_err(stable_io_error)?;
        let result = loop {
            if let Err(error) = deadline_io::check(&self.governor, self.deadline) {
                break Err(stable_io_error(error));
            }
            match self.inner.read(&mut buffer[..length]) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                result => break result,
            }
        };
        match result {
            Ok(read) => {
                permit
                    .finish(read as u64, IoOutcome::Success)
                    .map_err(stable_io_error)?;
                deadline_io::check(&self.governor, self.deadline).map_err(stable_io_error)?;
                Ok(read)
            }
            Err(error) => {
                permit
                    .finish(0, IoOutcome::Failed)
                    .map_err(stable_io_error)?;
                Err(error)
            }
        }
    }
}

impl<W: Seek> Seek for GovernedWriter<W> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let permit = deadline_io::acquire(
            &self.governor,
            IoRequest::metadata(self.context.class, self.context.workload),
            self.deadline,
        )
        .map_err(stable_io_error)?;
        let result = loop {
            if let Err(error) = deadline_io::check(&self.governor, self.deadline) {
                break Err(stable_io_error(error));
            }
            match self.inner.seek(position) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                result => break result,
            }
        };
        match result {
            Ok(offset) => {
                permit
                    .finish(0, IoOutcome::Success)
                    .map_err(stable_io_error)?;
                deadline_io::check(&self.governor, self.deadline).map_err(stable_io_error)?;
                Ok(offset)
            }
            Err(error) => {
                permit
                    .finish(0, IoOutcome::Failed)
                    .map_err(stable_io_error)?;
                Err(error)
            }
        }
    }
}

impl<R> GovernedReader<R> {
    pub fn new(inner: R, governor: DeviceIoGovernor, context: IoContext) -> Self {
        Self {
            inner,
            governor,
            context,
            deadline: None,
        }
    }

    /// Uses one absolute deadline for all fragments, seeks and EINTR retries.
    /// Admission also preserves the device wait cap and any stricter outer
    /// operation limits. Blocking inner I/O cannot be interrupted; a late
    /// completion is accounted but is never returned as timely success.
    pub fn with_deadline(
        inner: R,
        governor: DeviceIoGovernor,
        context: IoContext,
        deadline: Deadline,
    ) -> Self {
        Self {
            inner,
            governor,
            context,
            deadline: Some(deadline),
        }
    }

    pub fn as_inner(&self) -> &R {
        &self.inner
    }

    pub fn into_inner(self) -> R {
        self.inner
    }
}

impl<R: Read> Read for GovernedReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let maximum = usize::try_from(self.governor.config().max_request_bytes)
            .map_err(|_| io::Error::other("I/O request limit exceeds usize"))?;
        let length = buffer.len().min(maximum);
        let permit = deadline_io::acquire(
            &self.governor,
            IoRequest::read(self.context.class, self.context.workload, length as u64),
            self.deadline,
        )
        .map_err(stable_io_error)?;
        let result = loop {
            if let Err(error) = deadline_io::check(&self.governor, self.deadline) {
                break Err(stable_io_error(error));
            }
            match self.inner.read(&mut buffer[..length]) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                result => break result,
            }
        };
        match result {
            Ok(read) => {
                permit
                    .finish(read as u64, IoOutcome::Success)
                    .map_err(stable_io_error)?;
                deadline_io::check(&self.governor, self.deadline).map_err(stable_io_error)?;
                Ok(read)
            }
            Err(error) => {
                permit
                    .finish(0, IoOutcome::Failed)
                    .map_err(stable_io_error)?;
                Err(error)
            }
        }
    }
}

impl<R: Seek> Seek for GovernedReader<R> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let permit = deadline_io::acquire(
            &self.governor,
            IoRequest::metadata(self.context.class, self.context.workload),
            self.deadline,
        )
        .map_err(stable_io_error)?;
        let result = loop {
            if let Err(error) = deadline_io::check(&self.governor, self.deadline) {
                break Err(stable_io_error(error));
            }
            match self.inner.seek(position) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                result => break result,
            }
        };
        match result {
            Ok(offset) => {
                permit
                    .finish(0, IoOutcome::Success)
                    .map_err(stable_io_error)?;
                deadline_io::check(&self.governor, self.deadline).map_err(stable_io_error)?;
                Ok(offset)
            }
            Err(error) => {
                permit
                    .finish(0, IoOutcome::Failed)
                    .map_err(stable_io_error)?;
                Err(error)
            }
        }
    }
}

pub fn read_exact(
    reader: &mut impl Read,
    mut buffer: &mut [u8],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let maximum = request_limit(governor)?;
    while !buffer.is_empty() {
        let length = buffer.len().min(maximum);
        let (chunk, rest) = buffer.split_at_mut(length);
        let permit = governor.acquire_default(IoRequest::read(
            context.class,
            context.workload,
            length as u64,
        ))?;
        let mut remaining = chunk;
        let mut actual = 0u64;
        let result = loop {
            match reader.read(remaining) {
                Ok(0) => {
                    break Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "governed stream ended before the requested bytes",
                    ));
                }
                Ok(read) => {
                    actual += read as u64;
                    remaining = &mut remaining[read..];
                    if remaining.is_empty() {
                        break Ok(());
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => break Err(error),
            }
        };
        finish_io(permit, actual, result)?;
        buffer = rest;
    }
    Ok(())
}

pub fn write_all(
    writer: &mut impl Write,
    mut buffer: &[u8],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let maximum = request_limit(governor)?;
    while !buffer.is_empty() {
        let length = buffer.len().min(maximum);
        let (chunk, rest) = buffer.split_at(length);
        let permit = governor.acquire_default(IoRequest::write(
            context.class,
            context.workload,
            length as u64,
        ))?;
        let mut remaining = chunk;
        let mut actual = 0u64;
        let result = loop {
            match writer.write(remaining) {
                Ok(0) => {
                    break Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "governed stream could not complete the requested write",
                    ));
                }
                Ok(written) => {
                    actual += written as u64;
                    remaining = &remaining[written..];
                    if remaining.is_empty() {
                        break Ok(());
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => break Err(error),
            }
        };
        finish_io(permit, actual, result)?;
        buffer = rest;
    }
    Ok(())
}

pub fn write_all_vectored(
    writer: &mut impl Write,
    mut buffers: &mut [IoSlice<'_>],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let maximum = request_limit(governor)?;
    let mut remaining = buffers.iter().try_fold(0usize, |total, buffer| {
        total
            .checked_add(buffer.len())
            .ok_or_else(|| StableError::new("IO_ERROR", "vectored I/O byte count overflow"))
    })?;
    while remaining > 0 {
        let window_bytes = remaining.min(maximum);
        let mut window = iovec_window(buffers, window_bytes);
        let permit = governor.acquire_default(IoRequest::write(
            context.class,
            context.workload,
            window_bytes as u64,
        ))?;
        let mut active = window.as_mut_slice();
        let mut actual = 0usize;
        let result = loop {
            match writer.write_vectored(active) {
                Ok(0) => {
                    break Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "governed vectored stream could not complete the write",
                    ));
                }
                Ok(written) if written <= window_bytes - actual => {
                    actual += written;
                    IoSlice::advance_slices(&mut active, written);
                    if actual == window_bytes {
                        break Ok(());
                    }
                }
                Ok(_) => {
                    break Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "writer exceeded governed vectored buffers",
                    ));
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => break Err(error),
            }
        };
        finish_io(permit, actual as u64, result)?;
        IoSlice::advance_slices(&mut buffers, window_bytes);
        remaining -= window_bytes;
    }
    Ok(())
}

pub fn metadata_operation<T>(
    governor: &DeviceIoGovernor,
    context: IoContext,
    operation: impl FnOnce() -> io::Result<T>,
) -> Result<T> {
    metadata_operation_impl(governor, context, None, operation)
}

/// Governed metadata using the caller's unchanged absolute deadline.
/// A completed syscall is not undone if its result is rejected as late.
pub fn metadata_operation_until<T>(
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
    operation: impl FnOnce() -> io::Result<T>,
) -> Result<T> {
    metadata_operation_impl(governor, context, Some(deadline), operation)
}

fn metadata_operation_impl<T>(
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
    operation: impl FnOnce() -> io::Result<T>,
) -> Result<T> {
    let permit = deadline_io::acquire(
        governor,
        IoRequest::metadata(context.class, context.workload),
        deadline,
    )?;
    deadline_io::check(governor, deadline)?;
    match operation() {
        Ok(value) => {
            permit.finish(0, IoOutcome::Success)?;
            deadline_io::check(governor, deadline)?;
            Ok(value)
        }
        Err(error) => {
            permit.finish(0, IoOutcome::Failed)?;
            Err(io_error(error))
        }
    }
}

pub fn metadata_result_operation<T>(
    governor: &DeviceIoGovernor,
    context: IoContext,
    operation: impl FnOnce() -> Result<T>,
) -> Result<T> {
    metadata_result_operation_impl(governor, context, None, operation)
}

/// Stable-error counterpart of `metadata_operation_until`.
pub fn metadata_result_operation_until<T>(
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
    operation: impl FnOnce() -> Result<T>,
) -> Result<T> {
    metadata_result_operation_impl(governor, context, Some(deadline), operation)
}

fn metadata_result_operation_impl<T>(
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
    operation: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let permit = deadline_io::acquire(
        governor,
        IoRequest::metadata(context.class, context.workload),
        deadline,
    )?;
    deadline_io::check(governor, deadline)?;
    match operation() {
        Ok(value) => {
            permit.finish(0, IoOutcome::Success)?;
            deadline_io::check(governor, deadline)?;
            Ok(value)
        }
        Err(error) => {
            permit.finish(0, IoOutcome::Failed)?;
            Err(error)
        }
    }
}

fn request_limit(governor: &DeviceIoGovernor) -> Result<usize> {
    usize::try_from(governor.config().max_request_bytes)
        .map_err(|_| StableError::new("IO_REQUEST_LIMIT", "I/O request limit exceeds usize"))
}

fn io_request_limit(governor: &DeviceIoGovernor) -> io::Result<usize> {
    request_limit(governor).map_err(stable_io_error)
}

fn finish_write_call(
    permit: crate::IoPermit,
    reserved: usize,
    result: io::Result<usize>,
) -> io::Result<usize> {
    match result {
        Ok(0) => {
            permit
                .finish(0, IoOutcome::Failed)
                .map_err(stable_io_error)?;
            Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "governed writer made no progress",
            ))
        }
        Ok(written) if written <= reserved => {
            permit
                .finish(written as u64, IoOutcome::Success)
                .map_err(stable_io_error)?;
            Ok(written)
        }
        Ok(_) => {
            permit
                .finish(0, IoOutcome::Failed)
                .map_err(stable_io_error)?;
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "writer exceeded governed buffers",
            ))
        }
        Err(error) => {
            permit
                .finish(0, IoOutcome::Failed)
                .map_err(stable_io_error)?;
            Err(error)
        }
    }
}

fn finish_io(permit: crate::IoPermit, actual: u64, result: io::Result<()>) -> Result<()> {
    match result {
        Ok(()) => permit.finish(actual, IoOutcome::Success),
        Err(error) => {
            permit.finish(actual, IoOutcome::Failed)?;
            Err(io_error(error))
        }
    }
}

fn iovec_window<'a>(buffers: &'a [IoSlice<'a>], mut bytes: usize) -> Vec<IoSlice<'a>> {
    let mut window = Vec::with_capacity(buffers.len());
    for buffer in buffers {
        if bytes == 0 {
            break;
        }
        let length = bytes.min(buffer.len());
        if length > 0 {
            window.push(IoSlice::new(&buffer[..length]));
            bytes -= length;
        }
    }
    window
}

fn io_error(error: io::Error) -> StableError {
    map_io_error("IO_ERROR", error)
}

fn stable_io_error(error: StableError) -> io::Error {
    let kind = match error.code.as_str() {
        "IO_ADMISSION_TIMEOUT" => io::ErrorKind::TimedOut,
        "IO_REQUEST_LIMIT" => io::ErrorKind::InvalidInput,
        _ if error.retryable => io::ErrorKind::WouldBlock,
        _ => io::ErrorKind::Other,
    };
    // Preserve the stable error as the source so layered `Read` consumers can
    // recover admission/backpressure semantics instead of flattening them into
    // a generic media I/O error.
    io::Error::new(kind, error)
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::time::Duration;

    use cognivium_common::{Deadline, SharedMemoryBudget};

    use crate::{
        DeviceIoOperationLimits, IoClass, IoGovernorConfig, IoRequestKind,
        OPERATION_OBSERVER_MEMORY_BYTES, WorkloadId,
    };

    use super::*;

    #[derive(Default)]
    struct FlushSpy {
        bytes: Vec<u8>,
        flushes: usize,
    }

    impl Write for FlushSpy {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            self.bytes.extend_from_slice(buffer);
            Ok(buffer.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            self.flushes += 1;
            Ok(())
        }
    }

    #[test]
    fn readonly_observed_stream_rejects_writer_before_touching_inner_bytes() {
        let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
        let base = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let (device, observer) = base
            .observe_read_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 16,
                    maximum_metadata_operations: 2,
                },
                Deadline::after(Duration::from_secs(2)),
            )
            .unwrap();
        let mut writer = GovernedWriter::new(
            FlushSpy::default(),
            device.clone(),
            IoContext::maintenance(),
        );
        assert!(writer.write_all(b"forbidden").is_err());
        assert!(writer.flush().is_err());
        let inner = writer.into_inner();
        assert!(inner.bytes.is_empty());
        assert_eq!(inner.flushes, 0);
        let mut reader = GovernedReader::new(
            io::Cursor::new(b"allowed".to_vec()),
            device,
            IoContext::maintenance(),
        );
        let mut bytes = [0_u8; 7];
        reader.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes, b"allowed");
        let receipt = observer.seal().unwrap();
        assert_eq!(receipt.completed_read_bytes, 7);
        assert_eq!(receipt.completed_write_bytes, 0);
    }

    #[test]
    fn observed_writer_cannot_flush_after_terminal_receipt_is_sealed() {
        let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
        let base = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let (device, observer) = base
            .observe_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 16,
                    maximum_metadata_operations: 2,
                },
                Deadline::after(Duration::from_secs(2)),
            )
            .unwrap();
        let mut writer = GovernedWriter::new(FlushSpy::default(), device, IoContext::maintenance());
        writer.flush().unwrap();
        observer.seal().unwrap();
        assert!(writer.flush().is_err());
        assert_eq!(writer.into_inner().flushes, 1);
    }

    #[derive(Debug)]
    struct ShortReader {
        bytes: Vec<u8>,
        position: usize,
        maximum: usize,
        interrupted: bool,
    }

    impl Read for ShortReader {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if !self.interrupted {
                self.interrupted = true;
                return Err(io::ErrorKind::Interrupted.into());
            }
            if self.position == self.bytes.len() {
                return Ok(0);
            }
            let count = buffer
                .len()
                .min(self.maximum)
                .min(self.bytes.len() - self.position);
            buffer[..count].copy_from_slice(&self.bytes[self.position..self.position + count]);
            self.position += count;
            Ok(count)
        }
    }

    #[derive(Debug)]
    struct ShortWriter {
        bytes: Vec<u8>,
        maximum: usize,
        interrupted: bool,
        write_zero_at: Option<usize>,
    }

    impl Write for ShortWriter {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            self.write_vectored(&[IoSlice::new(buffer)])
        }

        fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
            if !self.interrupted {
                self.interrupted = true;
                return Err(io::ErrorKind::Interrupted.into());
            }
            if self.write_zero_at.is_some_and(|at| self.bytes.len() >= at) {
                return Ok(0);
            }
            let mut written = 0usize;
            for buffer in buffers {
                let count = buffer.len().min(self.maximum - written);
                self.bytes.extend_from_slice(&buffer[..count]);
                written += count;
                if written == self.maximum {
                    break;
                }
            }
            Ok(written)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn governor() -> DeviceIoGovernor {
        DeviceIoGovernor::new(IoGovernorConfig {
            max_inflight_operations: 1,
            max_inflight_bytes: 4,
            max_request_bytes: 4,
            ..Default::default()
        })
        .unwrap()
    }

    #[test]
    fn exact_read_write_vectored_and_metadata_split_without_changing_bytes() {
        let governor = governor();
        let bytes = b"abcdefghij";
        let mut reader = ShortReader {
            bytes: bytes.to_vec(),
            position: 0,
            maximum: 2,
            interrupted: false,
        };
        let mut read = [0u8; 10];
        read_exact(
            &mut reader,
            &mut read,
            &governor,
            IoContext::commit_recovery(),
        )
        .unwrap();
        assert_eq!(&read, bytes);

        let mut scalar = ShortWriter {
            bytes: Vec::new(),
            maximum: 2,
            interrupted: false,
            write_zero_at: None,
        };
        write_all(&mut scalar, bytes, &governor, IoContext::maintenance()).unwrap();
        assert_eq!(scalar.bytes, bytes);

        let mut vectored = ShortWriter {
            bytes: Vec::new(),
            maximum: 3,
            interrupted: false,
            write_zero_at: None,
        };
        let parts: [&[u8]; 4] = [b"ab", b"", b"cdefg", b"hij"];
        write_all_vectored(
            &mut vectored,
            &mut parts.map(IoSlice::new),
            &governor,
            IoContext::bulk(),
        )
        .unwrap();
        assert_eq!(vectored.bytes, bytes);
        assert_eq!(
            metadata_operation(&governor, IoContext::maintenance(), || Ok(7)).unwrap(),
            7
        );

        let snapshot = governor.snapshot().unwrap();
        for class in [IoClass::CommitRecovery, IoClass::Maintenance, IoClass::Bulk] {
            assert_eq!(snapshot.classes[&class].data_admitted_total, 3);
        }
        assert_eq!(
            snapshot.classes[&IoClass::Maintenance].metadata_admitted_total,
            1
        );
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
    }

    #[test]
    fn eof_write_zero_invalid_kind_and_unwind_are_failed_or_cancelled() {
        let governor = governor();
        let mut reader = ShortReader {
            bytes: b"abc".to_vec(),
            position: 0,
            maximum: 2,
            interrupted: true,
        };
        assert_eq!(
            read_exact(
                &mut reader,
                &mut [0; 4],
                &governor,
                IoContext::commit_recovery(),
            )
            .unwrap_err()
            .code,
            "IO_ERROR"
        );
        let mut writer = ShortWriter {
            bytes: Vec::new(),
            maximum: 2,
            interrupted: true,
            write_zero_at: Some(2),
        };
        assert_eq!(
            write_all(&mut writer, b"abcd", &governor, IoContext::maintenance(),)
                .unwrap_err()
                .code,
            "IO_ERROR"
        );
        assert_eq!(writer.bytes, b"ab");
        assert_eq!(
            governor
                .acquire_default(IoRequest {
                    class: IoClass::Interactive,
                    workload: WorkloadId(0),
                    bytes: 1,
                    kind: IoRequestKind::Metadata,
                    direction: crate::IoDirection::Unclassified,
                })
                .unwrap_err()
                .code,
            "IO_REQUEST_LIMIT"
        );
        let unwind = catch_unwind(AssertUnwindSafe(|| {
            let _: Result<()> =
                metadata_operation(&governor, IoContext::interactive(WorkloadId(9)), || {
                    panic!("injected metadata unwind")
                });
        }));
        assert!(unwind.is_err());
        let snapshot = governor.snapshot().unwrap();
        assert_eq!(snapshot.classes[&IoClass::CommitRecovery].failed_total, 1);
        assert_eq!(snapshot.classes[&IoClass::Maintenance].failed_total, 1);
        assert_eq!(snapshot.classes[&IoClass::Interactive].cancelled_total, 1);
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
    }

    #[test]
    fn reader_preserves_stable_admission_error_as_io_source() {
        let governor = DeviceIoGovernor::new(IoGovernorConfig {
            max_inflight_operations: 1,
            max_inflight_bytes: 4,
            max_request_bytes: 4,
            default_wait_millis: 1,
            ..Default::default()
        })
        .unwrap();
        let held = governor
            .acquire_default(IoRequest::new(IoClass::Interactive, WorkloadId(1), 4))
            .unwrap();
        let mut reader = GovernedReader::new(
            io::Cursor::new(b"data"),
            governor.clone(),
            IoContext::commit_recovery(),
        );
        let error = reader.read(&mut [0; 4]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        let stable = error
            .get_ref()
            .and_then(|source| source.downcast_ref::<StableError>())
            .expect("stable admission error source");
        assert_eq!(stable.code, "IO_ADMISSION_TIMEOUT");
        assert!(stable.retryable);
        drop(held);
        let snapshot = governor.snapshot().unwrap();
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
    }

    #[test]
    fn governed_writer_caps_real_calls_and_accounts_short_write_zero_and_stable_errors() {
        let governor = governor();
        let inner = ShortWriter {
            bytes: Vec::new(),
            maximum: 3,
            interrupted: false,
            write_zero_at: None,
        };
        let mut writer = GovernedWriter::new(inner, governor.clone(), IoContext::maintenance());
        writer.write_all(b"abcdefghij").unwrap();
        assert_eq!(writer.into_inner().bytes, b"abcdefghij");

        let inner = ShortWriter {
            bytes: Vec::new(),
            maximum: 4,
            interrupted: true,
            write_zero_at: Some(0),
        };
        let mut writer = GovernedWriter::new(inner, governor.clone(), IoContext::bulk());
        assert_eq!(
            writer.write(b"failure").unwrap_err().kind(),
            io::ErrorKind::WriteZero
        );
        let expected = StableError {
            code: "METADATA_TEST".into(),
            message: "preserve component error".into(),
            retryable: true,
        };
        assert_eq!(
            metadata_result_operation(&governor, IoContext::interactive(WorkloadId(7)), || {
                Err::<(), _>(expected.clone())
            })
            .unwrap_err(),
            expected
        );
        #[cfg(target_os = "linux")]
        {
            let full = metadata_operation(&governor, IoContext::maintenance(), || {
                Err::<(), _>(io::Error::from_raw_os_error(28))
            })
            .unwrap_err();
            assert_eq!(full.code, "DEVICE_CAPACITY_IO");
            assert!(full.retryable);
        }

        let snapshot = governor.snapshot().unwrap();
        assert_eq!(
            snapshot.classes[&IoClass::Maintenance].completed_bytes_total,
            10
        );
        assert_eq!(
            snapshot.classes[&IoClass::Maintenance].data_admitted_total,
            4
        );
        assert_eq!(snapshot.classes[&IoClass::Bulk].failed_total, 1);
        assert_eq!(snapshot.classes[&IoClass::Interactive].failed_total, 1);
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
    }

    #[test]
    fn governed_seek_retries_and_accounts_as_metadata() {
        let governor = governor();
        let mut writer = GovernedWriter::new(
            io::Cursor::new(vec![b'_'; 4]),
            governor.clone(),
            IoContext::maintenance(),
        );
        assert_eq!(writer.seek(SeekFrom::Start(2)).unwrap(), 2);
        writer.write_all(b"Z").unwrap();
        assert_eq!(writer.into_inner().into_inner(), b"__Z_");

        let mut reader = GovernedReader::new(
            io::Cursor::new(b"abcd"),
            governor.clone(),
            IoContext::bulk(),
        );
        assert_eq!(reader.seek(SeekFrom::End(-2)).unwrap(), 2);
        let mut byte = [0; 1];
        reader.read_exact(&mut byte).unwrap();
        assert_eq!(&byte, b"c");

        let snapshot = governor.snapshot().unwrap();
        assert_eq!(
            snapshot.classes[&IoClass::Maintenance].metadata_admitted_total,
            1
        );
        assert_eq!(snapshot.classes[&IoClass::Bulk].metadata_admitted_total, 1);
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
    }
}
