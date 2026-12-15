use std::{
    io::{self, IoSlice, Read, Seek, SeekFrom, Write},
    panic::{AssertUnwindSafe, catch_unwind},
    time::Duration,
};

use cognivium_common::SharedMemoryBudget;

use super::*;
use crate::{DeviceIoOperationLimits, IoClass, IoGovernorConfig, OPERATION_OBSERVER_MEMORY_BYTES};

#[derive(Debug, Default)]
struct Spy {
    reads: usize,
    seeks: usize,
    expire: Option<Deadline>,
    expire_on_read: usize,
    interrupted: bool,
    panic_on_read: bool,
    maximum_buffer: usize,
}

#[derive(Debug, Default)]
struct WriterSpy {
    writes: usize,
    vectored_writes: usize,
    reads: usize,
    seeks: usize,
    flushes: usize,
    written: usize,
    maximum_buffer: usize,
    expire: Option<Deadline>,
    expire_on_write: usize,
    expire_on_vectored_write: usize,
    expire_on_read: usize,
    expire_on_seek: bool,
    expire_on_flush: bool,
    interrupted_write: bool,
    panic_on_write: bool,
}

// This is a deadline-expiry protocol, not a filesystem latency assertion.
fn expire(deadline: Deadline) {
    while deadline.check().is_ok() {
        std::thread::yield_now();
    }
}

impl Read for Spy {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.reads += 1;
        self.maximum_buffer = self.maximum_buffer.max(bytes.len());
        assert!(!self.panic_on_read, "injected reader unwind");
        if self.reads == self.expire_on_read
            && let Some(deadline) = self.expire
        {
            expire(deadline);
        }
        if self.interrupted {
            return Err(io::ErrorKind::Interrupted.into());
        }
        bytes.fill(7);
        Ok(bytes.len())
    }
}

impl Seek for Spy {
    fn seek(&mut self, _position: SeekFrom) -> io::Result<u64> {
        self.seeks += 1;
        if let Some(deadline) = self.expire {
            expire(deadline);
        }
        Ok(17)
    }
}

impl Write for WriterSpy {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.writes += 1;
        assert!(!self.panic_on_write, "injected writer unwind");
        if self.writes == self.expire_on_write
            && let Some(deadline) = self.expire
        {
            expire(deadline);
        }
        if self.interrupted_write {
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.maximum_buffer = self.maximum_buffer.max(bytes.len());
        self.written += bytes.len();
        Ok(bytes.len())
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        self.vectored_writes += 1;
        assert!(!self.panic_on_write, "injected vectored writer unwind");
        if self.vectored_writes == self.expire_on_vectored_write
            && let Some(deadline) = self.expire
        {
            expire(deadline);
        }
        if self.interrupted_write {
            return Err(io::ErrorKind::Interrupted.into());
        }
        let written = buffers.iter().map(|buffer| buffer.len()).sum::<usize>();
        self.maximum_buffer = self.maximum_buffer.max(written);
        self.written += written;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flushes += 1;
        if self.expire_on_flush
            && let Some(deadline) = self.expire
        {
            expire(deadline);
        }
        Ok(())
    }
}

impl Read for WriterSpy {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.reads += 1;
        if self.reads == self.expire_on_read
            && let Some(deadline) = self.expire
        {
            expire(deadline);
        }
        bytes.fill(9);
        Ok(bytes.len())
    }
}

impl Seek for WriterSpy {
    fn seek(&mut self, _position: SeekFrom) -> io::Result<u64> {
        self.seeks += 1;
        if self.expire_on_seek
            && let Some(deadline) = self.expire
        {
            expire(deadline);
        }
        Ok(23)
    }
}

fn device() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig {
        max_request_bytes: 4,
        max_inflight_bytes: 4,
        max_inflight_operations: 1,
        ..Default::default()
    })
    .unwrap()
}

fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(2))
}

fn stable(error: io::Error) -> StableError {
    io_error(error)
}

fn settled(governor: &DeviceIoGovernor) {
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.inflight_operations, 0);
    assert_eq!(snapshot.inflight_bytes, 0);
    assert!(snapshot.classes.values().all(|class| class.queued == 0));
}

#[test]
fn original_scope_deadline_stops_existing_streams_after_each_inner_operation() {
    // These component handles predate the scope and have no per-stream
    // endpoint. A late syscall must still stop the original request.
    for kind in 0..6 {
        let governor = device();
        let mut writer = GovernedWriter::new(
            WriterSpy::default(),
            governor.clone(),
            IoContext::maintenance(),
        );
        let mut reader =
            GovernedReader::new(Spy::default(), governor.clone(), IoContext::maintenance());
        let deadline = Deadline::after(Duration::from_millis(20));
        let error = governor
            .run_with_write_deadline(Some(deadline), || {
                writer.inner.expire = Some(deadline);
                reader.inner.expire = Some(deadline);
                let result = match kind {
                    0 => {
                        writer.inner.expire_on_write = 1;
                        writer.write(&[1]).map(|_| ())
                    }
                    1 => {
                        writer.inner.expire_on_vectored_write = 1;
                        writer.write_vectored(&[IoSlice::new(&[1])]).map(|_| ())
                    }
                    2 => {
                        writer.inner.expire_on_read = 1;
                        writer.read(&mut [0]).map(|_| ())
                    }
                    3 => {
                        writer.inner.expire_on_seek = true;
                        writer.seek(SeekFrom::Start(0)).map(|_| ())
                    }
                    4 => {
                        writer.inner.expire_on_flush = true;
                        writer.flush()
                    }
                    5 => {
                        reader.inner.expire_on_read = 1;
                        reader.read(&mut [0]).map(|_| ())
                    }
                    _ => unreachable!(),
                };
                assert_eq!(stable(result.unwrap_err()).code, "IO_ADMISSION_TIMEOUT");
                assert_eq!(
                    stable(writer.write(&[2]).unwrap_err()).code,
                    "IO_ADMISSION_TIMEOUT"
                );
                Ok(())
            })
            .unwrap_err();
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert_eq!(
            writer.inner.writes
                + writer.inner.vectored_writes
                + writer.inner.reads
                + writer.inner.seeks
                + writer.inner.flushes
                + reader.inner.reads,
            1
        );
        settled(&governor);
    }
}

#[test]
fn expired_writer_never_touches_any_inner_operation() {
    let governor = device();
    let expired = Deadline::after(Duration::ZERO);
    let mut writer = GovernedWriter::with_deadline(
        WriterSpy::default(),
        governor.clone(),
        IoContext::maintenance(),
        expired,
    );
    assert_eq!(
        stable(writer.write(&[1]).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(
        stable(
            writer
                .write_vectored(&[IoSlice::new(&[1]), IoSlice::new(&[2])])
                .unwrap_err()
        )
        .code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(
        stable(writer.read(&mut [0; 1]).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(
        stable(writer.seek(SeekFrom::Start(0)).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(
        stable(writer.flush().unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(writer.as_inner().writes, 0);
    assert_eq!(writer.as_inner().vectored_writes, 0);
    assert_eq!(writer.as_inner().reads, 0);
    assert_eq!(writer.as_inner().seeks, 0);
    assert_eq!(writer.as_inner().flushes, 0);
    settled(&governor);
}

#[test]
fn writer_fragments_share_deadline_and_account_late_bytes() {
    let governor = device();
    let until = Deadline::after(Duration::from_millis(100));
    let mut writer = GovernedWriter::with_deadline(
        WriterSpy {
            expire: Some(until),
            expire_on_write: 2,
            ..Default::default()
        },
        governor.clone(),
        IoContext::maintenance(),
        until,
    );
    assert_eq!(
        stable(writer.write_all(&[3; 10]).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(writer.as_inner().writes, 2);
    assert_eq!(writer.as_inner().written, 8);
    assert_eq!(writer.as_inner().maximum_buffer, 4);
    assert_eq!(
        governor.snapshot().unwrap().classes[&IoClass::Maintenance].completed_bytes_total,
        8
    );
    assert_eq!(
        stable(writer.write(&[1]).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(writer.as_inner().writes, 2);
    settled(&governor);
}

#[test]
fn writer_vectored_read_seek_and_flush_reject_late_success() {
    let governor = device();
    let until = Deadline::after(Duration::from_millis(100));
    let mut vectored = GovernedWriter::with_deadline(
        WriterSpy {
            expire: Some(until),
            expire_on_vectored_write: 1,
            ..Default::default()
        },
        governor.clone(),
        IoContext::maintenance(),
        until,
    );
    assert_eq!(
        stable(
            vectored
                .write_vectored(&[IoSlice::new(&[1, 2]), IoSlice::new(&[3, 4, 5])])
                .unwrap_err()
        )
        .code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(vectored.as_inner().written, 4);

    let until = Deadline::after(Duration::from_millis(100));
    let mut reader = GovernedWriter::with_deadline(
        WriterSpy {
            expire: Some(until),
            expire_on_read: 1,
            ..Default::default()
        },
        governor.clone(),
        IoContext::maintenance(),
        until,
    );
    assert_eq!(
        stable(reader.read(&mut [0; 4]).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );

    let until = Deadline::after(Duration::from_millis(100));
    let mut seeker = GovernedWriter::with_deadline(
        WriterSpy {
            expire: Some(until),
            expire_on_seek: true,
            ..Default::default()
        },
        governor.clone(),
        IoContext::maintenance(),
        until,
    );
    assert_eq!(
        stable(seeker.seek(SeekFrom::Start(0)).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );

    let until = Deadline::after(Duration::from_millis(100));
    let mut flusher = GovernedWriter::with_deadline(
        WriterSpy {
            expire: Some(until),
            expire_on_flush: true,
            ..Default::default()
        },
        governor.clone(),
        IoContext::maintenance(),
        until,
    );
    assert_eq!(
        stable(flusher.flush().unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(flusher.as_inner().flushes, 1);
    settled(&governor);
}

#[test]
fn writer_eintr_and_unwind_release_permits_at_the_original_deadline() {
    let governor = device();
    let until = Deadline::after(Duration::from_millis(100));
    let mut interrupted = GovernedWriter::with_deadline(
        WriterSpy {
            expire: Some(until),
            expire_on_write: 1,
            interrupted_write: true,
            ..Default::default()
        },
        governor.clone(),
        IoContext::maintenance(),
        until,
    );
    assert_eq!(
        stable(interrupted.write(&[0; 4]).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(interrupted.as_inner().writes, 1);

    let mut panicking = GovernedWriter::with_deadline(
        WriterSpy {
            panic_on_write: true,
            ..Default::default()
        },
        governor.clone(),
        IoContext::maintenance(),
        deadline(),
    );
    assert!(catch_unwind(AssertUnwindSafe(|| panicking.write(&[0; 4]))).is_err());
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.classes[&IoClass::Maintenance].cancelled_total, 1);
    settled(&governor);
}

#[test]
fn expired_request_never_touches_read_seek_or_metadata() {
    let governor = device();
    let expired = Deadline::after(Duration::ZERO);
    let mut reader = GovernedReader::with_deadline(
        Spy::default(),
        governor.clone(),
        IoContext::maintenance(),
        expired,
    );
    assert_eq!(
        stable(reader.read(&mut [0; 4]).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(
        stable(reader.seek(SeekFrom::Start(0)).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(reader.as_inner().reads, 0);
    assert_eq!(reader.as_inner().seeks, 0);
    let mut calls = 0;
    let error = metadata_operation_until(&governor, IoContext::maintenance(), expired, || {
        calls += 1;
        Ok(())
    })
    .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    let error =
        metadata_result_operation_until(&governor, IoContext::maintenance(), expired, || {
            calls += 1;
            Ok(())
        })
        .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert_eq!(calls, 0);
    settled(&governor);
}

#[test]
fn explicit_reader_keeps_bounded_fragments_and_actual_bytes() {
    let governor = device();
    let mut reader = GovernedReader::with_deadline(
        Spy::default(),
        governor.clone(),
        IoContext::maintenance(),
        deadline(),
    );
    let mut bytes = [0; 10];
    reader.read_exact(&mut bytes).unwrap();
    assert_eq!(bytes, [7; 10]);
    assert_eq!(reader.as_inner().reads, 3);
    assert_eq!(reader.as_inner().maximum_buffer, 4);
    assert_eq!(reader.seek(SeekFrom::Start(0)).unwrap(), 17);
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(
        snapshot.classes[&IoClass::Maintenance].completed_bytes_total,
        10
    );
    assert_eq!(
        snapshot.classes[&IoClass::Maintenance].metadata_admitted_total,
        1
    );
    settled(&governor);
}

#[test]
fn fragments_share_original_deadline_and_late_bytes_are_accounted() {
    let governor = device();
    let until = Deadline::after(Duration::from_millis(100));
    let mut reader = GovernedReader::with_deadline(
        Spy {
            expire: Some(until),
            expire_on_read: 2,
            ..Default::default()
        },
        governor.clone(),
        IoContext::maintenance(),
        until,
    );
    let error = stable(reader.read_exact(&mut [0; 10]).unwrap_err());
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert!(error.retryable);
    assert_eq!(reader.as_inner().reads, 2);
    assert_eq!(
        governor.snapshot().unwrap().classes[&IoClass::Maintenance].completed_bytes_total,
        8
    );
    assert_eq!(
        stable(reader.read(&mut [0; 1]).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(reader.as_inner().reads, 2);
    settled(&governor);
}

#[test]
fn eintr_retry_stops_at_absolute_deadline_without_second_inner_call() {
    let governor = device();
    let until = Deadline::after(Duration::from_millis(100));
    let mut reader = GovernedReader::with_deadline(
        Spy {
            expire: Some(until),
            expire_on_read: 1,
            interrupted: true,
            ..Default::default()
        },
        governor.clone(),
        IoContext::maintenance(),
        until,
    );
    assert_eq!(
        stable(reader.read(&mut [0; 4]).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(reader.as_inner().reads, 1);
    assert_eq!(
        governor.snapshot().unwrap().classes[&IoClass::Maintenance].failed_total,
        1
    );
    settled(&governor);
}

#[test]
fn late_seek_and_both_metadata_contracts_reject_after_settlement() {
    let governor = device();
    let until = Deadline::after(Duration::from_millis(100));
    let mut reader = GovernedReader::with_deadline(
        Spy {
            expire: Some(until),
            ..Default::default()
        },
        governor.clone(),
        IoContext::maintenance(),
        until,
    );
    assert_eq!(
        stable(reader.seek(SeekFrom::Start(0)).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(reader.as_inner().seeks, 1);
    let until = Deadline::after(Duration::from_millis(100));
    assert_eq!(
        metadata_operation_until(&governor, IoContext::maintenance(), until, || {
            expire(until);
            Ok(())
        })
        .unwrap_err()
        .code,
        "IO_ADMISSION_TIMEOUT"
    );
    let until = Deadline::after(Duration::from_millis(100));
    assert_eq!(
        metadata_result_operation_until(&governor, IoContext::maintenance(), until, || {
            expire(until);
            Ok(())
        })
        .unwrap_err()
        .code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(
        governor.snapshot().unwrap().classes[&IoClass::Maintenance].completed_total,
        3
    );
    settled(&governor);
}

#[test]
fn reader_deadline_does_not_replace_scoped_byte_and_metadata_caps() {
    let governor = device();
    let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
    let scope = governor
        .observe_scoped_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 4,
                maximum_metadata_operations: 1,
            },
            deadline(),
        )
        .unwrap();
    let mut reader = GovernedReader::with_deadline(
        Spy::default(),
        governor.clone(),
        IoContext::maintenance(),
        deadline(),
    );
    scope
        .run(|| {
            reader.read_exact(&mut [0; 4]).map_err(io_error)?;
            assert_eq!(
                stable(reader.read(&mut [0; 1]).unwrap_err()).code,
                "IO_OPERATION_LIMIT"
            );
            metadata_operation_until(&governor, IoContext::maintenance(), deadline(), || Ok(()))?;
            assert_eq!(
                metadata_result_operation_until(
                    &governor,
                    IoContext::maintenance(),
                    deadline(),
                    || -> Result<()> { panic!("cap rejection must precede closure") }
                )
                .unwrap_err()
                .code,
                "IO_OPERATION_LIMIT"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(reader.as_inner().reads, 1);
    let receipt = scope.seal().unwrap();
    assert_eq!(receipt.completed_read_bytes, 4);
    assert_eq!(receipt.admitted_data_bytes, 4);
    assert_eq!(receipt.metadata_operations, 1);
    drop(scope);
    assert_eq!(memory.usage().used, 0);
    settled(&governor);
}

#[test]
fn late_inner_completion_respects_stricter_outer_deadline() {
    let governor = device();
    let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
    let outer = Deadline::after(Duration::from_millis(100));
    let (observed, observer) = governor
        .observe_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 4,
                maximum_metadata_operations: 1,
            },
            outer,
        )
        .unwrap();
    let mut reader = GovernedReader::with_deadline(
        Spy {
            expire: Some(outer),
            expire_on_read: 1,
            ..Default::default()
        },
        observed,
        IoContext::maintenance(),
        deadline(),
    );
    assert_eq!(
        stable(reader.read(&mut [0; 4]).unwrap_err()).code,
        "IO_OPERATION_DEADLINE"
    );
    assert_eq!(reader.as_inner().reads, 1);
    let receipt = observer.seal().unwrap();
    assert_eq!(receipt.completed_read_bytes, 4);
    drop(reader);
    drop(observer);
    assert_eq!(memory.usage().used, 0);
    settled(&governor);
}

#[test]
fn original_device_wait_cap_is_not_extended_by_long_request_deadline() {
    let governor = DeviceIoGovernor::new(IoGovernorConfig {
        max_inflight_operations: 1,
        default_wait_millis: 1,
        ..Default::default()
    })
    .unwrap();
    let blocker = governor
        .acquire(
            IoRequest::metadata(
                IoContext::maintenance().class,
                IoContext::maintenance().workload,
            ),
            deadline(),
        )
        .unwrap();
    let mut reader = GovernedReader::with_deadline(
        Spy::default(),
        governor.clone(),
        IoContext::maintenance(),
        deadline(),
    );
    assert_eq!(
        stable(reader.read(&mut [0; 1]).unwrap_err()).code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(reader.as_inner().reads, 0);
    assert_eq!(
        governor.snapshot().unwrap().classes[&IoClass::Maintenance].timed_out_total,
        1
    );
    drop(blocker);
    settled(&governor);
}

#[test]
fn errors_and_unwind_preserve_stable_cause_and_release_permits() {
    let governor = device();
    let expected = StableError::new("ARTIFACT_CORRUPT", "typed manifest failure");
    assert_eq!(
        metadata_result_operation_until(&governor, IoContext::maintenance(), deadline(), || {
            Err::<(), _>(expected.clone())
        })
        .unwrap_err(),
        expected
    );
    let mut reader = GovernedReader::with_deadline(
        Spy {
            panic_on_read: true,
            ..Default::default()
        },
        governor.clone(),
        IoContext::maintenance(),
        deadline(),
    );
    assert!(catch_unwind(AssertUnwindSafe(|| reader.read(&mut [0; 4]))).is_err());
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            metadata_operation_until(
                &governor,
                IoContext::maintenance(),
                deadline(),
                || -> io::Result<()> { panic!("injected metadata unwind") },
            )
        }))
        .is_err()
    );
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.classes[&IoClass::Maintenance].failed_total, 1);
    assert_eq!(snapshot.classes[&IoClass::Maintenance].cancelled_total, 2);
    settled(&governor);
}

#[test]
fn explicit_deadline_cannot_bypass_scoped_domain_or_observer_identity() {
    let governor = device();
    let foreign = device();
    let memory = SharedMemoryBudget::new(2 * OPERATION_OBSERVER_MEMORY_BYTES);
    let limits = DeviceIoOperationLimits {
        maximum_admitted_data_bytes: 4,
        maximum_metadata_operations: 1,
    };
    let scope = governor
        .observe_scoped_operation(&memory, limits, deadline())
        .unwrap();
    let (conflicting, observer) = governor
        .observe_operation(&memory, limits, deadline())
        .unwrap();
    scope
        .run(|| {
            assert_eq!(
                metadata_operation_until(
                    &foreign,
                    IoContext::maintenance(),
                    deadline(),
                    || -> io::Result<()> { panic!("foreign operation must not execute") }
                )
                .unwrap_err()
                .code,
                "IO_OPERATION_DOMAIN"
            );
            assert_eq!(
                metadata_operation_until(
                    &conflicting,
                    IoContext::maintenance(),
                    deadline(),
                    || -> io::Result<()> { panic!("conflicting operation must not execute") }
                )
                .unwrap_err()
                .code,
                "IO_OPERATION_CONFLICT"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(scope.seal().unwrap().metadata_operations, 0);
    assert_eq!(observer.seal().unwrap().metadata_operations, 0);
    drop(scope);
    drop(conflicting);
    drop(observer);
    assert_eq!(memory.usage().used, 0);
    settled(&governor);
    settled(&foreign);
}
