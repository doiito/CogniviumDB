//! Shared deterministic faults for the six actual paged I/O boundaries.
use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering};

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;

#[derive(Debug, Clone, Copy)]
enum Fault {
    Stable(&'static str, bool),
    Kind(io::ErrorKind),
    #[cfg(target_os = "linux")]
    Errno(i32),
}

impl Fault {
    fn error(self) -> io::Error {
        match self {
            // TimedOut deliberately also wraps a permanent corruption error:
            // the typed inner error, not the outer kind, must win.
            Self::Stable(code, retryable) => io::Error::new(
                io::ErrorKind::TimedOut,
                StableError {
                    code: code.into(),
                    message: "injected component failure".into(),
                    retryable,
                },
            ),
            Self::Kind(kind) => io::Error::new(kind, "injected operating system failure"),
            #[cfg(target_os = "linux")]
            Self::Errno(errno) => io::Error::from_raw_os_error(errno),
        }
    }

    fn expected(self, fallback: &str) -> StableError {
        match self {
            Self::Stable(code, retryable) => StableError {
                code: code.into(),
                message: "injected component failure".into(),
                retryable,
            },
            Self::Kind(kind) => StableError {
                code: fallback.into(),
                message: "injected operating system failure".into(),
                retryable: matches!(
                    kind,
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::WriteZero
                ),
            },
            #[cfg(target_os = "linux")]
            Self::Errno(errno) => StableError {
                code: "DEVICE_CAPACITY_IO".into(),
                message: io::Error::from_raw_os_error(errno).to_string(),
                retryable: true,
            },
        }
    }
}

fn faults() -> impl Iterator<Item = Fault> {
    [
        Fault::Stable("IO_OPERATION_DEADLINE", true),
        Fault::Stable("IO_OPERATION_LIMIT", true),
        Fault::Stable("IO_ADMISSION_TIMEOUT", true),
        Fault::Stable("DEVICE_CAPACITY_IO", true),
        Fault::Stable("ARTIFACT_CORRUPTION", false),
        Fault::Kind(io::ErrorKind::WouldBlock),
        Fault::Kind(io::ErrorKind::TimedOut),
        Fault::Kind(io::ErrorKind::WriteZero),
        Fault::Kind(io::ErrorKind::PermissionDenied),
        Fault::Kind(io::ErrorKind::UnexpectedEof),
    ]
    .into_iter()
    .chain(capacity_faults())
}

#[cfg(target_os = "linux")]
fn capacity_faults() -> impl Iterator<Item = Fault> {
    [Fault::Errno(28), Fault::Errno(122)].into_iter()
}

#[cfg(not(target_os = "linux"))]
fn capacity_faults() -> impl Iterator<Item = Fault> {
    std::iter::empty()
}

struct FailingWriter {
    fault: Fault,
    prefix: usize,
    committed: Vec<u8>,
    calls: usize,
}

impl Write for FailingWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.calls += 1;
        if self.committed.len() < self.prefix {
            let count = bytes.len().min(self.prefix - self.committed.len());
            self.committed.extend_from_slice(&bytes[..count]);
            Ok(count)
        } else {
            Err(self.fault.error())
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        panic!("format conversion must not introduce a flush")
    }
}

pub(crate) fn assert_write_failures(fallback: &str, write: impl Fn(&mut dyn Write) -> Result<()>) {
    for fault in faults() {
        for prefix in [0, 3] {
            let mut output = FailingWriter {
                fault,
                prefix,
                committed: Vec::new(),
                calls: 0,
            };
            assert_eq!(write(&mut output).unwrap_err(), fault.expected(fallback));
            assert_eq!(output.committed, b"abcd"[..prefix]);
            assert_eq!(output.calls, usize::from(prefix != 0) + 1);
        }
    }
    let mut output = Vec::new();
    write(&mut output).unwrap();
    assert_eq!(output, b"abcd");
}

#[derive(Debug)]
struct FailingSource {
    fault: Fault,
    calls: AtomicUsize,
}

impl ArtifactByteSource for FailingSource {
    fn len(&self) -> u64 {
        4096
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        assert_eq!(offset, 0);
        assert_eq!(output.len(), 128);
        self.calls.fetch_add(1, Ordering::Relaxed);
        output[..3].copy_from_slice(b"abc");
        Err(self.fault.error())
    }
}

pub(crate) fn assert_read_failures(read: impl Fn(&dyn ArtifactByteSource) -> Result<()>) {
    for fault in faults() {
        let source = FailingSource {
            fault,
            calls: AtomicUsize::new(0),
        };
        assert_eq!(
            read(&source).unwrap_err(),
            fault.expected("ARTIFACT_RANGE_IO")
        );
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
    }
}
