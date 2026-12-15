//! Allocation-free, format-neutral complete positioned reads.

use std::fmt;
use std::fs::{File, Metadata};
use std::io;

use serde::Serialize;

#[cfg(unix)]
use std::os::unix::fs::FileExt;

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct PositionedReadReceipt {
    pub backend_calls: u64,
    pub bytes: u64,
    pub interrupts: u64,
    pub short_progress: u64,
}

impl PositionedReadReceipt {
    fn record_call(&mut self) {
        self.backend_calls = self.backend_calls.saturating_add(1);
    }

    fn record_bytes(&mut self, bytes: usize) {
        self.bytes = self
            .bytes
            .saturating_add(u64::try_from(bytes).unwrap_or(u64::MAX));
    }
}

#[derive(Debug)]
pub struct PositionedReadError {
    source: io::Error,
    receipt: PositionedReadReceipt,
}

impl PositionedReadError {
    fn new(source: io::Error, receipt: PositionedReadReceipt) -> Self {
        Self { source, receipt }
    }

    pub const fn receipt(&self) -> PositionedReadReceipt {
        self.receipt
    }

    pub fn into_io_error(self) -> io::Error {
        self.source
    }
}

impl fmt::Display for PositionedReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.source.fmt(formatter)
    }
}

impl std::error::Error for PositionedReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// Minimal seam for the complete-read state machine. Implementations perform
/// one positioned backend attempt and must never write beyond the returned
/// byte count.
pub trait PositionedRead: fmt::Debug + Send + Sync {
    fn read_at(&self, output: &mut [u8], offset: u64) -> io::Result<usize>;

    /// Actual length of the original backing, never a captured expected EOF.
    /// Bare metadata only: the caller must govern this query. Unsupported
    /// backends fail closed; neither namespace fallback nor allocation occurs.
    fn physical_len(&self) -> io::Result<u64> {
        Err(io::ErrorKind::Unsupported.into())
    }

    /// Bare metadata of the original regular-file descriptor. Callers must
    /// govern the query. Never reopen a name or infer an original identity
    /// from a current path; unsupported backends fail closed without reading.
    fn physical_metadata(&self) -> io::Result<Metadata> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

#[cfg(unix)]
impl PositionedRead for File {
    fn read_at(&self, output: &mut [u8], offset: u64) -> io::Result<usize> {
        FileExt::read_at(self, output, offset)
    }

    fn physical_len(&self) -> io::Result<u64> {
        self.physical_metadata().map(|metadata| metadata.len())
    }

    fn physical_metadata(&self) -> io::Result<Metadata> {
        let metadata = self.metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "positioned input is not a regular file",
            ));
        }
        Ok(metadata)
    }
}

#[cfg(all(test, unix))]
mod physical_len_tests;
#[cfg(all(test, unix))]
mod physical_metadata_tests;

pub fn read_exact_at<R: PositionedRead + ?Sized>(
    reader: &R,
    offset: u64,
    mut output: &mut [u8],
) -> Result<PositionedReadReceipt, PositionedReadError> {
    let mut receipt = PositionedReadReceipt::default();
    let requested = match u64::try_from(output.len()) {
        Ok(requested) => requested,
        Err(_) => {
            return Err(PositionedReadError::new(
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "positioned read length overflow",
                ),
                receipt,
            ));
        }
    };
    if offset.checked_add(requested).is_none() {
        return Err(PositionedReadError::new(
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "positioned read offset overflow",
            ),
            receipt,
        ));
    }
    let mut position = offset;
    while !output.is_empty() {
        receipt.record_call();
        let remaining = output.len();
        match reader.read_at(output, position) {
            Ok(0) => {
                return Err(PositionedReadError::new(
                    io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "positioned source made zero progress",
                    ),
                    receipt,
                ));
            }
            Ok(read) if read <= remaining => {
                receipt.record_bytes(read);
                if read < remaining {
                    receipt.short_progress = receipt.short_progress.saturating_add(1);
                }
                position = match position.checked_add(read as u64) {
                    Some(position) => position,
                    None => {
                        return Err(PositionedReadError::new(
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "positioned read offset overflow",
                            ),
                            receipt,
                        ));
                    }
                };
                output = &mut output[read..];
            }
            Ok(_) => {
                return Err(PositionedReadError::new(
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "positioned backend returned an impossible byte count",
                    ),
                    receipt,
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                receipt.interrupts = receipt.interrupts.saturating_add(1);
            }
            Err(error) => return Err(PositionedReadError::new(error, receipt)),
        }
    }
    Ok(receipt)
}

#[cfg(test)]
mod bench;
#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use super::*;

    #[derive(Debug, Clone, Copy)]
    enum Action {
        Interrupt,
        Progress(usize),
        Zero,
        Fail(io::ErrorKind),
    }

    #[derive(Debug)]
    struct ScriptedReader {
        bytes: Vec<u8>,
        actions: Mutex<VecDeque<Action>>,
    }

    impl ScriptedReader {
        fn new(bytes: &[u8], actions: impl IntoIterator<Item = Action>) -> Self {
            Self {
                bytes: bytes.to_vec(),
                actions: Mutex::new(actions.into_iter().collect()),
            }
        }
    }

    impl PositionedRead for ScriptedReader {
        fn read_at(&self, output: &mut [u8], offset: u64) -> io::Result<usize> {
            let action = self
                .actions
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Action::Progress(output.len()));
            match action {
                Action::Interrupt => Err(io::Error::new(io::ErrorKind::Interrupted, "signal")),
                Action::Zero => Ok(0),
                Action::Fail(kind) => Err(io::Error::new(kind, "injected failure")),
                Action::Progress(limit) => {
                    let start = usize::try_from(offset).unwrap();
                    let available = self.bytes.len().saturating_sub(start);
                    let count = output.len().min(limit).min(available);
                    output[..count].copy_from_slice(&self.bytes[start..start + count]);
                    Ok(count)
                }
            }
        }
    }

    #[test]
    fn empty_and_complete_reads_have_exact_receipts() {
        let source = ScriptedReader::new(b"abcdef", []);
        let mut empty = [];
        assert_eq!(
            read_exact_at(&source, u64::MAX, &mut empty).unwrap(),
            PositionedReadReceipt::default()
        );
        let mut output = [0; 4];
        assert_eq!(
            read_exact_at(&source, 1, &mut output).unwrap(),
            PositionedReadReceipt {
                backend_calls: 1,
                bytes: 4,
                interrupts: 0,
                short_progress: 0,
            }
        );
        assert_eq!(&output, b"bcde");
    }

    #[test]
    fn interrupted_and_short_progress_are_retried_without_losing_offsets() {
        let source = ScriptedReader::new(
            b"abcdefgh",
            [Action::Interrupt, Action::Progress(2), Action::Progress(3)],
        );
        let mut output = [0; 5];
        let receipt = read_exact_at(&source, 2, &mut output).unwrap();
        assert_eq!(&output, b"cdefg");
        assert_eq!(
            receipt,
            PositionedReadReceipt {
                backend_calls: 3,
                bytes: 5,
                interrupts: 1,
                short_progress: 1,
            }
        );
    }

    #[test]
    fn failures_retain_all_progress_evidence() {
        for (actions, expected_kind, expected) in [
            (
                vec![Action::Progress(2), Action::Fail(io::ErrorKind::Other)],
                io::ErrorKind::Other,
                PositionedReadReceipt {
                    backend_calls: 2,
                    bytes: 2,
                    interrupts: 0,
                    short_progress: 1,
                },
            ),
            (
                vec![Action::Interrupt, Action::Zero],
                io::ErrorKind::UnexpectedEof,
                PositionedReadReceipt {
                    backend_calls: 2,
                    bytes: 0,
                    interrupts: 1,
                    short_progress: 0,
                },
            ),
        ] {
            let source = ScriptedReader::new(b"abcdef", actions);
            let mut output = [0; 4];
            let error = read_exact_at(&source, 0, &mut output).unwrap_err();
            assert_eq!(error.source.kind(), expected_kind);
            assert_eq!(error.receipt(), expected);
        }
    }

    #[test]
    fn overflow_is_rejected_before_the_backend() {
        let source = ScriptedReader::new(b"abcdef", [Action::Fail(io::ErrorKind::Other)]);
        let mut output = [0; 2];
        let error = read_exact_at(&source, u64::MAX, &mut output).unwrap_err();
        assert_eq!(error.source.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.receipt(), PositionedReadReceipt::default());
        assert_eq!(source.actions.lock().unwrap().len(), 1);
    }
}
