use std::collections::VecDeque;
use std::io::Cursor;

use super::*;

// Independent contract: a regression must panic promptly, never hang CI.
const EXPECTED_ATTEMPTS: usize = 8;

struct AlwaysReady {
    calls: usize,
    chunk: usize,
    interrupted: bool,
}

impl AlwaysReady {
    fn new(chunk: usize, interrupted: bool) -> Self {
        Self {
            calls: 0,
            chunk,
            interrupted,
        }
    }
}

impl Read for AlwaysReady {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.calls += 1;
        assert!(
            self.calls <= EXPECTED_ATTEMPTS,
            "drain exceeded its work quota"
        );
        if self.interrupted {
            return Err(ErrorKind::Interrupted.into());
        }
        let length = self.chunk.min(buffer.len());
        buffer[..length].fill(b'x');
        Ok(length)
    }
}

#[test]
fn continuously_ready_stdout_is_bounded_and_resumable() {
    let mut capture = StdoutCapture::new();
    let mut reader = AlwaysReady::new(1, false);
    for turn in 1..=2 {
        reader.calls = 0;
        capture.drain(&mut reader);
        assert_eq!(reader.calls, EXPECTED_ATTEMPTS);
        assert_eq!(capture.length, turn * EXPECTED_ATTEMPTS);
        assert!(!capture.eof());
        assert!(!capture.read_failed());
        assert!(!capture.limit_exceeded());
    }
    assert_eq!(&capture.bytes[..capture.length], &[b'x'; 16]);
}

#[test]
fn continuously_ready_stderr_is_bounded_and_resumable() {
    let mut capture = StderrCapture::new(1_024 * 1_024);
    let mut reader = AlwaysReady::new(DRAIN_BUFFER_BYTES, false);
    for turn in 1..=2 {
        reader.calls = 0;
        capture.drain(&mut reader);
        assert_eq!(reader.calls, EXPECTED_ATTEMPTS);
        assert!(!capture.eof());
        assert!(!capture.read_failed());
        let expected = vec![b'x'; turn * EXPECTED_ATTEMPTS * DRAIN_BUFFER_BYTES];
        let evidence = capture.evidence().unwrap();
        assert_eq!(evidence.observed_bytes(), expected.len() as u64);
        assert_eq!(evidence.digest(), *blake3::hash(&expected).as_bytes());
        assert!(!evidence.truncated());
    }
}

#[test]
fn continuously_interrupted_reads_are_bounded_for_both_pipes() {
    let mut stdout = StdoutCapture::new();
    let mut stderr = StderrCapture::new(4);
    let mut reader = AlwaysReady::new(1, true);
    for _ in 0..2 {
        reader.calls = 0;
        stdout.drain(&mut reader);
        assert_eq!(reader.calls, EXPECTED_ATTEMPTS);
        assert_eq!(stdout.length, 0);
        assert!(!stdout.eof());
        assert!(!stdout.read_failed());
        reader.calls = 0;
        stderr.drain(&mut reader);
        assert_eq!(reader.calls, EXPECTED_ATTEMPTS);
        assert_eq!(stderr.evidence().unwrap(), StderrEvidence::empty());
        assert!(!stderr.eof());
        assert!(!stderr.read_failed());
    }
}

#[test]
fn first_overflow_yields_early_but_later_cleanup_remains_bounded() {
    let mut stdout = StdoutCapture::new();
    let mut stderr = StderrCapture::new(4);
    let mut reader = AlwaysReady::new(DRAIN_BUFFER_BYTES, false);
    stdout.drain(&mut reader);
    assert_eq!(reader.calls, WINDOW_RECEIPT_BYTES / DRAIN_BUFFER_BYTES + 1);
    assert!(stdout.limit_exceeded());
    assert_eq!(stdout.length, WINDOW_RECEIPT_BYTES);
    reader.calls = 0;
    stderr.drain(&mut reader);
    assert_eq!(reader.calls, 1);
    assert!(stderr.limit_exceeded());
    for _ in 0..2 {
        reader.calls = 0;
        stdout.drain(&mut reader);
        assert_eq!(reader.calls, EXPECTED_ATTEMPTS);
        reader.calls = 0;
        stderr.drain(&mut reader);
        assert_eq!(reader.calls, EXPECTED_ATTEMPTS);
    }
    assert_eq!(stderr.evidence().unwrap().observed_bytes(), 17 * 8_192);
    assert_eq!(
        stderr.evidence().unwrap().digest(),
        *blake3::hash(b"xxxx").as_bytes()
    );
}

struct Steps(VecDeque<std::result::Result<&'static [u8], ErrorKind>>);

impl Read for Steps {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self
            .0
            .pop_front()
            .expect("unexpected read after terminal state")
        {
            Ok(bytes) => {
                buffer[..bytes.len()].copy_from_slice(bytes);
                Ok(bytes.len())
            }
            Err(kind) => Err(kind.into()),
        }
    }
}

#[test]
fn would_block_resumes_and_eof_or_error_is_sticky() {
    for terminal in [Ok(&b""[..]), Err(ErrorKind::PermissionDenied)] {
        let mut stdout = StdoutCapture::new();
        let mut stderr = StderrCapture::new(9);
        for is_stdout in [true, false] {
            let mut reader = Steps(VecDeque::from([
                Ok(&b"ab"[..]),
                Err(ErrorKind::Interrupted),
                Err(ErrorKind::WouldBlock),
                Ok(&b"cd"[..]),
                terminal,
            ]));
            if is_stdout {
                stdout.drain(&mut reader);
                assert!(!stdout.eof());
                assert!(!stdout.read_failed());
                assert_eq!(stdout.length, 2);
                stdout.drain(&mut reader);
                stdout.drain(&mut reader);
                assert_eq!(stdout.eof(), terminal.is_ok());
                assert_eq!(stdout.read_failed(), terminal.is_err());
                assert_eq!(&stdout.bytes[..stdout.length], b"abcd");
            } else {
                stderr.drain(&mut reader);
                assert!(!stderr.eof());
                assert!(!stderr.read_failed());
                assert_eq!(stderr.evidence().unwrap().observed_bytes(), 2);
                stderr.drain(&mut reader);
                stderr.drain(&mut reader);
                assert_eq!(stderr.eof(), terminal.is_ok());
                assert_eq!(stderr.read_failed(), terminal.is_err());
                assert_eq!(
                    stderr.evidence().unwrap().digest(),
                    *blake3::hash(b"abcd").as_bytes()
                );
            }
            assert!(reader.0.is_empty());
        }
    }
}

struct Fragments<'a> {
    cursor: Cursor<&'a [u8]>,
    chunk: usize,
}

impl Read for Fragments<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let length = buffer.len().min(self.chunk);
        self.cursor.read(&mut buffer[..length])
    }
}

#[test]
fn fragmented_receipt_and_stderr_preserve_bytes_hash_and_limits() {
    let bytes: Vec<_> = (0..WINDOW_RECEIPT_BYTES + 1)
        .map(|i| (i % 251) as u8)
        .collect();
    for length in [
        WINDOW_RECEIPT_BYTES - 1,
        WINDOW_RECEIPT_BYTES,
        WINDOW_RECEIPT_BYTES + 1,
    ] {
        for chunk in [1, 7, 8_192] {
            let mut stdout = StdoutCapture::new();
            let mut reader = Fragments {
                cursor: Cursor::new(&bytes[..length]),
                chunk,
            };
            for _ in 0..=length {
                stdout.drain(&mut reader);
                if stdout.eof() {
                    break;
                }
            }
            assert!(stdout.eof());
            assert_eq!(stdout.is_exact(), length == WINDOW_RECEIPT_BYTES);
            assert_eq!(stdout.limit_exceeded(), length > WINDOW_RECEIPT_BYTES);
            assert_eq!(
                &stdout.bytes[..stdout.length],
                &bytes[..length.min(WINDOW_RECEIPT_BYTES)]
            );
            for limit in [1, 8_192, length, length + 1] {
                let mut stderr = StderrCapture::new(limit as u64);
                reader.cursor.set_position(0);
                for _ in 0..=length {
                    stderr.drain(&mut reader);
                    if stderr.eof() {
                        break;
                    }
                }
                assert!(stderr.eof());
                let evidence = stderr.evidence().unwrap();
                assert_eq!(evidence.observed_bytes(), length as u64);
                assert_eq!(evidence.truncated(), length > limit);
                assert_eq!(
                    evidence.digest(),
                    *blake3::hash(&bytes[..length.min(limit)]).as_bytes()
                );
            }
        }
    }
}

#[test]
fn stderr_observation_counter_saturates_without_changing_prefix_hash() {
    let mut stderr = StderrCapture::new(2);
    stderr.observed_bytes = MAX_EVIDENCE_BYTES - 1;
    let mut reader = Cursor::new(b"abcd");
    stderr.drain(&mut reader);
    stderr.drain(&mut reader);
    let evidence = stderr.evidence().unwrap();
    assert_eq!(evidence.observed_bytes(), MAX_EVIDENCE_BYTES);
    assert_eq!(evidence.digest(), *blake3::hash(b"ab").as_bytes());
    assert!(evidence.truncated());
    assert!(stderr.eof());
}
