use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, ReadBuf};

use crate::ConnectionLifetime;

#[derive(Debug)]
pub struct BoundedLineReader<R> {
    inner: R,
    line_length: LineLengthGuard,
    connection: ConnectionLifetime,
}

impl<R> BoundedLineReader<R> {
    pub fn new(inner: R, max_line_bytes: usize, connection: ConnectionLifetime) -> Self {
        Self {
            inner,
            line_length: LineLengthGuard::new(max_line_bytes),
            connection,
        }
    }
}

#[derive(Debug)]
pub(crate) struct LineLengthGuard {
    maximum: usize,
    current: usize,
}

impl LineLengthGuard {
    pub(crate) const fn new(maximum: usize) -> Self {
        Self {
            maximum,
            current: 0,
        }
    }

    pub(crate) fn observe(&mut self, bytes: &[u8]) -> io::Result<()> {
        for byte in bytes {
            if *byte == b'\n' {
                self.current = 0;
            } else {
                self.current = self.current.checked_add(1).ok_or_else(line_too_large)?;
                if self.current > self.maximum {
                    return Err(line_too_large());
                }
            }
        }
        Ok(())
    }
}

impl<R> Drop for BoundedLineReader<R> {
    fn drop(&mut self) {
        self.connection.cancel();
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for BoundedLineReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buffer.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let mut scratch = [0_u8; 8 * 1024];
        let capacity = buffer.remaining().min(scratch.len());
        let mut staged = ReadBuf::new(&mut scratch[..capacity]);
        match Pin::new(&mut self.inner).poll_read(context, &mut staged) {
            Poll::Ready(Ok(())) => {
                if staged.filled().is_empty() {
                    self.connection.close_input();
                }
                if let Err(error) = self.line_length.observe(staged.filled()) {
                    self.connection.cancel();
                    return Poll::Ready(Err(error));
                }
                buffer.put_slice(staged.filled());
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(error)) => {
                self.connection.cancel();
                Poll::Ready(Err(error))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

fn line_too_large() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "MCP input frame exceeds configured byte limit",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[derive(Debug)]
    struct FragmentedReader {
        bytes: Vec<u8>,
        offset: usize,
        state: u64,
    }

    #[derive(Debug)]
    struct ErrorReader;

    impl AsyncRead for ErrorReader {
        fn poll_read(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            _buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::Error::other("injected read failure")))
        }
    }

    impl FragmentedReader {
        fn new(bytes: Vec<u8>, seed: u64) -> Self {
            Self {
                bytes,
                offset: 0,
                state: seed,
            }
        }
    }

    impl AsyncRead for FragmentedReader {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            if self.offset == self.bytes.len() || buffer.remaining() == 0 {
                return Poll::Ready(Ok(()));
            }
            self.state = next_random(self.state);
            let requested = usize::try_from((self.state >> 32) % 31 + 1).unwrap();
            let length = requested
                .min(buffer.remaining())
                .min(self.bytes.len() - self.offset);
            let end = self.offset + length;
            buffer.put_slice(&self.bytes[self.offset..end]);
            self.offset = end;
            Poll::Ready(Ok(()))
        }
    }

    const fn next_random(state: u64) -> u64 {
        state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407)
    }

    fn maximum_line_bytes(bytes: &[u8]) -> usize {
        let mut current = 0usize;
        let mut maximum = 0usize;
        for byte in bytes {
            if *byte == b'\n' {
                current = 0;
            } else {
                current += 1;
                maximum = maximum.max(current);
            }
        }
        maximum
    }

    #[tokio::test]
    async fn accepts_multiple_bounded_lines() {
        let (mut writer, reader) = tokio::io::duplex(64);
        writer.write_all(b"1234\n12\n").await.unwrap();
        drop(writer);
        let mut output = Vec::new();
        let connection = ConnectionLifetime::default();
        let mut reader = BoundedLineReader::new(reader, 4, connection.clone());
        reader.read_to_end(&mut output).await.unwrap();
        assert_eq!(output, b"1234\n12\n");
        assert!(connection.is_input_closed());
        assert!(!connection.is_cancelled());
        drop(reader);
        assert!(connection.is_cancelled());
    }

    #[tokio::test]
    async fn rejects_an_oversized_line_before_eof() {
        let (mut writer, reader) = tokio::io::duplex(64);
        writer.write_all(b"12345").await.unwrap();
        let mut output = Vec::new();
        let connection = ConnectionLifetime::default();
        let error = BoundedLineReader::new(reader, 4, connection.clone())
            .read_to_end(&mut output)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(connection.is_cancelled());
    }

    #[tokio::test]
    async fn read_error_and_reader_drop_broadcast_connection_cancellation() {
        let read_error_connection = ConnectionLifetime::default();
        let error = BoundedLineReader::new(ErrorReader, 4, read_error_connection.clone())
            .read_u8()
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert!(read_error_connection.is_cancelled());

        let drop_connection = ConnectionLifetime::default();
        drop(BoundedLineReader::new(
            tokio::io::empty(),
            4,
            drop_connection.clone(),
        ));
        assert!(drop_connection.is_cancelled());
    }

    #[test]
    fn line_length_guard_is_chunk_invariant_at_the_exact_boundary() {
        let mut whole = LineLengthGuard::new(4);
        whole.observe(b"1234\n12\n1234").unwrap();

        let mut fragmented = LineLengthGuard::new(4);
        for byte in b"1234\n12\n1234" {
            fragmented.observe(std::slice::from_ref(byte)).unwrap();
        }
        assert_eq!(
            fragmented.observe(b"5").unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[tokio::test]
    async fn deterministic_fragmentation_corpus_matches_the_line_oracle() {
        let mut accepted = 0usize;
        let mut rejected = 0usize;
        for case in 0..1_024_u64 {
            let mut state = next_random(0x6d63_702d_6672_616d ^ case);
            let limit = usize::try_from((state >> 32) % 64 + 1).unwrap();
            state = next_random(state);
            let length = usize::try_from((state >> 32) % 512).unwrap();
            let mut bytes = Vec::with_capacity(length);
            for _ in 0..length {
                state = next_random(state);
                let value = state >> 32;
                bytes.push(if value.is_multiple_of(13) {
                    b'\n'
                } else {
                    u8::try_from(value % 95).unwrap() + 32
                });
            }
            if case % 4 == 0 {
                bytes.extend(std::iter::repeat_n(b'x', limit + 1));
            }

            let expected = maximum_line_bytes(&bytes) <= limit;
            let reader = FragmentedReader::new(bytes.clone(), state ^ case.rotate_left(17));
            let mut output = Vec::new();
            let result = BoundedLineReader::new(reader, limit, ConnectionLifetime::default())
                .read_to_end(&mut output)
                .await;
            if expected {
                result.unwrap();
                assert_eq!(output, bytes, "accepted corpus case {case}");
                accepted += 1;
            } else {
                assert_eq!(
                    result.unwrap_err().kind(),
                    io::ErrorKind::InvalidData,
                    "rejected corpus case {case}"
                );
                rejected += 1;
            }
        }
        assert!(accepted > 0);
        assert!(rejected > 0);
    }
}
