use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, ReadBuf};

#[derive(Debug)]
pub struct BoundedLineReader<R> {
    inner: R,
    max_line_bytes: usize,
    current_line_bytes: usize,
}

impl<R> BoundedLineReader<R> {
    pub const fn new(inner: R, max_line_bytes: usize) -> Self {
        Self {
            inner,
            max_line_bytes,
            current_line_bytes: 0,
        }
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
                for byte in staged.filled() {
                    if *byte == b'\n' {
                        self.current_line_bytes = 0;
                    } else {
                        self.current_line_bytes = self
                            .current_line_bytes
                            .checked_add(1)
                            .ok_or_else(line_too_large)?;
                        if self.current_line_bytes > self.max_line_bytes {
                            return Poll::Ready(Err(line_too_large()));
                        }
                    }
                }
                buffer.put_slice(staged.filled());
                Poll::Ready(Ok(()))
            }
            other => other,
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

    #[tokio::test]
    async fn accepts_multiple_bounded_lines() {
        let (mut writer, reader) = tokio::io::duplex(64);
        writer.write_all(b"1234\n12\n").await.unwrap();
        drop(writer);
        let mut output = Vec::new();
        BoundedLineReader::new(reader, 4)
            .read_to_end(&mut output)
            .await
            .unwrap();
        assert_eq!(output, b"1234\n12\n");
    }

    #[tokio::test]
    async fn rejects_an_oversized_line_before_eof() {
        let (mut writer, reader) = tokio::io::duplex(64);
        writer.write_all(b"12345").await.unwrap();
        let mut output = Vec::new();
        let error = BoundedLineReader::new(reader, 4)
            .read_to_end(&mut output)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }
}
