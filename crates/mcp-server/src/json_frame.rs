//! Validate a complete bounded frame before a lossy generic JSON decoder sees it.
use crate::{BoundedLineReader, ConnectionLifetime};
use std::{
    fmt, io,
    pin::Pin,
    task::{Context, Poll, ready},
};
use tokio::io::{AsyncBufRead, AsyncRead, BufReader, ReadBuf};

mod check;
#[cfg(test)]
mod tests;

/// Production stdio admission, including decoded duplicate keys and JSON shape.
/// Invalid input cancels the connection; no bytes of that frame are exposed.
pub struct StrictJsonLineReader<R> {
    inner: BufReader<BoundedLineReader<R>>,
    connection: ConnectionLifetime,
    frame: Vec<u8>,
    sent: usize,
    validated: bool,
    eof: bool,
    failed: bool,
    maximum_bytes: usize,
    maximum_depth: usize,
    maximum_nodes: usize,
}

impl<R> fmt::Debug for StrictJsonLineReader<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StrictJsonLineReader")
            .field("maximum_bytes", &self.maximum_bytes)
            .field("maximum_depth", &self.maximum_depth)
            .field("maximum_nodes", &self.maximum_nodes)
            .finish_non_exhaustive()
    }
}

impl<R: AsyncRead + Unpin> StrictJsonLineReader<R> {
    pub fn new(
        inner: R,
        maximum_bytes: usize,
        maximum_depth: usize,
        maximum_nodes: usize,
        connection: ConnectionLifetime,
    ) -> Self {
        Self {
            inner: BufReader::with_capacity(
                8 * 1024,
                BoundedLineReader::new(inner, maximum_bytes, connection.clone()),
            ),
            connection,
            frame: Vec::new(),
            sent: 0,
            validated: false,
            eof: false,
            failed: false,
            maximum_bytes,
            maximum_depth,
            maximum_nodes,
        }
    }
}

impl<R: AsyncRead + Unpin> StrictJsonLineReader<R> {
    fn poll_frame(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<bool>> {
        if self.validated {
            return Poll::Ready(Ok(true));
        }
        if self.eof {
            return Poll::Ready(Ok(false));
        }
        loop {
            let bytes = ready!(Pin::new(&mut self.inner).poll_fill_buf(cx))?;
            if bytes.is_empty() {
                self.eof = true;
                if self.frame.is_empty() {
                    return Poll::Ready(Ok(false));
                }
                break;
            }
            let newline = bytes.iter().position(|byte| *byte == b'\n');
            let take = newline.map_or(bytes.len(), |position| position + 1);
            let needed = self
                .frame
                .len()
                .checked_add(take)
                .ok_or_else(invalid_frame)?;
            let maximum = self.maximum_bytes.saturating_add(1);
            if needed > maximum {
                return Poll::Ready(Err(invalid_frame()));
            }
            if needed > self.frame.capacity() {
                let capacity = needed.max(self.frame.capacity().saturating_mul(2).min(maximum));
                self.frame
                    .try_reserve_exact(capacity - self.frame.len())
                    .map_err(|_| invalid_frame())?;
            }
            self.frame.extend_from_slice(&bytes[..take]);
            Pin::new(&mut self.inner).consume(take);
            if newline.is_some() {
                break;
            }
        }
        check::validate(&self.frame, self.maximum_depth, self.maximum_nodes)
            .map_err(|_| invalid_frame())?;
        self.validated = true;
        Poll::Ready(Ok(true))
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for StrictJsonLineReader<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buffer.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if this.failed {
            return Poll::Ready(Err(invalid_frame()));
        }
        if this.validated && this.sent == this.frame.len() {
            this.frame.clear();
            this.sent = 0;
            this.validated = false;
        }
        match ready!(this.poll_frame(cx)) {
            Ok(true) => {
                let end = this.sent + buffer.remaining().min(this.frame.len() - this.sent);
                buffer.put_slice(&this.frame[this.sent..end]);
                this.sent = end;
                Poll::Ready(Ok(()))
            }
            Ok(false) => Poll::Ready(Ok(())),
            Err(_) => {
                this.failed = true;
                this.connection.cancel();
                Poll::Ready(Err(invalid_frame()))
            }
        }
    }
}

fn invalid_frame() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "MCP input frame violates the bounded JSON contract",
    )
}

pub(crate) fn validate_json_bytes(
    bytes: &[u8],
    maximum_depth: usize,
    maximum_nodes: usize,
) -> Result<(), serde_json::Error> {
    check::validate(bytes, maximum_depth, maximum_nodes)
}

#[cfg(feature = "fuzzing")]
pub(crate) fn validate_fuzz_frame(bytes: &[u8], depth: usize, nodes: usize) -> bool {
    check::validate(bytes, depth, nodes).is_ok()
}
