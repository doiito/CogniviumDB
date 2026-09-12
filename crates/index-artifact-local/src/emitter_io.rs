use std::io::{self, Write};

#[derive(Debug)]
pub(crate) struct BoundedWriter<W> {
    inner: W,
    maximum: u64,
    written: u64,
}

impl<W> BoundedWriter<W> {
    pub(crate) fn new(inner: W, maximum: u64) -> Self {
        Self {
            inner,
            maximum,
            written: 0,
        }
    }

    pub(crate) fn finish(self) -> W {
        self.inner
    }
}

impl<W: Write> Write for BoundedWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let requested = u64::try_from(bytes.len())
            .ok()
            .and_then(|bytes| self.written.checked_add(bytes))
            .ok_or_else(|| io::Error::other("artifact stream byte count overflow"))?;
        if requested > self.maximum {
            return Err(io::Error::new(
                io::ErrorKind::FileTooLarge,
                "artifact emitter exceeded its declared maximum",
            ));
        }
        let written = self.inner.write(bytes)?;
        self.written = self
            .written
            .checked_add(written as u64)
            .ok_or_else(|| io::Error::other("artifact stream byte count overflow"))?;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
