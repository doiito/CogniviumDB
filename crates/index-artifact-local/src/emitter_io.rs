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

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Default)]
    struct ShortThenFull {
        bytes: Vec<u8>,
        calls: u32,
    }

    impl Write for ShortThenFull {
        fn write(&mut self, input: &[u8]) -> io::Result<usize> {
            self.calls += 1;
            if self.calls == 2 {
                return Err(io::Error::from_raw_os_error(28));
            }
            let committed = input.len().min(3);
            self.bytes.extend_from_slice(&input[..committed]);
            Ok(committed)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn bounded_writer_accounts_only_committed_short_prefix_before_enospc() {
        let mut writer = BoundedWriter::new(ShortThenFull::default(), 6);
        let error = writer.write_all(b"abcdef").unwrap_err();
        assert_eq!(error.raw_os_error(), Some(28));
        assert_eq!(writer.written, 3);
        let inner = writer.finish();
        assert_eq!(inner.bytes, b"abc");
        assert_eq!(inner.calls, 2);
    }

    #[test]
    fn bounded_writer_retries_arbitrary_short_progress_without_overcounting() {
        #[derive(Debug, Default)]
        struct OneByte(Vec<u8>);

        impl Write for OneByte {
            fn write(&mut self, input: &[u8]) -> io::Result<usize> {
                let Some(byte) = input.first() else {
                    return Ok(0);
                };
                self.0.push(*byte);
                Ok(1)
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let mut writer = BoundedWriter::new(OneByte::default(), 6);
        writer.write_all(b"abcdef").unwrap();
        assert_eq!(writer.written, 6);
        assert_eq!(writer.finish().0, b"abcdef");
    }
}
