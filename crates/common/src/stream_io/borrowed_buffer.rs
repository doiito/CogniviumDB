use std::io::{self, Seek, SeekFrom, Write};

/// A buffered writer over caller-owned memory. Buffered bytes are only
/// committed by `flush`/`finish`; drop deliberately performs no hidden I/O.
#[derive(Debug)]
pub struct BorrowedBufWriter<'a, W> {
    inner: W,
    buffer: &'a mut [u8],
    buffered: usize,
}

impl<'a, W: Write> BorrowedBufWriter<'a, W> {
    pub fn new(inner: W, buffer: &'a mut [u8]) -> io::Result<Self> {
        if buffer.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "borrowed writer buffer must be nonempty",
            ));
        }
        Ok(Self {
            inner,
            buffer,
            buffered: 0,
        })
    }

    pub fn finish(mut self) -> io::Result<W> {
        self.flush()?;
        Ok(self.inner)
    }

    fn flush_buffer(&mut self) -> io::Result<()> {
        let mut written = 0;
        while written < self.buffered {
            match self.inner.write(&self.buffer[written..self.buffered]) {
                Ok(0) => {
                    self.retain_unwritten(written);
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "failed to flush borrowed writer buffer",
                    ));
                }
                Ok(count) if count <= self.buffered - written => written += count,
                Ok(_) => {
                    self.retain_unwritten(written);
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "writer exceeded supplied buffer",
                    ));
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    self.retain_unwritten(written);
                    return Err(error);
                }
            }
        }
        self.buffered = 0;
        Ok(())
    }

    fn retain_unwritten(&mut self, written: usize) {
        if written == 0 {
            return;
        }
        self.buffer.copy_within(written..self.buffered, 0);
        self.buffered -= written;
    }
}

impl<W: Write> Write for BorrowedBufWriter<'_, W> {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        if input.is_empty() {
            return Ok(0);
        }
        if input.len() > self.buffer.len() - self.buffered {
            self.flush_buffer()?;
        }
        if input.len() >= self.buffer.len() {
            return self.inner.write(input);
        }
        let end = self
            .buffered
            .checked_add(input.len())
            .ok_or_else(|| io::Error::other("borrowed writer length overflow"))?;
        self.buffer[self.buffered..end].copy_from_slice(input);
        self.buffered = end;
        Ok(input.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flush_buffer()?;
        self.inner.flush()
    }
}

impl<W: Write + Seek> Seek for BorrowedBufWriter<'_, W> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.flush_buffer()?;
        self.inner.seek(position)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct ShortWriter {
        output: Vec<u8>,
        maximum: usize,
        interrupted: bool,
        fail_after: Option<usize>,
    }

    impl Write for ShortWriter {
        fn write(&mut self, input: &[u8]) -> io::Result<usize> {
            if !self.interrupted {
                self.interrupted = true;
                return Err(io::ErrorKind::Interrupted.into());
            }
            if self
                .fail_after
                .is_some_and(|limit| self.output.len() >= limit)
            {
                return Err(io::Error::other("injected write failure"));
            }
            let count = input.len().min(self.maximum);
            self.output.extend_from_slice(&input[..count]);
            Ok(count)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn arbitrary_short_and_interrupted_writes_preserve_exact_bytes() {
        for capacity in [1, 7, 64] {
            let mut buffer = vec![0; capacity];
            let destination = ShortWriter {
                output: Vec::new(),
                maximum: 3,
                interrupted: false,
                fail_after: None,
            };
            let mut writer = BorrowedBufWriter::new(destination, &mut buffer).unwrap();
            writer.write_all(b"abcdefgh").unwrap();
            writer.write_all(b"ijklmnop").unwrap();
            let destination = writer.finish().unwrap();
            assert_eq!(destination.output, b"abcdefghijklmnop");
        }
    }

    #[test]
    fn failed_flush_retains_only_the_unwritten_suffix() {
        let mut buffer = [0; 16];
        let destination = ShortWriter {
            output: Vec::new(),
            maximum: 3,
            interrupted: true,
            fail_after: Some(3),
        };
        let mut writer = BorrowedBufWriter::new(destination, &mut buffer).unwrap();
        writer.write_all(b"abcdefgh").unwrap();
        assert_eq!(writer.flush().unwrap_err().kind(), io::ErrorKind::Other);
        assert_eq!(writer.inner.output, b"abc");
        assert_eq!(&writer.buffer[..writer.buffered], b"defgh");
        writer.inner.fail_after = None;
        let destination = writer.finish().unwrap();
        assert_eq!(destination.output, b"abcdefgh");
    }

    #[test]
    fn empty_buffer_is_rejected_and_drop_does_not_write() {
        assert!(BorrowedBufWriter::new(Vec::<u8>::new(), &mut []).is_err());
        let mut buffer = [0; 4];
        let mut destination = Vec::new();
        {
            let mut writer = BorrowedBufWriter::new(&mut destination, &mut buffer).unwrap();
            writer.write_all(b"abc").unwrap();
        }
        assert!(destination.is_empty());
    }

    #[test]
    fn seek_flushes_buffered_bytes_before_repositioning() {
        let mut buffer = [0; 8];
        let destination = io::Cursor::new(vec![b'_'; 6]);
        let mut writer = BorrowedBufWriter::new(destination, &mut buffer).unwrap();
        writer.write_all(b"abcd").unwrap();
        assert_eq!(writer.seek(SeekFrom::Start(1)).unwrap(), 1);
        writer.write_all(b"Z").unwrap();
        let destination = writer.finish().unwrap();
        assert_eq!(destination.into_inner(), b"aZcd__");
    }
}
