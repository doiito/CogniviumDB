use std::io::{self, Read, Seek, SeekFrom, Write};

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

#[derive(Debug)]
pub(crate) struct BoundedSeekable<T> {
    inner: T,
    maximum: u64,
    position: u64,
    length: u64,
}

impl<T> BoundedSeekable<T> {
    pub(crate) fn new(inner: T, maximum: u64) -> Self {
        Self {
            inner,
            maximum,
            position: 0,
            length: 0,
        }
    }

    pub(crate) fn finish(self) -> (T, u64) {
        (self.inner, self.length)
    }
}

impl<T: Read> Read for BoundedSeekable<T> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(output)?;
        self.position = self
            .position
            .checked_add(read as u64)
            .ok_or_else(|| io::Error::other("artifact seekable position overflow"))?;
        Ok(read)
    }
}

impl<T: Write> Write for BoundedSeekable<T> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let end = self
            .position
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| io::Error::other("artifact seekable position overflow"))?;
        if end > self.maximum {
            return Err(io::Error::new(
                io::ErrorKind::FileTooLarge,
                "artifact seekable emitter exceeded its declared maximum",
            ));
        }
        let written = self.inner.write(bytes)?;
        self.position = self
            .position
            .checked_add(written as u64)
            .ok_or_else(|| io::Error::other("artifact seekable position overflow"))?;
        self.length = self.length.max(self.position);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl<T: Seek> Seek for BoundedSeekable<T> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let offset = self.inner.seek(position)?;
        if offset > self.maximum || offset > self.length {
            return Err(io::Error::new(
                io::ErrorKind::FileTooLarge,
                "artifact seekable emitter sought beyond its written high-water mark",
            ));
        }
        self.position = offset;
        Ok(offset)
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

    #[test]
    fn bounded_seekable_tracks_high_water_and_rejects_out_of_plan_ranges() {
        let mut file = BoundedSeekable::new(io::Cursor::new(Vec::new()), 6);
        file.write_all(b"abcdef").unwrap();
        file.seek(SeekFrom::Start(1)).unwrap();
        file.write_all(b"XY").unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        let mut bytes = [0_u8; 6];
        file.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes, b"aXYdef");
        assert_eq!(
            file.write(b"x").unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        assert_eq!(
            file.seek(SeekFrom::Start(7)).unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        let (cursor, length) = file.finish();
        assert_eq!(length, 6);
        assert_eq!(cursor.into_inner(), b"aXYdef");
    }

    #[test]
    fn bounded_seekable_rejects_sparse_holes_below_the_plan_limit() {
        let mut file = BoundedSeekable::new(io::Cursor::new(Vec::new()), 64);
        file.write_all(b"abc").unwrap();
        assert_eq!(
            file.seek(SeekFrom::Start(4)).unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
    }
}
