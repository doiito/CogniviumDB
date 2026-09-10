use super::*;

struct Reader<'a> {
    data: &'a [u8],
    maximum: usize,
    interrupt: bool,
    fail_after: Option<usize>,
    read: usize,
}
impl Read for Reader<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        assert!(buffer.len() <= 65536, "copy scratch must stay bounded");
        if self.interrupt {
            self.interrupt = false;
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.interrupt = true;
        if self.fail_after.is_some_and(|limit| self.read >= limit) {
            return Err(io::Error::other("source failed"));
        }
        let take = buffer.len().min(self.maximum);
        let count = self.data.read(&mut buffer[..take])?;
        self.read += count;
        Ok(count)
    }
}
struct Writer {
    bytes: Vec<u8>,
    maximum: usize,
    interrupt: bool,
    stop: Option<(usize, bool)>,
}
impl Write for Writer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        assert!(bytes.len() <= 65536);
        if self.interrupt {
            self.interrupt = false;
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.interrupt = true;
        if let Some((limit, error)) = self.stop {
            if self.bytes.len() >= limit {
                return if error {
                    Err(io::Error::other("destination failed"))
                } else {
                    Ok(0)
                };
            }
        }
        let count = self.maximum.min(bytes.len());
        self.bytes.extend_from_slice(&bytes[..count]);
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn exact_copy_matches_authority_with_bounded_short_interrupted_io_and_length_errors() {
    for length in [0, 1, 65535, 65536, 65537, 131101] {
        let input: Vec<_> = (0..length).map(|i| (i * 17) as u8).collect();
        for maximum in [1, 7, 65536] {
            let mut reader = Reader {
                data: &input,
                maximum,
                interrupt: true,
                fail_after: None,
                read: 0,
            };
            let mut writer = Writer {
                bytes: Vec::new(),
                maximum,
                interrupt: true,
                stop: None,
            };
            let copied = blake3_copy_exact(&mut reader, &mut writer, length as u64).unwrap();
            assert_eq!(
                copied,
                FileIntegrity {
                    bytes: length as u64,
                    digest: Digest::blake3(&input)
                }
            );
            assert_eq!(writer.bytes, input);
        }
        assert_eq!(
            blake3_copy_exact(&mut input.as_slice(), &mut Vec::new(), length as u64 + 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
        if length > 0 {
            assert_eq!(
                blake3_copy_exact(&mut input.as_slice(), &mut Vec::new(), length as u64 - 1)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
        }
    }
}

#[test]
fn exact_copy_propagates_source_and_destination_failures_without_success_receipt() {
    let input = vec![42; 131101];
    let mut reader = Reader {
        data: &input,
        maximum: 7,
        interrupt: true,
        fail_after: Some(100),
        read: 0,
    };
    assert_eq!(
        blake3_copy_exact(&mut reader, &mut Vec::new(), input.len() as u64)
            .unwrap_err()
            .kind(),
        io::ErrorKind::Other
    );
    for error in [false, true] {
        let mut writer = Writer {
            bytes: Vec::new(),
            maximum: 7,
            interrupt: true,
            stop: Some((100, error)),
        };
        assert_eq!(
            blake3_copy_exact(&mut input.as_slice(), &mut writer, input.len() as u64)
                .unwrap_err()
                .kind(),
            if error {
                io::ErrorKind::Other
            } else {
                io::ErrorKind::WriteZero
            }
        );
        assert!(!writer.bytes.is_empty());
        assert!(writer.bytes.len() < input.len());
    }
}
