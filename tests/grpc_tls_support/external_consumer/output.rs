use rustix::fd::AsFd;
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use std::io::{self, Read};

pub(super) struct Capture<R> {
    reader: R,
    bytes: Vec<u8>,
    limit: usize,
    eof: bool,
}
impl<R: Read + AsFd> Capture<R> {
    pub(super) fn new(reader: R, limit: usize) -> io::Result<Self> {
        let flags = fcntl_getfl(&reader)?;
        fcntl_setfl(&reader, flags | OFlags::NONBLOCK)?;
        Ok(Self {
            reader,
            bytes: Vec::new(),
            limit,
            eof: false,
        })
    }
    pub(super) fn drain(&mut self) -> Result<(), &'static str> {
        let mut buffer = [0; 4096];
        while !self.eof {
            let maximum = buffer.len().min(self.limit + 1 - self.bytes.len());
            match self.reader.read(&mut buffer[..maximum]) {
                Ok(0) => self.eof = true,
                Ok(size) => {
                    self.bytes
                        .try_reserve_exact(size)
                        .map_err(|_| "output memory unavailable")?;
                    self.bytes.extend_from_slice(&buffer[..size]);
                    if self.bytes.len() > self.limit {
                        return Err("output byte boundary exceeded");
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return Err("output pipe unavailable"),
            }
        }
        Ok(())
    }
    pub(super) fn eof(&self) -> bool {
        self.eof
    }
    pub(super) fn len(&self) -> usize {
        self.bytes.len()
    }
    pub(super) fn into_text(self) -> String {
        String::from_utf8_lossy(&self.bytes).into_owned()
    }
}
