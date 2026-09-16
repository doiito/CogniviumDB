use std::io::{self, Write};

use serde::Serialize;

pub(crate) fn serialize<T: Serialize>(value: &T, maximum: u64) -> serde_json::Result<Vec<u8>> {
    let maximum = usize::try_from(maximum).unwrap_or(usize::MAX);
    let mut writer = BoundedBuffer {
        bytes: Vec::new(),
        remaining: maximum,
    };
    serde_json::to_writer_pretty(&mut writer, value)?;
    Ok(writer.bytes)
}

struct BoundedBuffer {
    bytes: Vec<u8>,
    remaining: usize,
}

impl Write for BoundedBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.remaining {
            return Err(io::Error::other("replication JSON byte limit"));
        }
        self.bytes
            .try_reserve_exact(bytes.len())
            .map_err(|_| io::Error::other("replication JSON allocation failed"))?;
        self.bytes.extend_from_slice(bytes);
        self.remaining -= bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
