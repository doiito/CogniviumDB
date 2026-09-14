use std::fs::{File, OpenOptions};
use std::io::{Error, ErrorKind};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_testkit::benchmark::{ProcessIoCounters, distribution};
use serde_json::{Value, json};

use crate::{ByteSource, ByteSourceUsage};

#[derive(Debug)]
pub(super) struct PersistentSource {
    file: File,
    length: u64,
    calls: AtomicU64,
    bytes: AtomicU64,
}

impl PersistentSource {
    pub(super) fn open(path: &Path) -> Self {
        let file = OpenOptions::new().read(true).open(path).unwrap();
        let length = file.metadata().unwrap().len();
        Self {
            file,
            length,
            calls: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }
    }
}

impl ByteSource for PersistentSource {
    fn len(&self) -> u64 {
        self.length
    }

    fn read_exact_at(&self, offset: u64, mut output: &mut [u8]) -> std::io::Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let requested = output.len() as u64;
        if offset
            .checked_add(requested)
            .is_none_or(|end| end > self.length)
        {
            return Err(Error::new(ErrorKind::UnexpectedEof, "source range"));
        }
        let mut position = offset;
        while !output.is_empty() {
            match self.file.read_at(output, position) {
                Ok(0) => return Err(Error::new(ErrorKind::UnexpectedEof, "short read")),
                Ok(read) => {
                    self.bytes.fetch_add(read as u64, Ordering::Relaxed);
                    position += read as u64;
                    output = &mut output[read..];
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "persistent-typed-benchmark"
    }

    fn usage(&self) -> ByteSourceUsage {
        ByteSourceUsage {
            read_calls: self.calls.load(Ordering::Relaxed),
            read_bytes: self.bytes.load(Ordering::Relaxed),
            ..ByteSourceUsage::default()
        }
    }
}

pub(super) fn process_delta(
    before: Option<ProcessIoCounters>,
    after: Option<ProcessIoCounters>,
) -> (u64, u64) {
    before
        .zip(after)
        .map(|(before, after)| {
            (
                after.read_write_calls[0] - before.read_write_calls[0],
                after.storage_bytes[0] - before.storage_bytes[0],
            )
        })
        .unwrap_or_default()
}

pub(super) fn set_constant(slot: &mut Option<u64>, value: u64) {
    if let Some(previous) = slot {
        assert_eq!(*previous, value);
    } else {
        *slot = Some(value);
    }
}

pub(super) fn arm_report(
    wall: &[u64],
    cpu: &[u64],
    process_calls: &[u64],
    physical_bytes: &[u64],
    source_calls: u64,
    source_bytes: u64,
) -> Value {
    json!({
        "wall":distribution(wall),
        "thread_cpu":distribution(cpu),
        "process_read_calls":process_calls,
        "process_physical_read_bytes":physical_bytes,
        "source_calls_per_sample":source_calls,
        "source_bytes_per_sample":source_bytes,
    })
}
