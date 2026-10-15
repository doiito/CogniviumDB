#![forbid(unsafe_code)]

pub mod benchmark;
pub mod concurrency_gate;
pub mod diagnostics;
pub mod fault;
pub mod phase;
pub mod process;
pub mod process_resource;
pub mod signed_token;
pub mod syscall_audit;
pub mod wal_fixture;

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug)]
pub struct TestClock {
    millis: AtomicU64,
}

impl TestClock {
    pub const fn new(millis: u64) -> Self {
        Self {
            millis: AtomicU64::new(millis),
        }
    }

    pub fn now(&self) -> u64 {
        self.millis.load(Ordering::SeqCst)
    }

    pub fn advance(&self, millis: u64) {
        self.millis.fetch_add(millis, Ordering::SeqCst);
    }
}

pub fn corrupt_byte(path: &Path, offset: u64) -> std::io::Result<()> {
    use std::io::{Read, Seek, SeekFrom, Write};
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut value = [0_u8; 1];
    file.read_exact(&mut value)?;
    value[0] ^= 0xff;
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(&value)?;
    file.sync_all()
}
