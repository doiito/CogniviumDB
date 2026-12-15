use super::*;
use cognivium_common::StableError;
use std::io;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;

#[derive(Debug)]
pub(super) struct Source {
    bytes: Arc<[u8]>,
    pub metadata: Range<u64>,
    resident: bool,
    pub reads: Mutex<Vec<(u64, usize)>>,
    pub metadata_calls: AtomicUsize,
    pub fail_metadata_call: AtomicUsize,
}

impl Source {
    pub fn new(bytes: Vec<u8>, prefix: usize, resident: bool) -> Arc<Self> {
        let metadata = (prefix + u64_at(&bytes[prefix..], 48)) as u64..(bytes.len() - 128) as u64;
        Arc::new(Self {
            bytes: bytes.into(),
            metadata,
            resident,
            reads: Mutex::new(Vec::new()),
            metadata_calls: AtomicUsize::new(0),
            fail_metadata_call: AtomicUsize::new(0),
        })
    }

    pub fn metadata_reads(&self) -> Vec<(u64, usize)> {
        self.reads
            .lock()
            .unwrap()
            .iter()
            .copied()
            .filter(|(at, length)| {
                *at < self.metadata.end && *at + *length as u64 > self.metadata.start
            })
            .collect()
    }
}

impl ByteSource for Source {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        self.reads.lock().unwrap().push((offset, output.len()));
        let end = offset
            .checked_add(output.len() as u64)
            .ok_or(io::ErrorKind::InvalidInput)?;
        if offset < self.metadata.end && end > self.metadata.start {
            assert!(!self.resident, "resident metadata was read from the source");
            let call = self.metadata_calls.fetch_add(1, Ordering::Relaxed) + 1;
            if self.fail_metadata_call.load(Ordering::Relaxed) == call {
                return Err(io::Error::other(StableError::new(
                    "IO_ADMISSION_TIMEOUT",
                    "injected metadata source failure",
                )));
            }
        }
        let start = usize::try_from(offset).map_err(|_| io::ErrorKind::InvalidInput)?;
        let end = usize::try_from(end).map_err(|_| io::ErrorKind::InvalidInput)?;
        output.copy_from_slice(
            self.bytes
                .get(start..end)
                .ok_or(io::ErrorKind::UnexpectedEof)?,
        );
        Ok(())
    }

    fn resident_slice(&self, offset: u64, length: usize) -> Option<&[u8]> {
        if self.resident
            && offset == self.metadata.start
            && length as u64 == self.metadata.end - offset
        {
            Some(&self.bytes[offset as usize..self.metadata.end as usize])
        } else {
            None
        }
    }
}
