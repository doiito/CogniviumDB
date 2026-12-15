use std::io::{self, Cursor};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::*;
use cognivium_common::{MemoryReservation, Result, StableError};
use cognivium_types::{CommitSeq, ResourceId};

#[derive(Debug)]
pub struct Source {
    pub bytes: Mutex<Vec<u8>>,
    pub mode: AtomicUsize,
    pub original_reads: AtomicUsize,
    pub view_reads: AtomicUsize,
    pub created: AtomicUsize,
    pub dropped: AtomicUsize,
}
impl Source {
    pub fn new(bytes: Vec<u8>, mode: usize) -> Arc<Self> {
        Arc::new(Self {
            bytes: Mutex::new(bytes),
            mode: AtomicUsize::new(mode),
            original_reads: AtomicUsize::new(0),
            view_reads: AtomicUsize::new(0),
            created: AtomicUsize::new(0),
            dropped: AtomicUsize::new(0),
        })
    }
    fn copy(&self, at: u64, output: &mut [u8]) -> io::Result<()> {
        let at = usize::try_from(at).map_err(|_| io::ErrorKind::InvalidInput)?;
        let end = at
            .checked_add(output.len())
            .ok_or(io::ErrorKind::InvalidInput)?;
        output.copy_from_slice(
            self.bytes
                .lock()
                .unwrap()
                .get(at..end)
                .ok_or(io::ErrorKind::UnexpectedEof)?,
        );
        Ok(())
    }
}
impl ByteSource for Source {
    fn len(&self) -> u64 {
        self.bytes.lock().unwrap().len() as u64
    }
    fn read_exact_at(&self, at: u64, output: &mut [u8]) -> io::Result<()> {
        self.original_reads.fetch_add(1, Ordering::Relaxed);
        self.copy(at, output)
    }
    fn read_scope<'a>(
        &'a self,
        memory: SourceReadMemory<'_>,
    ) -> Result<Option<Box<dyn ByteSource + 'a>>> {
        if self.mode.load(Ordering::Relaxed) == 0 {
            return Ok(None);
        }
        let reservation = memory.reserve_owned(size_of::<View<'_>>())?;
        if self.mode.load(Ordering::Relaxed) == 3 {
            return Err(StableError::new(
                "IO_ADMISSION_TIMEOUT",
                "injected scope factory refusal",
            ));
        }
        self.created.fetch_add(1, Ordering::Relaxed);
        Ok(Some(Box::new(View {
            source: self,
            _reservation: reservation,
        })))
    }
}
#[derive(Debug)]
struct View<'a> {
    source: &'a Source,
    _reservation: MemoryReservation,
}
impl ByteSource for View<'_> {
    fn len(&self) -> u64 {
        self.source.len() - u64::from(self.source.mode.load(Ordering::Relaxed) == 2)
    }
    fn read_exact_at(&self, at: u64, output: &mut [u8]) -> io::Result<()> {
        self.source.view_reads.fetch_add(1, Ordering::Relaxed);
        self.source.copy(at, output)
    }
}
impl Drop for View<'_> {
    fn drop(&mut self) {
        self.source.dropped.fetch_add(1, Ordering::Relaxed);
    }
}

pub fn values() -> Vec<PhysicalRow> {
    (0..7)
        .map(|i| PhysicalRow {
            resource_id: ResourceId::parse(format!("scope-{i:04}")).unwrap(),
            commit_seq: CommitSeq(1),
            type_url: "scope.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![b'a' + i as u8; 17],
        })
        .collect()
}
pub fn encoded(v3: bool) -> (Vec<u8>, ColumnarLimits, ExpectedSegmentIntegrity) {
    let limits = ColumnarLimits {
        row_group_rows: 2,
        max_cached_row_group_bytes: 1,
        ..ColumnarLimits::default()
    };
    let rows = values();
    let bytes = if v3 {
        let mut writer =
            SortedSegmentEncoder::with_sink(Cursor::new(Vec::new()), limits.clone()).unwrap();
        for row in &rows {
            writer.push(row.clone()).unwrap();
        }
        writer.finish_into().unwrap().0.into_inner()
    } else {
        crate::codec::encode_v2_fixture(rows.clone(), &limits).unwrap()
    };
    assert_eq!(&bytes[..8], if v3 { b"CVCLSG03" } else { b"CVCLSG02" });
    let expected = ExpectedSegmentIntegrity {
        digest: cognivium_common::Digest::blake3(&bytes),
        crc32: cognivium_common::checksum::hash(&bytes),
        row_count: rows.len(),
    };
    (bytes, limits, expected)
}

#[cfg(feature = "metadata-tail")]
#[derive(Debug, Default)]
pub struct Spool(pub Vec<u8>);
#[cfg(feature = "metadata-tail")]
impl MetadataSpool for Spool {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0.extend_from_slice(bytes);
        Ok(())
    }
    fn finish_writing(self: Box<Self>) -> io::Result<Box<dyn MetadataSpoolReader>> {
        Ok(Box::new(Cursor::new(self.0)))
    }
}
