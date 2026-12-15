use super::*;
use crate::{ColumnarLimits, PhysicalRow, RowGroupCachePool, RowOperation, SegmentReader};
use cognivium_types::{CommitSeq, ResourceId};

#[derive(Debug)]
struct Raw(Vec<u8>);
impl PositionedRead for Raw {
    fn read_at(&self, out: &mut [u8], offset: u64) -> std::io::Result<usize> {
        let start =
            usize::try_from(offset).map_err(|_| Error::new(ErrorKind::InvalidInput, "offset"))?;
        let bytes = self.0.get(start..).unwrap_or_default();
        let n = out.len().min(bytes.len());
        out[..n].copy_from_slice(&bytes[..n]);
        Ok(n)
    }
}
#[derive(Debug)]
struct Source {
    logical: MemoryByteSource,
    raw: Raw,
}
impl ByteSource for Source {
    fn len(&self) -> u64 {
        self.logical.len()
    }
    fn read_exact_at(&self, offset: u64, out: &mut [u8]) -> std::io::Result<()> {
        self.logical.read_exact_at(offset, out)
    }
    fn physical_backup_input(&self) -> Option<PhysicalBackupInput<'_>> {
        Some(PhysicalBackupInput {
            input: &self.raw,
            bytes: self.raw.0.len() as u64,
        })
    }
}
fn bytes() -> Vec<u8> {
    SegmentReader::build(
        vec![PhysicalRow {
            resource_id: ResourceId::parse("physical-input").unwrap(),
            commit_seq: CommitSeq(1),
            type_url: "physical.input".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: b"logical bytes".to_vec(),
        }],
        ColumnarLimits::default(),
    )
    .unwrap()
    .0
}
#[test]
fn optional_physical_input_defaults_to_unavailable_for_logical_memory_sources() {
    let source = MemoryByteSource::from_vec(bytes());
    assert!(source.physical_backup_input().is_none());
    let reader = SegmentReader::open(bytes(), ColumnarLimits::default()).unwrap();
    assert!(reader.physical_backup_input().is_none());
}
#[test]
fn complete_region_forwards_physical_bytes_and_real_eof_while_subregion_refuses() {
    let bytes = bytes();
    let n = bytes.len() as u64;
    let limits = ColumnarLimits::default();
    let cache = RowGroupCachePool::from_limits(&limits).unwrap();
    let source: Arc<dyn ByteSource> = Arc::new(Source {
        logical: MemoryByteSource::from_vec(bytes.clone()),
        raw: Raw(vec![0x65; 97]),
    });
    let reader =
        SegmentReader::open_source_region_with_cache(source, 0..n, limits.clone(), cache.clone())
            .unwrap();
    let physical = reader.physical_backup_input().unwrap();
    assert_eq!(physical.bytes, 97);
    assert_ne!(physical.bytes, reader.encoded_len() as u64);
    let mut raw = [0; 97];
    cognivium_common::positioned_io::read_exact_at(physical.input, 0, &mut raw).unwrap();
    assert_eq!(raw, [0x65; 97]);
    assert_eq!(physical.input.read_at(&mut [0; 1], 97).unwrap(), 0);
    let mut embedded = vec![0; 11];
    embedded.extend_from_slice(&bytes);
    let source: Arc<dyn ByteSource> = Arc::new(Source {
        logical: MemoryByteSource::from_vec(embedded),
        raw: Raw(vec![0x77; 98]),
    });
    let region =
        SegmentReader::open_source_region_with_cache(source, 11..11 + n, limits, cache).unwrap();
    assert!(region.physical_backup_input().is_none());
}
