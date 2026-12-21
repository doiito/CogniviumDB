use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io::{self, Read, Seek, SeekFrom};
use std::sync::Arc;

use cognivium_common::{Deadline, Result, StableError};
use serde::{Deserialize, Serialize};

use crate::{ArtifactFile, ArtifactManifest};

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactSourceUsage {
    pub read_calls: u64,
    pub read_bytes: u64,
    pub read_errors: u64,
    #[serde(default)]
    pub backend_calls: u64,
    #[serde(default)]
    pub backend_interrupts: u64,
    #[serde(default)]
    pub backend_short_progress: u64,
}

/// Optional replay for a pinned, verified immutable generation. The consumer
/// must keep entries private to this source and exact logical range, publish
/// only after format validation, and repeat that validation on replay.
/// Encrypted sources may retain only sealed bytes and must authenticate again.
pub trait ArtifactRangeReuse: Send + Sync {
    /// Maximum storage required for any offset, or None for unsupported sizes.
    fn entry_capacity(&self, maximum_range: usize) -> Option<usize>;

    /// Read from the source and return the used prefix of the prepaid entry.
    fn capture(&self, offset: u64, output: &mut [u8], entry: &mut [u8]) -> io::Result<usize>;

    /// Revalidate access and reconstruct the range. Errors must be propagated.
    fn replay(
        &self,
        offset: u64,
        output: &mut [u8],
        entry: &[u8],
        deadline: Deadline,
    ) -> io::Result<()>;
}

pub trait ArtifactByteSource: Debug + Send + Sync {
    fn len(&self) -> u64;

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()>;

    fn range_reuse(&self) -> Option<&dyn ArtifactRangeReuse> {
        None
    }

    /// Opt in to a caller-owned, in-memory prepared projection. Requires a
    /// pinned plaintext source and renewed access/identity checks on each use.
    /// Sealed-only range replay is insufficient for retaining a projection.
    fn validate_prepared_read(&self, _deadline: Deadline) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            StableError::new(
                "UNSUPPORTED_CAPABILITY",
                "artifact does not permit prepared projections",
            ),
        ))
    }

    fn backend_name(&self) -> &'static str {
        "custom"
    }

    fn usage(&self) -> ArtifactSourceUsage {
        ArtifactSourceUsage::default()
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// O(1)-state, read-only cursor over a governed positioned artifact source.
/// It deliberately rejects seeks outside `0..=len` so format readers cannot
/// defer an invalid range until a later allocation or I/O operation.
#[derive(Debug, Clone)]
pub struct ArtifactSourceCursor {
    source: Arc<dyn ArtifactByteSource>,
    position: u64,
}

impl ArtifactSourceCursor {
    pub fn new(source: Arc<dyn ArtifactByteSource>) -> Self {
        Self {
            source,
            position: 0,
        }
    }

    pub const fn position(&self) -> u64 {
        self.position
    }

    pub fn source(&self) -> &Arc<dyn ArtifactByteSource> {
        &self.source
    }

    pub fn into_source(self) -> Arc<dyn ArtifactByteSource> {
        self.source
    }
}

impl Read for ArtifactSourceCursor {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() || self.position == self.source.len() {
            return Ok(0);
        }
        let remaining = self
            .source
            .len()
            .checked_sub(self.position)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "cursor past EOF"))?;
        let count = usize::try_from(remaining.min(output.len() as u64))
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "read size"))?;
        self.source
            .read_exact_at(self.position, &mut output[..count])?;
        self.position = self
            .position
            .checked_add(count as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "cursor overflow"))?;
        Ok(count)
    }
}

impl Seek for ArtifactSourceCursor {
    fn seek(&mut self, target: SeekFrom) -> io::Result<u64> {
        let length = i128::from(self.source.len());
        let target = match target {
            SeekFrom::Start(offset) => i128::from(offset),
            SeekFrom::Current(delta) => i128::from(self.position)
                .checked_add(i128::from(delta))
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek overflow"))?,
            SeekFrom::End(delta) => length
                .checked_add(i128::from(delta))
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek overflow"))?,
        };
        if target < 0 || target > length {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "artifact cursor seek is outside the source",
            ));
        }
        let position = u64::try_from(target)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "seek position"))?;
        self.position = position;
        Ok(position)
    }
}

/// A fixed-capacity, fallibly allocated sequential cursor for governed
/// artifact sources. Small reads are coalesced without changing source
/// ownership or positioned-I/O accounting; large reads bypass the buffer.
#[derive(Debug)]
pub struct ArtifactBufferedCursor {
    source: Arc<dyn ArtifactByteSource>,
    position: u64,
    buffer: Box<[u8]>,
    buffer_start: u64,
    buffered: usize,
}

impl ArtifactBufferedCursor {
    pub fn new(source: Arc<dyn ArtifactByteSource>, capacity: usize) -> Result<Self> {
        if capacity == 0 || capacity > isize::MAX as usize {
            return Err(StableError::new(
                "ARTIFACT_CURSOR_LIMIT",
                "artifact cursor buffer capacity is invalid",
            ));
        }
        let mut buffer = Vec::new();
        buffer.try_reserve_exact(capacity).map_err(|_| {
            StableError::new(
                "ARTIFACT_CURSOR_LIMIT",
                "artifact cursor buffer allocation failed",
            )
        })?;
        buffer.resize(capacity, 0);
        Ok(Self {
            source,
            position: 0,
            buffer: buffer.into_boxed_slice(),
            buffer_start: 0,
            buffered: 0,
        })
    }

    pub const fn position(&self) -> u64 {
        self.position
    }

    pub fn source(&self) -> &Arc<dyn ArtifactByteSource> {
        &self.source
    }

    pub fn into_source(self) -> Arc<dyn ArtifactByteSource> {
        self.source
    }

    pub const fn capacity(&self) -> usize {
        self.buffer.len()
    }

    fn contains_position(&self) -> bool {
        self.position >= self.buffer_start
            && self
                .buffer_start
                .checked_add(self.buffered as u64)
                .is_some_and(|end| self.position < end)
    }

    fn advance(&mut self, bytes: usize) -> io::Result<()> {
        self.position = self
            .position
            .checked_add(bytes as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "cursor overflow"))?;
        Ok(())
    }
}

impl Read for ArtifactBufferedCursor {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() || self.position == self.source.len() {
            return Ok(0);
        }
        let remaining = self
            .source
            .len()
            .checked_sub(self.position)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "cursor past EOF"))?;
        let requested = usize::try_from(remaining.min(output.len() as u64))
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "read size"))?;
        if output.len() >= self.buffer.len() {
            self.source
                .read_exact_at(self.position, &mut output[..requested])?;
            self.advance(requested)?;
            self.buffered = 0;
            return Ok(requested);
        }
        if !self.contains_position() {
            let fill = usize::try_from(remaining.min(self.buffer.len() as u64))
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "buffer size"))?;
            self.source
                .read_exact_at(self.position, &mut self.buffer[..fill])?;
            self.buffer_start = self.position;
            self.buffered = fill;
        }
        let offset = usize::try_from(self.position - self.buffer_start)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "buffer offset"))?;
        let available = self
            .buffered
            .checked_sub(offset)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "buffer range"))?;
        let count = requested.min(available);
        output[..count].copy_from_slice(&self.buffer[offset..offset + count]);
        self.advance(count)?;
        Ok(count)
    }
}

impl Seek for ArtifactBufferedCursor {
    fn seek(&mut self, target: SeekFrom) -> io::Result<u64> {
        let length = i128::from(self.source.len());
        let target = match target {
            SeekFrom::Start(offset) => i128::from(offset),
            SeekFrom::Current(delta) => i128::from(self.position)
                .checked_add(i128::from(delta))
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek overflow"))?,
            SeekFrom::End(delta) => length
                .checked_add(i128::from(delta))
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek overflow"))?,
        };
        if target < 0 || target > length {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "artifact cursor seek is outside the source",
            ));
        }
        self.position = u64::try_from(target)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "seek position"))?;
        Ok(self.position)
    }
}

#[derive(Debug, Clone)]
pub struct ArtifactRangeFile {
    pub metadata: ArtifactFile,
    pub source: Arc<dyn ArtifactByteSource>,
}

impl ArtifactRangeFile {
    pub fn new(metadata: ArtifactFile, source: Arc<dyn ArtifactByteSource>) -> Self {
        Self { metadata, source }
    }
}

#[derive(Debug, Clone)]
pub struct ArtifactRangeSnapshot {
    pub manifest: ArtifactManifest,
    pub files: BTreeMap<String, ArtifactRangeFile>,
    _memory_owner: Option<Arc<dyn Debug + Send + Sync>>,
}

impl ArtifactRangeSnapshot {
    pub fn new(manifest: ArtifactManifest, files: BTreeMap<String, ArtifactRangeFile>) -> Self {
        Self {
            manifest,
            files,
            _memory_owner: None,
        }
    }

    pub fn with_memory_owner<T>(
        manifest: ArtifactManifest,
        files: BTreeMap<String, ArtifactRangeFile>,
        memory_owner: T,
    ) -> Self
    where
        T: Debug + Send + Sync + 'static,
    {
        Self {
            manifest,
            files,
            _memory_owner: Some(Arc::new(memory_owner)),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactOpenMode {
    #[default]
    Eager,
    VerifiedRange,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Seek, SeekFrom};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct EmptySource;

    impl ArtifactByteSource for EmptySource {
        fn len(&self) -> u64 {
            0
        }

        fn read_exact_at(&self, _: u64, output: &mut [u8]) -> io::Result<()> {
            if output.is_empty() {
                Ok(())
            } else {
                Err(io::Error::new(io::ErrorKind::UnexpectedEof, "empty"))
            }
        }
    }

    #[derive(Debug)]
    struct BytesSource {
        bytes: Vec<u8>,
        reads: Arc<AtomicUsize>,
    }

    impl ArtifactByteSource for BytesSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            let start = usize::try_from(offset)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
            output.copy_from_slice(
                self.bytes
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    #[derive(Debug)]
    struct FailingSource {
        length: u64,
        reads: Arc<AtomicUsize>,
    }

    impl ArtifactByteSource for FailingSource {
        fn len(&self) -> u64 {
            self.length
        }

        fn read_exact_at(&self, _: u64, _: &mut [u8]) -> io::Result<()> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            Err(io::Error::other("injected read"))
        }
    }

    #[derive(Debug)]
    struct DropOwner(Arc<AtomicUsize>);

    impl Drop for DropOwner {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn source_usage_accepts_reports_from_before_backend_counters() {
        let usage: ArtifactSourceUsage =
            serde_json::from_str(r#"{"read_calls":3,"read_bytes":4096,"read_errors":1}"#).unwrap();
        assert_eq!(
            usage,
            ArtifactSourceUsage {
                read_calls: 3,
                read_bytes: 4_096,
                read_errors: 1,
                backend_calls: 0,
                backend_interrupts: 0,
                backend_short_progress: 0,
            }
        );
    }

    #[test]
    fn source_defaults_and_snapshot_clone_share_one_owner() {
        let source: Arc<dyn ArtifactByteSource> = Arc::new(EmptySource);
        assert!(source.is_empty());
        assert_eq!(source.backend_name(), "custom");
        assert_eq!(source.usage(), ArtifactSourceUsage::default());

        let drops = Arc::new(AtomicUsize::new(0));
        let manifest: ArtifactManifest = serde_json::from_str(
            r#"{"body":{"seed":{"format":{"major":1,"minor":0},"key":{"index_id":"i","generation":1},"provider":"p","descriptor_digest":{"algorithm":"blake3","value":"0000000000000000000000000000000000000000000000000000000000000000"},"config_digest":{"algorithm":"blake3","value":"0000000000000000000000000000000000000000000000000000000000000000"},"watermark":{"base_seq":0,"delta_seq":0,"schema_generation":1,"policy_generation":1}},"files":{},"total_bytes":0},"manifest_digest":{"algorithm":"blake3","value":"0000000000000000000000000000000000000000000000000000000000000000"}}"#,
        )
        .unwrap();
        let snapshot = ArtifactRangeSnapshot::with_memory_owner(
            manifest,
            BTreeMap::new(),
            DropOwner(drops.clone()),
        );
        let cloned = snapshot.clone();
        drop(snapshot);
        assert_eq!(drops.load(Ordering::Relaxed), 0);
        drop(cloned);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn source_cursor_reads_seeks_and_rejects_every_out_of_range_position() {
        let reads = Arc::new(AtomicUsize::new(0));
        let source: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource {
            bytes: b"0123456789".to_vec(),
            reads: reads.clone(),
        });
        let mut cursor = ArtifactSourceCursor::new(source.clone());
        let mut prefix = [0_u8; 4];
        cursor.read_exact(&mut prefix).unwrap();
        assert_eq!(&prefix, b"0123");
        assert_eq!(cursor.position(), 4);
        assert_eq!(cursor.seek(SeekFrom::Current(2)).unwrap(), 6);
        let mut tail = [0_u8; 8];
        assert_eq!(cursor.read(&mut tail).unwrap(), 4);
        assert_eq!(&tail[..4], b"6789");
        assert_eq!(cursor.read(&mut tail).unwrap(), 0);
        assert_eq!(cursor.seek(SeekFrom::End(-2)).unwrap(), 8);
        assert_eq!(cursor.seek(SeekFrom::Start(0)).unwrap(), 0);
        assert_eq!(reads.load(Ordering::Relaxed), 2);
        assert!(Arc::ptr_eq(cursor.source(), &source));

        for invalid in [
            SeekFrom::Start(11),
            SeekFrom::Current(-1),
            SeekFrom::End(1),
            SeekFrom::End(i64::MIN),
        ] {
            assert_eq!(
                cursor.seek(invalid).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(cursor.position(), 0);
        }
        assert!(Arc::ptr_eq(&cursor.into_source(), &source));
    }

    #[test]
    fn source_cursor_empty_reads_do_not_touch_the_source() {
        let reads = Arc::new(AtomicUsize::new(0));
        let source: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource {
            bytes: b"abc".to_vec(),
            reads: reads.clone(),
        });
        let mut cursor = ArtifactSourceCursor::new(source);
        assert!(cursor.source().range_reuse().is_none());
        assert_eq!(cursor.read(&mut []).unwrap(), 0);
        cursor.seek(SeekFrom::End(0)).unwrap();
        assert_eq!(cursor.read(&mut [0_u8; 1]).unwrap(), 0);
        assert_eq!(reads.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn buffered_cursor_coalesces_small_reads_and_reuses_seekable_ranges() {
        let reads = Arc::new(AtomicUsize::new(0));
        let source: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource {
            bytes: (0_u8..32).collect(),
            reads: reads.clone(),
        });
        let mut cursor = ArtifactBufferedCursor::new(source.clone(), 8).unwrap();
        assert_eq!(cursor.capacity(), 8);
        let mut output = [0_u8; 3];
        cursor.read_exact(&mut output).unwrap();
        assert_eq!(output, [0, 1, 2]);
        cursor.read_exact(&mut output).unwrap();
        assert_eq!(output, [3, 4, 5]);
        assert_eq!(reads.load(Ordering::Relaxed), 1);

        cursor.seek(SeekFrom::Start(1)).unwrap();
        cursor.read_exact(&mut output).unwrap();
        assert_eq!(output, [1, 2, 3]);
        assert_eq!(reads.load(Ordering::Relaxed), 1);

        cursor.seek(SeekFrom::Start(16)).unwrap();
        cursor.read_exact(&mut output).unwrap();
        assert_eq!(output, [16, 17, 18]);
        assert_eq!(reads.load(Ordering::Relaxed), 2);
        assert_eq!(cursor.position(), 19);
        assert!(Arc::ptr_eq(cursor.source(), &source));
        assert!(Arc::ptr_eq(&cursor.into_source(), &source));
    }

    #[test]
    fn buffered_cursor_large_reads_bypass_buffer_and_bounds_fail_without_io() {
        let reads = Arc::new(AtomicUsize::new(0));
        let source: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource {
            bytes: (0_u8..32).collect(),
            reads: reads.clone(),
        });
        assert_eq!(
            ArtifactBufferedCursor::new(source.clone(), 0)
                .unwrap_err()
                .code,
            "ARTIFACT_CURSOR_LIMIT"
        );
        let mut cursor = ArtifactBufferedCursor::new(source, 8).unwrap();
        let mut output = [0_u8; 12];
        cursor.read_exact(&mut output).unwrap();
        assert_eq!(output, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        assert_eq!(
            cursor.seek(SeekFrom::Start(33)).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(cursor.position(), 12);
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        cursor.seek(SeekFrom::End(-4)).unwrap();
        let mut tail = [0_u8; 8];
        assert_eq!(cursor.read(&mut tail).unwrap(), 4);
        assert_eq!(&tail[..4], &[28, 29, 30, 31]);
        assert_eq!(cursor.read(&mut tail).unwrap(), 0);
        assert_eq!(reads.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn buffered_cursor_propagates_backend_errors_without_advancing() {
        let reads = Arc::new(AtomicUsize::new(0));
        let source: Arc<dyn ArtifactByteSource> = Arc::new(FailingSource {
            length: 32,
            reads: reads.clone(),
        });
        let mut cursor = ArtifactBufferedCursor::new(source, 8).unwrap();
        let mut output = [0_u8; 3];
        assert_eq!(
            cursor.read(&mut output).unwrap_err().kind(),
            io::ErrorKind::Other
        );
        assert_eq!(cursor.position(), 0);
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        assert_eq!(output, [0, 0, 0]);
    }
}
