use super::*;
use crate::encrypted_source::tests::{
    KEY_ID, StubProvider, expectation, fixture, governor, identity,
};
use cognivium_envelope_immutable::{EncryptedSink, ImmutableBinding};
use cognivium_storage_columnar::{
    ColumnarLimits, ExpectedSegmentIntegrity, PhysicalRow, RowGroupCachePool, RowOperation,
    SegmentReader, SortedSegmentEncoder, SourceReadMemory,
};
use cognivium_types::{CommitSeq, ResourceId};
use std::fmt;
use std::io::{Cursor, Write};
use std::path::PathBuf;

pub struct Fixture {
    pub _directory: tempfile::TempDir,
    pub path: PathBuf,
    pub binding: ImmutableBinding,
    pub plain: Vec<u8>,
    pub source: Arc<EncryptedStorageByteSource>,
    pub provider: Arc<StubProvider>,
    pub root: SharedMemoryBudget,
    pub governor: DeviceIoGovernor,
}

/// Control uses the original per-request authenticated reader with no factory.
#[derive(Debug)]
pub struct OriginalRequests(pub Arc<EncryptedStorageByteSource>);

impl ByteSource for OriginalRequests {
    fn len(&self) -> u64 {
        self.0.len()
    }

    fn read_exact_at(&self, at: u64, output: &mut [u8]) -> io::Result<()> {
        self.0.read_exact_at(at, output)
    }
}
impl Fixture {
    pub fn raw() -> Self {
        let (directory, path, binding, plain) = fixture();
        Self::open(directory, path, binding, plain)
    }
    fn open(
        directory: tempfile::TempDir,
        path: PathBuf,
        binding: ImmutableBinding,
        plain: Vec<u8>,
    ) -> Self {
        let provider = Arc::new(StubProvider::default());
        let root = SharedMemoryBudget::new(8 * 1024 * 1024);
        let governor = governor();
        let source = Arc::new(
            EncryptedStorageByteSource::open(
                &path,
                governor.clone(),
                expectation(
                    &provider,
                    identity(),
                    binding,
                    plain.len() as u64,
                    binding.physical_bytes,
                    &root.child(2 * 1024 * 1024),
                ),
            )
            .unwrap(),
        );
        Self {
            _directory: directory,
            path,
            binding,
            plain,
            source,
            provider,
            root,
            governor,
        }
    }
    pub fn reopen(&mut self, governor: DeviceIoGovernor) {
        self.source = Arc::new(
            EncryptedStorageByteSource::open(
                &self.path,
                governor,
                expectation(
                    &self.provider,
                    identity(),
                    self.binding,
                    self.plain.len() as u64,
                    self.binding.physical_bytes,
                    &self.root.child(2 * 1024 * 1024),
                ),
            )
            .unwrap(),
        );
    }
    pub fn columnar() -> (
        Self,
        ColumnarLimits,
        Vec<PhysicalRow>,
        ExpectedSegmentIntegrity,
    ) {
        let limits = ColumnarLimits {
            row_group_rows: 2,
            max_cached_row_group_bytes: 1,
            ..ColumnarLimits::default()
        };
        let rows = (0..4)
            .map(|i| PhysicalRow {
                resource_id: ResourceId::parse(format!("scope-real-{i:04}")).unwrap(),
                commit_seq: CommitSeq(1),
                type_url: "scope.storage.test".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload: vec![b'a' + i as u8; 32768],
            })
            .collect::<Vec<_>>();
        let mut encoder =
            SortedSegmentEncoder::with_sink(Cursor::new(Vec::new()), limits.clone()).unwrap();
        for row in &rows {
            encoder.push(row.clone()).unwrap();
        }
        let plain = encoder.finish_into().unwrap().0.into_inner();
        let proof = ExpectedSegmentIntegrity {
            digest: cognivium_common::Digest::blake3(&plain),
            crc32: cognivium_common::checksum::hash(&plain),
            row_count: rows.len(),
        };
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("scope-real.cvseg.enc");
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        let budget = SharedMemoryBudget::new(2 * 1024 * 1024);
        let provider = StubProvider::default();
        let mut sink = EncryptedSink::new(
            &mut file,
            &provider,
            KEY_ID,
            identity(),
            plain.len() as u64,
            &budget,
        )
        .unwrap();
        sink.write_all(&plain).unwrap();
        let (_, binding) = sink.finish().unwrap();
        file.sync_all().unwrap();
        (
            Self::open(directory, path, binding, plain),
            limits,
            rows,
            proof,
        )
    }
}

type Behavior =
    dyn Fn(&EncryptedStorageByteSource, SourceReadMemory<'_>) -> Result<()> + Send + Sync;
struct Probe {
    source: Arc<EncryptedStorageByteSource>,
    behavior: Box<Behavior>,
}
impl fmt::Debug for Probe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopeProbe").finish_non_exhaustive()
    }
}
impl ByteSource for Probe {
    fn len(&self) -> u64 {
        self.source.len()
    }
    fn read_exact_at(&self, _: u64, _: &mut [u8]) -> io::Result<()> {
        panic!("probe must end before parser reads")
    }
    fn read_scope<'a>(
        &'a self,
        memory: SourceReadMemory<'_>,
    ) -> Result<Option<Box<dyn ByteSource + 'a>>> {
        (self.behavior)(&self.source, memory)?;
        Err(StableError::new(
            "SCOPE_PROBE_COMPLETE",
            "test callback finished before parsing",
        ))
    }
}
pub fn probe(
    source: Arc<EncryptedStorageByteSource>,
    budget: SharedMemoryBudget,
    behavior: impl Fn(&EncryptedStorageByteSource, SourceReadMemory<'_>) -> Result<()>
    + Send
    + Sync
    + 'static,
) -> StableError {
    let source: Arc<dyn ByteSource> = Arc::new(Probe {
        source,
        behavior: Box::new(behavior),
    });
    let limits = ColumnarLimits::default();
    let cache = RowGroupCachePool::from_limits_with_memory(&limits, budget).unwrap();
    SegmentReader::open_source_region_with_cache(source.clone(), 0..source.len(), limits, cache)
        .unwrap_err()
}
pub fn quote(source: &EncryptedStorageByteSource, policy: FrameReadScopePolicy) -> usize {
    maximum_frame_scope_memory_bytes(source.len(), policy, size_of::<ScopedSource<'_>>()).unwrap()
}
pub fn limits() -> DeviceIoOperationLimits {
    DeviceIoOperationLimits {
        maximum_admitted_data_bytes: 2 * 1024 * 1024,
        maximum_metadata_operations: 32,
    }
}
pub fn open_reader(
    f: &Fixture,
    limits: ColumnarLimits,
    proof: ExpectedSegmentIntegrity,
    bound: bool,
    cache: RowGroupCachePool,
) -> SegmentReader {
    if bound {
        SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
            f.source.clone(),
            0..f.source.len(),
            limits,
            cache,
            Arc::new(cognivium_storage_columnar::ColumnCodecRegistry::with_builtins()),
            proof,
        )
        .unwrap()
    } else {
        SegmentReader::open_source_region_with_cache(
            f.source.clone(),
            0..f.source.len(),
            limits,
            cache,
        )
        .unwrap()
    }
}
