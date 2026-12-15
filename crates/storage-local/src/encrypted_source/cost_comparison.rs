//! Deterministic governed stream work; no device latency acceptance.
use super::{EncryptedSourceExpectation, EncryptedStorageByteSource};
use cognivium_common::{Result, SharedMemoryBudget};
use cognivium_envelope_immutable::{CHUNK_BYTES, FrameReadScopePolicy};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use cognivium_storage_columnar::{
    ByteSource, ByteSourceUsage, ColumnCodecRegistry, ColumnarLimits, MetadataTailReadOptions,
    PhysicalRow, RowGroupCachePool, SegmentReader, SourceReadMemory,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
mod fixture;
mod io;
use fixture::{Artifact, KEY, ROOT_BYTES, Shape};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Policy {
    Original,
    One,
    Two,
}
impl Policy {
    fn name(self) -> &'static str {
        match self {
            Self::Original => "original",
            Self::One => "single",
            Self::Two => "two",
        }
    }
}
#[derive(Debug)]
struct Selected {
    original: Arc<EncryptedStorageByteSource>,
    policy: Policy,
    views: AtomicUsize,
}
impl ByteSource for Selected {
    fn len(&self) -> u64 {
        self.original.len()
    }
    fn read_exact_at(&self, at: u64, output: &mut [u8]) -> std::io::Result<()> {
        self.original.read_exact_at(at, output)
    }
    fn backend_name(&self) -> &'static str {
        self.original.backend_name()
    }
    fn usage(&self) -> ByteSourceUsage {
        self.original.usage()
    }
    fn physical_backup_input(&self) -> Option<cognivium_storage_columnar::PhysicalBackupInput<'_>> {
        self.original.physical_backup_input()
    }
    fn read_scope<'a>(
        &'a self,
        memory: SourceReadMemory<'_>,
    ) -> Result<Option<Box<dyn ByteSource + 'a>>> {
        let view = match self.policy {
            Policy::Original => Ok(None),
            Policy::One => self.original.read_scope(memory),
            Policy::Two => {
                super::read_scope::create(&self.original, memory, FrameReadScopePolicy::TwoFrames)
                    .map(Some)
            }
        }?;
        if view.is_some() {
            self.views.fetch_add(1, Ordering::Relaxed);
        }
        Ok(view)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
struct Work {
    calls: u64,
    bytes: u64,
    backend_calls: u64,
    errors: u64,
}
impl Work {
    fn between(before: ByteSourceUsage, after: ByteSourceUsage) -> Self {
        Self {
            calls: after.read_calls - before.read_calls,
            bytes: after.read_bytes - before.read_bytes,
            backend_calls: after.backend_calls - before.backend_calls,
            errors: after.read_errors - before.read_errors,
        }
    }
}
#[derive(Debug, serde::Serialize)]
struct Cell {
    shape: &'static str,
    groups: usize,
    payload_bytes: usize,
    phase: u64,
    format: u8,
    policy: &'static str,
    bound: bool,
    logical_file_bytes: u64,
    ciphertext_file_bytes: u64,
    artifact_build: io::Counts,
    scratch_build: io::Counts,
    writer_pool_peak: usize,
    writer_rewrite_lag_bytes: u64,
    generation_paths_observed: usize,
    capacity_peak: u64,
    namespace_publication_peak_measured: bool,
    crypto_open: Work,
    columnar_open: Work,
    query: Work,
    fresh_verify: Work,
    source_pool_peak: usize,
    retained_after_open: usize,
    read_parent_peak: usize,
    kms_decrypts_during_open: usize,
}
fn cell(
    artifact: &Artifact,
    shape: Shape,
    phase: u64,
    policy: Policy,
    bound: bool,
    rows: &[PhysicalRow],
) -> Cell {
    let root = SharedMemoryBudget::new(ROOT_BYTES);
    let _class = IoContext::maintenance().enter().unwrap();
    let kms_before = artifact.provider.decrypted.load(Ordering::Relaxed);
    let source = Arc::new(
        EncryptedStorageByteSource::open(
            &artifact.path,
            artifact.governor.clone(),
            EncryptedSourceExpectation {
                provider: artifact.provider.as_ref(),
                expected_key_id: KEY,
                expected_identity: artifact.identity,
                binding: artifact.binding,
                max_logical_bytes: artifact.binding.logical_bytes,
                max_physical_bytes: artifact.binding.physical_bytes,
                memory: &root.child(2 * 1024 * 1024),
            },
        )
        .unwrap(),
    );
    let kms = artifact.provider.decrypted.load(Ordering::Relaxed) - kms_before;
    assert_eq!(kms, 1);
    let crypto_open = Work::between(ByteSourceUsage::default(), source.usage());
    assert_eq!(crypto_open.bytes, 2 * artifact.binding.physical_bytes);
    let selection = Arc::new(Selected {
        original: source.clone(),
        policy,
        views: AtomicUsize::new(0),
    });
    let expected_views = usize::from(policy != Policy::Original);
    let selected: Arc<dyn ByteSource> = selection.clone();
    let cache = RowGroupCachePool::from_limits_with_memory(&artifact.limits, root.clone()).unwrap();
    let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
    let before = source.usage();
    let reader = if artifact.tail.is_some() {
        SegmentReader::open_source_region_with_cache_and_codecs_metadata_tail_with_options(
            selected,
            artifact.region.clone(),
            artifact.limits.clone(),
            cache.clone(),
            codecs,
            if bound { artifact.tail.clone() } else { None },
            MetadataTailReadOptions::source_aligned_64k(),
        )
        .unwrap()
    } else if bound {
        SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
            selected,
            artifact.region.clone(),
            artifact.limits.clone(),
            cache.clone(),
            codecs,
            artifact.expected.clone(),
        )
        .unwrap()
    } else {
        SegmentReader::open_source_region_with_cache_and_codecs(
            selected,
            artifact.region.clone(),
            artifact.limits.clone(),
            cache.clone(),
            codecs,
        )
        .unwrap()
    };
    let columnar_open = Work::between(before, source.usage());
    assert_eq!(selection.views.load(Ordering::Relaxed), expected_views);
    let retained_after_open = root.usage().used;
    assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
    let before = source.usage();
    assert_eq!(reader.all_rows().unwrap(), rows);
    let query = Work::between(before, source.usage());
    assert_eq!(selection.views.load(Ordering::Relaxed), expected_views);
    let retained_before_verify = root.usage().used;
    let before = source.usage();
    reader.verify().unwrap();
    let fresh_verify = Work::between(before, source.usage());
    assert_eq!(selection.views.load(Ordering::Relaxed), 2 * expected_views);
    for work in [crypto_open, columnar_open, query, fresh_verify] {
        assert_eq!(work.errors, 0);
    }
    assert_eq!(root.usage().used, retained_before_verify);
    assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
    let source_pool_peak = cache.usage().unwrap().source_buffer_memory.peak;
    let read_parent_peak = root.usage().peak;
    drop(reader);
    drop(selection);
    drop(cache);
    drop(source);
    assert_eq!(root.usage().used, 0);
    Cell {
        shape: shape.name,
        groups: shape.groups,
        payload_bytes: shape.payload,
        phase,
        format: if artifact.tail.is_some() { 4 } else { 3 },
        policy: policy.name(),
        bound,
        logical_file_bytes: artifact.binding.logical_bytes,
        ciphertext_file_bytes: artifact.binding.physical_bytes,
        artifact_build: artifact.artifact_stream,
        scratch_build: artifact.scratch_stream,
        writer_pool_peak: artifact.writer_pool_peak,
        writer_rewrite_lag_bytes: artifact.writer_rewrite_lag_bytes,
        generation_paths_observed: artifact.generation_paths,
        capacity_peak: artifact.capacity_peak,
        namespace_publication_peak_measured: artifact.namespace_publication_peak_measured,
        crypto_open,
        columnar_open,
        query,
        fresh_verify,
        source_pool_peak,
        retained_after_open,
        read_parent_peak,
        kms_decrypts_during_open: kms,
    }
}

fn shapes() -> [Shape; 4] {
    [
        Shape {
            name: "metadata128",
            groups: 128,
            payload: 17,
        },
        Shape {
            name: "metadata512_spill",
            groups: 512,
            payload: 17,
        },
        Shape {
            name: "normal128",
            groups: 128,
            payload: 4096,
        },
        Shape {
            name: "large16",
            groups: 16,
            payload: 65536,
        },
    ]
}

#[test]
fn encrypted_v3_scopes_and_v4_aligned_complete_data_costs() {
    let mut cells = 0;
    for (index, shape) in shapes().into_iter().enumerate() {
        let rows = shape.rows();
        for phase in [0, 1, 65535] {
            let v3 = Artifact::build(shape, phase, false, (2 * index + 1) as u8);
            let v4 = Artifact::build(shape, phase, true, (2 * index + 2) as u8);
            for bound in [false, true] {
                let baseline = cell(&v3, shape, phase, Policy::Original, bound, &rows);
                for policy in [Policy::One, Policy::Two] {
                    let scoped = cell(&v3, shape, phase, policy, bound, &rows);
                    assert_eq!(scoped.retained_after_open, baseline.retained_after_open);
                    assert_eq!(scoped.query.calls, baseline.query.calls);
                    assert_eq!(scoped.query.bytes, baseline.query.bytes);
                    assert_eq!(scoped.crypto_open.bytes, baseline.crypto_open.bytes);
                    assert!(scoped.columnar_open.calls <= baseline.columnar_open.calls);
                    eprintln!(
                        "SCOPE_COST_0914 {}",
                        serde_json::to_string(&scoped).unwrap()
                    );
                    cells += 1;
                }
                let aligned = cell(&v4, shape, phase, Policy::Original, bound, &rows);
                assert!(aligned.logical_file_bytes > baseline.logical_file_bytes);
                assert!(
                    aligned.artifact_build.write_bytes + aligned.scratch_build.write_bytes
                        > baseline.artifact_build.write_bytes
                );
                eprintln!(
                    "SCOPE_COST_0914 {}",
                    serde_json::to_string(&baseline).unwrap()
                );
                eprintln!(
                    "SCOPE_COST_0914 {}",
                    serde_json::to_string(&aligned).unwrap()
                );
                cells += 2;
            }
        }
    }
    assert_eq!(cells, 96);
}

#[test]
fn encrypted_v4_aligned_scopes_supplemental_data_costs() {
    let mut controls = 0;
    let mut cells = 0;
    for (index, shape) in shapes().into_iter().enumerate() {
        let rows = shape.rows();
        for phase in [0, 1, 65535] {
            let v4 = Artifact::build(shape, phase, true, (2 * index + 2) as u8);
            for bound in [false, true] {
                let control = cell(&v4, shape, phase, Policy::Original, bound, &rows);
                assert_eq!(control.format, 4);
                eprintln!(
                    "SCOPE_CONTROL_0924 {}",
                    serde_json::to_string(&control).unwrap()
                );
                controls += 1;
                for policy in [Policy::One, Policy::Two] {
                    let scoped = cell(&v4, shape, phase, policy, bound, &rows);
                    assert_eq!(scoped.crypto_open, control.crypto_open);
                    assert_eq!(scoped.query, control.query);
                    assert_eq!(scoped.retained_after_open, control.retained_after_open);
                    eprintln!(
                        "SCOPE_COST_0924 {}",
                        serde_json::to_string(&scoped).unwrap()
                    );
                    cells += 1;
                }
            }
        }
    }
    assert_eq!((controls, cells), (24, 48));
}
