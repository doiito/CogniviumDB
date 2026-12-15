use super::*;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, ObjectIdentity, ObjectKind,
};
use cognivium_envelope_immutable::{EncryptedSink, ImmutableBinding};
use cognivium_storage_columnar::{
    EncodeMemoryPool, ExpectedMetadataTailIntegrity, ExpectedSegmentIntegrity, MetadataTailEncoder,
    SortedSegmentEncoder,
};
use cognivium_types::{CommitSeq, ResourceId};
use io::{Counted, Counts};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use zeroize::Zeroizing;

pub(super) const KEY: &str = "scope-cost-fixture";
pub(super) const ROOT_BYTES: usize = 8 * 1024 * 1024;
#[derive(Debug, Default)]
pub(super) struct Provider {
    pub generated: AtomicUsize,
    pub decrypted: AtomicUsize,
}
fn key_for(context: &[u8; KMS_CONTEXT_BYTES]) -> [u8; 32] {
    *blake3::hash(context).as_bytes()
}
impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        assert_eq!(key, KEY);
        self.generated.fetch_add(1, Ordering::Relaxed);
        GeneratedDataKey::new(
            KEY.into(),
            key_for(context).to_vec(),
            Zeroizing::new(key_for(context)),
        )
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        assert_eq!(key, KEY);
        assert_eq!(wrapped, key_for(context).as_slice());
        self.decrypted.fetch_add(1, Ordering::Relaxed);
        Ok(Zeroizing::new(key_for(context)))
    }
}
#[derive(Debug, Clone, Copy)]
pub(super) struct Shape {
    pub name: &'static str,
    pub groups: usize,
    pub payload: usize,
}
impl Shape {
    pub fn rows(self) -> Vec<PhysicalRow> {
        (0..self.groups)
            .map(|i| PhysicalRow {
                resource_id: ResourceId::parse(format!("cost-{i:06}")).unwrap(),
                commit_seq: CommitSeq(1),
                type_url: "scope.cost.test".into(),
                schema_version: 1,
                operation: cognivium_storage_columnar::RowOperation::Put,
                payload: vec![b'a' + (i % 23) as u8; self.payload],
            })
            .collect()
    }
}
pub(super) struct Artifact {
    pub _directory: tempfile::TempDir,
    pub path: PathBuf,
    pub binding: ImmutableBinding,
    pub identity: ObjectIdentity,
    pub provider: Arc<Provider>,
    pub governor: DeviceIoGovernor,
    pub limits: ColumnarLimits,
    pub region: std::ops::Range<u64>,
    pub expected: ExpectedSegmentIntegrity,
    pub tail: Option<ExpectedMetadataTailIntegrity>,
    pub artifact_stream: Counts,
    pub scratch_stream: Counts,
    pub writer_pool_peak: usize,
    pub writer_rewrite_lag_bytes: u64,
    pub generation_paths: usize,
    pub capacity_peak: u64,
    pub namespace_publication_peak_measured: bool,
}
impl Artifact {
    pub fn build(shape: Shape, prefix: u64, v4: bool, ordinal: u8) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let provider = Arc::new(Provider::default());
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let _class = IoContext::bulk().enter().unwrap();
        let root = SharedMemoryBudget::new(ROOT_BYTES);
        let limits = ColumnarLimits {
            row_group_rows: 1,
            max_cached_row_group_bytes: 1,
            max_row_group_bytes: 2 * 1024 * 1024,
            max_decoded_row_group_bytes: 2 * 1024 * 1024,
            max_column_bytes: 2 * 1024 * 1024,
            max_payload_bytes: 65536,
            max_total_payload_bytes: 16 * 1024 * 1024,
            payload_page_bytes: 1024,
            max_segment_bytes: 32 * 1024 * 1024,
            ..ColumnarLimits::default()
        };
        limits.validate().unwrap();
        let logical_max = limits.max_segment_bytes as u64 + prefix;
        let _capacity = io::reserve_capacity(directory.path(), &governor, logical_max);
        let identity = ObjectIdentity {
            database_id: [21; 16],
            security_domain: [22; 16],
            object_id: [ordinal; 16],
            generation: prefix + 1,
            kind: ObjectKind::Storage,
        };
        let (file, artifact_counts) = Counted::new(directory.path(), "artifact.enc", &governor);
        // Only the nonzero-region boundary fixture needs a retained body header.
        let writer_rewrite_lag_bytes = if prefix + 64 > CHUNK_BYTES as u64 {
            2 * 1024 * 1024
        } else {
            0
        };
        let mut sink = EncryptedSink::new_with_rewrite_lag(
            file,
            provider.as_ref(),
            KEY,
            identity,
            logical_max,
            writer_rewrite_lag_bytes,
            &root,
        )
        .unwrap();
        sink.write_all(&vec![0xa5; prefix as usize]).unwrap();
        let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
        let encode_memory = EncodeMemoryPool::new(&root);
        let mut scratch_counts = None;
        let generation_paths;
        let (sink, expected, tail, segment_bytes) = if v4 {
            let (spool, counts) = io::spool(
                directory.path(),
                &governor,
                provider.as_ref(),
                KEY,
                ObjectIdentity {
                    object_id: [ordinal ^ 0x80; 16],
                    kind: ObjectKind::Scratch,
                    ..identity
                },
                limits.max_segment_bytes as u64,
                &root,
            );
            scratch_counts = Some(counts);
            generation_paths = std::fs::read_dir(directory.path()).unwrap().count();
            let mut writer = MetadataTailEncoder::with_sink_at_and_codecs_and_memory(
                sink,
                spool,
                prefix,
                limits.clone(),
                codecs,
                encode_memory,
            )
            .unwrap();
            for row in shape.rows() {
                writer.push(row).unwrap();
            }
            let (sink, stats) = writer.finish_into().unwrap();
            let expected = ExpectedSegmentIntegrity {
                digest: stats.segment.digest.clone(),
                crc32: stats.segment.crc32,
                row_count: stats.segment.rows,
            };
            let bytes = stats.segment.encoded_bytes as u64;
            let tail = ExpectedMetadataTailIntegrity {
                segment: expected.clone(),
                metadata: stats.metadata,
            };
            (sink, expected, Some(tail), bytes)
        } else {
            generation_paths = std::fs::read_dir(directory.path()).unwrap().count();
            let mut writer = SortedSegmentEncoder::with_sink_at_and_codecs_and_memory(
                sink,
                prefix,
                limits.clone(),
                codecs,
                encode_memory,
            )
            .unwrap();
            for row in shape.rows() {
                writer.push(row).unwrap();
            }
            let (sink, stats) = writer.finish_into().unwrap();
            let expected = ExpectedSegmentIntegrity {
                digest: stats.digest,
                crc32: stats.crc32,
                row_count: stats.rows,
            };
            (sink, expected, None, stats.encoded_bytes as u64)
        };
        let (file, binding) = sink.finish().unwrap();
        let path = file.commit();
        let artifact_stream = *artifact_counts.lock().unwrap();
        let scratch_stream = scratch_counts
            .map(|c| *c.lock().unwrap())
            .unwrap_or_default();
        assert_eq!(root.usage().used, 0);
        assert_eq!(generation_paths, if v4 { 2 } else { 1 });
        assert_eq!(artifact_stream.maximum_length, binding.physical_bytes);
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            binding.physical_bytes
        );
        assert_eq!(binding.logical_bytes, prefix + segment_bytes);
        if v4 && shape.groups == 512 {
            assert!(scratch_stream.maximum_length > CHUNK_BYTES as u64);
        }
        let capacity_peak = governor.snapshot().unwrap().capacity.peak_reserved_bytes;
        Self {
            _directory: directory,
            path,
            binding,
            identity,
            provider,
            governor,
            limits,
            region: prefix..prefix + segment_bytes,
            expected,
            tail,
            artifact_stream,
            scratch_stream,
            writer_pool_peak: root.usage().peak,
            writer_rewrite_lag_bytes,
            generation_paths,
            capacity_peak,
            namespace_publication_peak_measured: false,
        }
    }
}
