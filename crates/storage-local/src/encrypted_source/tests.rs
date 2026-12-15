use std::fs::OpenOptions;
use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};

use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError, ObjectKind,
};
use cognivium_envelope_immutable::{CHUNK_BYTES, EncryptedSink};
use cognivium_storage_columnar::{
    ColumnarLimits, PhysicalRow, RowGroupCachePool, RowOperation, SegmentReader,
    SortedSegmentEncoder,
};
use cognivium_types::{CommitSeq, ResourceId};
use zeroize::Zeroizing;

use super::*;

pub(super) const KEY_ID: &str = "arn:aws:kms:local:key/storage-source";

pub(super) fn identity() -> ObjectIdentity {
    ObjectIdentity {
        database_id: [21; 16],
        security_domain: [22; 16],
        object_id: [23; 16],
        generation: 5,
        kind: ObjectKind::Storage,
    }
}

#[derive(Default)]
pub(super) struct StubProvider {
    pub(super) decrypts: AtomicUsize,
    unavailable: bool,
}

impl KeyProvider for StubProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        assert_eq!(expected_key_id, KEY_ID);
        assert_eq!(context, &identity().kms_context());
        GeneratedDataKey::new(KEY_ID.into(), b"wrapped".to_vec(), Zeroizing::new([44; 32]))
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.decrypts.fetch_add(1, Ordering::Relaxed);
        assert_eq!(expected_key_id, KEY_ID);
        assert_eq!(wrapped_key, b"wrapped");
        assert_eq!(context, &identity().kms_context());
        if self.unavailable {
            Err(KeyProviderError::Unavailable)
        } else {
            Ok(Zeroizing::new([44; 32]))
        }
    }
}

pub(super) fn fixture() -> (
    tempfile::TempDir,
    std::path::PathBuf,
    ImmutableBinding,
    Vec<u8>,
) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("BASE-test.cvseg.enc");
    let mut file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let payload = (0..CHUNK_BYTES + 37)
        .map(|index| (index % 251) as u8)
        .collect::<Vec<_>>();
    let budget = SharedMemoryBudget::new(2 * 1024 * 1024);
    let provider = StubProvider::default();
    let mut sink = EncryptedSink::new(
        &mut file,
        &provider,
        KEY_ID,
        identity(),
        payload.len() as u64,
        &budget,
    )
    .unwrap();
    sink.write_all(&payload).unwrap();
    let (_, binding) = sink.finish().unwrap();
    file.sync_all().unwrap();
    (directory, path, binding, payload)
}

pub(super) fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(Default::default()).unwrap()
}

pub(super) fn expectation<'a>(
    provider: &'a StubProvider,
    expected_identity: ObjectIdentity,
    binding: ImmutableBinding,
    max_logical_bytes: u64,
    max_physical_bytes: u64,
    memory: &'a SharedMemoryBudget,
) -> EncryptedSourceExpectation<'a> {
    EncryptedSourceExpectation {
        provider,
        expected_key_id: KEY_ID,
        expected_identity,
        binding,
        max_logical_bytes,
        max_physical_bytes,
        memory,
    }
}

#[test]
fn governed_ciphertext_source_exposes_concurrent_logical_bytes() {
    let (_directory, path, binding, expected) = fixture();
    let provider = StubProvider::default();
    let budget = SharedMemoryBudget::new(2 * 1024 * 1024);
    let source = Arc::new(
        EncryptedStorageByteSource::open(
            &path,
            governor(),
            expectation(
                &provider,
                identity(),
                binding,
                expected.len() as u64,
                binding.physical_bytes,
                &budget,
            ),
        )
        .unwrap(),
    );
    assert_eq!(ByteSource::len(source.as_ref()), expected.len() as u64);
    assert_eq!(source.backend_name(), "encrypted-file-positioned");
    assert_eq!(provider.decrypts.load(Ordering::Relaxed), 1);
    std::thread::scope(|scope| {
        for worker in 0..4 {
            let source = source.clone();
            let expected = &expected;
            scope.spawn(move || {
                for round in 0..8 {
                    let start = CHUNK_BYTES - 4 + worker * 3 + round;
                    let mut read = [0u8; 19];
                    source.read_exact_at(start as u64, &mut read).unwrap();
                    assert_eq!(read, expected[start..start + 19]);
                }
            });
        }
    });
    assert!(source.usage().read_bytes >= binding.physical_bytes);
    drop(source);
    assert_eq!(budget.usage().used, 0);
}

#[test]
fn source_rejects_wrong_root_and_preserves_retryable_kms_failure() {
    let (_directory, path, binding, expected) = fixture();
    let provider = StubProvider::default();
    let budget = SharedMemoryBudget::new(2 * 1024 * 1024);
    let mut wrong = identity();
    wrong.database_id = [99; 16];
    let error = EncryptedStorageByteSource::open(
        &path,
        governor(),
        expectation(
            &provider,
            wrong,
            binding,
            expected.len() as u64,
            binding.physical_bytes,
            &budget,
        ),
    )
    .unwrap_err();
    assert_eq!(error.code, "STORAGE_CORRUPT");
    assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);

    let unavailable = StubProvider {
        unavailable: true,
        ..StubProvider::default()
    };
    let error = EncryptedStorageByteSource::open(
        &path,
        governor(),
        expectation(
            &unavailable,
            identity(),
            binding,
            expected.len() as u64,
            binding.physical_bytes,
            &budget,
        ),
    )
    .unwrap_err();
    assert_eq!(error.code, "STORAGE_ENCRYPTION_RETRY");
    assert!(error.retryable);
    assert_eq!(unavailable.decrypts.load(Ordering::Relaxed), 1);

    let error = EncryptedStorageByteSource::open(
        &path,
        governor(),
        expectation(
            &provider,
            identity(),
            binding,
            expected.len() as u64,
            binding.physical_bytes - 1,
            &budget,
        ),
    )
    .unwrap_err();
    assert_eq!(error.code, "STORAGE_LIMIT");
    assert_eq!(budget.usage().used, 0);
}

#[test]
fn real_columnar_reader_queries_encrypted_base_source() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("BASE-columnar.cvseg.enc");
    let mut file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let provider = StubProvider::default();
    let budget = SharedMemoryBudget::new(8 * 1024 * 1024);
    let limits = ColumnarLimits::default();
    let payload = vec![0x5b; CHUNK_BYTES + 93];
    let sink = EncryptedSink::new(
        &mut file,
        &provider,
        KEY_ID,
        identity(),
        (2 * CHUNK_BYTES) as u64,
        &budget,
    )
    .unwrap();
    let mut encoder = SortedSegmentEncoder::with_sink(sink, limits.clone()).unwrap();
    encoder
        .push(PhysicalRow {
            resource_id: ResourceId::parse("encrypted-base-row").unwrap(),
            commit_seq: CommitSeq(1),
            type_url: "encrypted.source.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: payload.clone(),
        })
        .unwrap();
    let (sink, stats) = encoder.finish_into().unwrap();
    let (_, binding) = sink.finish().unwrap();
    assert_eq!(binding.logical_bytes as usize, stats.encoded_bytes);
    file.sync_all().unwrap();
    let source: Arc<dyn ByteSource> = Arc::new(
        EncryptedStorageByteSource::open(
            &path,
            governor(),
            expectation(
                &provider,
                identity(),
                binding,
                stats.encoded_bytes as u64,
                binding.physical_bytes,
                &budget,
            ),
        )
        .unwrap(),
    );
    let cache = RowGroupCachePool::from_limits(&limits).unwrap();
    let reader = SegmentReader::open_source_region_with_cache(
        source,
        0..binding.logical_bytes,
        limits,
        cache,
    )
    .unwrap();
    let row = reader
        .visible(
            &ResourceId::parse("encrypted-base-row").unwrap(),
            CommitSeq(1),
        )
        .unwrap()
        .unwrap();
    assert_eq!(row.payload, payload);
}
