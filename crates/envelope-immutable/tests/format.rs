use std::io::{Cursor, ErrorKind, Read, Seek, SeekFrom, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use cognivium_common::SharedMemoryBudget;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, ObjectIdentity, ObjectKind,
};
use cognivium_envelope_immutable::{
    CHUNK_BYTES, EncryptedReader, EncryptedSink, ImmutableBinding, maximum_physical_bytes,
};
use cognivium_storage_columnar::{ColumnarLimits, PhysicalRow, RowOperation, SortedSegmentEncoder};
use cognivium_storage_delta::SortedRunEncoder;
use cognivium_types::{CommitSeq, ResourceId};
use zeroize::Zeroizing;

#[path = "format/frame_scratch.rs"]
mod frame_scratch;

const KEY_ID: &str = "arn:aws:kms:local:key/storage-test";
const MARKER: &[u8] = b"storage-plaintext-must-not-appear-on-disk";

fn memory() -> SharedMemoryBudget {
    SharedMemoryBudget::new(2 * 1024 * 1024)
}

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        database_id: [11; 16],
        security_domain: [12; 16],
        object_id: [13; 16],
        generation: 42,
        kind: ObjectKind::Storage,
    }
}

struct StubProvider {
    expected_identity: ObjectIdentity,
    generated: AtomicUsize,
    decrypted: AtomicUsize,
}

impl Default for StubProvider {
    fn default() -> Self {
        Self::for_identity(identity())
    }
}

impl StubProvider {
    fn for_identity(expected_identity: ObjectIdentity) -> Self {
        Self {
            expected_identity,
            generated: AtomicUsize::new(0),
            decrypted: AtomicUsize::new(0),
        }
    }
}

impl KeyProvider for StubProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<GeneratedDataKey, KeyProviderError> {
        assert_eq!(expected_key_id, KEY_ID);
        assert_eq!(context, &self.expected_identity.kms_context());
        self.generated.fetch_add(1, Ordering::Relaxed);
        GeneratedDataKey::new(
            KEY_ID.into(),
            b"opaque-storage-dek".to_vec(),
            Zeroizing::new([37; 32]),
        )
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        assert_eq!(expected_key_id, KEY_ID);
        assert_eq!(wrapped_key, b"opaque-storage-dek");
        assert_eq!(context, &self.expected_identity.kms_context());
        self.decrypted.fetch_add(1, Ordering::Relaxed);
        Ok(Zeroizing::new([37; 32]))
    }
}

fn payload(length: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(length);
    while bytes.len() < length {
        let take = (length - bytes.len()).min(MARKER.len());
        bytes.extend_from_slice(&MARKER[..take]);
    }
    bytes
}

fn seal(bytes: &[u8]) -> (Vec<u8>, ImmutableBinding, StubProvider) {
    let provider = StubProvider::default();
    let mut sink = EncryptedSink::new(
        Cursor::new(Vec::new()),
        &provider,
        KEY_ID,
        identity(),
        bytes.len() as u64,
        &memory(),
    )
    .unwrap();
    for chunk in bytes.chunks(4093) {
        sink.write_all(chunk).unwrap();
    }
    let (file, binding) = sink.finish().unwrap();
    (file.into_inner(), binding, provider)
}

#[test]
fn route_reuse_reauthenticates_sealed_frames_and_preserves_memory_admission() {
    let expected = payload(3 * CHUNK_BYTES + 17);
    let (physical, binding, provider) = seal(&expected);
    let budget = memory();
    let reader = EncryptedReader::open(
        Cursor::new(physical),
        &provider,
        KEY_ID,
        identity(),
        binding,
        expected.len() as u64,
        &budget,
    )
    .unwrap();
    let capacity = EncryptedReader::<Cursor<Vec<u8>>>::capture_capacity(CHUNK_BYTES).unwrap();
    let mut sealed = vec![0; capacity + 1];
    let mut output = [0; 100];
    let start = CHUNK_BYTES - 50;
    let used = reader
        .capture_at(start as u64, &mut output, &mut sealed)
        .unwrap();
    assert_eq!(output, expected[start..start + output.len()]);
    assert_eq!(used, capacity);
    assert!(!sealed.windows(MARKER.len()).any(|window| window == MARKER));
    output.fill(0);
    reader
        .replay_at(start as u64, &mut output, &sealed[..used])
        .unwrap();
    assert_eq!(output, expected[start..start + output.len()]);
    for (offset, size) in [
        (start, used - 1),
        (start, used + 1),
        (start + CHUNK_BYTES, used),
    ] {
        output.fill(1);
        assert!(
            reader
                .replay_at(offset as u64, &mut output, &sealed[..size])
                .is_err()
        );
        assert_eq!(output, [0; 100]);
    }
    for byte in [0, used - 1] {
        sealed[byte] ^= 1;
        output.fill(1);
        assert!(
            reader
                .replay_at(start as u64, &mut output, &sealed[..used])
                .is_err()
        );
        assert_eq!(output, [0; 100]);
        sealed[byte] ^= 1;
    }
    let usage = budget.usage();
    let _held = budget.reserve(usage.limit - usage.used).unwrap();
    output.fill(1);
    assert_eq!(
        reader
            .replay_at(start as u64, &mut output, &sealed[..used])
            .unwrap_err()
            .kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(output, [0; 100]);
}

#[test]
fn recovery_pack_kind_seals_without_plaintext_and_requires_matching_identity() {
    let recovery_identity = ObjectIdentity {
        kind: ObjectKind::RecoveryPack,
        ..identity()
    };
    let provider = StubProvider::for_identity(recovery_identity);
    let expected = payload(CHUNK_BYTES + 17);
    let mut sink = EncryptedSink::new(
        Cursor::new(Vec::new()),
        &provider,
        KEY_ID,
        recovery_identity,
        expected.len() as u64,
        &memory(),
    )
    .unwrap();
    sink.write_all(&expected).unwrap();
    let (file, binding) = sink.finish().unwrap();
    let physical = file.into_inner();
    assert_eq!(provider.generated.load(Ordering::Relaxed), 1);
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
    assert!(!physical.windows(MARKER.len()).any(|part| part == MARKER));

    assert!(
        EncryptedReader::open(
            Cursor::new(physical.clone()),
            &provider,
            KEY_ID,
            identity(),
            binding,
            expected.len() as u64,
            &memory(),
        )
        .is_err()
    );
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);

    let reader = EncryptedReader::open(
        Cursor::new(physical),
        &provider,
        KEY_ID,
        recovery_identity,
        binding,
        expected.len() as u64,
        &memory(),
    )
    .unwrap();
    let mut actual = vec![0; expected.len()];
    reader.read_exact_at(0, &mut actual).unwrap();
    assert_eq!(actual, expected);
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 1);
}

#[test]
fn scratch_run_seals_a_rewritten_prefix_and_binds_the_physical_file() {
    let scratch = ObjectIdentity {
        kind: ObjectKind::Scratch,
        ..identity()
    };
    let provider = StubProvider::for_identity(scratch);
    let mut expected = payload(3 * CHUNK_BYTES + 7);
    let length = expected.len() as u64;
    let mut sink = EncryptedSink::new(
        tempfile::tempfile().unwrap(),
        &provider,
        KEY_ID,
        scratch,
        length,
        &memory(),
    )
    .unwrap();
    sink.write_all(&expected).unwrap();
    sink.rewind().unwrap();
    sink.write_all(b"SCRATCH1").unwrap();
    expected[..8].copy_from_slice(b"SCRATCH1");
    sink.seek(SeekFrom::Start(CHUNK_BYTES as u64 - 4)).unwrap();
    let mut boundary = [0; 8];
    sink.read_exact(&mut boundary).unwrap();
    assert_eq!(boundary, expected[CHUNK_BYTES - 4..CHUNK_BYTES + 4]);
    let (mut file, binding) = sink.finish().unwrap();
    assert_eq!(provider.generated.load(Ordering::Relaxed), 1);
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
    file.rewind().unwrap();
    let mut physical = Vec::new();
    file.read_to_end(&mut physical).unwrap();
    for plaintext in [MARKER, b"SCRATCH1"] {
        assert!(
            !physical
                .windows(plaintext.len())
                .any(|part| part == plaintext)
        );
    }

    let open = |file: &std::fs::File, expected_identity| {
        EncryptedReader::open(
            file.try_clone().unwrap(),
            &provider,
            KEY_ID,
            expected_identity,
            binding,
            length,
            &memory(),
        )
    };
    for wrong in [
        identity(),
        ObjectIdentity {
            database_id: [99; 16],
            ..scratch
        },
        ObjectIdentity {
            object_id: [99; 16],
            ..scratch
        },
    ] {
        assert!(open(&file, wrong).is_err());
    }
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
    let mut actual = vec![0; expected.len()];
    open(&file, scratch)
        .unwrap()
        .read_exact_at(0, &mut actual)
        .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 1);

    let last = physical.len() - 1;
    file.seek(SeekFrom::End(-1)).unwrap();
    file.write_all(&[physical[last] ^ 1]).unwrap();
    assert_eq!(
        open(&file, scratch).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 1);
}

#[test]
fn exact_lengths_roundtrip_and_random_reads() {
    for length in [
        0,
        1,
        CHUNK_BYTES - 1,
        CHUNK_BYTES,
        CHUNK_BYTES + 1,
        2 * CHUNK_BYTES,
        2 * CHUNK_BYTES + 7,
    ] {
        let expected = payload(length);
        let (physical, binding, provider) = seal(&expected);
        assert_eq!(binding.logical_bytes, length as u64);
        assert_eq!(binding.logical_digest, *blake3::hash(&expected).as_bytes());
        assert_eq!(binding.physical_bytes, physical.len() as u64);
        assert!(binding.physical_bytes <= maximum_physical_bytes(length as u64).unwrap());
        assert_eq!(provider.generated.load(Ordering::Relaxed), 1);
        assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
        assert!(
            !physical
                .windows(MARKER.len())
                .any(|window| window == MARKER)
        );
        let reader = EncryptedReader::open(
            Cursor::new(physical),
            &provider,
            KEY_ID,
            identity(),
            binding,
            length as u64,
            &memory(),
        )
        .unwrap();
        assert_eq!(provider.decrypted.load(Ordering::Relaxed), 1);
        assert_eq!(reader.len(), length as u64);
        assert_eq!(reader.is_empty(), length == 0);
        let mut whole = vec![0; length];
        reader.read_exact_at(0, &mut whole).unwrap();
        assert_eq!(whole, expected);
        if length > CHUNK_BYTES {
            let start = CHUNK_BYTES - 3;
            let count = (length - start).min(19);
            let mut crossing = vec![0; count];
            reader.read_exact_at(start as u64, &mut crossing).unwrap();
            assert_eq!(crossing, expected[start..start + count]);
        }
        let mut beyond = [99u8; 1];
        assert!(reader.read_exact_at(length as u64, &mut beyond).is_err());
        assert_eq!(beyond, [0]);
    }
}

#[test]
fn concurrent_positioned_reads_share_no_file_cursor() {
    let expected = Arc::new(payload(3 * CHUNK_BYTES + 17));
    let (physical, binding, provider) = seal(&expected);
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&physical).unwrap();
    let budget = memory();
    let reader = Arc::new(
        EncryptedReader::open(
            file,
            &provider,
            KEY_ID,
            identity(),
            binding,
            expected.len() as u64,
            &budget,
        )
        .unwrap(),
    );
    std::thread::scope(|scope| {
        for worker in 0..4 {
            let reader = reader.clone();
            let expected = expected.clone();
            scope.spawn(move || {
                for round in 0..16 {
                    let offset = (worker * CHUNK_BYTES + round * 197) % (expected.len() - 131);
                    let mut output = [0u8; 131];
                    reader.read_exact_at(offset as u64, &mut output).unwrap();
                    assert_eq!(output, expected[offset..offset + output.len()]);
                }
            });
        }
    });
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 1);
    assert!(budget.usage().used > 0);
    drop(reader);
    assert_eq!(budget.usage().used, 0);
}

#[test]
fn seekable_encoder_pattern_backpatches_prefix_and_reads_sealed_body() {
    let provider = StubProvider::default();
    let mut sink = EncryptedSink::new(
        Cursor::new(Vec::new()),
        &provider,
        KEY_ID,
        identity(),
        (3 * CHUNK_BYTES) as u64,
        &memory(),
    )
    .unwrap();
    sink.write_all(&[0; 72]).unwrap();
    let body = payload(2 * CHUNK_BYTES + 13 - 72);
    sink.write_all(&body).unwrap();
    sink.seek(SeekFrom::Start(0)).unwrap();
    let header = [0xA5; 72];
    sink.write_all(&header).unwrap();
    sink.seek(SeekFrom::Start(0)).unwrap();
    let mut readback = vec![0u8; 2 * CHUNK_BYTES + 13];
    sink.read_exact(&mut readback).unwrap();
    assert_eq!(&readback[..72], &header);
    assert_eq!(&readback[72..], &body);
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
    let (_, binding) = sink.finish().unwrap();
    assert_eq!(binding.logical_digest, *blake3::hash(&readback).as_bytes());
}

#[test]
fn bounded_tail_rewrite_spans_frames_without_reencrypting_sealed_data() {
    let provider = StubProvider::default();
    let logical_len = 6 * CHUNK_BYTES + 31;
    let rewrite_lag = 2 * CHUNK_BYTES + 19;
    let budget = SharedMemoryBudget::new(4 * 1024 * 1024);
    let mut expected = payload(logical_len);
    let mut sink = EncryptedSink::new_with_rewrite_lag(
        Cursor::new(Vec::new()),
        &provider,
        KEY_ID,
        identity(),
        logical_len as u64,
        rewrite_lag as u64,
        &budget,
    )
    .unwrap();
    sink.write_all(&expected).unwrap();
    sink.seek(SeekFrom::Start(CHUNK_BYTES as u64)).unwrap();
    assert_eq!(sink.write(&[]).unwrap(), 0);
    let rewrite_start = logical_len - rewrite_lag;
    let replacement = vec![0xA7; CHUNK_BYTES + 37];
    sink.seek(SeekFrom::Start(rewrite_start as u64)).unwrap();
    sink.write_all(&replacement).unwrap();
    expected[rewrite_start..rewrite_start + replacement.len()].copy_from_slice(&replacement);
    sink.seek(SeekFrom::Start((CHUNK_BYTES - 11) as u64))
        .unwrap();
    let mut readback = vec![0; logical_len - CHUNK_BYTES + 11];
    sink.read_exact(&mut readback).unwrap();
    assert_eq!(readback, expected[CHUNK_BYTES - 11..]);
    let (file, binding) = sink.finish().unwrap();
    let physical = file.into_inner();
    assert!(!physical.windows(MARKER.len()).any(|part| part == MARKER));
    let reader = EncryptedReader::open(
        Cursor::new(physical),
        &provider,
        KEY_ID,
        identity(),
        binding,
        logical_len as u64,
        &budget,
    )
    .unwrap();
    let mut actual = vec![0; logical_len];
    reader.read_exact_at(0, &mut actual).unwrap();
    assert_eq!(actual, expected);

    let mut crossing_identity = identity();
    crossing_identity.object_id = [14; 16];
    let crossing_provider = StubProvider::for_identity(crossing_identity);
    let crossing_len = CHUNK_BYTES + 97;
    let mut crossing_expected = payload(crossing_len);
    let mut crossing = EncryptedSink::new_with_rewrite_lag(
        Cursor::new(Vec::new()),
        &crossing_provider,
        KEY_ID,
        crossing_identity,
        crossing_len as u64,
        97,
        &budget,
    )
    .unwrap();
    crossing.write_all(&crossing_expected).unwrap();
    let crossing_start = CHUNK_BYTES - 11;
    let crossing_replacement = [0x5C; 32];
    crossing
        .seek(SeekFrom::Start(crossing_start as u64))
        .unwrap();
    crossing.write_all(&crossing_replacement).unwrap();
    crossing_expected[crossing_start..crossing_start + crossing_replacement.len()]
        .copy_from_slice(&crossing_replacement);
    let (crossing_file, crossing_binding) = crossing.finish().unwrap();
    let crossing_reader = EncryptedReader::open(
        crossing_file,
        &crossing_provider,
        KEY_ID,
        crossing_identity,
        crossing_binding,
        crossing_len as u64,
        &budget,
    )
    .unwrap();
    let mut crossing_actual = vec![0; crossing_len];
    crossing_reader
        .read_exact_at(0, &mut crossing_actual)
        .unwrap();
    assert_eq!(crossing_actual, crossing_expected);
}

#[test]
fn bounded_tail_rejects_a_rewrite_older_than_its_declaration() {
    let provider = StubProvider::default();
    let logical_len = 4 * CHUNK_BYTES;
    let mut sink = EncryptedSink::new_with_rewrite_lag(
        Cursor::new(Vec::new()),
        &provider,
        KEY_ID,
        identity(),
        logical_len as u64,
        CHUNK_BYTES as u64,
        &memory(),
    )
    .unwrap();
    sink.write_all(&payload(logical_len)).unwrap();
    sink.seek(SeekFrom::Start((2 * CHUNK_BYTES - 1) as u64))
        .unwrap();
    assert_eq!(
        sink.write_all(b"x").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert!(sink.finish().is_err());
}

#[test]
fn bad_identity_key_and_physical_damage_fail_before_plaintext() {
    let (physical, binding, provider) = seal(&payload(CHUNK_BYTES + 7));
    let mut wrong = identity();
    wrong.database_id = [99; 16];
    assert!(
        EncryptedReader::open(
            Cursor::new(physical.clone()),
            &provider,
            KEY_ID,
            wrong,
            binding,
            2 * CHUNK_BYTES as u64,
            &memory()
        )
        .is_err()
    );
    for wrong in [
        ObjectIdentity {
            security_domain: [99; 16],
            ..identity()
        },
        ObjectIdentity {
            generation: 43,
            ..identity()
        },
        ObjectIdentity {
            kind: ObjectKind::Delta,
            ..identity()
        },
    ] {
        assert!(
            EncryptedReader::open(
                Cursor::new(physical.clone()),
                &provider,
                KEY_ID,
                wrong,
                binding,
                2 * CHUNK_BYTES as u64,
                &memory()
            )
            .is_err()
        );
    }
    assert!(
        EncryptedReader::open(
            Cursor::new(physical.clone()),
            &provider,
            "wrong-key",
            identity(),
            binding,
            2 * CHUNK_BYTES as u64,
            &memory()
        )
        .is_err()
    );
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
    let mut truncated = physical.clone();
    truncated.pop();
    assert!(
        EncryptedReader::open(
            Cursor::new(truncated),
            &provider,
            KEY_ID,
            identity(),
            binding,
            2 * CHUNK_BYTES as u64,
            &memory()
        )
        .is_err()
    );
    let mut no_terminal = physical.clone();
    no_terminal.truncate(no_terminal.len() - 76);
    assert!(
        EncryptedReader::open(
            Cursor::new(no_terminal),
            &provider,
            KEY_ID,
            identity(),
            binding,
            2 * CHUNK_BYTES as u64,
            &memory()
        )
        .is_err()
    );
    let mut suffixed = physical.clone();
    suffixed.push(0);
    assert!(
        EncryptedReader::open(
            Cursor::new(suffixed),
            &provider,
            KEY_ID,
            identity(),
            binding,
            2 * CHUNK_BYTES as u64,
            &memory()
        )
        .is_err()
    );
    let mut tampered = physical;
    tampered[100] ^= 1;
    assert!(
        EncryptedReader::open(
            Cursor::new(tampered),
            &provider,
            KEY_ID,
            identity(),
            binding,
            2 * CHUNK_BYTES as u64,
            &memory()
        )
        .is_err()
    );
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
}

#[test]
fn swapped_body_frames_fail_even_if_outer_ciphertext_digest_is_replaced() {
    let (mut physical, mut binding, provider) = seal(&payload(3 * CHUNK_BYTES + 7));
    let header_len = u32::from_le_bytes(physical[10..14].try_into().unwrap()) as usize;
    let data_start = 14 + header_len;
    let stride = CHUNK_BYTES + 24;
    for index in 0..stride {
        physical.swap(data_start + index, data_start + stride + index);
    }
    binding.physical_digest = *blake3::hash(&physical).as_bytes();
    assert!(
        EncryptedReader::open(
            Cursor::new(physical),
            &provider,
            KEY_ID,
            identity(),
            binding,
            4 * CHUNK_BYTES as u64,
            &memory()
        )
        .is_err()
    );
}

#[test]
fn old_body_overwrite_and_capacity_failure_poison_writer() {
    let provider = StubProvider::default();
    let mut sink = EncryptedSink::new(
        Cursor::new(Vec::new()),
        &provider,
        KEY_ID,
        identity(),
        (CHUNK_BYTES + 1) as u64,
        &memory(),
    )
    .unwrap();
    sink.write_all(&payload(CHUNK_BYTES + 1)).unwrap();
    sink.seek(SeekFrom::Start(CHUNK_BYTES as u64)).unwrap();
    assert!(sink.write_all(b"x").is_err());
    assert!(sink.finish().is_err());

    let mut bounded = EncryptedSink::new(
        Cursor::new(Vec::new()),
        &provider,
        KEY_ID,
        identity(),
        4,
        &memory(),
    )
    .unwrap();
    bounded.write_all(b"four").unwrap();
    assert!(bounded.write_all(b"more").is_err());
    assert!(bounded.finish().is_err());
}

#[test]
fn shared_memory_admission_precedes_kms_and_clears_rejected_reads() {
    let provider = StubProvider::default();
    let budget = SharedMemoryBudget::new(1);
    let mut file = Cursor::new(Vec::new());
    assert_eq!(
        EncryptedSink::new(&mut file, &provider, KEY_ID, identity(), 1, &budget)
            .unwrap_err()
            .kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(provider.generated.load(Ordering::Relaxed), 0);
    assert!(file.into_inner().is_empty());
    assert_eq!(budget.usage().used, 0);

    let tail_budget = memory();
    let mut tail_file = Cursor::new(Vec::new());
    assert_eq!(
        EncryptedSink::new_with_rewrite_lag(
            &mut tail_file,
            &provider,
            KEY_ID,
            identity(),
            (4 * 1024 * 1024) as u64,
            (3 * 1024 * 1024) as u64,
            &tail_budget,
        )
        .unwrap_err()
        .kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(provider.generated.load(Ordering::Relaxed), 0);
    assert!(tail_file.into_inner().is_empty());
    assert_eq!(tail_budget.usage().used, 0);

    let expected = payload(CHUNK_BYTES + 9);
    let (physical, binding, provider) = seal(&expected);
    assert_eq!(
        EncryptedReader::open(
            Cursor::new(physical.clone()),
            &provider,
            KEY_ID,
            identity(),
            binding,
            expected.len() as u64,
            &budget,
        )
        .unwrap_err()
        .kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
    assert_eq!(budget.usage().used, 0);

    let budget = memory();
    let reader = EncryptedReader::open(
        Cursor::new(physical),
        &provider,
        KEY_ID,
        identity(),
        binding,
        expected.len() as u64,
        &budget,
    )
    .unwrap();
    let available = budget.usage().limit - budget.usage().used;
    let blocker = budget.reserve(available - 1).unwrap();
    let mut output = [0x77; 12];
    assert_eq!(
        reader
            .read_exact_at(CHUNK_BYTES as u64 - 3, &mut output)
            .unwrap_err()
            .kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(output, [0; 12]);
    drop(blocker);
    reader
        .read_exact_at(CHUNK_BYTES as u64 - 3, &mut output)
        .unwrap();
    assert_eq!(output, expected[CHUNK_BYTES - 3..CHUNK_BYTES + 9]);
    drop(reader);
    assert_eq!(budget.usage().used, 0);
}

#[test]
fn kms_unavailable_and_denied_are_not_reported_as_corrupt_files() {
    struct FailingProvider(KeyProviderError);

    impl KeyProvider for FailingProvider {
        fn generate_data_key(
            &self,
            _: &str,
            _: &[u8; KMS_CONTEXT_BYTES],
        ) -> Result<GeneratedDataKey, KeyProviderError> {
            Err(self.0)
        }

        fn decrypt_data_key(
            &self,
            _: &str,
            _: &[u8],
            _: &[u8; KMS_CONTEXT_BYTES],
        ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            Err(self.0)
        }
    }

    let (physical, binding, _) = seal(b"kms-failure-test");
    for (provider_error, expected_kind) in [
        (KeyProviderError::Unavailable, ErrorKind::WouldBlock),
        (KeyProviderError::AccessDenied, ErrorKind::PermissionDenied),
    ] {
        let provider = FailingProvider(provider_error);
        for kind in [ObjectKind::Storage, ObjectKind::Scratch] {
            let mut empty = Cursor::new(Vec::new());
            let identity = ObjectIdentity { kind, ..identity() };
            assert_eq!(
                EncryptedSink::new(&mut empty, &provider, KEY_ID, identity, 128, &memory())
                    .unwrap_err()
                    .kind(),
                expected_kind
            );
            assert!(empty.into_inner().is_empty());
        }
        assert_eq!(
            EncryptedReader::open(
                Cursor::new(physical.clone()),
                &provider,
                KEY_ID,
                identity(),
                binding,
                128,
                &memory(),
            )
            .unwrap_err()
            .kind(),
            expected_kind
        );
    }
}

#[test]
fn real_file_contains_only_ciphertext_and_reopens() {
    let provider = StubProvider::default();
    let mut file = tempfile::tempfile().unwrap();
    let bytes = payload(CHUNK_BYTES + 21);
    let mut sink = EncryptedSink::new(
        &mut file,
        &provider,
        KEY_ID,
        identity(),
        bytes.len() as u64,
        &memory(),
    )
    .unwrap();
    sink.write_all(&bytes).unwrap();
    let (_, binding) = sink.finish().unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    let mut physical = Vec::new();
    file.read_to_end(&mut physical).unwrap();
    assert!(
        !physical
            .windows(MARKER.len())
            .any(|window| window == MARKER)
    );
    let reader = EncryptedReader::open(
        &mut file,
        &provider,
        KEY_ID,
        identity(),
        binding,
        bytes.len() as u64,
        &memory(),
    )
    .unwrap();
    let mut readback = vec![0; bytes.len()];
    reader.read_exact_at(0, &mut readback).unwrap();
    assert_eq!(readback, bytes);
}

#[test]
fn post_open_frame_damage_zeroes_entire_requested_buffer() {
    let provider = StubProvider::default();
    let mut file = tempfile::tempfile().unwrap();
    let bytes = payload(CHUNK_BYTES + 23);
    let mut sink = EncryptedSink::new(
        &mut file,
        &provider,
        KEY_ID,
        identity(),
        bytes.len() as u64,
        &memory(),
    )
    .unwrap();
    sink.write_all(&bytes).unwrap();
    let (_, binding) = sink.finish().unwrap();
    let reader = EncryptedReader::open(
        file.try_clone().unwrap(),
        &provider,
        KEY_ID,
        identity(),
        binding,
        bytes.len() as u64,
        &memory(),
    )
    .unwrap();
    file.seek(SeekFrom::Start(10)).unwrap();
    let mut header_len = [0u8; 4];
    file.read_exact(&mut header_len).unwrap();
    let data_start = 14 + u64::from(u32::from_le_bytes(header_len));
    file.seek(SeekFrom::Start(data_start + 8)).unwrap();
    let mut damaged = [0u8; 1];
    file.read_exact(&mut damaged).unwrap();
    damaged[0] ^= 1;
    file.seek(SeekFrom::Start(data_start + 8)).unwrap();
    file.write_all(&damaged).unwrap();
    file.flush().unwrap();
    let mut result = vec![0x77; bytes.len()];
    assert!(reader.read_exact_at(0, &mut result).is_err());
    assert!(result.iter().all(|byte| *byte == 0));
}

fn encoder_rows() -> Vec<PhysicalRow> {
    [
        ("row-a", 1, CHUNK_BYTES - 137),
        ("row-b", 2, CHUNK_BYTES + 193),
    ]
    .into_iter()
    .map(|(id, sequence, length)| PhysicalRow {
        resource_id: ResourceId::parse(id).unwrap(),
        commit_seq: CommitSeq(sequence),
        type_url: "immutable.format.test".into(),
        schema_version: 1,
        operation: RowOperation::Put,
        payload: payload(length),
    })
    .collect()
}

#[test]
fn actual_columnar_and_delta_encoders_match_plain_logical_bytes() {
    let limits = ColumnarLimits {
        row_group_rows: 1,
        ..ColumnarLimits::default()
    };
    let rows = encoder_rows();
    let mut plain_segment =
        SortedSegmentEncoder::with_sink(Cursor::new(Vec::new()), limits.clone()).unwrap();
    for row in &rows {
        plain_segment.push(row.clone()).unwrap();
    }
    let (plain_segment, _) = plain_segment.finish_into().unwrap();
    let expected_segment = plain_segment.into_inner();
    assert!(expected_segment.len() > CHUNK_BYTES);

    let segment_provider = StubProvider::default();
    let segment_sink = EncryptedSink::new(
        Cursor::new(Vec::new()),
        &segment_provider,
        KEY_ID,
        identity(),
        expected_segment.len() as u64,
        &memory(),
    )
    .unwrap();
    let mut segment_encoder =
        SortedSegmentEncoder::with_sink(segment_sink, limits.clone()).unwrap();
    for row in &rows {
        segment_encoder.push(row.clone()).unwrap();
    }
    let (segment_sink, _) = segment_encoder.finish_into().unwrap();
    let (segment_file, segment_binding) = segment_sink.finish().unwrap();
    let segment_reader = EncryptedReader::open(
        segment_file,
        &segment_provider,
        KEY_ID,
        identity(),
        segment_binding,
        expected_segment.len() as u64,
        &memory(),
    )
    .unwrap();
    let mut actual_segment = vec![0; expected_segment.len()];
    segment_reader
        .read_exact_at(0, &mut actual_segment)
        .unwrap();
    assert_eq!(actual_segment, expected_segment);

    let mut plain_run = SortedRunEncoder::with_sink(
        Cursor::new(Vec::new()),
        CommitSeq(1),
        CommitSeq(2),
        0,
        limits.clone(),
    )
    .unwrap();
    for row in &rows {
        plain_run.push(row.clone()).unwrap();
    }
    let (plain_run, _) = plain_run.finish_into().unwrap();
    let expected_run = plain_run.into_inner();
    assert!(expected_run.len() > CHUNK_BYTES);

    let delta_identity = ObjectIdentity {
        kind: ObjectKind::Delta,
        ..identity()
    };
    let delta_provider = StubProvider::for_identity(delta_identity);
    let run_sink = EncryptedSink::new(
        Cursor::new(Vec::new()),
        &delta_provider,
        KEY_ID,
        delta_identity,
        expected_run.len() as u64,
        &memory(),
    )
    .unwrap();
    let mut run_encoder =
        SortedRunEncoder::with_sink(run_sink, CommitSeq(1), CommitSeq(2), 0, limits).unwrap();
    for row in rows {
        run_encoder.push(row).unwrap();
    }
    let (run_sink, _) = run_encoder.finish_into().unwrap();
    let (run_file, run_binding) = run_sink.finish().unwrap();
    let run_reader = EncryptedReader::open(
        run_file,
        &delta_provider,
        KEY_ID,
        delta_identity,
        run_binding,
        expected_run.len() as u64,
        &memory(),
    )
    .unwrap();
    let mut actual_run = vec![0; expected_run.len()];
    run_reader.read_exact_at(0, &mut actual_run).unwrap();
    assert_eq!(actual_run, expected_run);
}
