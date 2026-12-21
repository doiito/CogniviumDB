use std::io::{self, Cursor, ErrorKind, Write};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, ObjectIdentity, ObjectKind,
};
use cognivium_envelope_immutable::{
    CHUNK_BYTES, EncryptedReader, EncryptedSink, ImmutableBinding, PhysicalReadAt,
    REENCRYPT_MEMORY_BYTES, ReencryptRequest, reencrypt_immutable, reencrypt_immutable_until,
};
use zeroize::Zeroizing;

const OLD_KEY: &str = "arn:aws:kms:local:key/reencrypt-old";
const NEW_KEY: &str = "arn:aws:kms:local:key/reencrypt-new";
const MARKER: &[u8] = b"reencryption-plaintext-must-never-reach-disk";

fn source_identity() -> ObjectIdentity {
    ObjectIdentity {
        database_id: [31; 16],
        security_domain: [32; 16],
        object_id: [33; 16],
        generation: 41,
        kind: ObjectKind::Storage,
    }
}

fn target_identity() -> ObjectIdentity {
    ObjectIdentity {
        object_id: [34; 16],
        ..source_identity()
    }
}

fn payload() -> Vec<u8> {
    let length = 3 * CHUNK_BYTES + 17;
    let mut bytes = Vec::with_capacity(length);
    while bytes.len() < length {
        let count = (length - bytes.len()).min(MARKER.len());
        bytes.extend_from_slice(&MARKER[..count]);
    }
    bytes
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Event {
    DecryptOld,
    GenerateNew,
    DecryptNew,
}

struct RotationProvider {
    events: Mutex<Vec<Event>>,
    generated_old: AtomicUsize,
    generated_new: AtomicUsize,
    decrypted_old: AtomicUsize,
    decrypted_new: AtomicUsize,
    deny_old: AtomicBool,
    deny_new: AtomicBool,
    delay_old_until: Mutex<Option<Deadline>>,
    old_entered_before_deadline: AtomicBool,
}

impl RotationProvider {
    fn new() -> Self {
        Self {
            events: Mutex::new(Vec::new()),
            generated_old: AtomicUsize::new(0),
            generated_new: AtomicUsize::new(0),
            decrypted_old: AtomicUsize::new(0),
            decrypted_new: AtomicUsize::new(0),
            deny_old: AtomicBool::new(false),
            deny_new: AtomicBool::new(false),
            delay_old_until: Mutex::new(None),
            old_entered_before_deadline: AtomicBool::new(false),
        }
    }

    fn reset_observation(&self) {
        self.events.lock().unwrap().clear();
        self.generated_old.store(0, Ordering::Relaxed);
        self.generated_new.store(0, Ordering::Relaxed);
        self.decrypted_old.store(0, Ordering::Relaxed);
        self.decrypted_new.store(0, Ordering::Relaxed);
        self.deny_old.store(false, Ordering::Relaxed);
        self.deny_new.store(false, Ordering::Relaxed);
        *self.delay_old_until.lock().unwrap() = None;
        self.old_entered_before_deadline
            .store(false, Ordering::Relaxed);
    }

    fn calls(&self) -> usize {
        self.generated_old.load(Ordering::Relaxed)
            + self.generated_new.load(Ordering::Relaxed)
            + self.decrypted_old.load(Ordering::Relaxed)
            + self.decrypted_new.load(Ordering::Relaxed)
    }

    fn events(&self) -> Vec<Event> {
        self.events.lock().unwrap().clone()
    }
}

impl KeyProvider for RotationProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<GeneratedDataKey, KeyProviderError> {
        if expected_key_id == OLD_KEY && context == &source_identity().kms_context() {
            self.generated_old.fetch_add(1, Ordering::Relaxed);
            return GeneratedDataKey::new(
                OLD_KEY.to_owned(),
                b"wrapped-old-reencryption-key".to_vec(),
                Zeroizing::new([43; 32]),
            );
        }
        if expected_key_id == NEW_KEY && context == &target_identity().kms_context() {
            self.generated_new.fetch_add(1, Ordering::Relaxed);
            self.events.lock().unwrap().push(Event::GenerateNew);
            if self.deny_new.load(Ordering::Relaxed) {
                return Err(KeyProviderError::Unavailable);
            }
            return GeneratedDataKey::new(
                NEW_KEY.to_owned(),
                b"wrapped-new-reencryption-key".to_vec(),
                Zeroizing::new([47; 32]),
            );
        }
        Err(KeyProviderError::InvalidResponse)
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        if expected_key_id == OLD_KEY
            && wrapped_key == b"wrapped-old-reencryption-key"
            && context == &source_identity().kms_context()
        {
            self.decrypted_old.fetch_add(1, Ordering::Relaxed);
            self.events.lock().unwrap().push(Event::DecryptOld);
            let delay_until = *self.delay_old_until.lock().unwrap();
            if let Some(deadline) = delay_until {
                self.old_entered_before_deadline
                    .store(deadline.check().is_ok(), Ordering::Relaxed);
                while deadline.check().is_ok() {
                    std::thread::sleep(deadline.remaining());
                }
            }
            if self.deny_old.load(Ordering::Relaxed) {
                return Err(KeyProviderError::AccessDenied);
            }
            return Ok(Zeroizing::new([43; 32]));
        }
        if expected_key_id == NEW_KEY
            && wrapped_key == b"wrapped-new-reencryption-key"
            && context == &target_identity().kms_context()
        {
            self.decrypted_new.fetch_add(1, Ordering::Relaxed);
            self.events.lock().unwrap().push(Event::DecryptNew);
            return Ok(Zeroizing::new([47; 32]));
        }
        Err(KeyProviderError::InvalidResponse)
    }
}

#[test]
fn absolute_deadline_rejects_before_provider_and_after_inflight_provider_work() {
    let provider = RotationProvider::new();
    let expected = payload();
    let (physical, binding) = seal_source(&provider, &expected);
    provider.reset_observation();
    let (source, reads) = CountingSource::new(physical.clone());
    let mut target = Cursor::new(Vec::new());
    let memory = SharedMemoryBudget::new(REENCRYPT_MEMORY_BYTES);
    let error = reencrypt_immutable_until(
        source,
        &mut target,
        &provider,
        request(binding),
        &memory,
        Deadline::after(Duration::ZERO),
    )
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::TimedOut);
    assert_eq!(reads.load(Ordering::Relaxed), 0);
    assert_eq!(provider.calls(), 0);
    assert!(target.get_ref().is_empty());
    assert_eq!(memory.usage().used, 0);

    // Force expiry during source inspection, before the key provider is called.
    let (mut source, reads) = CountingSource::new(physical.clone());
    let deadline = Deadline::after(Duration::from_millis(1));
    source.expire_during_length = Some(deadline);
    let error = reencrypt_immutable_until(
        source,
        &mut target,
        &provider,
        request(binding),
        &memory,
        deadline,
    )
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::TimedOut);
    assert_eq!(reads.load(Ordering::Relaxed), 0);
    assert_eq!(provider.calls(), 0);
    assert!(target.get_ref().is_empty());
    assert_eq!(memory.usage().used, 0);

    // A one-millisecond deadline can expire during source preflight or the
    // provider call. Both paths must reject before creating a target key.
    let deadline = Deadline::after(Duration::from_millis(1));
    *provider.delay_old_until.lock().unwrap() = Some(deadline);
    let mut target = Cursor::new(Vec::new());
    let error = reencrypt_immutable_until(
        Cursor::new(physical.clone()),
        &mut target,
        &provider,
        request(binding),
        &memory,
        deadline,
    )
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::TimedOut);
    assert!(matches!(
        provider.events().as_slice(),
        [] | [Event::DecryptOld]
    ));
    assert_eq!(provider.generated_new.load(Ordering::Relaxed), 0);
    assert!(target.get_ref().is_empty());
    assert_eq!(memory.usage().used, 0);

    // Give preflight scheduling headroom and have the fixture wait for the
    // same absolute deadline inside the provider. This exercises the exact
    // post-provider boundary without a race against a fixed sleep duration.
    provider.reset_observation();
    let deadline = Deadline::after(Duration::from_secs(1));
    *provider.delay_old_until.lock().unwrap() = Some(deadline);
    let mut target = Cursor::new(Vec::new());
    let error = reencrypt_immutable_until(
        Cursor::new(physical),
        &mut target,
        &provider,
        request(binding),
        &memory,
        deadline,
    )
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::TimedOut);
    assert_eq!(provider.events(), vec![Event::DecryptOld]);
    assert!(provider.old_entered_before_deadline.load(Ordering::Relaxed));
    assert_eq!(provider.generated_new.load(Ordering::Relaxed), 0);
    assert!(target.get_ref().is_empty());
    assert_eq!(memory.usage().used, 0);
}

fn seal_source(provider: &RotationProvider, plaintext: &[u8]) -> (Vec<u8>, ImmutableBinding) {
    let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
    let mut sink = EncryptedSink::new(
        Cursor::new(Vec::new()),
        provider,
        OLD_KEY,
        source_identity(),
        plaintext.len() as u64,
        &memory,
    )
    .unwrap();
    sink.write_all(plaintext).unwrap();
    let (file, binding) = sink.finish().unwrap();
    assert_eq!(memory.usage().used, 0);
    (file.into_inner(), binding)
}

fn request(binding: ImmutableBinding) -> ReencryptRequest<'static> {
    ReencryptRequest {
        source_key_id: OLD_KEY,
        source_identity: source_identity(),
        source_binding: binding,
        target_key_id: NEW_KEY,
        target_identity: target_identity(),
        max_logical_bytes: binding.logical_bytes,
    }
}

#[derive(Debug)]
struct CountingSource {
    bytes: Arc<Vec<u8>>,
    reads: Arc<AtomicUsize>,
    expire_during_length: Option<Deadline>,
}

impl CountingSource {
    fn new(bytes: Vec<u8>) -> (Self, Arc<AtomicUsize>) {
        let reads = Arc::new(AtomicUsize::new(0));
        (
            Self {
                bytes: Arc::new(bytes),
                reads: reads.clone(),
                expire_during_length: None,
            },
            reads,
        )
    }
}

impl PhysicalReadAt for CountingSource {
    fn physical_len(&self) -> io::Result<u64> {
        if let Some(deadline) = self.expire_during_length {
            while deadline.check().is_ok() {
                std::thread::sleep(deadline.remaining());
            }
        }
        u64::try_from(self.bytes.len())
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "test source is too large"))
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let start = usize::try_from(offset)
            .map_err(|_| io::Error::new(ErrorKind::UnexpectedEof, "test read exceeds source"))?;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(ErrorKind::UnexpectedEof, "test read exceeds source"))?;
        let bytes = self
            .bytes
            .get(start..end)
            .ok_or_else(|| io::Error::new(ErrorKind::UnexpectedEof, "test read exceeds source"))?;
        output.copy_from_slice(bytes);
        Ok(())
    }
}

#[test]
fn key_rotation_streams_exact_plaintext_under_a_fresh_identity_and_key() {
    let provider = RotationProvider::new();
    let expected = payload();
    let (source, source_binding) = seal_source(&provider, &expected);
    provider.reset_observation();
    let memory = SharedMemoryBudget::new(REENCRYPT_MEMORY_BYTES);
    let debug = format!("{:?}", request(source_binding));
    assert!(!debug.contains(OLD_KEY));
    assert!(!debug.contains(NEW_KEY));

    let (target, target_binding) = reencrypt_immutable(
        Cursor::new(source.clone()),
        Cursor::new(Vec::new()),
        &provider,
        request(source_binding),
        &memory,
    )
    .unwrap();
    let target = target.into_inner();
    assert_eq!(
        provider.events(),
        vec![Event::DecryptOld, Event::GenerateNew]
    );
    assert_eq!(provider.decrypted_old.load(Ordering::Relaxed), 1);
    assert_eq!(provider.generated_new.load(Ordering::Relaxed), 1);
    assert_eq!(target_binding.logical_bytes, source_binding.logical_bytes);
    assert_eq!(target_binding.logical_digest, source_binding.logical_digest);
    assert_ne!(
        target_binding.physical_digest,
        source_binding.physical_digest
    );
    assert_ne!(target, source);
    assert!(!target.windows(MARKER.len()).any(|bytes| bytes == MARKER));
    assert_eq!(memory.usage().peak, REENCRYPT_MEMORY_BYTES);
    assert_eq!(memory.usage().used, 0);

    let verify_memory = SharedMemoryBudget::new(1024 * 1024);
    let reader = EncryptedReader::open(
        Cursor::new(target),
        &provider,
        NEW_KEY,
        target_identity(),
        target_binding,
        expected.len() as u64,
        &verify_memory,
    )
    .unwrap();
    let mut actual = vec![0; expected.len()];
    reader.read_exact_at(0, &mut actual).unwrap();
    assert_eq!(actual, expected);
    assert_eq!(provider.events().last(), Some(&Event::DecryptNew));
}

#[test]
fn request_and_memory_preflight_reject_before_source_reads_or_kms() {
    let provider = RotationProvider::new();
    let expected = payload();
    let (physical, binding) = seal_source(&provider, &expected);
    provider.reset_observation();

    let mut invalid = Vec::new();
    let mut same_object = target_identity();
    same_object.object_id = source_identity().object_id;
    invalid.push(ReencryptRequest {
        target_identity: same_object,
        ..request(binding)
    });
    let mut wrong_database = target_identity();
    wrong_database.database_id = [99; 16];
    invalid.push(ReencryptRequest {
        target_identity: wrong_database,
        ..request(binding)
    });
    let mut wrong_domain = target_identity();
    wrong_domain.security_domain = [99; 16];
    invalid.push(ReencryptRequest {
        target_identity: wrong_domain,
        ..request(binding)
    });
    let mut wrong_generation = target_identity();
    wrong_generation.generation += 1;
    invalid.push(ReencryptRequest {
        target_identity: wrong_generation,
        ..request(binding)
    });
    let mut wrong_kind = target_identity();
    wrong_kind.kind = ObjectKind::Index;
    invalid.push(ReencryptRequest {
        target_identity: wrong_kind,
        ..request(binding)
    });
    invalid.push(ReencryptRequest {
        target_key_id: OLD_KEY,
        ..request(binding)
    });
    invalid.push(ReencryptRequest {
        target_key_id: "bad key",
        ..request(binding)
    });

    for invalid_request in invalid {
        let (source, reads) = CountingSource::new(physical.clone());
        let mut target = Cursor::new(Vec::new());
        let memory = SharedMemoryBudget::new(REENCRYPT_MEMORY_BYTES);
        assert!(
            reencrypt_immutable(source, &mut target, &provider, invalid_request, &memory).is_err()
        );
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        assert_eq!(provider.calls(), 0);
        assert!(target.get_ref().is_empty());
        assert_eq!(memory.usage().used, 0);
    }

    let (source, reads) = CountingSource::new(physical.clone());
    let mut nonempty = Cursor::new(b"existing-target".to_vec());
    let memory = SharedMemoryBudget::new(REENCRYPT_MEMORY_BYTES);
    assert!(
        reencrypt_immutable(source, &mut nonempty, &provider, request(binding), &memory).is_err()
    );
    assert_eq!(reads.load(Ordering::Relaxed), 0);
    assert_eq!(provider.calls(), 0);
    assert_eq!(nonempty.into_inner(), b"existing-target");
    assert_eq!(memory.usage().used, 0);

    let (source, reads) = CountingSource::new(physical);
    let mut target = Cursor::new(Vec::new());
    let memory = SharedMemoryBudget::new(REENCRYPT_MEMORY_BYTES - 1);
    let error =
        reencrypt_immutable(source, &mut target, &provider, request(binding), &memory).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::WouldBlock);
    assert_eq!(reads.load(Ordering::Relaxed), 0);
    assert_eq!(provider.calls(), 0);
    assert!(target.get_ref().is_empty());
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn source_and_target_failures_never_return_or_publish_a_candidate() {
    let provider = RotationProvider::new();
    let expected = payload();
    let (physical, binding) = seal_source(&provider, &expected);

    provider.reset_observation();
    let mut corrupt = physical.clone();
    let corrupt_at = corrupt.len() / 2;
    corrupt[corrupt_at] ^= 0x80;
    let mut target = Cursor::new(Vec::new());
    let memory = SharedMemoryBudget::new(REENCRYPT_MEMORY_BYTES);
    assert!(
        reencrypt_immutable(
            Cursor::new(corrupt),
            &mut target,
            &provider,
            request(binding),
            &memory,
        )
        .is_err()
    );
    assert_eq!(provider.calls(), 0);
    assert!(target.get_ref().is_empty());
    assert_eq!(memory.usage().used, 0);

    provider.reset_observation();
    let mut frame_damage = physical.clone();
    let damage_at = frame_damage.len() / 2;
    frame_damage[damage_at] ^= 0x40;
    let mut frame_binding = binding;
    frame_binding.physical_digest = *blake3::hash(&frame_damage).as_bytes();
    let mut target = Cursor::new(Vec::new());
    let memory = SharedMemoryBudget::new(REENCRYPT_MEMORY_BYTES);
    assert!(
        reencrypt_immutable(
            Cursor::new(frame_damage),
            &mut target,
            &provider,
            request(frame_binding),
            &memory,
        )
        .is_err()
    );
    assert_eq!(provider.events(), vec![Event::DecryptOld]);
    assert_eq!(provider.generated_new.load(Ordering::Relaxed), 0);
    assert!(target.get_ref().is_empty());
    assert_eq!(memory.usage().used, 0);

    provider.reset_observation();
    provider.deny_old.store(true, Ordering::Relaxed);
    let mut target = Cursor::new(Vec::new());
    let memory = SharedMemoryBudget::new(REENCRYPT_MEMORY_BYTES);
    assert!(
        reencrypt_immutable(
            Cursor::new(physical.clone()),
            &mut target,
            &provider,
            request(binding),
            &memory,
        )
        .is_err()
    );
    assert_eq!(provider.events(), vec![Event::DecryptOld]);
    assert_eq!(provider.generated_new.load(Ordering::Relaxed), 0);
    assert!(target.get_ref().is_empty());
    assert_eq!(memory.usage().used, 0);

    provider.reset_observation();
    provider.deny_new.store(true, Ordering::Relaxed);
    let mut target = Cursor::new(Vec::new());
    let memory = SharedMemoryBudget::new(REENCRYPT_MEMORY_BYTES);
    assert!(
        reencrypt_immutable(
            Cursor::new(physical),
            &mut target,
            &provider,
            request(binding),
            &memory,
        )
        .is_err()
    );
    assert_eq!(
        provider.events(),
        vec![Event::DecryptOld, Event::GenerateNew]
    );
    assert!(target.get_ref().is_empty());
    assert_eq!(memory.usage().used, 0);
}
