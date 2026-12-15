use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use super::*;
use crate::PublishFailurePoint;

const OLD_KEY_ID: &str = "arn:aws:kms:local:key/index-old";
const NEW_KEY_ID: &str = "arn:aws:kms:local:key/index-new";

#[derive(Debug, Default)]
struct RotationProvider {
    generated_old: AtomicUsize,
    generated_new: AtomicUsize,
    decrypted_old: AtomicUsize,
    decrypted_new: AtomicUsize,
    deny_old_decrypt: AtomicBool,
    deny_new_generate: AtomicBool,
}

impl RotationProvider {
    fn key(key_id: &str) -> Option<[u8; 32]> {
        match key_id {
            OLD_KEY_ID => Some([41; 32]),
            NEW_KEY_ID => Some([43; 32]),
            _ => None,
        }
    }

    fn wrapped(key_id: &str, context: &[u8; KMS_CONTEXT_BYTES]) -> Vec<u8> {
        let mut wrapped = key_id.as_bytes().to_vec();
        wrapped.extend_from_slice(context);
        wrapped
    }
}

impl KeyProvider for RotationProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        let key = Self::key(expected_key_id).ok_or(KeyProviderError::AccessDenied)?;
        match expected_key_id {
            OLD_KEY_ID => {
                self.generated_old.fetch_add(1, Ordering::Relaxed);
            }
            NEW_KEY_ID => {
                self.generated_new.fetch_add(1, Ordering::Relaxed);
                if self.deny_new_generate.load(Ordering::Relaxed) {
                    return Err(KeyProviderError::Unavailable);
                }
            }
            _ => unreachable!(),
        }
        GeneratedDataKey::new(
            expected_key_id.to_owned(),
            Self::wrapped(expected_key_id, context),
            Zeroizing::new(key),
        )
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        let key = Self::key(expected_key_id).ok_or(KeyProviderError::AccessDenied)?;
        if wrapped_key != Self::wrapped(expected_key_id, context) {
            return Err(KeyProviderError::InvalidResponse);
        }
        match expected_key_id {
            OLD_KEY_ID => {
                self.decrypted_old.fetch_add(1, Ordering::Relaxed);
                if self.deny_old_decrypt.load(Ordering::Relaxed) {
                    return Err(KeyProviderError::AccessDenied);
                }
            }
            NEW_KEY_ID => {
                self.decrypted_new.fetch_add(1, Ordering::Relaxed);
            }
            _ => unreachable!(),
        }
        Ok(Zeroizing::new(key))
    }
}

fn rotation_root_config(
    active_key_id: &str,
    historical_key_ids: &[&str],
) -> EncryptedArtifactRootConfig {
    EncryptedArtifactRootConfig {
        database_id: DATABASE_ID,
        security_domain: SECURITY_DOMAIN,
        active_key_id: active_key_id.to_owned(),
        historical_key_ids: historical_key_ids
            .iter()
            .map(|key| (*key).to_owned())
            .collect(),
    }
}

fn legacy_binding(digest: &Digest) -> EncryptedArtifactPhysicalBinding {
    EncryptedArtifactPhysicalBinding::new(LEGACY_FORMAT_VERSION, digest.clone()).unwrap()
}

fn seal_rotation(
    provider: &RotationProvider,
    key_id: &str,
    object_id: [u8; 16],
    plaintext: &[u8],
    memory: &SharedMemoryBudget,
) -> (Vec<u8>, ImmutableBinding) {
    let identity = ObjectIdentity {
        database_id: DATABASE_ID,
        security_domain: SECURITY_DOMAIN,
        object_id,
        generation: key().generation.0,
        kind: ObjectKind::Index,
    };
    let mut sink = EncryptedSink::new(
        Cursor::new(Vec::new()),
        provider,
        key_id,
        identity,
        plaintext.len() as u64,
        memory,
    )
    .unwrap();
    sink.write_all(plaintext).unwrap();
    let (cursor, binding) = sink.finish().unwrap();
    (cursor.into_inner(), binding)
}

#[test]
fn catalog_bound_reencryption_candidate_streams_old_key_files_into_active_key_staging() {
    let directory = tempfile::tempdir().unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let provider = Arc::new(RotationProvider::default());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let encryption_memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let old_store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor.clone(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        encryption_memory.clone(),
        provider.clone(),
        rotation_root_config(OLD_KEY_ID, &[]),
    )
    .unwrap();
    let first_marker = b"historical-index-reencryption-first-marker";
    let second_marker = b"historical-index-reencryption-second-marker";
    let mut first = vec![0_u8; 2 * CHUNK_BYTES + 317];
    for (index, byte) in first.iter_mut().enumerate() {
        *byte = (index % 241) as u8;
    }
    first[113..113 + first_marker.len()].copy_from_slice(first_marker);
    let mut second = vec![b'q'; 1_103];
    second[29..29 + second_marker.len()].copy_from_slice(second_marker);
    let receipt = old_store
        .publish_buffered(
            seed(),
            BTreeMap::from([
                ("first.bin".to_owned(), first.clone()),
                ("second.bin".to_owned(), second.clone()),
            ]),
        )
        .unwrap();
    let old_logical_digest = receipt.logical_manifest_digest().clone();
    let generation = old_store.store.generation_path(&key()).unwrap();
    // Build a valid mixed A/B source generation so candidate preparation
    // must both reencrypt historical ciphertext and copy active bytes.
    let manifest_path = generation.join(MANIFEST_FILE);
    let mut mixed: EncryptedArtifactManifest =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    let (active_ciphertext, active_binding) = seal_rotation(
        provider.as_ref(),
        NEW_KEY_ID,
        [97; 16],
        &second,
        &encryption_memory,
    );
    std::fs::write(generation.join("second.bin"), active_ciphertext).unwrap();
    let old_second_bytes = mixed.body.physical["second.bin"].physical_bytes;
    mixed.body.physical.insert(
        "second.bin".to_owned(),
        EncryptedArtifactFileBinding {
            object_id: [97; 16],
            generation: key().generation.0,
            key_id: NEW_KEY_ID.to_owned(),
            logical_bytes: active_binding.logical_bytes,
            logical_digest: active_binding.logical_digest,
            physical_bytes: active_binding.physical_bytes,
            physical_digest: active_binding.physical_digest,
            header_digest: active_binding.header_digest,
            terminal_digest: active_binding.terminal_digest,
            data_frames: active_binding.data_frames,
        },
    );
    mixed.body.total_physical_bytes = mixed
        .body
        .total_physical_bytes
        .checked_sub(old_second_bytes)
        .and_then(|bytes| bytes.checked_add(active_binding.physical_bytes))
        .unwrap();
    mixed.manifest_digest = Digest::blake3(&serde_json::to_vec(&mixed.body).unwrap());
    let old_encrypted_digest = mixed.manifest_digest.clone();
    std::fs::write(&manifest_path, serde_json::to_vec_pretty(&mixed).unwrap()).unwrap();
    let source_before = std::fs::read(generation.join(MANIFEST_FILE)).unwrap();
    drop(receipt);
    drop(old_store);

    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor.clone(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        encryption_memory.clone(),
        provider.clone(),
        rotation_root_config(NEW_KEY_ID, &[OLD_KEY_ID]),
    )
    .unwrap();
    let candidate = store
        .prepare_reencryption_candidate(&key(), &legacy_binding(&old_encrypted_digest))
        .unwrap()
        .expect("historical generation must produce a candidate");
    assert_eq!(candidate.source_historical_files(), 1);
    assert_eq!(
        candidate.source_binding(),
        &legacy_binding(&old_encrypted_digest)
    );
    assert_eq!(
        candidate.receipt().logical_manifest_digest(),
        &old_logical_digest
    );
    assert_ne!(
        candidate.receipt().encrypted_manifest_digest(),
        &old_encrypted_digest
    );
    assert_eq!(
        candidate.key_dependency_snapshot(),
        EncryptedArtifactKeyDependencySnapshot {
            total_files: 2,
            historical_files: 0,
        }
    );
    let debug = format!("{candidate:?} {:?}", candidate.receipt());
    for secret in [OLD_KEY_ID, NEW_KEY_ID, &old_encrypted_digest.value] {
        assert!(!debug.contains(secret));
    }
    let staging_path = candidate.staging_path().to_owned();
    for entry in std::fs::read_dir(&staging_path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let physical = std::fs::read(path).unwrap();
            for marker in [first_marker.as_slice(), second_marker.as_slice()] {
                assert!(!physical.windows(marker.len()).any(|part| part == marker));
            }
        }
    }
    assert_eq!(provider.generated_old.load(Ordering::Relaxed), 2);
    assert_eq!(provider.generated_new.load(Ordering::Relaxed), 2);
    assert_eq!(provider.decrypted_old.load(Ordering::Relaxed), 1);
    assert_eq!(provider.decrypted_new.load(Ordering::Relaxed), 2);
    assert_eq!(
        std::fs::read(generation.join(MANIFEST_FILE)).unwrap(),
        source_before,
        "candidate preparation must not mutate the Catalog-selected generation"
    );
    candidate.discard().unwrap();
    assert!(!staging_path.exists());
    let staging_entries = std::fs::read_dir(artifact_root.join(staging::DIRECTORY))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    assert_eq!(
        staging_entries,
        vec![std::ffi::OsString::from(staging::LAYOUT_MARKER_DIRECTORY)]
    );
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(encryption_memory.usage().used, 0);
}

#[test]
fn reencryption_candidate_key_failures_clean_private_staging() {
    let directory = tempfile::tempdir().unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let provider = Arc::new(RotationProvider::default());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let old_store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor.clone(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        memory.clone(),
        provider.clone(),
        rotation_root_config(OLD_KEY_ID, &[]),
    )
    .unwrap();
    let receipt = old_store
        .publish_buffered(
            seed(),
            BTreeMap::from([("data.bin".to_owned(), vec![7_u8; CHUNK_BYTES + 31])]),
        )
        .unwrap();
    let digest = receipt.encrypted_manifest_digest().clone();
    let generation = old_store.store.generation_path(&key()).unwrap();
    let source = std::fs::read(generation.join("data.bin")).unwrap();
    drop(receipt);
    drop(old_store);
    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor,
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        memory.clone(),
        provider.clone(),
        rotation_root_config(NEW_KEY_ID, &[OLD_KEY_ID]),
    )
    .unwrap();

    provider.deny_new_generate.store(true, Ordering::Relaxed);
    assert_eq!(
        store
            .prepare_reencryption_candidate(&key(), &legacy_binding(&digest))
            .unwrap_err()
            .code,
        "ARTIFACT_ENCRYPTION_RETRY"
    );
    assert_eq!(std::fs::read(generation.join("data.bin")).unwrap(), source);
    assert_eq!(
        std::fs::read_dir(artifact_root.join(staging::DIRECTORY))
            .unwrap()
            .count(),
        1
    );
    provider.deny_new_generate.store(false, Ordering::Relaxed);
    provider.deny_old_decrypt.store(true, Ordering::Relaxed);
    let generated_before = provider.generated_new.load(Ordering::Relaxed);
    assert_eq!(
        store
            .prepare_reencryption_candidate(&key(), &legacy_binding(&digest))
            .unwrap_err()
            .code,
        "ARTIFACT_KEY_DENIED"
    );
    assert_eq!(
        provider.generated_new.load(Ordering::Relaxed),
        generated_before,
        "source authentication must precede target DEK generation"
    );
    assert_eq!(
        std::fs::read_dir(artifact_root.join(staging::DIRECTORY))
            .unwrap()
            .count(),
        1
    );
    provider.deny_old_decrypt.store(false, Ordering::Relaxed);
    let decrypts_before = provider.decrypted_old.load(Ordering::Relaxed);
    assert_eq!(
        store
            .prepare_reencryption_candidate(
                &key(),
                &legacy_binding(&Digest::blake3(b"wrong parent")),
            )
            .unwrap_err()
            .code,
        "ARTIFACT_CORRUPT"
    );
    assert_eq!(
        provider.decrypted_old.load(Ordering::Relaxed),
        decrypts_before,
        "wrong Catalog parent must reject before payload KMS"
    );
    drop(store);
    let starved = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        SharedMemoryBudget::new(1),
        provider.clone(),
        rotation_root_config(NEW_KEY_ID, &[OLD_KEY_ID]),
    )
    .unwrap();
    assert_eq!(
        starved
            .prepare_reencryption_candidate(&key(), &legacy_binding(&digest))
            .unwrap_err()
            .code,
        "ARTIFACT_ENCRYPTION_RETRY"
    );
    assert_eq!(
        std::fs::read_dir(artifact_root.join(staging::DIRECTORY))
            .unwrap()
            .count(),
        1
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn active_key_generation_needs_no_reencryption_candidate_or_kms_call() {
    let directory = tempfile::tempdir().unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let provider = Arc::new(RotationProvider::default());
    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        SharedMemoryBudget::new(8 * 1024 * 1024),
        provider.clone(),
        rotation_root_config(NEW_KEY_ID, &[OLD_KEY_ID]),
    )
    .unwrap();
    let receipt = store
        .publish_buffered(
            seed(),
            BTreeMap::from([("active.bin".to_owned(), vec![5_u8; 257])]),
        )
        .unwrap();
    let digest = receipt.encrypted_manifest_digest().clone();
    let generated = provider.generated_new.load(Ordering::Relaxed);
    let decrypted = provider.decrypted_new.load(Ordering::Relaxed);
    assert!(
        store
            .prepare_reencryption_candidate(&key(), &legacy_binding(&digest))
            .unwrap()
            .is_none()
    );
    assert_eq!(provider.generated_new.load(Ordering::Relaxed), generated);
    assert_eq!(provider.decrypted_new.load(Ordering::Relaxed), decrypted);
}

#[test]
fn controlled_reencryption_preflights_cumulative_work_and_carries_deadline_to_publish() {
    let directory = tempfile::tempdir().unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let provider = Arc::new(RotationProvider::default());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let old_store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor.clone(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        memory.clone(),
        provider.clone(),
        rotation_root_config(OLD_KEY_ID, &[]),
    )
    .unwrap();
    let source = old_store
        .publish_buffered(
            seed(),
            BTreeMap::from([("controlled.bin".to_owned(), vec![19_u8; CHUNK_BYTES + 91])]),
        )
        .unwrap();
    let source_binding = legacy_binding(source.encrypted_manifest_digest());
    drop(source);
    drop(old_store);

    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor,
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        memory.clone(),
        provider.clone(),
        rotation_root_config(NEW_KEY_ID, &[OLD_KEY_ID]),
    )
    .unwrap();
    let mut dependency_work = ResourceBudget::new(1, u64::MAX, Deadline::unbounded());
    let dependency = store
        .key_dependency_snapshot_bound_controlled(&key(), &source_binding, &mut dependency_work)
        .unwrap();
    assert_eq!(dependency.total_files, 1);
    assert_eq!(dependency.historical_files, 1);
    assert_eq!(dependency_work.remaining_candidates(), 0);
    let dependency_io = u64::MAX - dependency_work.remaining_io_bytes();
    assert!(dependency_io > 0);
    let mut dependency_short = ResourceBudget::new(1, dependency_io - 1, Deadline::unbounded());
    assert_eq!(
        store
            .key_dependency_snapshot_bound_controlled(
                &key(),
                &source_binding,
                &mut dependency_short,
            )
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    let mut dependency_expired =
        ResourceBudget::new(1, dependency_io, Deadline::after(Duration::ZERO));
    assert_eq!(
        store
            .key_dependency_snapshot_bound_controlled(
                &key(),
                &source_binding,
                &mut dependency_expired,
            )
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );

    let mut measured = ResourceBudget::new(usize::MAX, u64::MAX, Deadline::unbounded());
    let candidate = store
        .prepare_reencryption_candidate_controlled(&key(), &source_binding, &mut measured)
        .unwrap()
        .unwrap();
    let consumed_candidates = usize::MAX - measured.remaining_candidates();
    let consumed_io = u64::MAX - measured.remaining_io_bytes();
    assert_eq!(consumed_candidates, 1);
    assert!(consumed_io > 0);
    candidate.discard().unwrap();

    let generated_before = provider.generated_new.load(Ordering::Relaxed);
    let decrypted_before = provider.decrypted_old.load(Ordering::Relaxed);
    let mut no_candidate = ResourceBudget::new(0, u64::MAX, Deadline::unbounded());
    assert_eq!(
        store
            .prepare_reencryption_candidate_controlled(&key(), &source_binding, &mut no_candidate,)
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(
        provider.generated_new.load(Ordering::Relaxed),
        generated_before
    );
    assert_eq!(
        provider.decrypted_old.load(Ordering::Relaxed),
        decrypted_before
    );

    let mut one_byte_short = ResourceBudget::new(1, consumed_io - 1, Deadline::unbounded());
    assert_eq!(
        store
            .prepare_reencryption_candidate_controlled(
                &key(),
                &source_binding,
                &mut one_byte_short,
            )
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(
        provider.generated_new.load(Ordering::Relaxed),
        generated_before
    );
    assert_eq!(
        provider.decrypted_old.load(Ordering::Relaxed),
        decrypted_before
    );

    let mut expired = ResourceBudget::new(1, consumed_io, Deadline::after(Duration::ZERO));
    assert_eq!(
        store
            .prepare_reencryption_candidate_controlled(&key(), &source_binding, &mut expired)
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(
        provider.generated_new.load(Ordering::Relaxed),
        generated_before
    );
    assert_eq!(
        provider.decrypted_old.load(Ordering::Relaxed),
        decrypted_before
    );

    let mut publish_budget = ResourceBudget::new(1, consumed_io, Deadline::unbounded());
    let mut candidate = store
        .prepare_reencryption_candidate_controlled(&key(), &source_binding, &mut publish_budget)
        .unwrap()
        .unwrap();
    let replacement_path = physical_binding::directory_path(
        &store.store,
        &key(),
        candidate.receipt().replacement_binding(),
    )
    .unwrap();
    candidate.expire_deadline_for_test();
    assert_eq!(candidate.publish().unwrap_err().code, "DEADLINE_EXCEEDED");
    assert!(!replacement_path.exists());
    assert_eq!(
        std::fs::read_dir(artifact_root.join(staging::DIRECTORY))
            .unwrap()
            .count(),
        1
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn published_v2_revision_reopens_through_bound_owner_apis_and_rejects_before_wal() {
    let directory = tempfile::tempdir().unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let provider = Arc::new(RotationProvider::default());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let load_memory = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
    let encryption_memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let old_store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor.clone(),
        load_memory.clone(),
        encryption_memory.clone(),
        provider.clone(),
        rotation_root_config(OLD_KEY_ID, &[]),
    )
    .unwrap();
    let marker = b"published-v2-revision-plaintext-marker";
    let mut plaintext = vec![17_u8; CHUNK_BYTES + 73];
    plaintext[101..101 + marker.len()].copy_from_slice(marker);
    let source = old_store
        .publish_buffered(
            seed(),
            BTreeMap::from([("revision.bin".to_owned(), plaintext.clone())]),
        )
        .unwrap();
    let source_binding = legacy_binding(source.encrypted_manifest_digest());
    let logical_digest = source.logical_manifest_digest().clone();
    let source_path =
        physical_binding::directory_path(&old_store.store, &key(), &source_binding).unwrap();
    drop(source);
    drop(old_store);

    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor,
        load_memory,
        encryption_memory,
        provider,
        rotation_root_config(NEW_KEY_ID, &[OLD_KEY_ID]),
    )
    .unwrap();
    let candidate = store
        .prepare_reencryption_candidate(&key(), &source_binding)
        .unwrap()
        .unwrap();
    assert_eq!(
        candidate.receipt().replacement_binding().format_version(),
        2
    );
    let replacement = candidate.receipt().replacement_binding().clone();
    let replacement_path =
        physical_binding::directory_path(&store.store, &key(), &replacement).unwrap();
    let prepared = candidate.publish().unwrap();
    assert!(source_path.is_dir());
    assert!(replacement_path.is_dir());
    assert_eq!(
        prepared.receipt().logical_manifest_digest(),
        &logical_digest
    );
    let range = store.open_range_bound(&key(), &replacement).unwrap();
    let mut reopened = vec![0_u8; plaintext.len()];
    range.files["revision.bin"]
        .source
        .read_exact_at(0, &mut reopened)
        .unwrap();
    assert_eq!(reopened, plaintext);
    drop(range);
    assert_eq!(
        store
            .key_dependency_snapshot_bound(&key(), &replacement)
            .unwrap(),
        EncryptedArtifactKeyDependencySnapshot {
            total_files: 1,
            historical_files: 0,
        }
    );
    let wrong_format = EncryptedArtifactPhysicalBinding::new(
        LEGACY_FORMAT_VERSION,
        replacement.encrypted_manifest_digest().clone(),
    )
    .unwrap();
    assert_eq!(
        store
            .open_range_bound(&key(), &wrong_format)
            .unwrap_err()
            .code,
        "ARTIFACT_CORRUPT"
    );
    let wrong_suffix = EncryptedArtifactPhysicalBinding::new(
        REVISION_FORMAT_VERSION,
        Digest::blake3(b"wrong revision suffix"),
    )
    .unwrap();
    let wrong_suffix_path =
        physical_binding::directory_path(&store.store, &key(), &wrong_suffix).unwrap();
    std::fs::create_dir(&wrong_suffix_path).unwrap();
    for entry in std::fs::read_dir(&replacement_path).unwrap() {
        let source = entry.unwrap().path();
        std::fs::copy(&source, wrong_suffix_path.join(source.file_name().unwrap())).unwrap();
    }
    assert_eq!(
        store
            .open_range_bound(&key(), &wrong_suffix)
            .unwrap_err()
            .code,
        "ARTIFACT_CORRUPT"
    );
    for entry in std::fs::read_dir(&wrong_suffix_path).unwrap() {
        std::fs::remove_file(entry.unwrap().path()).unwrap();
    }
    std::fs::remove_dir(&wrong_suffix_path).unwrap();
    let export = store.export_view_bound(&key(), &replacement).unwrap();
    assert_eq!(export.logical_manifest_digest(), &logical_digest);
    assert!(export.files.keys().all(|name| name.contains("-r-")));
    drop(export);
    let backup_root = directory.path().join("backup-index-artifacts");
    std::fs::create_dir(&backup_root).unwrap();
    std::fs::copy(
        artifact_root.join(crate::root_format::FILE),
        backup_root.join(crate::root_format::FILE),
    )
    .unwrap();
    let backup_generations = backup_root.join("generations");
    std::fs::create_dir(&backup_generations).unwrap();
    let backup_revision = backup_generations.join(replacement_path.file_name().unwrap());
    std::fs::create_dir(&backup_revision).unwrap();
    for entry in std::fs::read_dir(&replacement_path).unwrap() {
        let source = entry.unwrap().path();
        std::fs::copy(&source, backup_revision.join(source.file_name().unwrap())).unwrap();
    }
    let backup = EncryptedLocalArtifactStore::open_existing_read_only_with_resources(
        &backup_root,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        SharedMemoryBudget::new(8 * 1024 * 1024),
        Arc::new(RotationProvider::default()),
        rotation_root_config(NEW_KEY_ID, &[OLD_KEY_ID]),
    )
    .unwrap();
    let mut backup_snapshot = backup.prepare_catalog_validation_snapshot(1).unwrap();
    backup_snapshot
        .bind_encrypted(&key(), &replacement)
        .unwrap();
    backup_snapshot.validate_backup_exact().unwrap();
    backup.open_range_bound(&key(), &replacement).unwrap();
    for entry in std::fs::read_dir(&replacement_path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let bytes = std::fs::read(path).unwrap();
            assert!(!bytes.windows(marker.len()).any(|part| part == marker));
        }
    }
    let debug = format!("{prepared:?} {:?}", prepared.receipt());
    assert!(!debug.contains(&replacement.encrypted_manifest_digest().value));
    assert!(
        prepared
            .quarantine("Catalog rejected reencryption")
            .unwrap()
            .moved_bytes
            > 0
    );
    assert!(!replacement_path.exists());
    assert!(source_path.is_dir());
}

#[test]
fn v2_reconcile_respects_old_reader_then_keeps_only_catalog_revision() {
    let directory = tempfile::tempdir().unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let provider = Arc::new(RotationProvider::default());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let old_store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor.clone(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        memory.clone(),
        provider.clone(),
        rotation_root_config(OLD_KEY_ID, &[]),
    )
    .unwrap();
    let source = old_store
        .publish_buffered(
            seed(),
            BTreeMap::from([("pinned.bin".to_owned(), vec![29_u8; 4097])]),
        )
        .unwrap();
    let source_binding = legacy_binding(source.encrypted_manifest_digest());
    drop(source);
    drop(old_store);
    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor,
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        memory,
        provider,
        rotation_root_config(NEW_KEY_ID, &[OLD_KEY_ID]),
    )
    .unwrap();
    let candidate = store
        .prepare_reencryption_candidate(&key(), &source_binding)
        .unwrap()
        .unwrap();
    let replacement = candidate.receipt().replacement_binding().clone();
    let prepared = candidate.publish().unwrap();
    prepared.begin_catalog_commit();
    let mut exact = store.prepare_catalog_validation_snapshot(2).unwrap();
    exact.bind_encrypted(&key(), &source_binding).unwrap();
    exact.bind_encrypted(&key(), &replacement).unwrap();
    exact.validate_installed_exact().unwrap();
    let old_reader = store.open_range_bound(&key(), &source_binding).unwrap();
    let old_source = old_reader.files["pinned.bin"].source.clone();
    drop(old_reader);
    let mut snapshot = store.prepare_catalog_snapshot(1).unwrap();
    snapshot.bind_encrypted(&key(), &replacement).unwrap();
    assert_eq!(
        snapshot.reconcile().unwrap_err().code,
        "ARTIFACT_GENERATION_BUSY"
    );
    assert!(
        physical_binding::directory_path(&store.store, &key(), &source_binding)
            .unwrap()
            .is_dir()
    );
    assert!(
        physical_binding::directory_path(&store.store, &key(), &replacement)
            .unwrap()
            .is_dir()
    );
    drop(old_source);
    let mut snapshot = store.prepare_catalog_snapshot(1).unwrap();
    snapshot.bind_encrypted(&key(), &replacement).unwrap();
    let report = snapshot.reconcile().unwrap();
    assert_eq!(report.examined, 2);
    assert_eq!(report.quarantined, 1);
    assert!(
        !physical_binding::directory_path(&store.store, &key(), &source_binding)
            .unwrap()
            .exists()
    );
    store.open_range_bound(&key(), &replacement).unwrap();
    let mut authority = store.prepare_catalog_validation_snapshot(1).unwrap();
    authority.bind_encrypted(&key(), &replacement).unwrap();
    authority.validate_installed_authority_exact().unwrap();
    let mut quiescent = store.prepare_catalog_validation_snapshot(1).unwrap();
    quiescent.bind_encrypted(&key(), &replacement).unwrap();
    assert_eq!(
        quiescent.validate_installed_exact().unwrap_err().code,
        "ARTIFACT_CORRUPT"
    );

    let replacement_path =
        physical_binding::directory_path(&store.store, &key(), &replacement).unwrap();
    let malformed_name = replacement_path
        .file_name()
        .unwrap()
        .to_string_lossy()
        .to_uppercase();
    let malformed = replacement_path.parent().unwrap().join(malformed_name);
    std::fs::create_dir(&malformed).unwrap();
    let mut snapshot = store.prepare_catalog_snapshot(1).unwrap();
    snapshot.bind_encrypted(&key(), &replacement).unwrap();
    assert_eq!(snapshot.reconcile().unwrap_err().code, "ARTIFACT_CORRUPT");
    assert!(replacement_path.is_dir());
    assert!(malformed.is_dir());
}

#[test]
fn v2_revision_can_be_reencrypted_again_without_legacy_path_fallback() {
    let directory = tempfile::tempdir().unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let provider = Arc::new(RotationProvider::default());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let old_store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor.clone(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        SharedMemoryBudget::new(8 * 1024 * 1024),
        provider.clone(),
        rotation_root_config(OLD_KEY_ID, &[]),
    )
    .unwrap();
    let source = old_store
        .publish_buffered(
            seed(),
            BTreeMap::from([("again.bin".to_owned(), vec![61_u8; CHUNK_BYTES + 11])]),
        )
        .unwrap();
    let legacy = legacy_binding(source.encrypted_manifest_digest());
    let logical = source.logical_manifest_digest().clone();
    drop(source);
    drop(old_store);

    let b_store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor.clone(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        SharedMemoryBudget::new(8 * 1024 * 1024),
        provider.clone(),
        rotation_root_config(NEW_KEY_ID, &[OLD_KEY_ID]),
    )
    .unwrap();
    let b_candidate = b_store
        .prepare_reencryption_candidate(&key(), &legacy)
        .unwrap()
        .unwrap();
    let b_binding = b_candidate.receipt().replacement_binding().clone();
    b_candidate.publish().unwrap().begin_catalog_commit();
    drop(b_store);

    let a_store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor,
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        SharedMemoryBudget::new(8 * 1024 * 1024),
        provider,
        rotation_root_config(OLD_KEY_ID, &[NEW_KEY_ID]),
    )
    .unwrap();
    let a_candidate = a_store
        .prepare_reencryption_candidate(&key(), &b_binding)
        .unwrap()
        .unwrap();
    assert_eq!(a_candidate.source_binding(), &b_binding);
    let a_binding = a_candidate.receipt().replacement_binding().clone();
    assert_eq!(a_binding.format_version(), REVISION_FORMAT_VERSION);
    assert_ne!(a_binding, b_binding);
    let prepared = a_candidate.publish().unwrap();
    assert_eq!(prepared.receipt().logical_manifest_digest(), &logical);
    assert_eq!(
        a_store
            .key_dependency_snapshot_bound(&key(), &a_binding)
            .unwrap()
            .historical_files,
        0
    );
    prepared
        .quarantine("second rotation test complete")
        .unwrap();
    a_store.open_range_bound(&key(), &b_binding).unwrap();
    let mut budget = ResourceBudget::new(
        1,
        4 * 1024 * 1024,
        Deadline::after(std::time::Duration::from_secs(10)),
    );
    let reclaimed = a_store
        .prepare_reclamation_bound(&key(), &logical, &b_binding, &mut budget)
        .unwrap();
    assert_eq!(reclaimed.binding(), &b_binding);
    assert!(
        reclaimed
            .quarantine("Catalog reclaimed selected v2 revision")
            .unwrap()
            .moved_bytes
            > 0
    );
    assert!(
        !physical_binding::directory_path(&a_store.store, &key(), &b_binding)
            .unwrap()
            .exists()
    );
}

#[test]
fn revision_no_replace_conflict_never_publishes_candidate_staging() {
    let directory = tempfile::tempdir().unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let provider = Arc::new(RotationProvider::default());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let old_store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor.clone(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        SharedMemoryBudget::new(8 * 1024 * 1024),
        provider.clone(),
        rotation_root_config(OLD_KEY_ID, &[]),
    )
    .unwrap();
    let source = old_store
        .publish_buffered(
            seed(),
            BTreeMap::from([("conflict.bin".to_owned(), vec![71_u8; 1024])]),
        )
        .unwrap();
    let source_binding = legacy_binding(source.encrypted_manifest_digest());
    drop(source);
    drop(old_store);
    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor,
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        SharedMemoryBudget::new(8 * 1024 * 1024),
        provider,
        rotation_root_config(NEW_KEY_ID, &[OLD_KEY_ID]),
    )
    .unwrap();
    let candidate = store
        .prepare_reencryption_candidate(&key(), &source_binding)
        .unwrap()
        .unwrap();
    let target = physical_binding::directory_path(
        &store.store,
        &key(),
        candidate.receipt().replacement_binding(),
    )
    .unwrap();
    std::fs::create_dir(&target).unwrap();
    assert_eq!(candidate.publish().unwrap_err().code, "ARTIFACT_EXISTS");
    assert!(target.is_dir());
    assert_eq!(
        std::fs::read_dir(artifact_root.join(staging::DIRECTORY))
            .unwrap()
            .count(),
        1
    );
}

#[test]
fn revision_publication_sync_faults_preserve_legacy_and_hide_v2() {
    for point in [
        PublishFailurePoint::TemporaryDirectorySync,
        PublishFailurePoint::Rename,
        PublishFailurePoint::ParentDirectorySync,
        PublishFailurePoint::StagingDirectorySync,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let artifact_root = directory.path().join("index-artifacts");
        let provider = Arc::new(RotationProvider::default());
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let old_store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &artifact_root,
            governor.clone(),
            ArtifactLoadMemory::isolated(128 * 1024 * 1024),
            SharedMemoryBudget::new(8 * 1024 * 1024),
            provider.clone(),
            rotation_root_config(OLD_KEY_ID, &[]),
        )
        .unwrap();
        let source = old_store
            .publish_buffered(
                seed(),
                BTreeMap::from([("fault.bin".to_owned(), vec![83_u8; 2048])]),
            )
            .unwrap();
        let source_binding = legacy_binding(source.encrypted_manifest_digest());
        drop(source);
        drop(old_store);
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &artifact_root,
            governor,
            ArtifactLoadMemory::isolated(128 * 1024 * 1024),
            SharedMemoryBudget::new(8 * 1024 * 1024),
            provider,
            rotation_root_config(NEW_KEY_ID, &[OLD_KEY_ID]),
        )
        .unwrap();
        let candidate = store
            .prepare_reencryption_candidate(&key(), &source_binding)
            .unwrap()
            .unwrap();
        let replacement = candidate.receipt().replacement_binding().clone();
        store.store.inject_once(point);
        assert_eq!(
            candidate.publish().unwrap_err().code,
            "ARTIFACT_INJECTED_FAILURE"
        );
        store.open_range_bound(&key(), &source_binding).unwrap();
        assert!(
            !physical_binding::directory_path(&store.store, &key(), &replacement)
                .unwrap()
                .exists(),
            "fault {point:?} exposed a v2 revision"
        );
        assert_eq!(
            std::fs::read_dir(artifact_root.join("generations"))
                .unwrap()
                .count(),
            1
        );
        assert_eq!(
            std::fs::read_dir(artifact_root.join(staging::DIRECTORY))
                .unwrap()
                .count(),
            1
        );
    }
}
