use std::io::Write;
mod backup_snapshot;
mod bounded_point;
mod control_state;
mod detached;
mod governed_range;
mod health;
mod history;
mod metrics;
mod plaintext_history;
mod resident_control;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
#[cfg(unix)]
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};

use cognivium_envelope_crypto::{GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError};
use cognivium_storage_api::{
    CheckpointRange, CommitReceipt, Mutation, MutationBatch, MutationOperation, StorageEngine,
};
use cognivium_storage_columnar::{
    ColumnCodecRegistry, ColumnarLimits, PhysicalRow, RowGroupCachePool, RowOperation,
    SortedSegmentEncoder,
};
use cognivium_storage_delta::SortedRunEncoder;
use cognivium_types::{CommitSeq, ResourceId};
use zeroize::Zeroizing;

use super::*;
use crate::encrypted_manifest::immutable_writer::{
    EncryptedStageContext, EncryptedStagedImmutable,
};
use crate::{FaultAction, FaultPoint as StorageFaultPoint, LocalStorage, StorageResources};

const DATABASE_ID: [u8; 16] = [41; 16];
const SECURITY_DOMAIN: [u8; 16] = [42; 16];
const KEY_ID: &str = "storage-test-key";
const ROTATED_KEY_ID: &str = "storage-test-key-rotated";
#[cfg(unix)]
const PROCESS_FAULT_POINTS: [FaultPoint; 6] = [
    FaultPoint::SlotFileSynced,
    FaultPoint::SlotReplaced,
    FaultPoint::SlotDirectorySynced,
    FaultPoint::HeadFileSynced,
    FaultPoint::HeadReplaced,
    FaultPoint::HeadDirectorySynced,
];

fn trusted_root() -> root::TrustedEncryptedRoot<'static> {
    root::TrustedEncryptedRoot {
        database_id: DATABASE_ID,
        security_domain: SECURITY_DOMAIN,
        active_key_id: KEY_ID,
        historical_key_ids: &[],
    }
}

fn rotating_root() -> root::TrustedEncryptedRoot<'static> {
    root::TrustedEncryptedRoot {
        database_id: DATABASE_ID,
        security_domain: SECURITY_DOMAIN,
        active_key_id: ROTATED_KEY_ID,
        historical_key_ids: &[KEY_ID],
    }
}

fn retired_root() -> root::TrustedEncryptedRoot<'static> {
    root::TrustedEncryptedRoot {
        database_id: DATABASE_ID,
        security_domain: SECURITY_DOMAIN,
        active_key_id: ROTATED_KEY_ID,
        historical_key_ids: &[],
    }
}

fn write_root(path: &Path) {
    fs::write(
        path.join("FORMAT"),
        b"cogniviumdb\nformat=2\nwal=4\nencryption=aes-256-gcm\n",
    )
    .unwrap();
    let mut identity = [0; 24];
    identity[..8].copy_from_slice(b"CGVDBID1");
    identity[8..].copy_from_slice(&DATABASE_ID);
    fs::write(path.join("DATABASE_ID"), identity).unwrap();
}

struct TestProvider {
    next: AtomicU8,
    decrypted: AtomicU64,
    fail_generate: AtomicBool,
}

impl TestProvider {
    fn new() -> Self {
        Self {
            next: AtomicU8::new(1),
            decrypted: AtomicU64::new(0),
            fail_generate: AtomicBool::new(false),
        }
    }
}

impl KeyProvider for TestProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if self.fail_generate.load(Ordering::Relaxed) {
            return Err(KeyProviderError::Unavailable);
        }
        assert_eq!(expected_key_id, KEY_ID);
        assert_eq!(&context[..8], b"CGVKMS01");
        let ordinal = self.next.fetch_add(1, Ordering::Relaxed);
        GeneratedDataKey::new(KEY_ID.into(), vec![ordinal], Zeroizing::new([ordinal; 32]))
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        assert_eq!(expected_key_id, KEY_ID);
        assert_eq!(&context[..8], b"CGVKMS01");
        if wrapped_key.len() != 1 {
            return Err(KeyProviderError::InvalidResponse);
        }
        self.decrypted.fetch_add(1, Ordering::Relaxed);
        Ok(Zeroizing::new([wrapped_key[0]; 32]))
    }
}

struct RotationProvider {
    next: AtomicU8,
    old_decrypted: AtomicU64,
    new_generated: AtomicU64,
    deny_old: AtomicBool,
    fail_new: AtomicBool,
}

impl RotationProvider {
    fn new() -> Self {
        Self {
            next: AtomicU8::new(1),
            old_decrypted: AtomicU64::new(0),
            new_generated: AtomicU64::new(0),
            deny_old: AtomicBool::new(false),
            fail_new: AtomicBool::new(false),
        }
    }
}

impl KeyProvider for RotationProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        assert_eq!(&context[..8], b"CGVKMS01");
        let tag = match expected_key_id {
            KEY_ID => 1,
            ROTATED_KEY_ID => {
                self.new_generated.fetch_add(1, Ordering::Relaxed);
                if self.fail_new.load(Ordering::Relaxed) {
                    return Err(KeyProviderError::Unavailable);
                }
                2
            }
            _ => return Err(KeyProviderError::InvalidResponse),
        };
        let ordinal = self.next.fetch_add(1, Ordering::Relaxed);
        GeneratedDataKey::new(
            expected_key_id.into(),
            vec![tag, ordinal],
            Zeroizing::new([tag ^ ordinal; 32]),
        )
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        assert_eq!(&context[..8], b"CGVKMS01");
        let expected_tag = match expected_key_id {
            KEY_ID => {
                self.old_decrypted.fetch_add(1, Ordering::Relaxed);
                if self.deny_old.load(Ordering::Relaxed) {
                    return Err(KeyProviderError::AccessDenied);
                }
                1
            }
            ROTATED_KEY_ID => 2,
            _ => return Err(KeyProviderError::InvalidResponse),
        };
        if wrapped_key.len() != 2 || wrapped_key[0] != expected_tag {
            return Err(KeyProviderError::InvalidResponse);
        }
        Ok(Zeroizing::new([wrapped_key[0] ^ wrapped_key[1]; 32]))
    }
}

fn publish_single_encrypted_base(
    owner: &mut EncryptedManifestFiles<'_>,
    previous: &EncryptedManifest,
    resource_id: &ResourceId,
    payload: &[u8],
) -> EncryptedManifest {
    let generation = previous.generation + 1;
    let staged = owner
        .stage_file(generation, 0, crate::manifest::FileRole::Base)
        .unwrap();
    let name = staged.name().to_owned();
    let mut encoder = SortedSegmentEncoder::with_sink(staged, ColumnarLimits::default()).unwrap();
    encoder
        .push(PhysicalRow {
            resource_id: resource_id.clone(),
            commit_seq: CommitSeq(1),
            type_url: "encrypted.reencryption.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: payload.to_vec(),
        })
        .unwrap();
    let (staged, stats) = encoder.finish_into().unwrap();
    let (_, physical) = staged.finish().unwrap();
    let mut next = next_generation(previous);
    next.logical.base_watermark = CommitSeq(1);
    next.logical.durable_delta_watermark = CommitSeq(1);
    next.logical.range_watermarks =
        crate::manifest::uniform_coverage(crate::manifest::CURRENT_FORMAT_VERSION, CommitSeq(1));
    next.logical.bases.push(crate::manifest::BaseBinding {
        file: crate::manifest::FileBinding {
            file_id: physical.file_id.clone(),
            name,
            role: crate::manifest::FileRole::Base,
            file_format: crate::manifest::FileFormat::ColumnarV2,
            bytes: physical.logical_bytes,
            digest: stats.digest,
            crc32: stats.crc32,
            row_count: stats.rows as u64,
            min_commit: CommitSeq(1),
            max_commit: CommitSeq(1),
            typed_projection: None,
        },
        min_resource_id: Some(resource_id.clone()),
        max_resource_id: Some(resource_id.clone()),
    });
    next.physical.push(physical);
    owner.publish_from(Some(previous), &next).unwrap();
    next
}

fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(Default::default()).unwrap()
}

fn memory() -> SharedMemoryBudget {
    SharedMemoryBudget::new(64 * 1024 * 1024)
}

fn reader_context(config: &LocalStorageConfig) -> (RowGroupCachePool, Arc<ColumnCodecRegistry>) {
    (
        RowGroupCachePool::from_limits(&config.columnar).unwrap(),
        Arc::new(ColumnCodecRegistry::with_builtins()),
    )
}

fn next_generation(previous: &EncryptedManifest) -> EncryptedManifest {
    let mut next = previous.clone();
    next.generation += 1;
    next.logical.generation += 1;
    next
}

#[test]
fn disk_initialize_reopen_and_rotate_two_authenticated_slots() {
    metrics::verify_disk_slots_and_header_fee();
}

#[test]
fn recovery_reclaims_only_proven_encrypted_storage_orphans() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    let (mut owner, first) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let second = next_generation(&first);
    owner.publish_from(Some(&first), &second).unwrap();
    drop(owner);
    let base = directory.path().join("base");
    let orphan = base.join("BASE-00000000000000000003-0000.cvseg.enc");
    let staged = base.join(".RUN-00000000000000000003-0000.cvdelta.enc.tmp-7-8");
    let control_temp = base.join(".MANIFEST.head.tmp-0000000000000000000000000000000a");
    for path in [&orphan, &staged, &control_temp] {
        fs::write(path, b"orphan").unwrap();
    }
    let (mut reopened, authenticated) = EncryptedManifestFiles::reopen(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    assert_eq!(
        reopened
            .reclaim_orphans(&next_generation(&authenticated))
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    let unknown = base.join("unmanaged.txt");
    fs::write(&unknown, b"keep").unwrap();
    assert_eq!(
        reopened.reclaim_orphans(&authenticated).unwrap_err().code,
        "STORAGE_CORRUPT"
    );
    assert!(orphan.exists());
    assert!(staged.exists());
    assert!(control_temp.exists());
    fs::remove_file(unknown).unwrap();
    #[cfg(unix)]
    {
        let link = base.join("BASE-00000000000000000004-0000.cvseg.enc");
        std::os::unix::fs::symlink(&orphan, &link).unwrap();
        assert_eq!(
            reopened.reclaim_orphans(&authenticated).unwrap_err().code,
            "STORAGE_CORRUPT"
        );
        assert!(orphan.exists());
        fs::remove_file(link).unwrap();
    }
    assert_eq!(
        reopened
            .reclaim_with_hook(&authenticated, &|removed| {
                if removed == 1 {
                    Err(StableError::new("INJECTED", "reclaim interrupted"))
                } else {
                    Ok(())
                }
            })
            .unwrap_err()
            .code,
        "INJECTED"
    );
    assert!(reopened.recovery_status().recovery_required);
    assert_eq!(
        [&orphan, &staged, &control_temp]
            .into_iter()
            .filter(|path| path.exists())
            .count(),
        2
    );
    drop(reopened);
    let (mut reopened, authenticated) = EncryptedManifestFiles::reopen(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let report = reopened.reclaim_orphans(&authenticated).unwrap();
    assert_eq!(report.removed_files, 2);
    assert_eq!(report.removed_bytes, 12);
    for path in [&orphan, &staged, &control_temp] {
        assert!(!path.exists());
    }
    for name in ["MANIFEST.head", "MANIFEST-0.enc", "MANIFEST-1.enc"] {
        assert!(base.join(name).is_file());
    }
    assert_eq!(
        reopened.reclaim_orphans(&authenticated).unwrap_err().code,
        "RECOVERY_REQUIRED"
    );
    drop(reopened);
    let (mut reopened, authenticated) = EncryptedManifestFiles::reopen(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    assert_eq!(authenticated.generation, 2);
    let staged = reopened
        .stage_file(3, 0, crate::manifest::FileRole::Base)
        .unwrap();
    assert_eq!(
        reopened.reclaim_orphans(&authenticated).unwrap_err().code,
        "RECOVERY_REQUIRED"
    );
    drop(staged);
}

#[test]
fn publication_failure_fences_owner_and_reopen_selects_durable_head() {
    for point in [
        FaultPoint::SlotFileSynced,
        FaultPoint::SlotReplaced,
        FaultPoint::SlotDirectorySynced,
        FaultPoint::HeadFileSynced,
        FaultPoint::HeadReplaced,
        FaultPoint::HeadDirectorySynced,
    ] {
        let directory = tempfile::tempdir().unwrap();
        write_root(directory.path());
        let config = LocalStorageConfig::default();
        let (cache, codecs) = reader_context(&config);
        let governor = governor();
        let memory = memory();
        let provider = TestProvider::new();
        let (mut owner, first) = EncryptedManifestFiles::initialize(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let second = next_generation(&first);
        let failure = owner.publish_with_hook(Some(&first), &second, &|observed| {
            if observed == point {
                Err(StableError::new("INJECTED", "publication stopped"))
            } else {
                Ok(())
            }
        });
        assert_eq!(failure.unwrap_err().code, "INJECTED", "{point:?}");
        assert!(owner.recovery_status().recovery_required, "{point:?}");
        assert_eq!(
            owner
                .stage_file(3, 0, crate::manifest::FileRole::Base)
                .unwrap_err()
                .code,
            "RECOVERY_REQUIRED",
            "{point:?}"
        );
        assert_eq!(
            owner.publish_from(Some(&first), &second).unwrap_err().code,
            "RECOVERY_REQUIRED",
            "{point:?}"
        );
        let mut detached = Some(owner.detach().unwrap());
        let mut owner = EncryptedManifestFiles::rebind(
            EncryptedOwnerDependencies {
                database_dir: directory.path(),
                config: &config,
                readers: SemanticReaders {
                    cache: &cache,
                    codecs: &codecs,
                },
                governor: &governor,
                memory: &memory,
                provider: &provider,
                root: trusted_root(),
            },
            &mut detached,
        )
        .unwrap();
        assert!(detached.is_none());
        assert!(owner.recovery_status().recovery_required, "{point:?}");
        assert_eq!(
            owner.publish_from(Some(&first), &second).unwrap_err().code,
            "RECOVERY_REQUIRED",
            "{point:?}"
        );
        drop(owner);
        let (_, opened) = EncryptedManifestFiles::reopen(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let expected = if matches!(
            point,
            FaultPoint::HeadReplaced | FaultPoint::HeadDirectorySynced
        ) {
            2
        } else {
            1
        };
        assert_eq!(opened.generation, expected, "{point:?}");
    }
}

#[test]
fn corrupt_selected_slot_never_falls_back_and_wrong_root_never_reaches_kms() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    let (mut owner, first) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let second = next_generation(&first);
    owner.publish_from(Some(&first), &second).unwrap();
    drop(owner);
    let wrong_root = root::TrustedEncryptedRoot {
        database_id: [99; 16],
        ..trusted_root()
    };
    let generated_before = provider.next.load(Ordering::Relaxed);
    let decrypted_before = provider.decrypted.load(Ordering::Relaxed);
    assert!(
        EncryptedManifestFiles::reopen(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &governor,
            &memory,
            &provider,
            wrong_root,
        )
        .is_err()
    );
    assert_eq!(provider.next.load(Ordering::Relaxed), generated_before);
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), decrypted_before);
    let slot = directory.path().join("base/MANIFEST-1.enc");
    let mut raw = fs::read(&slot).unwrap();
    raw[0] ^= 1;
    fs::write(&slot, raw).unwrap();
    assert!(
        EncryptedManifestFiles::reopen(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .is_err()
    );
}

#[test]
fn unavailable_kms_rejects_before_creating_manifest_files() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    provider.fail_generate.store(true, Ordering::Relaxed);
    let error = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap_err();
    assert_eq!(error.code, "STORAGE_ENCRYPTION_RETRY");
    assert!(error.retryable);
    assert!(!directory.path().join("base/MANIFEST.head").exists());
    assert!(!directory.path().join("base/MANIFEST-0.enc").exists());
}

#[test]
fn encrypted_staging_checks_root_before_kms_and_cleans_failed_temporary_file() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    let (mut owner, first) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    assert_eq!(first.generation, 1);
    assert_eq!(
        owner
            .stage_file(4, 0, crate::manifest::FileRole::Base)
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    let wrong_root = root::TrustedEncryptedRoot {
        database_id: [99; 16],
        ..trusted_root()
    };
    let owner_fee = memory.usage().used;
    assert!(owner_fee > 0);
    let generated_before = provider.next.load(Ordering::Relaxed);
    let start = |root| {
        EncryptedStagedImmutable::begin(
            EncryptedStageContext {
                database_dir: directory.path(),
                config: &config,
                governor: &governor,
                memory: &memory,
                provider: &provider,
                root,
                physical_metrics: &owner.physical_metrics,
            },
            2,
            0,
            crate::manifest::FileRole::Base,
        )
    };
    assert!(start(wrong_root).is_err());
    assert_eq!(provider.next.load(Ordering::Relaxed), generated_before);
    let target = directory
        .path()
        .join("base/BASE-00000000000000000002-0000.cvseg.enc");
    let mut no_capacity = config.clone();
    no_capacity.storage_capacity_emergency_reserve_bytes = u64::MAX;
    assert!(
        EncryptedStagedImmutable::begin(
            EncryptedStageContext {
                database_dir: directory.path(),
                config: &no_capacity,
                governor: &governor,
                memory: &memory,
                provider: &provider,
                root: trusted_root(),
                physical_metrics: &owner.physical_metrics,
            },
            2,
            0,
            crate::manifest::FileRole::Base,
        )
        .is_err()
    );
    assert_eq!(provider.next.load(Ordering::Relaxed), generated_before);
    assert!(!target.exists());
    provider.fail_generate.store(true, Ordering::Relaxed);
    assert_eq!(
        start(trusted_root()).unwrap_err().code,
        "STORAGE_ENCRYPTION_RETRY"
    );
    assert!(!target.exists());
    provider.fail_generate.store(false, Ordering::Relaxed);
    let mut staged = start(trusted_root()).unwrap();
    staged.write_all(b"abandoned").unwrap();
    drop(staged);
    assert!(!target.exists());
    let entries = fs::read_dir(directory.path().join("base"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<Vec<_>>();
    assert!(entries.iter().all(|name| !name.contains(".tmp-")));
    assert_eq!(memory.usage().used, owner_fee);
    fs::remove_file(directory.path().join("base/MANIFEST.head")).unwrap();
    let generated_before = provider.next.load(Ordering::Relaxed);
    assert_eq!(start(trusted_root()).unwrap_err().code, "STORAGE_CORRUPT");
    assert_eq!(provider.next.load(Ordering::Relaxed), generated_before);
    drop(owner);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn invalid_root_or_nonempty_initialization_rejects_before_kms() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    fs::write(directory.path().join("FORMAT"), b"wrong-format").unwrap();
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    assert!(
        EncryptedManifestFiles::initialize(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .is_err()
    );
    assert!(!directory.path().join("base").exists());
    assert_eq!(provider.next.load(Ordering::Relaxed), 1);
    fs::write(
        directory.path().join("FORMAT"),
        b"cogniviumdb\nformat=2\nwal=4\nencryption=aes-256-gcm\n",
    )
    .unwrap();
    fs::create_dir(directory.path().join("base")).unwrap();
    fs::write(directory.path().join("base/MANIFEST-0.enc"), b"orphan").unwrap();
    assert!(
        EncryptedManifestFiles::initialize(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .is_err()
    );
    assert_eq!(provider.next.load(Ordering::Relaxed), 1);
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
}

#[test]
fn real_columnar_ciphertext_is_bound_published_and_verified_on_reopen() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    let (mut owner, first) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let staged = owner
        .stage_file(2, 0, crate::manifest::FileRole::Base)
        .unwrap();
    let name = staged.name().to_owned();
    let path = directory.path().join("base").join(&name);
    let mut encoder = SortedSegmentEncoder::with_sink(staged, ColumnarLimits::default()).unwrap();
    let resource_id = ResourceId::parse("encrypted-base-row").unwrap();
    encoder
        .push(PhysicalRow {
            resource_id: resource_id.clone(),
            commit_seq: CommitSeq(1),
            type_url: "encrypted.manifest.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: b"authenticated-value".to_vec(),
        })
        .unwrap();
    let (staged, stats) = encoder.finish_into().unwrap();
    let (_, binding) = staged.finish().unwrap();
    assert_eq!(binding.logical_bytes, stats.encoded_bytes as u64);
    let ciphertext = fs::read(&path).unwrap();
    assert_eq!(ciphertext.len() as u64, binding.physical_bytes);
    assert!(
        !ciphertext
            .windows(b"authenticated-value".len())
            .any(|part| { part == b"authenticated-value" })
    );
    let generated_before = provider.next.load(Ordering::Relaxed);
    assert_eq!(
        owner
            .stage_file(2, 0, crate::manifest::FileRole::Base)
            .unwrap_err()
            .code,
        "STORAGE_CONFLICT"
    );
    assert_eq!(provider.next.load(Ordering::Relaxed), generated_before);
    let mut second = next_generation(&first);
    second.logical.base_watermark = CommitSeq(1);
    second.logical.durable_delta_watermark = CommitSeq(1);
    second.logical.range_watermarks =
        crate::manifest::uniform_coverage(crate::manifest::CURRENT_FORMAT_VERSION, CommitSeq(1));
    second.logical.bases.push(crate::manifest::BaseBinding {
        file: crate::manifest::FileBinding {
            file_id: binding.file_id.clone(),
            name,
            role: crate::manifest::FileRole::Base,
            file_format: crate::manifest::FileFormat::ColumnarV2,
            bytes: binding.logical_bytes,
            digest: stats.digest,
            crc32: stats.crc32,
            row_count: stats.rows as u64,
            min_commit: CommitSeq(1),
            max_commit: CommitSeq(1),
            typed_projection: None,
        },
        min_resource_id: Some(resource_id.clone()),
        max_resource_id: Some(resource_id.clone()),
    });
    second.physical.push(binding);
    second.logical.bases[0].file.row_count += 1;
    assert_eq!(
        owner.publish_from(Some(&first), &second).unwrap_err().code,
        "STORAGE_CORRUPT"
    );
    second.logical.bases[0].file.row_count -= 1;
    second.logical.bases[0].min_resource_id = Some(ResourceId::parse("a-other-row").unwrap());
    assert_eq!(
        owner.publish_from(Some(&first), &second).unwrap_err().code,
        "STORAGE_CORRUPT"
    );
    second.logical.bases[0].min_resource_id = Some(resource_id.clone());
    assert!(!directory.path().join("base/MANIFEST-1.enc").exists());
    owner.publish_from(Some(&first), &second).unwrap();
    drop(owner);
    let orphan = directory
        .path()
        .join("base/RUN-00000000000000000003-0000.cvdelta.enc");
    fs::write(&orphan, b"orphan").unwrap();
    let (mut reopened, opened) = EncryptedManifestFiles::reopen_with_view(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    assert_eq!(opened.manifest.generation, 2);
    let wrong_proof = AuthenticatedHeadProof {
        generation: opened.head_proof.generation + 1,
        ..opened.head_proof
    };
    assert_eq!(
        reopened
            .backup_inventory_from_proof(&opened.manifest, wrong_proof)
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    assert_eq!(
        reopened
            .reclaim_orphans(&opened.manifest)
            .unwrap()
            .removed_files,
        1
    );
    assert!(!orphan.exists());
    assert!(path.is_file());
    let view = opened.file_view;
    assert_eq!(
        view.bases[0]
            .visible(&resource_id, CommitSeq(1))
            .unwrap()
            .unwrap()
            .payload,
        b"authenticated-value"
    );
    let decrypted_before_storage = provider.decrypted.load(Ordering::Relaxed);
    let storage = LocalStorage::open_existing_encrypted_read_only_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        &provider,
        trusted_root(),
    )
    .unwrap();
    assert_eq!(
        provider.decrypted.load(Ordering::Relaxed) - decrypted_before_storage,
        3,
        "head, selected Control and Base each unwrap one DEK"
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(1));
    assert_eq!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&resource_id)
            .unwrap()
            .unwrap(),
        b"authenticated-value"
    );
    storage.verify_active_files().unwrap();
    assert_eq!(storage.flush_delta().unwrap_err().code, "STORAGE_READ_ONLY");
    let backup = storage.backup_view().unwrap();
    assert_eq!(backup.files().len(), 3);
    assert_eq!(
        backup
            .files()
            .iter()
            .map(|path| path.file_name().unwrap().to_str().unwrap())
            .collect::<Vec<_>>(),
        vec![
            "MANIFEST.head",
            "MANIFEST-1.enc",
            path.file_name().unwrap().to_str().unwrap()
        ]
    );
    for source in backup.files() {
        let proof = backup.integrity(source).unwrap();
        let bytes = fs::read(source).unwrap();
        assert_eq!(proof.bytes, bytes.len() as u64);
        assert_eq!(proof.digest, cognivium_common::Digest::blake3(&bytes));
    }
    let expected_active_bytes = backup
        .files()
        .iter()
        .map(|source| backup.integrity(source).unwrap().bytes)
        .sum::<u64>();
    drop(backup);
    let usage = storage.maintenance_snapshot().unwrap();
    assert_eq!(usage.active_bytes, expected_active_bytes);
    assert_eq!(usage.base_bytes, stats.encoded_bytes as u64);
    assert!(usage.managed_bytes > usage.active_bytes);
    fs::write(&orphan, b"orphan").unwrap();
    let with_orphan = storage.maintenance_snapshot().unwrap();
    assert_eq!(with_orphan.active_bytes, usage.active_bytes);
    assert_eq!(with_orphan.managed_bytes, usage.managed_bytes + 6);
    fs::remove_file(&orphan).unwrap();
    let unknown = directory.path().join("base/unmanaged.txt");
    fs::write(&unknown, b"unknown").unwrap();
    assert_eq!(
        storage.maintenance_snapshot().unwrap_err().code,
        "STORAGE_CORRUPT"
    );
    fs::remove_file(unknown).unwrap();
    let head_path = directory.path().join("base/MANIFEST.head");
    let moved_head = directory
        .path()
        .join("base/.MANIFEST.head.tmp-0000000000000000000000000000000a");
    fs::rename(&head_path, &moved_head).unwrap();
    assert_eq!(
        storage.maintenance_snapshot().unwrap_err().code,
        "STORAGE_CORRUPT"
    );
    fs::rename(&moved_head, &head_path).unwrap();
    let original = fs::read(&path).unwrap();
    let mut with_suffix = original.clone();
    with_suffix.push(0);
    fs::write(&path, with_suffix).unwrap();
    assert_eq!(
        storage.maintenance_snapshot().unwrap_err().code,
        "STORAGE_CORRUPT"
    );
    fs::write(&path, original).unwrap();
    drop(storage);
    let decrypted_before = provider.decrypted.load(Ordering::Relaxed);
    let wrong_root = root::TrustedEncryptedRoot {
        database_id: [99; 16],
        ..trusted_root()
    };
    assert!(
        LocalStorage::open_existing_encrypted_read_only_with_resources(
            directory.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            &provider,
            wrong_root,
        )
        .is_err()
    );
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), decrypted_before);
    let mut raw = fs::read(&path).unwrap();
    let last = raw.len() - 1;
    raw[last] ^= 1;
    fs::write(&path, raw).unwrap();
    assert!(
        EncryptedManifestFiles::reopen(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .is_err()
    );
}

#[test]
fn authenticated_delta_run_must_match_its_logical_level_before_publication() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    let (mut owner, first) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let staged = owner
        .stage_file(2, 0, crate::manifest::FileRole::DeltaRun)
        .unwrap();
    let name = staged.name().to_owned();
    let mut encoder = SortedRunEncoder::with_sink(
        staged,
        CommitSeq(1),
        CommitSeq(1),
        0,
        config.columnar.clone(),
    )
    .unwrap();
    let resource_id = ResourceId::parse("encrypted-run-row").unwrap();
    encoder
        .push(PhysicalRow {
            resource_id: resource_id.clone(),
            commit_seq: CommitSeq(1),
            type_url: "encrypted.run.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: b"run-value".to_vec(),
        })
        .unwrap();
    let (staged, stats) = encoder.finish_into().unwrap();
    let (_, binding) = staged.finish().unwrap();
    assert_eq!(
        fs::metadata(directory.path().join("base").join(&name))
            .unwrap()
            .len(),
        binding.physical_bytes
    );
    let mut second = next_generation(&first);
    second.logical.durable_delta_watermark = CommitSeq(1);
    second.logical.runs.push(crate::manifest::RunBinding {
        file: crate::manifest::FileBinding {
            file_id: binding.file_id.clone(),
            name,
            role: crate::manifest::FileRole::DeltaRun,
            file_format: crate::manifest::FileFormat::DeltaRunV1,
            bytes: binding.logical_bytes,
            digest: stats.digest,
            crc32: stats.crc32,
            row_count: stats.rows as u64,
            min_commit: CommitSeq(1),
            max_commit: CommitSeq(1),
            typed_projection: None,
        },
        level: 1,
        coverage_start: CommitSeq(1),
        coverage_end: CommitSeq(1),
    });
    second.physical.push(binding);
    assert_eq!(
        owner.publish_from(Some(&first), &second).unwrap_err().code,
        "STORAGE_CORRUPT"
    );
    assert!(!directory.path().join("base/MANIFEST-1.enc").exists());
    second.logical.runs[0].level = 0;
    second.logical.range_watermarks =
        crate::manifest::uniform_coverage(crate::manifest::CURRENT_FORMAT_VERSION, CommitSeq(1));
    assert_eq!(
        owner.publish_from(Some(&first), &second).unwrap_err().code,
        "STORAGE_CORRUPT"
    );
    assert!(!directory.path().join("base/MANIFEST-1.enc").exists());
    second.logical.range_watermarks =
        crate::manifest::uniform_coverage(crate::manifest::CURRENT_FORMAT_VERSION, CommitSeq(0));
    owner.publish_from(Some(&first), &second).unwrap();
    let original_reader = owner.current_view.as_ref().unwrap().runs[0].clone();
    let decrypted_before = provider.decrypted.load(Ordering::Relaxed);
    let third = next_generation(&second);
    owner.publish_from(Some(&second), &third).unwrap();
    assert!(Arc::ptr_eq(
        &original_reader,
        &owner.current_view.as_ref().unwrap().runs[0]
    ));
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), decrypted_before);
    drop(owner);
    let (_, reopened) = EncryptedManifestFiles::reopen_with_view(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    assert_eq!(reopened.manifest.logical.runs.len(), 1);
    let view = reopened.file_view;
    assert_eq!(
        view.runs[0]
            .visible(&resource_id, CommitSeq(1))
            .unwrap()
            .unwrap()
            .payload,
        b"run-value"
    );
    let storage = LocalStorage::open_existing_encrypted_read_only_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        &provider,
        trusted_root(),
    )
    .unwrap();
    assert_eq!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&resource_id)
            .unwrap()
            .unwrap(),
        b"run-value"
    );
}

#[test]
fn encrypted_delta_freeze_publishes_authenticated_run_and_reopens_snapshot() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    let (mut owner, first) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let row = |name: &str, commit_seq, payload: &[u8]| PhysicalRow {
        resource_id: ResourceId::parse(name).unwrap(),
        commit_seq: CommitSeq(commit_seq),
        type_url: "encrypted.freeze.test".into(),
        schema_version: 1,
        operation: RowOperation::Put,
        payload: payload.to_vec(),
    };
    let generated_before = provider.next.load(Ordering::Relaxed);
    assert_eq!(
        owner
            .freeze_delta(
                &next_generation(&first),
                CommitSeq(1),
                CommitSeq(2),
                std::iter::empty(),
            )
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    assert_eq!(provider.next.load(Ordering::Relaxed), generated_before);
    assert_eq!(
        owner
            .freeze_delta(
                &first,
                CommitSeq(1),
                CommitSeq(2),
                [row("freeze-a", 3, b"outside")],
            )
            .unwrap_err()
            .code,
        "INVALID_DELTA_RUN"
    );
    assert!(!directory.path().join("base/MANIFEST-1.enc").exists());
    let prepared = owner
        .prepare_delta_freeze(
            &first,
            CommitSeq(1),
            CommitSeq(2),
            [
                row("freeze-a", 1, b"first-encrypted-delta-payload-marker"),
                row("freeze-b", 2, b"second"),
            ],
        )
        .unwrap();
    assert_eq!(prepared.manifest.generation, 2);
    assert!(!directory.path().join("base/MANIFEST-1.enc").exists());
    owner.current_head_for(&first).unwrap();
    assert_eq!(owner.current_view.as_ref().unwrap().runs.len(), 0);
    let file_view = owner.publish_prepared_delta(&first, &prepared).unwrap();
    let frozen = prepared.into_publication(file_view);
    assert_eq!(frozen.manifest.generation, 2);
    assert_eq!(frozen.rows, 2);
    assert!(frozen.encoded_bytes > 0);
    assert_eq!(frozen.file_view.runs.len(), 1);
    let ciphertext = fs::read(
        directory
            .path()
            .join("base")
            .join(&frozen.manifest.logical.runs[0].file.name),
    )
    .unwrap();
    assert!(
        !ciphertext
            .windows(b"first-encrypted-delta-payload-marker".len())
            .any(|part| part == b"first-encrypted-delta-payload-marker")
    );
    assert_eq!(
        frozen.file_view.runs[0]
            .visible(&ResourceId::parse("freeze-b").unwrap(), CommitSeq(2))
            .unwrap()
            .unwrap()
            .payload,
        b"second"
    );
    let decrypted_before_rebind = provider.decrypted.load(Ordering::Relaxed);
    let mut detached = Some(owner.detach().unwrap());
    let mut owner = EncryptedManifestFiles::rebind(
        EncryptedOwnerDependencies {
            database_dir: directory.path(),
            config: &config,
            readers: SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            governor: &governor,
            memory: &memory,
            provider: &provider,
            root: trusted_root(),
        },
        &mut detached,
    )
    .unwrap();
    assert!(detached.is_none());
    assert_eq!(
        provider.decrypted.load(Ordering::Relaxed),
        decrypted_before_rebind
    );
    let empty = owner
        .freeze_delta(
            &frozen.manifest,
            CommitSeq(3),
            CommitSeq(3),
            std::iter::empty(),
        )
        .unwrap();
    assert_eq!(empty.rows, 0);
    assert_eq!(empty.manifest.generation, 3);
    assert!(Arc::ptr_eq(
        &frozen.file_view.runs[0],
        &empty.file_view.runs[0]
    ));
    drop(owner);
    let (_, reopened) = EncryptedManifestFiles::reopen(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    assert_eq!(reopened.generation, 3);
    assert_eq!(reopened.logical.durable_delta_watermark, CommitSeq(3));
    let storage = LocalStorage::open_existing_encrypted_read_only_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        &provider,
        trusted_root(),
    )
    .unwrap();
    assert_eq!(storage.head().unwrap(), CommitSeq(3));
    assert_eq!(
        storage
            .snapshot(CommitSeq(3))
            .unwrap()
            .get(&ResourceId::parse("freeze-a").unwrap())
            .unwrap()
            .unwrap(),
        b"first-encrypted-delta-payload-marker"
    );
}

#[test]
fn encrypted_freeze_directory_admission_rejects_before_kms_and_allows_retry() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let mut config = LocalStorageConfig::default();
    config.columnar.max_payload_bytes = 500_000;
    config.columnar.max_total_payload_bytes = 1_500_000;
    config.columnar.max_segment_bytes = 2_000_000;
    config.columnar.max_cached_row_group_bytes = 1_000_000;
    config.columnar.max_row_group_bytes = 1_000_000;
    config.base_segment_target_bytes = 1_000_000;
    config.max_base_segment_bytes = 2_000_000;
    config.max_manifest_bytes = 50_000;
    config.max_storage_directory_bytes = 2_650_000;
    config.max_purge_bytes = 2_000_000;
    config.validate().unwrap();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    let (mut owner, first) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let orphan = directory
        .path()
        .join("base")
        .join(format!("{}.enc", publisher::base_name(99, 0)));
    fs::File::create(&orphan).unwrap().set_len(700_000).unwrap();
    let next_key = provider.next.load(Ordering::Relaxed);
    assert_eq!(
        owner
            .freeze_delta(&first, CommitSeq(1), CommitSeq(1), std::iter::empty())
            .unwrap_err()
            .code,
        "STORAGE_BACKPRESSURE"
    );
    assert_eq!(provider.next.load(Ordering::Relaxed), next_key);
    owner.current_head_for(&first).unwrap();
    assert!(
        !directory
            .path()
            .join("base")
            .join(format!("{}.enc", publisher::run_name(2, 0)))
            .exists()
    );
    fs::remove_file(orphan).unwrap();
    let unknown = directory.path().join("base/unexpected");
    fs::write(&unknown, b"unknown").unwrap();
    assert_eq!(
        owner
            .freeze_delta(&first, CommitSeq(1), CommitSeq(1), std::iter::empty())
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    assert_eq!(provider.next.load(Ordering::Relaxed), next_key);
    fs::remove_file(unknown).unwrap();
    let published = owner
        .freeze_delta(&first, CommitSeq(1), CommitSeq(1), std::iter::empty())
        .unwrap();
    assert_eq!(published.manifest.generation, 2);
}

#[test]
fn detached_owner_rejects_changed_key_policy_before_kms() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    let (owner, _) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let generated = provider.next.load(Ordering::Relaxed);
    let decrypted = provider.decrypted.load(Ordering::Relaxed);
    let mut wrong_root = trusted_root();
    wrong_root.active_key_id = "different-storage-key";
    let mut detached = Some(owner.detach().unwrap());
    assert_eq!(
        EncryptedManifestFiles::rebind(
            EncryptedOwnerDependencies {
                database_dir: directory.path(),
                config: &config,
                readers: SemanticReaders {
                    cache: &cache,
                    codecs: &codecs,
                },
                governor: &governor,
                memory: &memory,
                provider: &provider,
                root: wrong_root,
            },
            &mut detached,
        )
        .unwrap_err()
        .code,
        "STORAGE_CORRUPT"
    );
    assert!(detached.is_some());
    assert_eq!(provider.next.load(Ordering::Relaxed), generated);
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), decrypted);
    fs::write(directory.path().join("FORMAT"), b"wrong").unwrap();
    assert_eq!(
        EncryptedManifestFiles::rebind(
            EncryptedOwnerDependencies {
                database_dir: directory.path(),
                config: &config,
                readers: SemanticReaders {
                    cache: &cache,
                    codecs: &codecs,
                },
                governor: &governor,
                memory: &memory,
                provider: &provider,
                root: trusted_root(),
            },
            &mut detached,
        )
        .unwrap_err()
        .code,
        "INCOMPATIBLE_FORMAT"
    );
    assert!(detached.is_some());
    write_root(directory.path());
    let rebound = EncryptedManifestFiles::rebind(
        EncryptedOwnerDependencies {
            database_dir: directory.path(),
            config: &config,
            readers: SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            governor: &governor,
            memory: &memory,
            provider: &provider,
            root: trusted_root(),
        },
        &mut detached,
    )
    .unwrap();
    assert!(detached.is_none());
    assert!(!rebound.recovery_status().recovery_required);
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), decrypted);
}

#[test]
fn encrypted_writable_storage_initializes_empty_and_waits_for_wal_handoff() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let provider = Arc::new(TestProvider::new());
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(storage.head().unwrap(), CommitSeq(0));
    assert!(!storage.is_write_healthy());
    assert_eq!(
        storage.backup_files().unwrap_err().code,
        "STORAGE_RECOVERY_PENDING"
    );
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    assert!(storage.is_write_healthy());
    assert!(!storage.backup_files().unwrap().is_empty());
    drop(storage);

    let read_only = LocalStorage::open_existing_encrypted_read_only_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(read_only.head().unwrap(), CommitSeq(0));
}

#[test]
fn encrypted_writable_storage_initialize_rejects_wrong_root_and_nonempty_base_before_kms() {
    let config = LocalStorageConfig::default();
    let directory = tempfile::tempdir().unwrap();
    fs::write(directory.path().join("FORMAT"), b"wrong-format").unwrap();
    let provider = Arc::new(TestProvider::new());
    assert!(
        LocalStorage::initialize_empty_encrypted_writable_with_resources(
            directory.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
            trusted_root(),
        )
        .is_err()
    );
    assert_eq!(provider.next.load(Ordering::Relaxed), 1);
    assert!(!directory.path().join("base").exists());

    write_root(directory.path());
    fs::create_dir(directory.path().join("base")).unwrap();
    fs::write(
        directory.path().join("base").join("unexpected"),
        b"occupied",
    )
    .unwrap();
    assert!(
        LocalStorage::initialize_empty_encrypted_writable_with_resources(
            directory.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
            trusted_root(),
        )
        .is_err()
    );
    assert_eq!(provider.next.load(Ordering::Relaxed), 1);
}

#[test]
fn encrypted_writable_storage_freezes_updates_backup_and_reopens_read_only() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig {
        freeze_rows: 2,
        ..LocalStorageConfig::default()
    };
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = Arc::new(TestProvider::new());
    let (owner, _) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    drop(owner);
    let orphan = directory
        .path()
        .join("base")
        .join(format!("{}.enc", publisher::base_name(99, 0)));
    fs::write(&orphan, b"abandoned-output").unwrap();
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    assert!(!orphan.exists());
    assert!(!storage.is_write_healthy());
    assert_eq!(
        storage.backup_files().unwrap_err().code,
        "STORAGE_RECOVERY_PENDING"
    );
    assert_eq!(
        storage
            .maintenance_snapshot()
            .unwrap()
            .orphan_reconciled_total,
        1
    );
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse("runtime-write").unwrap(),
            type_url: "encrypted.runtime.test".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: b"runtime-ciphertext-payload-marker".to_vec(),
        }],
    };
    assert_eq!(
        storage.prepare(&batch).unwrap_err().code,
        "STORAGE_RECOVERY_PENDING"
    );
    assert_eq!(
        storage.flush_delta().unwrap_err().code,
        "STORAGE_RECOVERY_PENDING"
    );
    assert_eq!(
        storage
            .finish_encrypted_writable_replay_verified(CommitSeq(1))
            .unwrap_err()
            .code,
        "COMMIT_SEQUENCE_GAP"
    );
    assert_eq!(
        storage
            .replay_encrypted_writable_verified(
                &batch,
                CommitReceipt {
                    commit_seq: CommitSeq(1),
                    durable_lsn: 2,
                },
            )
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    assert_eq!(
        storage
            .replay_encrypted_writable_verified(
                &batch,
                CommitReceipt {
                    commit_seq: CommitSeq(2),
                    durable_lsn: 2,
                },
            )
            .unwrap_err()
            .code,
        "COMMIT_SEQUENCE_GAP"
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(0));
    let prepared_replay = storage.prepare_replay_candidate(&batch).unwrap();
    assert_eq!(
        storage
            .finish_encrypted_writable_replay_verified(CommitSeq(0))
            .unwrap_err()
            .code,
        "STORAGE_WRITE_PENDING"
    );
    drop(prepared_replay);
    storage
        .replay_encrypted_writable_verified(
            &batch,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    assert!(!storage.is_write_healthy());
    assert_eq!(
        storage
            .finish_encrypted_writable_replay_verified(CommitSeq(0))
            .unwrap_err()
            .code,
        "COMMIT_SEQUENCE_GAP"
    );
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();
    assert!(storage.is_write_healthy());
    assert_eq!(storage.backup_files().unwrap().len(), 2);
    assert_eq!(
        storage
            .finish_encrypted_writable_replay_verified(CommitSeq(1))
            .unwrap_err()
            .code,
        "STORAGE_REPLAY_MODE"
    );
    assert_eq!(
        storage
            .replay_encrypted_writable_verified(
                &batch,
                CommitReceipt {
                    commit_seq: CommitSeq(2),
                    durable_lsn: 2,
                },
            )
            .unwrap_err()
            .code,
        "STORAGE_REPLAY_MODE"
    );
    assert_eq!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&batch.mutations[0].resource_id)
            .unwrap()
            .unwrap(),
        b"runtime-ciphertext-payload-marker"
    );
    let generated_before_failure = provider.next.load(Ordering::Relaxed);
    fs::write(directory.path().join("FORMAT"), b"wrong").unwrap();
    assert_eq!(
        storage.flush_delta().unwrap_err().code,
        "INCOMPATIBLE_FORMAT"
    );
    assert_eq!(
        provider.next.load(Ordering::Relaxed),
        generated_before_failure
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(1));
    assert_eq!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&batch.mutations[0].resource_id)
            .unwrap()
            .unwrap(),
        b"runtime-ciphertext-payload-marker"
    );
    write_root(directory.path());
    assert!(storage.flush_delta().unwrap());
    assert_eq!(storage.head().unwrap(), CommitSeq(1));
    let backup = storage.backup_view().unwrap();
    assert_eq!(backup.files().len(), 3);
    assert!(backup.files().iter().any(|path| {
        path.file_name()
            .unwrap()
            .to_string_lossy()
            .ends_with(".cvdelta.enc")
    }));
    drop(backup);
    let maintenance = storage.maintenance_snapshot().unwrap();
    assert!(maintenance.active_bytes > 0);
    assert_eq!(storage.compact_delta().unwrap(), 0);
    assert_eq!(
        storage.checkpoint(CommitSeq(1)).unwrap_err().code,
        "STORAGE_ENCRYPTED_PROFILE_INCOMPLETE"
    );
    let io_before_reclaim = format!("{:?}", storage.device_io.snapshot().unwrap());
    assert_eq!(
        storage.reclaim_storage().unwrap(),
        crate::StorageReclaimReport::default()
    );
    assert_eq!(
        format!("{:?}", storage.device_io.snapshot().unwrap()),
        io_before_reclaim
    );
    assert!(storage.is_write_healthy());
    assert_eq!(storage.head().unwrap(), CommitSeq(1));
    assert_eq!(
        storage
            .checkpoint_range(
                &CheckpointRange {
                    start: None,
                    end: None,
                },
                CommitSeq(1),
            )
            .unwrap_err()
            .code,
        "STORAGE_ENCRYPTED_PROFILE_INCOMPLETE"
    );
    plaintext_history::assert_rejected(&storage);
    for sequence in 2..=3 {
        let next = MutationBatch {
            mutations: vec![Mutation {
                resource_id: ResourceId::parse(format!("runtime-write-{sequence}")).unwrap(),
                type_url: "encrypted.runtime.test".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: vec![sequence as u8; 8],
            }],
        };
        let prepared = storage.prepare(&next).unwrap();
        storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(sequence),
                    durable_lsn: sequence,
                },
            )
            .unwrap();
    }
    assert_eq!(
        storage
            .maintenance_snapshot()
            .unwrap()
            .durable_delta_watermark,
        CommitSeq(3)
    );
    assert_eq!(storage.backup_view().unwrap().files().len(), 4);
    assert!(!directory.path().join("base/MANIFEST.json").exists());
    drop(storage);
    let reopened = LocalStorage::open_existing_encrypted_read_only_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(reopened.head().unwrap(), CommitSeq(3));
    assert_eq!(
        reopened
            .snapshot(CommitSeq(3))
            .unwrap()
            .get(&batch.mutations[0].resource_id)
            .unwrap()
            .unwrap(),
        b"runtime-ciphertext-payload-marker"
    );
    assert_eq!(
        reopened
            .snapshot(CommitSeq(3))
            .unwrap()
            .get(&ResourceId::parse("runtime-write-3").unwrap())
            .unwrap()
            .unwrap(),
        [3; 8]
    );
}

#[test]
fn encrypted_writable_freeze_failures_fence_runtime_and_reopen_selected_head() {
    for (fault, expected_durable, phase) in [
        (
            StorageFaultPoint::EncryptedRunPrepared,
            CommitSeq(0),
            PublicationPhase::DataWrite,
        ),
        (
            StorageFaultPoint::BeforeInstall,
            CommitSeq(1),
            PublicationPhase::PointerReplace,
        ),
        (
            StorageFaultPoint::Installed,
            CommitSeq(1),
            PublicationPhase::MemoryInstall,
        ),
    ] {
        let directory = tempfile::tempdir().unwrap();
        write_root(directory.path());
        let config = LocalStorageConfig::default();
        let (cache, codecs) = reader_context(&config);
        let governor = governor();
        let memory = memory();
        let provider = Arc::new(TestProvider::new());
        let (owner, _) = EncryptedManifestFiles::initialize(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &governor,
            &memory,
            provider.as_ref(),
            trusted_root(),
        )
        .unwrap();
        drop(owner);
        let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
            directory.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
            trusted_root(),
        )
        .unwrap();
        storage
            .finish_encrypted_writable_replay_verified(CommitSeq(0))
            .unwrap();
        let batch = MutationBatch {
            mutations: vec![Mutation {
                resource_id: ResourceId::parse("fenced-runtime-write").unwrap(),
                type_url: "encrypted.runtime.test".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: b"fenced-value".to_vec(),
            }],
        };
        let prepared = storage.prepare(&batch).unwrap();
        storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(1),
                    durable_lsn: 1,
                },
            )
            .unwrap();
        storage
            .fault_controller()
            .arm(fault, 1, FaultAction::Error)
            .unwrap();
        assert_eq!(storage.flush_delta().unwrap_err().code, "INJECTED_IO_ERROR");
        let status = storage.publication_status();
        assert!(status.recovery_required, "{fault:?}");
        assert_eq!(status.first_failed_phase, Some(phase), "{fault:?}");
        assert_eq!(
            storage.flush_delta().unwrap_err().code,
            "STORAGE_RECOVERY_REQUIRED"
        );
        assert_eq!(
            storage
                .snapshot(CommitSeq(1))
                .unwrap()
                .get(&batch.mutations[0].resource_id)
                .unwrap()
                .unwrap(),
            b"fenced-value"
        );
        drop(storage);
        let reopened = LocalStorage::open_existing_encrypted_read_only_with_resources(
            directory.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.as_ref(),
            trusted_root(),
        )
        .unwrap();
        assert_eq!(reopened.head().unwrap(), expected_durable, "{fault:?}");
        drop(reopened);
        let candidate = directory
            .path()
            .join("base")
            .join(format!("{}.enc", publisher::run_name(2, 0)));
        let recovered = LocalStorage::open_existing_encrypted_writable_with_resources(
            directory.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
            trusted_root(),
        )
        .unwrap();
        assert_eq!(
            candidate.exists(),
            expected_durable == CommitSeq(1),
            "{fault:?}"
        );
        assert_eq!(
            recovered
                .maintenance_snapshot()
                .unwrap()
                .orphan_reconciled_total,
            u64::from(expected_durable == CommitSeq(0)),
            "{fault:?}"
        );
    }
}

#[test]
fn storage_v7_reencrypts_base_and_reopens_without_historical_key() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = RotationProvider::new();
    let (mut owner, empty) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let resource_id = ResourceId::parse("reencrypted-base").unwrap();
    let old = publish_single_encrypted_base(
        &mut owner,
        &empty,
        &resource_id,
        b"reencrypted-base-payload-marker",
    );
    let old_logical = old.logical.bases[0].file.clone();
    let old_physical = old.physical[0].clone();
    let old_path = directory.path().join("base").join(&old_logical.name);
    drop(owner);
    let occupied_base = directory
        .path()
        .join("base")
        .join(format!("{}.enc", publisher::base_name(2, 9_999)));
    let occupied_run = directory
        .path()
        .join("base")
        .join(format!("{}.enc", publisher::run_name(2, 9_998)));
    fs::write(&occupied_base, b"occupied-reencryption-identity").unwrap();
    fs::write(&occupied_run, b"occupied-reencryption-identity").unwrap();

    let (mut owner, opened) = EncryptedManifestFiles::reopen(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        rotating_root(),
    )
    .unwrap();
    let prepared = owner.prepare_next_reencryption(&opened).unwrap();
    let ReencryptionPreparation::Publish {
        manifest: candidate,
        file_reencrypted,
        remaining_historical_files,
        ..
    } = &prepared
    else {
        panic!("historical Base must produce a reencryption publication");
    };
    assert!(*file_reencrypted);
    assert_eq!(*remaining_historical_files, 0);
    assert_eq!(candidate.generation, opened.generation + 1);
    assert_eq!(candidate.logical.bases[0].file.digest, old_logical.digest);
    assert_eq!(candidate.logical.bases[0].file.bytes, old_logical.bytes);
    assert_eq!(
        candidate.logical.bases[0].file.row_count,
        old_logical.row_count
    );
    assert_ne!(candidate.logical.bases[0].file.file_id, old_logical.file_id);
    assert_eq!(
        candidate.logical.bases[0].file.file_id,
        publisher::file_id(2, 9_997)
    );
    assert_ne!(candidate.logical.bases[0].file.name, old_logical.name);
    assert_eq!(candidate.physical[0].key_id, ROTATED_KEY_ID);
    assert_eq!(candidate.physical[0].generation, old_physical.generation);
    assert_ne!(candidate.physical[0].object_id, old_physical.object_id);
    assert_ne!(
        candidate.physical[0].physical_digest,
        old_physical.physical_digest
    );
    let new_path = directory
        .path()
        .join("base")
        .join(&candidate.logical.bases[0].file.name);
    assert!(old_path.is_file());
    assert!(new_path.is_file());
    let published = owner
        .publish_prepared_reencryption(&opened, prepared)
        .unwrap();
    assert_eq!(
        published.file_view.bases[0]
            .visible(&resource_id, CommitSeq(1))
            .unwrap()
            .unwrap()
            .payload,
        b"reencrypted-base-payload-marker"
    );
    assert!(matches!(
        owner
            .prepare_next_reencryption(&published.manifest)
            .unwrap(),
        ReencryptionPreparation::Complete { .. }
    ));
    drop(owner);

    provider.deny_old.store(true, Ordering::Relaxed);
    let (mut owner, reopened) = EncryptedManifestFiles::reopen_with_view(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        retired_root(),
    )
    .unwrap();
    assert_eq!(reopened.manifest.generation, published.manifest.generation);
    assert_eq!(
        reopened.file_view.bases[0]
            .visible(&resource_id, CommitSeq(1))
            .unwrap()
            .unwrap()
            .payload,
        b"reencrypted-base-payload-marker"
    );
    assert_eq!(
        owner
            .reclaim_orphans(&reopened.manifest)
            .unwrap()
            .removed_files,
        3
    );
    assert!(!old_path.exists());
    assert!(!occupied_base.exists());
    assert!(!occupied_run.exists());
    assert!(new_path.is_file());
    drop(owner);
    drop(reopened);
    drop(published);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn storage_reencryption_key_failures_never_publish_or_leave_a_candidate() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = RotationProvider::new();
    let (mut owner, empty) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let resource_id = ResourceId::parse("reencryption-key-failure").unwrap();
    let old = publish_single_encrypted_base(
        &mut owner,
        &empty,
        &resource_id,
        b"reencryption-key-failure-payload",
    );
    drop(owner);
    let (mut owner, opened) = EncryptedManifestFiles::reopen(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        rotating_root(),
    )
    .unwrap();
    assert_eq!(opened.generation, old.generation);
    let target = directory
        .path()
        .join("base")
        .join(format!("{}.enc", publisher::base_name(2, 9_999)));
    let generated_before = provider.new_generated.load(Ordering::Relaxed);
    provider.deny_old.store(true, Ordering::Relaxed);
    assert_eq!(
        owner.prepare_next_reencryption(&opened).unwrap_err().code,
        "STORAGE_KEY_DENIED"
    );
    assert_eq!(
        provider.new_generated.load(Ordering::Relaxed),
        generated_before,
        "target DEK must not be requested before source authentication"
    );
    assert!(!target.exists());
    owner.current_head_for(&opened).unwrap();

    provider.deny_old.store(false, Ordering::Relaxed);
    provider.fail_new.store(true, Ordering::Relaxed);
    assert_eq!(
        owner.prepare_next_reencryption(&opened).unwrap_err().code,
        "STORAGE_ENCRYPTION_RETRY"
    );
    assert_eq!(
        provider.new_generated.load(Ordering::Relaxed),
        generated_before + 1
    );
    assert!(!target.exists());
    owner.current_head_for(&opened).unwrap();

    provider.fail_new.store(false, Ordering::Relaxed);
    let prepared = owner.prepare_next_reencryption(&opened).unwrap();
    assert!(target.is_file());
    let published = owner
        .publish_prepared_reencryption(&opened, prepared)
        .unwrap();
    assert_eq!(published.manifest.generation, opened.generation + 1);
}

#[test]
fn public_storage_reencryption_is_bounded_and_reports_retirement_readiness() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let provider = Arc::new(RotationProvider::new());
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    let resource_id = ResourceId::parse("reencrypted-run").unwrap();
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: resource_id.clone(),
            type_url: "encrypted.reencryption.test".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: b"reencrypted-run-payload-marker".to_vec(),
        }],
    };
    let prepared = storage.prepare(&batch).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    assert!(storage.flush_delta().unwrap());
    drop(storage);

    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        rotating_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();
    let writable_dependencies = storage.encrypted_key_dependency_snapshot().unwrap();
    assert!(writable_dependencies.historical_files >= 1);
    assert!(writable_dependencies.control_uses_historical_key);
    let read_only = LocalStorage::open_existing_encrypted_read_only_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        rotating_root(),
    )
    .unwrap();
    assert_eq!(
        read_only.encrypted_key_dependency_snapshot().unwrap(),
        writable_dependencies
    );
    drop(read_only);
    let backup = storage.backup_view().unwrap();
    let before = backup.files()[2].clone();
    let (started_sender, started_receiver) = std::sync::mpsc::channel();
    let progress = std::thread::scope(|scope| {
        let handle = scope.spawn(|| {
            started_sender.send(()).unwrap();
            storage.reencrypt_next_storage_file()
        });
        started_receiver.recv().unwrap();
        for _ in 0..32 {
            std::thread::yield_now();
        }
        assert!(
            !handle.is_finished(),
            "backup lease must serialize maintenance"
        );
        drop(backup);
        handle.join().unwrap().unwrap()
    });
    assert!(progress.manifest_advanced);
    assert!(progress.file_reencrypted);
    assert_eq!(progress.remaining_historical_files, 0);
    assert!(progress.retirement_ready);
    let after = storage.backup_view().unwrap().files()[2].clone();
    assert_ne!(after, before);
    assert!(before.is_file());
    assert!(after.is_file());
    let complete = storage.reencrypt_next_storage_file().unwrap();
    assert_eq!(complete.generation, progress.generation);
    assert!(!complete.manifest_advanced);
    assert!(!complete.file_reencrypted);
    assert!(complete.retirement_ready);
    assert_eq!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&resource_id)
            .unwrap()
            .unwrap(),
        b"reencrypted-run-payload-marker"
    );
    drop(storage);

    provider.deny_old.store(true, Ordering::Relaxed);
    let reopened = LocalStorage::open_existing_encrypted_writable_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        retired_root(),
    )
    .unwrap();
    reopened
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();
    assert_eq!(
        reopened
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&resource_id)
            .unwrap()
            .unwrap(),
        b"reencrypted-run-payload-marker"
    );
    assert!(!before.exists());
    assert!(after.is_file());
}

#[test]
fn storage_reencryption_rotates_control_without_rewriting_files() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let provider = Arc::new(RotationProvider::new());
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    drop(storage);
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        rotating_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    let progress = storage.reencrypt_next_storage_file().unwrap();
    assert!(progress.manifest_advanced);
    assert!(!progress.file_reencrypted);
    assert_eq!(progress.remaining_historical_files, 0);
    assert!(progress.retirement_ready);
    drop(storage);
    provider.deny_old.store(true, Ordering::Relaxed);
    LocalStorage::open_existing_encrypted_read_only_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        retired_root(),
    )
    .unwrap();

    let plaintext = tempfile::tempdir().unwrap();
    let plaintext = LocalStorage::open(plaintext.path()).unwrap();
    assert_eq!(
        plaintext.reencrypt_next_storage_file().unwrap_err().code,
        "STORAGE_ENCRYPTION_REQUIRED"
    );
}

#[test]
fn storage_reencryption_publication_faults_reopen_one_complete_generation() {
    for point in PROCESS_FAULT_POINTS {
        let directory = tempfile::tempdir().unwrap();
        write_root(directory.path());
        let config = LocalStorageConfig::default();
        let (cache, codecs) = reader_context(&config);
        let governor = governor();
        let memory = memory();
        let provider = RotationProvider::new();
        let (mut owner, empty) = EncryptedManifestFiles::initialize(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let resource_id = ResourceId::parse("reencryption-fault-base").unwrap();
        let old = publish_single_encrypted_base(
            &mut owner,
            &empty,
            &resource_id,
            b"reencryption-fault-payload",
        );
        let old_path = directory
            .path()
            .join("base")
            .join(&old.logical.bases[0].file.name);
        drop(owner);
        let (mut owner, old) = EncryptedManifestFiles::reopen(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &governor,
            &memory,
            &provider,
            rotating_root(),
        )
        .unwrap();
        let prepared = owner.prepare_next_reencryption(&old).unwrap();
        let ReencryptionPreparation::Publish { manifest, .. } = &prepared else {
            panic!("fault matrix requires a prepared reencryption");
        };
        let new_path = directory
            .path()
            .join("base")
            .join(&manifest.logical.bases[0].file.name);
        let expected_new = matches!(
            point,
            FaultPoint::HeadReplaced | FaultPoint::HeadDirectorySynced
        );
        let error = owner
            .publish_prepared_reencryption_with_hook(&old, prepared, &|observed| {
                if observed == point {
                    Err(StableError::new(
                        "INJECTED",
                        "reencryption publication fault",
                    ))
                } else {
                    Ok(())
                }
            })
            .unwrap_err();
        assert_eq!(error.code, "INJECTED", "{point:?}");
        assert!(owner.recovery_status().recovery_required, "{point:?}");
        drop(owner);
        let (mut reopened_owner, reopened) = EncryptedManifestFiles::reopen_with_view(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &governor,
            &memory,
            &provider,
            rotating_root(),
        )
        .unwrap();
        assert_eq!(
            reopened.manifest.generation,
            old.generation + u64::from(expected_new)
        );
        assert_eq!(
            reopened.file_view.bases[0]
                .visible(&resource_id, CommitSeq(1))
                .unwrap()
                .unwrap()
                .payload,
            b"reencryption-fault-payload",
            "{point:?}"
        );
        let report = reopened_owner.reclaim_orphans(&reopened.manifest).unwrap();
        assert!(report.removed_files >= 1, "{point:?}");
        assert_eq!(old_path.exists(), !expected_new, "{point:?}");
        assert_eq!(new_path.exists(), expected_new, "{point:?}");
        assert!(
            fs::read_dir(directory.path().join("base"))
                .unwrap()
                .all(|entry| !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .contains(".tmp-")),
            "{point:?}"
        );
    }
}

#[test]
fn public_storage_reencryption_failures_fence_until_authenticated_reopen() {
    for (fault, expected_generation, phase) in [
        (
            StorageFaultPoint::EncryptedReencryptionPrepared,
            2,
            PublicationPhase::DataWrite,
        ),
        (
            StorageFaultPoint::BeforeInstall,
            3,
            PublicationPhase::PointerReplace,
        ),
        (
            StorageFaultPoint::Installed,
            3,
            PublicationPhase::MemoryInstall,
        ),
    ] {
        let directory = tempfile::tempdir().unwrap();
        write_root(directory.path());
        let config = LocalStorageConfig::default();
        let provider = Arc::new(RotationProvider::new());
        let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
            directory.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
            trusted_root(),
        )
        .unwrap();
        storage
            .finish_encrypted_writable_replay_verified(CommitSeq(0))
            .unwrap();
        let resource_id = ResourceId::parse("public-reencryption-fault").unwrap();
        let batch = MutationBatch {
            mutations: vec![Mutation {
                resource_id: resource_id.clone(),
                type_url: "encrypted.reencryption.test".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: b"public-reencryption-fault-payload".to_vec(),
            }],
        };
        let prepared = storage.prepare(&batch).unwrap();
        storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(1),
                    durable_lsn: 1,
                },
            )
            .unwrap();
        assert!(storage.flush_delta().unwrap());
        drop(storage);

        let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
            directory.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
            rotating_root(),
        )
        .unwrap();
        storage
            .finish_encrypted_writable_replay_verified(CommitSeq(1))
            .unwrap();
        storage
            .fault_controller()
            .arm(fault, 1, FaultAction::Error)
            .unwrap();
        assert_eq!(
            storage.reencrypt_next_storage_file().unwrap_err().code,
            "INJECTED_IO_ERROR",
            "{fault:?}"
        );
        assert_eq!(
            storage.publication_status().first_failed_phase,
            Some(phase),
            "{fault:?}"
        );
        assert_eq!(
            storage.reencrypt_next_storage_file().unwrap_err().code,
            "STORAGE_RECOVERY_REQUIRED",
            "{fault:?}"
        );
        assert_eq!(
            storage
                .snapshot(CommitSeq(1))
                .unwrap()
                .get(&resource_id)
                .unwrap()
                .unwrap(),
            b"public-reencryption-fault-payload",
            "{fault:?}"
        );
        drop(storage);
        let (cache, codecs) = reader_context(&config);
        let reopen_governor = governor();
        let reopen_memory = memory();
        let (owner, authenticated) = EncryptedManifestFiles::reopen(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &reopen_governor,
            &reopen_memory,
            provider.as_ref(),
            rotating_root(),
        )
        .unwrap();
        assert_eq!(authenticated.generation, expected_generation, "{fault:?}");
        drop(owner);
        let reopened = LocalStorage::open_existing_encrypted_read_only_with_resources(
            directory.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.as_ref(),
            rotating_root(),
        )
        .unwrap();
        assert_eq!(
            reopened
                .snapshot(CommitSeq(1))
                .unwrap()
                .get(&resource_id)
                .unwrap()
                .unwrap(),
            b"public-reencryption-fault-payload",
            "{fault:?}"
        );
        assert_eq!(
            reopened
                .backup_view()
                .unwrap()
                .files()
                .iter()
                .filter(|path| {
                    path.file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with("RUN-")
                })
                .count(),
            1,
            "generation {expected_generation}, {fault:?}"
        );
    }
}

#[cfg(unix)]
#[test]
#[ignore = "invoked only by the SIGKILL publication parent test"]
fn sigkill_publication_child() {
    let Some(directory) = std::env::var_os("COGNIVIUM_STORAGE_SIGKILL_ROOT") else {
        return;
    };
    let index: usize = std::env::var("COGNIVIUM_STORAGE_SIGKILL_POINT")
        .unwrap()
        .parse()
        .unwrap();
    let point = PROCESS_FAULT_POINTS[index];
    let directory = PathBuf::from(directory);
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    provider.next.store(101, Ordering::Relaxed);
    let (mut owner, first) = EncryptedManifestFiles::reopen(
        &directory,
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    assert_eq!(first.generation, 1);
    let second = next_generation(&first);
    let result = owner.publish_with_hook(Some(&first), &second, &|observed| {
        if observed == point {
            rustix::process::kill_process(rustix::process::getpid(), rustix::process::Signal::KILL)
                .unwrap();
            panic!("SIGKILL did not terminate the child");
        }
        Ok(())
    });
    panic!("fault point {point:?} was not reached: {result:?}");
}

#[cfg(unix)]
#[test]
#[ignore = "invoked only by the SIGKILL reclaim parent test"]
fn sigkill_reclaim_child() {
    let Some(directory) = std::env::var_os("COGNIVIUM_STORAGE_RECLAIM_ROOT") else {
        return;
    };
    let directory = PathBuf::from(directory);
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    let (mut owner, authenticated) = EncryptedManifestFiles::reopen(
        &directory,
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let result = owner.reclaim_with_hook(&authenticated, &|removed| {
        if removed == 1 {
            rustix::process::kill_process(rustix::process::getpid(), rustix::process::Signal::KILL)
                .unwrap();
            panic!("SIGKILL did not terminate reclaim child");
        }
        Ok(())
    });
    panic!("reclaim deletion was not reached: {result:?}");
}

#[cfg(unix)]
#[test]
fn sigkill_mid_reclaim_reopens_and_finishes_from_authenticated_head() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    let (owner, authenticated) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    drop(owner);
    let base = directory.path().join("base");
    let orphans = [
        base.join("BASE-00000000000000000002-0000.cvseg.enc"),
        base.join("RUN-00000000000000000002-0001.cvdelta.enc"),
    ];
    for path in &orphans {
        fs::write(path, b"orphan").unwrap();
    }
    let child = Command::new(std::env::current_exe().unwrap())
        .arg("encrypted_manifest::files::tests::sigkill_reclaim_child")
        .arg("--exact")
        .arg("--ignored")
        .env("COGNIVIUM_STORAGE_RECLAIM_ROOT", directory.path())
        .output()
        .unwrap();
    assert_eq!(child.status.signal(), Some(9));
    assert_eq!(orphans.iter().filter(|path| path.exists()).count(), 1);
    let (mut owner, reopened) = EncryptedManifestFiles::reopen(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    assert_eq!(reopened.generation, authenticated.generation);
    assert_eq!(owner.reclaim_orphans(&reopened).unwrap().removed_files, 1);
    assert!(orphans.iter().all(|path| !path.exists()));
    assert!(base.join("MANIFEST.head").is_file());
    assert!(base.join("MANIFEST-0.enc").is_file());
}

#[cfg(unix)]
#[test]
fn sigkill_at_each_publication_boundary_reopens_the_selected_generation() {
    for (index, point) in PROCESS_FAULT_POINTS.into_iter().enumerate() {
        let directory = tempfile::tempdir().unwrap();
        write_root(directory.path());
        let config = LocalStorageConfig::default();
        let (cache, codecs) = reader_context(&config);
        let governor = governor();
        let memory = memory();
        let provider = TestProvider::new();
        let (owner, first) = EncryptedManifestFiles::initialize(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        assert_eq!(first.generation, 1);
        drop(owner);
        let child = Command::new(std::env::current_exe().unwrap())
            .arg("encrypted_manifest::files::tests::sigkill_publication_child")
            .arg("--exact")
            .arg("--ignored")
            .arg("--nocapture")
            .env("COGNIVIUM_STORAGE_SIGKILL_ROOT", directory.path())
            .env("COGNIVIUM_STORAGE_SIGKILL_POINT", index.to_string())
            .output()
            .unwrap();
        assert_eq!(
            child.status.signal(),
            Some(9),
            "{point:?}: {} {}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
        let (_, reopened) = EncryptedManifestFiles::reopen(
            directory.path(),
            &config,
            SemanticReaders {
                cache: &cache,
                codecs: &codecs,
            },
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let expected = if matches!(
            point,
            FaultPoint::HeadReplaced | FaultPoint::HeadDirectorySynced
        ) {
            2
        } else {
            1
        };
        assert_eq!(reopened.generation, expected, "{point:?}");
    }
}
