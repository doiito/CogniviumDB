//! v2 recovery-pack binding carried only by an authenticated WAL v4 manifest.
//! Publication and the root-lock lease belong to the WAL/Engine coordinator.

use super::*;
use cognivium_common::Digest;
use cognivium_recovery_pack_local::{
    EncryptedPackDescriptor, EncryptedPackReadContext, EncryptedPackReadExpectation,
};
use cognivium_wal::EncryptedWalRuntime;

pub(in crate::engine) mod checkpoint;
mod equivalence;
pub(in crate::engine) mod history;
pub(in crate::engine) mod owned;

pub(in crate::engine) use history::EncryptedWalHistory;
#[cfg(test)]
use history::visit_authenticated_history;

pub(super) const PROVIDER: &str = "cognivium.recovery-pack.local.v2";
pub(super) const DIRECTORY: &str = "recovery-encrypted";

pub(in crate::engine) fn directory(database_dir: &Path) -> PathBuf {
    database_dir.join(DIRECTORY)
}

/// The caller has validated the root and knows the generation of the WAL
/// manifest that will publish this descriptor. No retention is advanced here.
pub(super) fn anchor_from_descriptor(
    descriptor: &EncryptedPackDescriptor,
    config: &RecoveryPackConfig,
    expected: EncryptedPackReadExpectation<'_>,
) -> Result<WalRetentionAnchor> {
    descriptor
        .validate(config, expected)
        .map_err(provider_error)?;
    if descriptor.logical.last_commit_seq == 0 {
        return Err(corrupt_message(
            "empty encrypted recovery pack cannot anchor retained WAL history",
        ));
    }
    Ok(WalRetentionAnchor {
        commit_seq: descriptor.logical.last_commit_seq,
        provider: PROVIDER.into(),
        artifact_path: format!("{DIRECTORY}/{}", descriptor.file_name),
        artifact_format_version: descriptor.format_version,
        artifact_bytes: descriptor.physical_bytes,
        artifact_digest: Digest::from_blake3_bytes(descriptor.physical_digest),
        first_commit_seq: descriptor.logical.first_commit_seq,
        last_commit_seq: descriptor.logical.last_commit_seq,
        record_count: descriptor.logical.record_count,
        provider_descriptor: serde_json::to_value(descriptor)?,
    })
}

/// The input anchor must be taken from a WAL v4 manifest authenticated by its
/// physical owner. The caller independently supplies the root and generation.
pub(in crate::engine) fn descriptor_from_anchor(
    anchor: &WalRetentionAnchor,
    config: &RecoveryPackConfig,
    expected: EncryptedPackReadExpectation<'_>,
) -> Result<EncryptedPackDescriptor> {
    if anchor.provider != PROVIDER {
        return Err(Error::IncompatibleFormat(format!(
            "unsupported encrypted WAL retention provider {}",
            anchor.provider
        )));
    }
    let descriptor: EncryptedPackDescriptor =
        serde::Deserialize::deserialize(&anchor.provider_descriptor).map_err(|error| {
            corrupt_message(format!(
                "invalid encrypted recovery pack descriptor: {error}"
            ))
        })?;
    descriptor
        .validate(config, expected)
        .map_err(provider_error)?;
    if anchor.commit_seq == 0
        || anchor.artifact_path != format!("{DIRECTORY}/{}", descriptor.file_name)
        || anchor.artifact_format_version != descriptor.format_version
        || anchor.artifact_bytes != descriptor.physical_bytes
        || anchor.artifact_digest != Digest::from_blake3_bytes(descriptor.physical_digest)
        || anchor.first_commit_seq != descriptor.logical.first_commit_seq
        || anchor.last_commit_seq != descriptor.logical.last_commit_seq
        || anchor.record_count != descriptor.logical.record_count
        || descriptor.logical.first_commit_seq != 1
        || descriptor.logical.last_commit_seq != anchor.commit_seq
        || descriptor.logical.record_count != anchor.commit_seq
    {
        return Err(corrupt_message(
            "encrypted WAL retention anchor and recovery pack disagree",
        ));
    }
    Ok(descriptor)
}

/// The caller holds the exclusive root lock and supplies a trusted root/key
/// policy. Authenticate the complete old and new history before WAL stops
/// referencing its original physical segments.
pub(in crate::engine) fn advance_verified_retention(
    wal: &mut EncryptedWalRuntime,
    database_dir: &Path,
    descriptor: &EncryptedPackDescriptor,
    config: &RecoveryPackConfig,
    resources: RecoveryPackResources<'_>,
    read: EncryptedPackReadContext<'_>,
) -> Result<WalRetentionAnchor> {
    let epoch = wal.next_retention_epoch().map_err(crate::wal::map_error)?;
    if read.expected.generation != epoch || descriptor.logical.last_commit_seq != wal.head() {
        return Err(corrupt_message(
            "encrypted recovery pack does not cover the planned WAL publication",
        ));
    }
    let anchor = anchor_from_descriptor(descriptor, config, read.expected)?;
    equivalence::prove(wal, database_dir, descriptor, config, resources, read)?;
    wal.advance_retention(anchor.clone())
        .map_err(crate::wal::map_error)?;
    Ok(anchor)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use cognivium_common::SharedMemoryBudget;
    use cognivium_envelope_crypto::{
        GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError,
    };
    use cognivium_page_codec::PageCodecRuntime;
    use cognivium_recovery_pack_local::{PackCompression, PackDescriptor};
    use cognivium_resource_governor::{DeviceIoGovernor, IoContext, IoGovernorConfig};
    use cognivium_wal::{EncryptedWalResources, OwnedEncryptedRoot, WalConfig, WalRecoveryMemory};
    use zeroize::Zeroizing;

    const KEY_ID: &str = "arn:aws:kms:local:key/recovery-pack-test";
    const DATABASE: [u8; 16] = [71; 16];
    const DOMAIN: [u8; 16] = [72; 16];

    struct TestProvider;

    impl KeyProvider for TestProvider {
        fn generate_data_key(
            &self,
            expected_key_id: &str,
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(&context[8..24], &DATABASE);
            GeneratedDataKey::new(KEY_ID.into(), vec![91; 32], Zeroizing::new([92; 32]))
        }

        fn decrypt_data_key(
            &self,
            expected_key_id: &str,
            wrapped: &[u8],
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(wrapped, &[91; 32]);
            assert_eq!(&context[8..24], &DATABASE);
            Ok(Zeroizing::new([92; 32]))
        }
    }

    fn expected<'a>(keys: &'a [&'a str]) -> EncryptedPackReadExpectation<'a> {
        expected_at(keys, 7)
    }

    fn expected_at<'a>(keys: &'a [&'a str], generation: u64) -> EncryptedPackReadExpectation<'a> {
        EncryptedPackReadExpectation {
            database_id: DATABASE,
            security_domain: DOMAIN,
            generation,
            allowed_key_ids: keys,
        }
    }

    fn descriptor() -> EncryptedPackDescriptor {
        let logical_digest = [73; 32];
        let logical = PackDescriptor {
            format_version: 1,
            file_name: "PACK-00000000000000000001.cvpack".into(),
            bytes: 128,
            digest: Digest::from_blake3_bytes(logical_digest),
            first_commit_seq: 1,
            last_commit_seq: 1,
            record_count: 1,
            page_decoded_bytes: 64 * 1024,
            page_count: 1,
            raw_pages: 1,
            compressed_pages: 0,
            compression: PackCompression::Raw,
        };
        EncryptedPackDescriptor {
            format_version: 2,
            file_name: format!("{}.enc", logical.file_name),
            logical,
            database_id: DATABASE,
            security_domain: DOMAIN,
            object_id: [74; 16],
            generation: 7,
            key_id: KEY_ID.into(),
            logical_bytes: 128,
            logical_digest,
            physical_bytes: 512,
            physical_digest: [75; 32],
            header_digest: [76; 32],
            terminal_digest: [77; 32],
            data_frames: 1,
        }
    }

    #[test]
    fn v2_anchor_binds_physical_artifact_and_keeps_v1_separate() {
        let config = RecoveryPackConfig::default();
        let descriptor = descriptor();
        let anchor = anchor_from_descriptor(&descriptor, &config, expected(&[KEY_ID])).unwrap();
        assert_eq!(
            anchor.artifact_path,
            format!("{DIRECTORY}/{}", descriptor.file_name)
        );
        assert_eq!(anchor.artifact_bytes, descriptor.physical_bytes);
        assert_eq!(
            anchor.artifact_digest,
            Digest::from_blake3_bytes(descriptor.physical_digest)
        );
        assert_eq!(
            descriptor_from_anchor(&anchor, &config, expected(&[KEY_ID])).unwrap(),
            descriptor
        );
        assert!(super::super::descriptor_from_anchor(&anchor).is_err());
        let legacy = super::super::anchor_from_descriptor(&descriptor.logical).unwrap();
        assert!(descriptor_from_anchor(&legacy, &config, expected(&[KEY_ID])).is_err());
    }

    #[test]
    fn v2_anchor_rejects_outer_inner_and_trust_mismatches() {
        let config = RecoveryPackConfig::default();
        let descriptor = descriptor();
        let anchor = anchor_from_descriptor(&descriptor, &config, expected(&[KEY_ID])).unwrap();
        let mut wrong = anchor.clone();
        wrong.artifact_path = format!("recovery/{}", descriptor.file_name);
        assert!(descriptor_from_anchor(&wrong, &config, expected(&[KEY_ID])).is_err());
        wrong = anchor.clone();
        wrong.artifact_bytes += 1;
        assert!(descriptor_from_anchor(&wrong, &config, expected(&[KEY_ID])).is_err());
        wrong = anchor.clone();
        wrong.artifact_digest = Digest::from_blake3_bytes([8; 32]);
        assert!(descriptor_from_anchor(&wrong, &config, expected(&[KEY_ID])).is_err());
        wrong = anchor.clone();
        wrong.record_count += 1;
        assert!(descriptor_from_anchor(&wrong, &config, expected(&[KEY_ID])).is_err());
        wrong = anchor.clone();
        wrong.provider_descriptor["logical"]["digest"] =
            serde_json::to_value(Digest::from_blake3_bytes([9; 32])).unwrap();
        assert!(descriptor_from_anchor(&wrong, &config, expected(&[KEY_ID])).is_err());
        wrong = anchor.clone();
        wrong.provider_descriptor["extra"] = serde_json::json!(true);
        assert!(descriptor_from_anchor(&wrong, &config, expected(&[KEY_ID])).is_err());

        let mut trust = expected(&[KEY_ID]);
        trust.database_id = [99; 16];
        assert!(descriptor_from_anchor(&anchor, &config, trust).is_err());
        trust = expected(&[KEY_ID]);
        trust.generation += 1;
        assert!(descriptor_from_anchor(&anchor, &config, trust).is_err());
        assert!(
            descriptor_from_anchor(
                &anchor,
                &config,
                expected(&["arn:aws:kms:local:key/unapproved"])
            )
            .is_err()
        );
    }

    #[test]
    fn retryable_pack_errors_are_backpressure_and_denials_require_recovery() {
        let unavailable = StableError {
            code: "RECOVERY_PACK_ENCRYPTION_RETRY".into(),
            message: "temporary key outage".into(),
            retryable: true,
        };
        assert!(matches!(
            provider_error(unavailable),
            Error::Backpressure { code, .. } if code == "RECOVERY_PACK_ENCRYPTION_RETRY"
        ));
        let denied = StableError::new("RECOVERY_PACK_KEY_DENIED", "key denied");
        assert!(matches!(
            provider_error(denied),
            Error::RecoveryRequired { code, .. } if code == "RECOVERY_PACK_KEY_DENIED"
        ));
    }

    #[test]
    fn planned_history_combines_predecessor_pack_and_frozen_wal_prefix() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        std::fs::write(
            root.path().join("FORMAT"),
            b"cogniviumdb\nformat=2\nwal=4\nencryption=aes-256-gcm\n",
        )
        .unwrap();
        let mut identity = [0_u8; 24];
        identity[..8].copy_from_slice(b"CGVDBID1");
        identity[8..].copy_from_slice(&DATABASE);
        std::fs::write(root.path().join("DATABASE_ID"), identity).unwrap();
        let config = RecoveryPackConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let codecs = PageCodecRuntime::isolated_with_builtins();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        let provider = Arc::new(TestProvider);
        let wal_config = WalConfig::default();
        let mut wal = EncryptedWalRuntime::initialize_empty_with_resources(
            root.path(),
            EncryptedWalResources {
                memory: WalRecoveryMemory::standalone(wal_config.recovery_memory_hard_bytes),
                config: wal_config,
                governor: DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
                provider: provider.clone(),
                root: OwnedEncryptedRoot {
                    database_id: DATABASE,
                    security_domain: DOMAIN,
                    key_id: KEY_ID.into(),
                    historical_key_ids: Vec::new(),
                },
            },
        )
        .unwrap();
        let first = b"checkpoint-pack-prefix";
        let second = b"checkpoint-wal-prefix";
        assert_eq!(wal.append(first).unwrap(), 1);
        let predecessor_epoch = wal.next_retention_epoch().unwrap();
        let predecessor = cognivium_recovery_pack_local::publish_encrypted_with_resources(
            &directory(root.path()),
            &config,
            1,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            cognivium_recovery_pack_local::EncryptedPackWriteContext {
                provider: provider.as_ref(),
                active_key_id: KEY_ID,
                database_id: DATABASE,
                security_domain: DOMAIN,
                generation: predecessor_epoch,
                memory: &memory,
            },
            |sink| sink(1, first),
        )
        .unwrap();
        let allowed = [KEY_ID];
        let predecessor_anchor = advance_verified_retention(
            &mut wal,
            root.path(),
            &predecessor.descriptor,
            &config,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            EncryptedPackReadContext {
                provider: provider.as_ref(),
                expected: expected_at(&allowed, predecessor_epoch),
                memory: &memory,
            },
        )
        .unwrap();

        let refresh_plan = wal
            .prepare_retention_plan_at_sealed_head(
                cognivium_wal::EncryptedWalRetentionPlanMode::Refresh,
            )
            .unwrap();
        let refresh = history::EncryptedCheckpointHistory::new(
            refresh_plan,
            Some(predecessor_anchor.clone()),
            Some(predecessor_epoch),
        )
        .unwrap();
        let mut refreshed = Vec::new();
        assert_eq!(
            refresh
                .visit_authenticated_records(
                    root.path(),
                    &config,
                    RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs,),
                    EncryptedPackReadContext {
                        provider: provider.as_ref(),
                        expected: expected_at(&allowed, refresh.retention_epoch()),
                        memory: &memory,
                    },
                    |seq, payload| {
                        refreshed.push((seq, payload.to_vec()));
                        Ok(())
                    },
                )
                .unwrap(),
            1
        );
        assert_eq!(refreshed, [(1, first.to_vec())]);

        assert_eq!(wal.append(second).unwrap(), 2);
        drop(wal);
        let wal_config = WalConfig::default();
        let mut restart_tail = Vec::new();
        let (mut wal, _) = EncryptedWalRuntime::open_existing_with_resources(
            root.path(),
            EncryptedWalResources {
                memory: WalRecoveryMemory::standalone(wal_config.recovery_memory_hard_bytes),
                config: wal_config,
                governor: DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
                provider: provider.clone(),
                root: OwnedEncryptedRoot {
                    database_id: DATABASE,
                    security_domain: DOMAIN,
                    key_id: KEY_ID.into(),
                    historical_key_ids: Vec::new(),
                },
            },
            |frame| {
                restart_tail.push(frame.commit_seq);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(restart_tail, [2]);
        let plan = wal
            .prepare_retention_plan_at_sealed_head(
                cognivium_wal::EncryptedWalRetentionPlanMode::Advance,
            )
            .unwrap();
        let history = history::EncryptedCheckpointHistory::new(
            plan,
            Some(predecessor_anchor),
            Some(predecessor_epoch),
        )
        .unwrap();
        assert_eq!(history.head(), 2);
        assert_eq!(wal.append(b"excluded-live-suffix").unwrap(), 3);
        wal.validate_retention_plan(history.plan()).unwrap();

        let read = EncryptedPackReadContext {
            provider: provider.as_ref(),
            expected: expected_at(&allowed, history.retention_epoch()),
            memory: &memory,
        };
        let mut combined = Vec::new();
        assert_eq!(
            history
                .visit_authenticated_records(
                    root.path(),
                    &config,
                    RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs,),
                    read,
                    |seq, payload| {
                        combined.push((seq, payload.to_vec()));
                        Ok(())
                    },
                )
                .unwrap(),
            2
        );
        assert_eq!(combined, [(1, first.to_vec()), (2, second.to_vec())]);

        let candidate_directory = directory(root.path());
        let entries_before = std::fs::read_dir(&candidate_directory).unwrap().count();
        assert!(
            checkpoint::publish_verified_candidate(
                &history,
                root.path(),
                &config,
                RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs,),
                RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
                read,
                cognivium_recovery_pack_local::EncryptedPackWriteContext {
                    provider: provider.as_ref(),
                    active_key_id: KEY_ID,
                    database_id: [99; 16],
                    security_domain: DOMAIN,
                    generation: history.retention_epoch(),
                    memory: &memory,
                },
            )
            .is_err()
        );
        assert_eq!(
            std::fs::read_dir(&candidate_directory).unwrap().count(),
            entries_before
        );
        let candidate = checkpoint::publish_verified_candidate(
            &history,
            root.path(),
            &config,
            RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs),
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            read,
            cognivium_recovery_pack_local::EncryptedPackWriteContext {
                provider: provider.as_ref(),
                active_key_id: KEY_ID,
                database_id: DATABASE,
                security_domain: DOMAIN,
                generation: history.retention_epoch(),
                memory: &memory,
            },
        )
        .unwrap();
        assert_eq!(candidate.descriptor.generation, history.retention_epoch());
        assert_eq!(candidate.descriptor.logical.last_commit_seq, 2);
        let physical = std::fs::read(&candidate.path).unwrap();
        assert!(!physical.windows(first.len()).any(|part| part == first));
        assert!(!physical.windows(second.len()).any(|part| part == second));
        let mut candidate_records = Vec::new();
        cognivium_recovery_pack_local::visit_encrypted_with_resources(
            &candidate_directory,
            &candidate.descriptor,
            &config,
            RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs),
            read,
            |seq, payload| {
                candidate_records.push((seq, payload.to_vec()));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            candidate_records,
            [(1, first.to_vec()), (2, second.to_vec())]
        );

        let aborted = history
            .visit_authenticated_records(
                root.path(),
                &config,
                RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs),
                read,
                |_, _| Err(Error::Conflict("checkpoint visitor stopped".into())),
            )
            .unwrap_err();
        assert!(matches!(
            aborted,
            Error::Conflict(reason) if reason == "checkpoint visitor stopped"
        ));

        let mut damaged_predecessor = std::fs::read(&predecessor.path).unwrap();
        *damaged_predecessor.last_mut().unwrap() ^= 1;
        std::fs::write(&predecessor.path, damaged_predecessor).unwrap();
        let source_error = checkpoint::publish_verified_candidate(
            &history,
            root.path(),
            &config,
            RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs),
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            read,
            cognivium_recovery_pack_local::EncryptedPackWriteContext {
                provider: provider.as_ref(),
                active_key_id: KEY_ID,
                database_id: DATABASE,
                security_domain: DOMAIN,
                generation: history.retention_epoch(),
                memory: &memory,
            },
        )
        .unwrap_err();
        assert!(matches!(
            source_error,
            Error::RecoveryRequired { code, .. } if code != "RECOVERY_PACK_PRODUCER"
        ));
    }

    #[test]
    fn real_ciphertext_pack_roundtrips_through_v2_anchor_adapter() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        std::fs::write(
            root.path().join("FORMAT"),
            b"cogniviumdb\nformat=2\nwal=4\nencryption=aes-256-gcm\n",
        )
        .unwrap();
        let mut identity = [0_u8; 24];
        identity[..8].copy_from_slice(b"CGVDBID1");
        identity[8..].copy_from_slice(&DATABASE);
        std::fs::write(root.path().join("DATABASE_ID"), identity).unwrap();
        let config = RecoveryPackConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let codecs = PageCodecRuntime::isolated_with_builtins();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        let provider = Arc::new(TestProvider);
        let payload = b"encrypted-anchor-private-record";
        let wal_config = WalConfig::default();
        let mut wal = EncryptedWalRuntime::initialize_empty_with_resources(
            root.path(),
            EncryptedWalResources {
                memory: WalRecoveryMemory::standalone(wal_config.recovery_memory_hard_bytes),
                config: wal_config,
                governor: DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
                provider: provider.clone(),
                root: OwnedEncryptedRoot {
                    database_id: DATABASE,
                    security_domain: DOMAIN,
                    key_id: KEY_ID.into(),
                    historical_key_ids: Vec::new(),
                },
            },
        )
        .unwrap();
        assert_eq!(wal.append(payload).unwrap(), 1);
        let read_initial = EncryptedPackReadContext {
            provider: provider.as_ref(),
            expected: expected_at(&[KEY_ID], 0),
            memory: &memory,
        };
        let mut initial_history = Vec::new();
        assert_eq!(
            visit_authenticated_history(
                &wal,
                root.path(),
                &config,
                RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs),
                read_initial,
                |seq, bytes| {
                    initial_history.push((seq, bytes.to_vec()));
                    Ok(())
                },
            )
            .unwrap(),
            1
        );
        assert_eq!(initial_history, vec![(1, payload.to_vec())]);
        let generation = wal.next_retention_generation().unwrap();
        let published = cognivium_recovery_pack_local::publish_encrypted_with_resources(
            &directory(root.path()),
            &config,
            1,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            cognivium_recovery_pack_local::EncryptedPackWriteContext {
                provider: provider.as_ref(),
                active_key_id: KEY_ID,
                database_id: DATABASE,
                security_domain: DOMAIN,
                generation,
                memory: &memory,
            },
            |sink| sink(1, payload),
        )
        .unwrap();
        let physical = std::fs::read(&published.path).unwrap();
        assert!(!physical.windows(payload.len()).any(|part| part == payload));
        let mut corrupted = physical.clone();
        *corrupted.last_mut().unwrap() ^= 1;
        std::fs::write(&published.path, &corrupted).unwrap();
        assert!(
            advance_verified_retention(
                &mut wal,
                root.path(),
                &published.descriptor,
                &config,
                RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
                cognivium_recovery_pack_local::EncryptedPackReadContext {
                    provider: provider.as_ref(),
                    expected: expected_at(&[KEY_ID], generation),
                    memory: &memory,
                },
            )
            .is_err()
        );
        assert_eq!(wal.head(), 1);
        assert!(wal.retention_anchor().is_none());
        std::fs::write(&published.path, &physical).unwrap();
        std::fs::File::open(&published.path)
            .unwrap()
            .sync_all()
            .unwrap();
        let anchor = advance_verified_retention(
            &mut wal,
            root.path(),
            &published.descriptor,
            &config,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            cognivium_recovery_pack_local::EncryptedPackReadContext {
                provider: provider.as_ref(),
                expected: expected_at(&[KEY_ID], generation),
                memory: &memory,
            },
        )
        .unwrap();
        assert_eq!(wal.retention_anchor(), Some(&anchor));
        assert_eq!(wal.retention_anchor_generation(), Some(generation));
        drop(wal);

        let wal_config = WalConfig::default();
        let mut tail = Vec::new();
        let (mut reopened, _) = EncryptedWalRuntime::open_existing_with_resources(
            root.path(),
            EncryptedWalResources {
                memory: WalRecoveryMemory::standalone(wal_config.recovery_memory_hard_bytes),
                config: wal_config,
                governor: DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
                provider: provider.clone(),
                root: OwnedEncryptedRoot {
                    database_id: DATABASE,
                    security_domain: DOMAIN,
                    key_id: KEY_ID.into(),
                    historical_key_ids: Vec::new(),
                },
            },
            |frame| {
                tail.push(frame.commit_seq);
                Ok(())
            },
        )
        .unwrap();
        assert!(tail.is_empty());
        assert_eq!(reopened.retention_anchor_generation(), Some(generation));
        let decoded = descriptor_from_anchor(
            reopened.retention_anchor().unwrap(),
            &config,
            expected_at(&[KEY_ID], reopened.retention_anchor_generation().unwrap()),
        )
        .unwrap();
        let mut records = Vec::new();
        cognivium_recovery_pack_local::visit_encrypted_with_resources(
            &directory(root.path()),
            &decoded,
            &config,
            RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs),
            cognivium_recovery_pack_local::EncryptedPackReadContext {
                provider: provider.as_ref(),
                expected: expected_at(&[KEY_ID], generation),
                memory: &memory,
            },
            |seq, bytes| {
                records.push((seq, bytes.to_vec()));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(records, vec![(1, payload.to_vec())]);

        let second = b"second-private-record";
        assert_eq!(reopened.append(second).unwrap(), 2);
        let read_retained = EncryptedPackReadContext {
            provider: provider.as_ref(),
            expected: expected_at(&[KEY_ID], generation),
            memory: &memory,
        };
        let mut joined = Vec::new();
        assert_eq!(
            visit_authenticated_history(
                &reopened,
                root.path(),
                &config,
                RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs),
                read_retained,
                |seq, bytes| {
                    joined.push((seq, bytes.to_vec()));
                    Ok(())
                },
            )
            .unwrap(),
            2
        );
        assert_eq!(joined, vec![(1, payload.to_vec()), (2, second.to_vec())]);
        assert!(
            visit_authenticated_history(
                &reopened,
                root.path(),
                &config,
                RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs),
                EncryptedPackReadContext {
                    expected: expected_at(&[KEY_ID], generation + 1),
                    ..read_retained
                },
                |_, _| Ok(()),
            )
            .is_err()
        );
        let aborted = visit_authenticated_history(
            &reopened,
            root.path(),
            &config,
            RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs),
            read_retained,
            |_, _| Err(Error::Conflict("visitor rejected record".into())),
        )
        .unwrap_err();
        assert!(matches!(aborted, Error::Conflict(reason) if reason == "visitor rejected record"));
        let next_generation = reopened.next_retention_generation().unwrap();
        let wrong = cognivium_recovery_pack_local::publish_encrypted_with_resources(
            &directory(root.path()),
            &config,
            2,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            cognivium_recovery_pack_local::EncryptedPackWriteContext {
                provider: provider.as_ref(),
                active_key_id: KEY_ID,
                database_id: DATABASE,
                security_domain: DOMAIN,
                generation: next_generation,
                memory: &memory,
            },
            |sink| {
                sink(1, payload)?;
                sink(2, b"authenticated-but-wrong-record")
            },
        )
        .unwrap();
        cognivium_recovery_pack_local::verify_encrypted_with_resources(
            &directory(root.path()),
            &wrong.descriptor,
            &config,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            cognivium_recovery_pack_local::EncryptedPackReadContext {
                provider: provider.as_ref(),
                expected: expected_at(&[KEY_ID], next_generation),
                memory: &memory,
            },
        )
        .unwrap();
        let mut old_corruption = physical.clone();
        *old_corruption.last_mut().unwrap() ^= 1;
        std::fs::write(&published.path, old_corruption).unwrap();
        assert!(
            visit_authenticated_history(
                &reopened,
                root.path(),
                &config,
                RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs),
                read_retained,
                |_, _| Ok(()),
            )
            .is_err()
        );
        let read_next = cognivium_recovery_pack_local::EncryptedPackReadContext {
            provider: provider.as_ref(),
            expected: expected_at(&[KEY_ID], next_generation),
            memory: &memory,
        };
        assert!(
            advance_verified_retention(
                &mut reopened,
                root.path(),
                &wrong.descriptor,
                &config,
                RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
                read_next,
            )
            .is_err()
        );
        assert_eq!(reopened.retention_anchor(), Some(&anchor));
        std::fs::write(&published.path, &physical).unwrap();
        std::fs::File::open(&published.path)
            .unwrap()
            .sync_all()
            .unwrap();
        let mismatch = advance_verified_retention(
            &mut reopened,
            root.path(),
            &wrong.descriptor,
            &config,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            read_next,
        )
        .unwrap_err();
        assert!(matches!(
            mismatch,
            Error::Corruption { reason, .. } if reason.contains("differ from authenticated history")
        ));
        assert_eq!(reopened.retention_anchor(), Some(&anchor));
        std::fs::remove_file(&wrong.path).unwrap();

        let next = cognivium_recovery_pack_local::publish_encrypted_with_resources(
            &directory(root.path()),
            &config,
            2,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            cognivium_recovery_pack_local::EncryptedPackWriteContext {
                provider: provider.as_ref(),
                active_key_id: KEY_ID,
                database_id: DATABASE,
                security_domain: DOMAIN,
                generation: next_generation,
                memory: &memory,
            },
            |sink| {
                sink(1, payload)?;
                sink(2, second)
            },
        )
        .unwrap();
        let next_anchor = advance_verified_retention(
            &mut reopened,
            root.path(),
            &next.descriptor,
            &config,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            read_next,
        )
        .unwrap();
        assert_eq!(next_anchor.commit_seq, 2);
        assert_eq!(
            reopened.retention_anchor_generation(),
            Some(next_generation)
        );
        drop(reopened);

        let wal_config = WalConfig::default();
        let mut final_tail = Vec::new();
        let (final_wal, _) = EncryptedWalRuntime::open_existing_with_resources(
            root.path(),
            EncryptedWalResources {
                memory: WalRecoveryMemory::standalone(wal_config.recovery_memory_hard_bytes),
                config: wal_config,
                governor: DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
                provider: provider.clone(),
                root: OwnedEncryptedRoot {
                    database_id: DATABASE,
                    security_domain: DOMAIN,
                    key_id: KEY_ID.into(),
                    historical_key_ids: Vec::new(),
                },
            },
            |frame| {
                final_tail.push(frame.commit_seq);
                Ok(())
            },
        )
        .unwrap();
        assert!(final_tail.is_empty());
        assert_eq!(final_wal.retention_anchor(), Some(&next_anchor));
        assert_eq!(
            final_wal.retention_anchor_generation(),
            Some(next_generation)
        );
        let mut fully_retained = Vec::new();
        assert_eq!(
            visit_authenticated_history(
                &final_wal,
                root.path(),
                &config,
                RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs),
                EncryptedPackReadContext {
                    provider: provider.as_ref(),
                    expected: expected_at(&[KEY_ID], next_generation),
                    memory: &memory,
                },
                |seq, bytes| {
                    fully_retained.push((seq, bytes.to_vec()));
                    Ok(())
                },
            )
            .unwrap(),
            2
        );
        assert_eq!(
            fully_retained,
            vec![(1, payload.to_vec()), (2, second.to_vec())]
        );
    }
}
