//! Real AEAD history inputs for the pinned historical public reader. Only this
//! test provider implements the already frozen public-fixture wrap protocol.
use super::*;
use std::io::{Seek, Write};

pub(super) const LEGACY_KEY: &str = "kms://public-encrypted-database-rotation-a";

#[derive(Default)]
pub(super) struct LegacyPublicProvider {
    next: AtomicU8,
}

impl KeyProvider for LegacyPublicProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if key != LEGACY_KEY || context[8..24] != [81; 16] || context[24..40] != [82; 16] {
            return Err(KeyProviderError::AccessDenied);
        }
        let ordinal = self.next.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        GeneratedDataKey::new(
            key.to_owned(),
            vec![0xa1, ordinal],
            Zeroizing::new([0xa1 ^ ordinal; 32]),
        )
    }

    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        if key != LEGACY_KEY || context[8..24] != [81; 16] || context[24..40] != [82; 16] {
            return Err(KeyProviderError::AccessDenied);
        }
        match wrapped {
            [0xa1, ordinal] => Ok(Zeroizing::new([0xa1 ^ ordinal; 32])),
            _ => Err(KeyProviderError::AccessDenied),
        }
    }
}

#[test]
#[ignore = "real compatibility inputs; the pinned-reader controller selects this fixture"]
fn export_authenticated_record_compatibility_inputs() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let output = std::env::var_os("COGNIVIUM_RETENTION_RECORD_PROBE_REPORT")
        .expect("compatibility report path must be explicit");
    let mut report = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(output)
        .unwrap();
    let mut cases = BTreeMap::new();
    for version in [1, 15] {
        let f = seed_for_schema(false, 0, Some(version));
        let reader = EncryptedWalReadOnly::open_existing_with_resources(
            f.root.path(),
            f.resources.wal_resources(),
        )
        .unwrap();
        let mut digest = None;
        assert_eq!(
            reader
                .visit_authenticated_records(|frame| {
                    if frame.commit_seq == 2 {
                        let record: DurableRecord = serde_json::from_slice(&frame.payload).unwrap();
                        assert_eq!(record.commit_seq(), 2);
                        assert_eq!(record.format_version(), version);
                        assert_eq!(record.supported_format_pair(), version == 15);
                        let DurableRecord::Integration(record) = record else {
                            unreachable!()
                        };
                        assert!(
                            record
                                .operation
                                .requires_encrypted_retention_record_format()
                        );
                        assert!(digest.replace(Digest::blake3(&frame.payload)).is_none());
                    }
                    Ok(())
                })
                .unwrap(),
            2
        );
        drop(reader);
        if version == 15 {
            // Prove the actual paged input is valid in the current reader
            // without publishing the missing Storage suffix or any file.
            let before = file_fingerprints(f.root.path());
            let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
            let replay_memory = MemoryConsolidationMemory::new_replay(memory.clone());
            let validated = EncryptedBootstrap::open_installed_read_only(
                &f.config,
                &f.resources,
                &replay_resources(&f.config, &memory, &replay_memory),
                2,
            )
            .unwrap();
            assert_eq!(validated.state.commit_seq, 2);
            assert_eq!(validated.storage.head().unwrap(), CommitSeq(2));
            drop(validated);
            assert_eq!(file_fingerprints(f.root.path()), before);
        }
        std::fs::write(
            f.root.path().join("FORMAT"),
            cognivium_common::database_format::ENCRYPTED_ROOT_V2,
        )
        .unwrap();
        std::fs::File::open(f.root.path().join("FORMAT"))
            .unwrap()
            .sync_all()
            .unwrap();
        let root = f.root.keep();
        cases.insert(
            version.to_string(),
            serde_json::json!({
                "root": root, "wal_head": 2, "stored_head": 1,
                "record_seq": 2, "record_version": version,
                "record_blake3": digest.unwrap().value,
                "current_v3_readonly_validated": version == 15
            }),
        );
        report.set_len(0).unwrap();
        report.rewind().unwrap();
        serde_json::to_writer(&mut report, &cases).unwrap();
        report.flush().unwrap();
        report.sync_all().unwrap();
    }
}
