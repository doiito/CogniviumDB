//! Actual independent WAL H/Storage S over the shared semantic verifier.
use super::*;
use crate::engine::initialization::encrypted_replay::StoragePrefixProof;
use crate::engine::test_tempdir as tempfile;

pub(super) struct Input(Option<tempfile::TempDir>);
impl From<tempfile::TempDir> for Input {
    fn from(directory: tempfile::TempDir) -> Self {
        Self(Some(directory))
    }
}
impl Input {
    fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }
    pub(super) fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
    pub(super) fn keep(mut self) -> PathBuf {
        self.0.take().unwrap().keep()
    }
}
impl Drop for Input {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(root) = self.0.take()
        {
            eprintln!("captured_prefix_retained_failure_root={:?}", root.keep());
        }
    }
}

#[test]
fn actual_captured_wal_h_and_storage_s_validate_original_prefix_after_both_owners_advance() {
    for wrong_storage_record in [false, true] {
        let root = Input::new();
        let config = DatabaseConfig::new(root.path());
        let provider = Arc::new(FakeProvider::default());
        let mut bootstrap = EncryptedBootstrap::open_empty(
            root.path(),
            resources(governor(), provider, DATABASE_ID),
        )
        .unwrap();
        let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let replay_memory = MemoryConsolidationMemory::new_replay(catalog.clone());
        let replay = replay_resources(&config, &catalog, &replay_memory);
        let first = named_context_registration_record(1, "captured-a");
        bootstrap
            .wal
            .append(&serde_json::to_vec(&first).unwrap())
            .unwrap();
        let mut stored = first.clone();
        if wrong_storage_record {
            let DurableRecord::Management(record) = &mut stored else {
                unreachable!()
            };
            record.audit.action = "authenticated-but-wrong-storage-record".into();
        }
        publish_storage_record(&bootstrap.storage, &stored);
        bootstrap.storage.flush_delta().unwrap();
        let second = named_context_registration_record(2, "captured-b");
        bootstrap
            .wal
            .append(&serde_json::to_vec(&second).unwrap())
            .unwrap();
        publish_storage_record(&bootstrap.storage, &second);
        let wal = bootstrap.wal.capture_backup_snapshot().unwrap();
        let storage = bootstrap
            .storage
            .capture_encrypted_backup_snapshot()
            .unwrap();
        assert_eq!(wal.head(), 2);
        assert_eq!(storage.logical_head(), CommitSeq(2));
        assert_eq!(storage.durable_head(), CommitSeq(1));
        let third = named_context_registration_record(3, "new-live-head");
        bootstrap
            .wal
            .append(&serde_json::to_vec(&third).unwrap())
            .unwrap();
        publish_storage_record(&bootstrap.storage, &third);
        bootstrap.storage.flush_delta().unwrap();
        assert_eq!(bootstrap.wal.head(), 3);
        assert_eq!(bootstrap.storage.head().unwrap(), CommitSeq(3));

        let mut proof = StoragePrefixProof::new(
            1,
            2,
            &config.recovery,
            replay.page_codecs.clone(),
            replay.proof_memory.clone(),
        )
        .unwrap();
        let mut callback_error = None;
        let authenticated = wal.authenticate(|frame| {
            let seq = frame.commit_seq;
            match crate::wal::decode_frame(frame, Some(seq))
                .and_then(|record| proof.append(&record))
            {
                Ok(()) => Ok(()),
                Err(error) => {
                    callback_error = Some(error);
                    Err(StableError::new(
                        "CAPTURED_PREFIX_VISITOR",
                        "provisional prefix visitor failed",
                    ))
                }
            }
        });
        assert!(callback_error.is_none(), "{callback_error:?}");
        let wal = authenticated.unwrap();
        assert_eq!(wal.head(), 2);
        let storage = storage.authenticate().unwrap();
        let verified = storage
            .with_durable_snapshot(None, |snapshot| Ok(proof.finish(snapshot, wal.head())))
            .unwrap();
        if wrong_storage_record {
            assert!(
                matches!(verified, Err(Error::Corruption { .. })),
                "{verified:?}"
            );
        } else {
            assert_eq!(verified.unwrap(), 1);
        }
    }
}
