use super::*;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError,
};
use cognivium_external_sort::{FaultAction, FaultController, FaultPoint};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

type Callback = Box<dyn FnOnce() + Send>;
#[derive(Default)]
struct Probe {
    inner: Provider,
    scratch: AtomicUsize,
    deny: AtomicBool,
    callback: std::sync::Mutex<Option<Callback>>,
}
impl KeyProvider for Probe {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if context[64] == cognivium_envelope_crypto::ObjectKind::Scratch as u8 {
            assert_eq!(&context[8..24], &DATABASE_ID);
            assert_eq!(&context[24..40], &SECURITY_DOMAIN);
            assert!(u64::from_le_bytes(context[56..64].try_into().unwrap()) > 0);
            self.scratch.fetch_add(1, Ordering::SeqCst);
            let callback = self.callback.lock().unwrap().take();
            if let Some(callback) = callback {
                callback();
            }
            if self.deny.load(Ordering::SeqCst) {
                return Err(KeyProviderError::AccessDenied);
            }
        }
        self.inner.generate_data_key(key, context)
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<zeroize::Zeroizing<[u8; 32]>, KeyProviderError> {
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

#[test]
fn encrypted_history_kms_callback_can_commit_and_key_denial_never_falls_back_to_plaintext() {
    let probe = Arc::new(Probe::default());
    let f = custom_fixture(probe.clone(), |_| {});
    populate(&f, 2);
    let db = f.db.clone();
    *probe.callback.lock().unwrap() = Some(Box::new(move || {
        db.ingest(
            "tenant-b",
            "kms-no-runtime-lock",
            crate::engine::tests::input(),
        )
        .unwrap();
    }));
    let mut job = prepare(&f);
    assert!(probe.scratch.load(Ordering::SeqCst) > 0);
    assert_eq!(finish(&f, &mut job), [2]);
    populate(&f, 0);
    publish(&f.db, 4);
    let head = fs::read(head_path(&f)).unwrap();
    probe.deny.store(true, Ordering::SeqCst);
    assert!(prepare_with(&f.db, f.source.clone(), work()).is_err());
    assert_eq!(fs::read(head_path(&f)).unwrap(), head);
    assert!(scratch_files(&f.db.config.data_dir).is_empty());
    probe.deny.store(false, Ordering::SeqCst);
    assert_eq!(finish(&f, &mut prepare(&f)), [1]);
}

#[test]
fn encrypted_history_actual_ciphertext_tamper_cannot_yield_a_published_chunk() {
    use std::io::{Read, Seek, SeekFrom, Write};
    let f = fixture(true);
    populate(&f, 513);
    let mut job = prepare(&f);
    let head = fs::read(head_path(&f)).unwrap();
    let paths = cipher_runs(&f.db);
    assert_eq!(paths.len(), 1);
    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&paths[0])
        .unwrap();
    // Beyond the first authenticated 64KiB cache frame, within ciphertext.
    let offset = 80 * 1024;
    assert!(file.metadata().unwrap().len() > offset + 1);
    file.seek(SeekFrom::Start(offset)).unwrap();
    let mut byte = [0];
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 1;
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&byte).unwrap();
    file.sync_all().unwrap();
    assert!(job.next_chunk(&f.db).is_err());
    assert!(job.next_chunk(&f.db).is_err());
    assert_eq!(fs::read(head_path(&f)).unwrap(), head);
    assert!(!job.is_complete());
}

#[test]
fn encrypted_history_every_sort_error_and_unwind_keeps_native_state_and_recovers_owned_scratch() {
    for point in FaultPoint::SORT_MUTATIONS {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let faults = FaultController::default();
            let f = custom_fixture(Arc::new(Provider::default()), |config| {
                config
                    .projection_migration
                    .sort_policy
                    .maximum_records_per_run = 2;
                config.projection_migration.sort_policy.fan_in = 2;
                config.projection_migration.scratch_fault_controller = Some(faults.clone());
            });
            populate(&f, 4);
            let target = state(&f.db, "admin-a");
            let head = fs::read(head_path(&f)).unwrap();
            // Initialize the shared online runtime before arming sort mutations.
            drop(prepare(&f));
            faults.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                prepare_with(&f.db, f.source.clone(), work())
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                _ => unreachable!(),
            }
            assert!(faults.was_triggered(), "{point:?}");
            assert_eq!(state(&f.db, "admin-a"), target);
            assert_eq!(fs::read(head_path(&f)).unwrap(), head);
            let Fixture {
                root,
                db,
                source,
                path,
            } = f;
            let config = db.config.clone();
            drop(source);
            drop(db);
            let db = Arc::new(EncryptedDatabase::open(config, runtime()).unwrap());
            assert_eq!(state(&db, "admin-a"), target);
            assert!(scratch_files(&db.config.data_dir).is_empty());
            let source = db
                .open_object_security_anchor_source(
                    &path,
                    &authority(),
                    Duration::from_secs(30),
                    &mut work(),
                )
                .unwrap();
            source.refresh_tenant("tenant-a", &mut work()).unwrap();
            let f = Fixture {
                root,
                db,
                source,
                path,
            };
            assert_eq!(finish(&f, &mut prepare(&f)), [4]);
        }
    }
}
