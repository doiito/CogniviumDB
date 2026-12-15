use crate::engine::test_tempdir as tempfile;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc, Barrier, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError, ObjectKind,
};
#[cfg(all(unix, feature = "fault-injection"))]
use cognivium_testkit::process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker};
use zeroize::Zeroizing;

#[cfg(all(unix, feature = "fault-injection"))]
use std::{
    os::unix::process::ExitStatusExt,
    process::{Command, Stdio},
};

use super::*;
#[path = "checkpoint/backup_admission.rs"]
mod backup_admission;
#[path = "checkpoint/online_backup.rs"]
mod online_backup;
#[cfg(target_os = "linux")]
#[path = "checkpoint/owned_pack.rs"]
mod owned_pack;
#[path = "checkpoint/review_directory.rs"]
mod review_directory;
#[path = "checkpoint/scoped_worker.rs"]
mod scoped_worker;

use scoped_worker::ScopedWorker;

const DATABASE_ID: [u8; 16] = [101; 16];
const SECURITY_DOMAIN: [u8; 16] = [102; 16];
const KEY_ID: &str = "kms://encrypted-checkpoint-production-owner";
const SUCCESS_DEADLINE: Duration = Duration::from_secs(60);
#[cfg(all(unix, feature = "fault-injection"))]
const PHASE_D_PROCESS_CHILD: &str = concat!(
    "engine::encrypted_database::checkpoint_tests::",
    "public_checkpoint_phase_d_process_child"
);
#[cfg(all(unix, feature = "fault-injection"))]
const PHASE_D_WAL_POINTS: [cognivium_wal::FaultPoint; 4] = [
    cognivium_wal::FaultPoint::V4ReclaimBeforeDelete,
    cognivium_wal::FaultPoint::V4ReclaimDeleted,
    cognivium_wal::FaultPoint::V4ExactReclaimBeforeDirectorySync,
    cognivium_wal::FaultPoint::V4ReclaimDirectorySynced,
];
#[cfg(all(unix, feature = "fault-injection"))]
const PACK_RECLAIM_PROCESS_CHILD: &str = concat!(
    "engine::encrypted_database::checkpoint_tests::",
    "public_checkpoint_pack_reclaim_process_child"
);
#[cfg(all(unix, feature = "fault-injection"))]
const PACK_RECLAIM_POINTS: [cognivium_recovery_pack_local::ReclaimFaultPoint; 4] =
    cognivium_recovery_pack_local::ReclaimFaultPoint::ALL;

#[derive(Default)]
struct Provider {
    next: AtomicU8,
    generates: AtomicUsize,
    gate: Mutex<Gate>,
    changed: Condvar,
    decrypt_gate: Mutex<Gate>,
    decrypt_changed: Condvar,
}

#[derive(Default)]
struct Gate {
    armed: bool,
    entered: bool,
    released: bool,
}

impl Provider {
    fn arm_recovery_pack_generate(&self) {
        let mut gate = self.gate.lock().unwrap();
        assert!(!gate.armed && !gate.entered);
        gate.armed = true;
        gate.released = false;
    }

    fn wait_until_entered(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut gate = self.gate.lock().unwrap();
        while !gate.entered {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "RecoveryPack KMS gate timed out");
            let (next, timeout) = self.changed.wait_timeout(gate, remaining).unwrap();
            gate = next;
            assert!(gate.entered || !timeout.timed_out());
        }
    }

    fn release(&self) {
        let mut gate = self.gate.lock().unwrap();
        assert!(gate.entered);
        gate.released = true;
        self.changed.notify_all();
    }

    fn generate_count(&self) -> usize {
        self.generates.load(Ordering::SeqCst)
    }

    fn arm_next_decrypt(&self) {
        let mut gate = self.decrypt_gate.lock().unwrap();
        assert!(!gate.armed && !gate.entered);
        gate.armed = true;
        gate.released = false;
    }

    fn wait_until_decrypt_entered(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut gate = self.decrypt_gate.lock().unwrap();
        while !gate.entered {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "decrypt KMS gate timed out");
            let (next, timeout) = self.decrypt_changed.wait_timeout(gate, remaining).unwrap();
            gate = next;
            assert!(gate.entered || !timeout.timed_out());
        }
    }

    fn release_decrypt(&self) {
        let mut gate = self.decrypt_gate.lock().unwrap();
        assert!(gate.entered);
        gate.released = true;
        self.decrypt_changed.notify_all();
    }

    fn disarm_decrypt_for_cleanup(&self) {
        let mut gate = self
            .decrypt_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        gate.armed = false;
        gate.released = true;
        self.decrypt_changed.notify_all();
    }
}

impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if expected_key_id != KEY_ID {
            return Err(KeyProviderError::AccessDenied);
        }
        if context[64] == ObjectKind::RecoveryPack as u8 {
            let mut gate = self.gate.lock().unwrap();
            if gate.armed {
                gate.armed = false;
                gate.entered = true;
                self.changed.notify_all();
                while !gate.released {
                    gate = self.changed.wait(gate).unwrap();
                }
                gate.entered = false;
                gate.released = false;
            }
        }
        self.generates.fetch_add(1, Ordering::SeqCst);
        let ordinal = self.next.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        GeneratedDataKey::new(
            KEY_ID.to_owned(),
            vec![ordinal],
            Zeroizing::new([ordinal; 32]),
        )
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        let mut gate = self.decrypt_gate.lock().unwrap();
        if gate.armed {
            gate.armed = false;
            gate.entered = true;
            self.decrypt_changed.notify_all();
            while !gate.released {
                gate = self.decrypt_changed.wait(gate).unwrap();
            }
            gate.entered = false;
            gate.released = false;
        }
        drop(gate);
        if expected_key_id != KEY_ID || wrapped_key.len() != 1 {
            return Err(KeyProviderError::AccessDenied);
        }
        Ok(Zeroizing::new([wrapped_key[0]; 32]))
    }
}

fn input(subject: &str) -> ObservationInput {
    let mut input = crate::engine::tests::input();
    input.subject = subject.into();
    input
}

fn execute_checkpoint_with_resources(
    runtime_owner: &EncryptedDatabase,
    resource_owner: &EncryptedDatabase,
    envelope_memory: &cognivium_common::SharedMemoryBudget,
) -> Result<Option<initialization::EncryptedCheckpointExecutionResult>> {
    runtime_owner.runtime.execute_encrypted_checkpoint(
        cognivium_wal::EncryptedWalRetentionPlanMode::Advance,
        initialization::EncryptedCheckpointExecutionResources {
            database_dir: &resource_owner.config.data_dir,
            recovery: &resource_owner.config.recovery,
            device_io: resource_owner.resources.resource_governor.device_io(),
            page_codecs: &resource_owner.resources.page_codecs,
            proof_memory: &resource_owner.resources.proof_memory,
            envelope_memory,
            capacity_counters: &resource_owner.resources.recovery_pack_capacity,
            namespace_counters: resource_owner.resources.recovery_pack_namespace.as_ref(),
            #[cfg(feature = "fault-injection")]
            recovery_pack_reclaim_faults: &resource_owner.resources.recovery_pack_reclaim_faults,
            provider: &resource_owner.resources.provider,
            root: &resource_owner.resources.root,
        },
    )
}

fn execute_checkpoint_with_retirement_hook(
    database: &EncryptedDatabase,
    after_publication: impl FnOnce(),
) -> Result<Option<initialization::EncryptedCheckpointExecutionResult>> {
    database
        .runtime
        .execute_encrypted_checkpoint_with_retirement_hook(
            cognivium_wal::EncryptedWalRetentionPlanMode::Advance,
            initialization::EncryptedCheckpointExecutionResources {
                database_dir: &database.config.data_dir,
                recovery: &database.config.recovery,
                device_io: database.resources.resource_governor.device_io(),
                page_codecs: &database.resources.page_codecs,
                proof_memory: &database.resources.proof_memory,
                envelope_memory: &database.resources.recovery_pack_envelope_memory,
                capacity_counters: &database.resources.recovery_pack_capacity,
                namespace_counters: database.resources.recovery_pack_namespace.as_ref(),
                #[cfg(feature = "fault-injection")]
                recovery_pack_reclaim_faults: &database.resources.recovery_pack_reclaim_faults,
                provider: &database.resources.provider,
                root: &database.resources.root,
            },
            after_publication,
        )
}

fn execute_checkpoint_with_control_hook(
    database: &EncryptedDatabase,
    deadline: Deadline,
    cancel: &AtomicBool,
    after_publication: impl FnOnce(),
) -> Result<Option<initialization::EncryptedCheckpointExecutionResult>> {
    database
        .runtime
        .execute_encrypted_checkpoint_with_control_hook(
            cognivium_wal::EncryptedWalRetentionPlanMode::Advance,
            initialization::EncryptedCheckpointExecutionResources {
                database_dir: &database.config.data_dir,
                recovery: &database.config.recovery,
                device_io: database.resources.resource_governor.device_io(),
                page_codecs: &database.resources.page_codecs,
                proof_memory: &database.resources.proof_memory,
                envelope_memory: &database.resources.recovery_pack_envelope_memory,
                capacity_counters: &database.resources.recovery_pack_capacity,
                namespace_counters: database.resources.recovery_pack_namespace.as_ref(),
                #[cfg(feature = "fault-injection")]
                recovery_pack_reclaim_faults: &database.resources.recovery_pack_reclaim_faults,
                provider: &database.resources.provider,
                root: &database.resources.root,
            },
            deadline,
            cancel,
            after_publication,
        )
}

#[cfg(all(unix, feature = "fault-injection"))]
fn execute_checkpoint_with_phase_d_hooks(
    database: &EncryptedDatabase,
    after_publication: impl FnOnce(),
    after_wal_retirement: impl FnOnce(),
) -> Result<Option<initialization::EncryptedCheckpointExecutionResult>> {
    database
        .runtime
        .execute_encrypted_checkpoint_with_phase_d_hooks(
            cognivium_wal::EncryptedWalRetentionPlanMode::Advance,
            initialization::EncryptedCheckpointExecutionResources {
                database_dir: &database.config.data_dir,
                recovery: &database.config.recovery,
                device_io: database.resources.resource_governor.device_io(),
                page_codecs: &database.resources.page_codecs,
                proof_memory: &database.resources.proof_memory,
                envelope_memory: &database.resources.recovery_pack_envelope_memory,
                capacity_counters: &database.resources.recovery_pack_capacity,
                namespace_counters: database.resources.recovery_pack_namespace.as_ref(),
                #[cfg(feature = "fault-injection")]
                recovery_pack_reclaim_faults: &database.resources.recovery_pack_reclaim_faults,
                provider: &database.resources.provider,
                root: &database.resources.root,
            },
            after_publication,
            after_wal_retirement,
        )
}

fn encrypted_pack_files(database_dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<_> = fs::read_dir(database_dir.join("recovery-encrypted"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("PACK-") && name.ends_with(".cvpack.enc"))
        })
        .collect();
    files.sort();
    files
}

#[cfg(all(unix, feature = "fault-injection"))]
fn pause_phase_d_process(marker: &Path) -> ! {
    fs::write(marker, b"encrypted-checkpoint-phase-d-paused").unwrap();
    loop {
        thread::park();
    }
}

fn checkpoint_options(
    mode: EncryptedCheckpointMode,
    duration: Duration,
) -> EncryptedCheckpointOptions {
    EncryptedCheckpointOptions {
        mode,
        deadline: Deadline::after(duration),
    }
}

#[test]
fn public_checkpoint_preconditions_noop_and_report_are_stable_and_redacted() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = EncryptedDatabase::open(config, runtime).unwrap();
    let before = database.metrics().unwrap();
    let generates_before = provider.generate_count();
    let cancelled = AtomicBool::new(true);
    let error = database
        .checkpoint(
            checkpoint_options(EncryptedCheckpointMode::Advance, Duration::from_secs(5)),
            &cancelled,
        )
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "ENCRYPTED_CHECKPOINT_CANCELLED"
    ));
    let active = AtomicBool::new(false);
    assert!(matches!(
        database.checkpoint(
            checkpoint_options(EncryptedCheckpointMode::Advance, Duration::ZERO),
            &active,
        ),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(provider.generate_count(), generates_before);
    assert!(!target.join("recovery-encrypted").exists());
    let after_rejection = database.metrics().unwrap();
    assert_eq!(
        after_rejection.recovery_pack_capacity,
        before.recovery_pack_capacity
    );
    assert_eq!(
        after_rejection.recovery_pack_namespace,
        before.recovery_pack_namespace
    );

    let report = database
        .checkpoint(
            checkpoint_options(EncryptedCheckpointMode::Advance, Duration::from_secs(5)),
            &active,
        )
        .unwrap();
    assert_eq!(report.disposition, EncryptedCheckpointDisposition::NoOp);
    assert_eq!(report.checkpoint_seq, None);
    assert_eq!(report.candidate_physical_bytes, None);
    assert_eq!(report.interruption, EncryptedCheckpointInterruption::None);
    assert_eq!(report.wal, empty_checkpoint_retirement_report());
    assert_eq!(report.recovery_pack, empty_checkpoint_retirement_report());
    let json = serde_json::to_value(report).unwrap();
    assert_eq!(
        json,
        serde_json::json!({
            "disposition": "no_op",
            "checkpoint_seq": null,
            "candidate_physical_bytes": null,
            "interruption": "none",
            "wal": {
                "state": "complete",
                "deleted_objects": 0,
                "deleted_bytes": 0,
                "pending_objects": 0,
                "directory_sync_pending": false,
                "verified_active_key_only": false
            },
            "recovery_pack": {
                "state": "complete",
                "deleted_objects": 0,
                "deleted_bytes": 0,
                "pending_objects": 0,
                "directory_sync_pending": false,
                "verified_active_key_only": false
            }
        })
    );
    let debug = format!("{report:?}");
    assert!(!debug.contains(KEY_ID));
    assert!(!debug.contains(target.to_string_lossy().as_ref()));
}

#[test]
fn public_checkpoint_advance_and_refresh_report_authenticated_retirement() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let database = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "public-report-base",
                input("checkpoint:public-report-base"),
            )
            .unwrap()
            .commit_seq,
        1
    );
    let cancel = AtomicBool::new(false);
    let advanced = database
        .checkpoint(
            checkpoint_options(EncryptedCheckpointMode::Advance, SUCCESS_DEADLINE),
            &cancel,
        )
        .unwrap();
    assert_eq!(
        advanced.disposition,
        EncryptedCheckpointDisposition::Advanced
    );
    assert_eq!(advanced.checkpoint_seq, Some(1));
    assert!(
        advanced
            .candidate_physical_bytes
            .is_some_and(|bytes| bytes > 0)
    );
    assert_eq!(advanced.interruption, EncryptedCheckpointInterruption::None);
    for retirement in [advanced.wal, advanced.recovery_pack] {
        assert_eq!(
            retirement.state,
            EncryptedCheckpointRetirementState::Complete
        );
        assert!(retirement.verified_active_key_only);
    }

    let refreshed = database
        .checkpoint(
            checkpoint_options(EncryptedCheckpointMode::Refresh, SUCCESS_DEADLINE),
            &cancel,
        )
        .unwrap();
    assert_eq!(
        refreshed.disposition,
        EncryptedCheckpointDisposition::Refreshed
    );
    assert_eq!(refreshed.checkpoint_seq, Some(1));
    assert_eq!(
        refreshed.interruption,
        EncryptedCheckpointInterruption::None
    );
    assert_eq!(
        refreshed.wal.state,
        EncryptedCheckpointRetirementState::Complete
    );
    assert_eq!(
        refreshed.recovery_pack.state,
        EncryptedCheckpointRetirementState::Complete
    );
    assert!(refreshed.wal.verified_active_key_only);
    assert!(refreshed.recovery_pack.verified_active_key_only);
}

#[test]
fn public_checkpoint_busy_lease_and_phase_b_cancellation_are_retryable() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    database
        .ingest(
            "tenant-checkpoint",
            "public-phase-b-cancel",
            input("checkpoint:public-phase-b-cancel"),
        )
        .unwrap();
    let anchor_before = database
        .runtime
        .encrypted_checkpoint_anchor_for_test()
        .unwrap();

    provider.arm_recovery_pack_generate();
    let phase_cancel = Arc::new(AtomicBool::new(false));
    let phase_database = database.clone();
    let phase_cancel_owner = phase_cancel.clone();
    let phase = thread::spawn(move || {
        phase_database.checkpoint(
            EncryptedCheckpointOptions {
                mode: EncryptedCheckpointMode::Advance,
                deadline: Deadline::unbounded(),
            },
            &phase_cancel_owner,
        )
    });
    provider.wait_until_entered();
    let generates_while_gated = provider.generate_count();

    let deadline_error = database
        .checkpoint(
            checkpoint_options(EncryptedCheckpointMode::Advance, Duration::from_millis(40)),
            &AtomicBool::new(false),
        )
        .unwrap_err();
    assert!(matches!(deadline_error, Error::DeadlineExceeded));

    let waiting_cancel = Arc::new(AtomicBool::new(false));
    let waiting_database = database.clone();
    let waiting_cancel_owner = waiting_cancel.clone();
    let (waiting_result, waiting_receiver) = mpsc::channel();
    let waiting = thread::spawn(move || {
        let result = waiting_database.checkpoint(
            EncryptedCheckpointOptions {
                mode: EncryptedCheckpointMode::Advance,
                deadline: Deadline::unbounded(),
            },
            &waiting_cancel_owner,
        );
        waiting_result.send(result).unwrap();
    });
    thread::sleep(Duration::from_millis(50));
    assert!(matches!(
        waiting_receiver.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    waiting_cancel.store(true, Ordering::Release);
    let waiting_error = waiting_receiver
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap_err();
    waiting.join().unwrap();
    assert!(matches!(
        waiting_error,
        Error::Backpressure { ref code, .. } if code == "ENCRYPTED_CHECKPOINT_CANCELLED"
    ));
    assert_eq!(provider.generate_count(), generates_while_gated);

    phase_cancel.store(true, Ordering::Release);
    provider.release();
    let phase_error = match phase.join().unwrap() {
        Err(error) => error,
        Ok(_) => panic!("Phase B cancellation must reject before anchor publication"),
    };
    assert!(matches!(
        phase_error,
        Error::Backpressure { ref code, .. } if code == "ENCRYPTED_CHECKPOINT_CANCELLED"
    ));
    assert_eq!(
        database
            .runtime
            .encrypted_checkpoint_anchor_for_test()
            .unwrap(),
        anchor_before
    );

    let retry = database
        .checkpoint(
            EncryptedCheckpointOptions {
                mode: EncryptedCheckpointMode::Advance,
                deadline: Deadline::unbounded(),
            },
            &AtomicBool::new(false),
        )
        .unwrap();
    assert_eq!(retry.disposition, EncryptedCheckpointDisposition::Advanced);
    assert_eq!(retry.checkpoint_seq, Some(1));
}

#[test]
fn public_checkpoint_transaction_lock_waits_are_bounded_and_cancelable() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    database
        .ingest(
            "tenant-checkpoint",
            "public-lock-wait",
            input("checkpoint:public-lock-wait"),
        )
        .unwrap();
    let generates_before = provider.generate_count();
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let lock_database = database.clone();
    let lock_entered = entered.clone();
    let lock_release = release.clone();
    let owner = thread::spawn(move || {
        lock_database
            .runtime
            .hold_transaction_lock_with_hook_for_test(|| {
                lock_entered.wait();
                lock_release.wait();
            })
    });
    entered.wait();

    let deadline_error = database
        .checkpoint(
            checkpoint_options(EncryptedCheckpointMode::Advance, Duration::from_millis(40)),
            &AtomicBool::new(false),
        )
        .unwrap_err();
    assert!(matches!(deadline_error, Error::DeadlineExceeded));

    let cancel = Arc::new(AtomicBool::new(false));
    let waiting_database = database.clone();
    let waiting_cancel = cancel.clone();
    let (waiting_result, waiting_receiver) = mpsc::channel();
    let waiting = thread::spawn(move || {
        let result = waiting_database.checkpoint(
            EncryptedCheckpointOptions {
                mode: EncryptedCheckpointMode::Advance,
                deadline: Deadline::unbounded(),
            },
            &waiting_cancel,
        );
        waiting_result.send(result).unwrap();
    });
    thread::sleep(Duration::from_millis(50));
    assert!(matches!(
        waiting_receiver.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    cancel.store(true, Ordering::Release);
    let waiting_error = waiting_receiver
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap_err();
    waiting.join().unwrap();
    assert!(matches!(
        waiting_error,
        Error::Backpressure { ref code, .. } if code == "ENCRYPTED_CHECKPOINT_CANCELLED"
    ));
    assert_eq!(provider.generate_count(), generates_before);
    assert!(!target.join("recovery-encrypted").exists());

    release.wait();
    owner.join().unwrap().unwrap();
    assert_eq!(database.commit_seq().unwrap(), 1);
}

#[test]
fn public_checkpoint_waits_are_bounded_during_real_encrypted_backup() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let backup = parent.path().join("backup");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    database
        .ingest(
            "tenant-checkpoint",
            "backup-lock-base",
            input("checkpoint:backup-lock-base"),
        )
        .unwrap();
    let generates_before = provider.generate_count();
    provider.arm_next_decrypt();
    let backup_database = database.clone();
    let backup_path = backup.clone();
    let cleanup_provider = provider.clone();
    let backup_worker = ScopedWorker::new(
        thread::spawn(move || backup_database.backup(&backup_path)),
        move || cleanup_provider.disarm_decrypt_for_cleanup(),
        "real-encrypted-backup",
    );
    provider.wait_until_decrypt_entered();

    let deadline_error = database
        .checkpoint(
            checkpoint_options(EncryptedCheckpointMode::Advance, Duration::from_millis(40)),
            &AtomicBool::new(false),
        )
        .unwrap_err();
    assert!(
        matches!(deadline_error, Error::DeadlineExceeded),
        "original 40ms checkpoint during real encrypted backup returned {deadline_error:?}",
    );

    let cancel = Arc::new(AtomicBool::new(false));
    let waiting_database = database.clone();
    let waiting_cancel = cancel.clone();
    let cleanup_cancel = cancel.clone();
    let (waiting_result, waiting_receiver) = mpsc::channel();
    let waiting = ScopedWorker::new(
        thread::spawn(move || {
            let result = waiting_database.checkpoint(
                EncryptedCheckpointOptions {
                    mode: EncryptedCheckpointMode::Advance,
                    deadline: Deadline::unbounded(),
                },
                &waiting_cancel,
            );
            waiting_result.send(result).unwrap();
        }),
        move || cleanup_cancel.store(true, Ordering::Release),
        "waiting-checkpoint",
    );
    thread::sleep(Duration::from_millis(50));
    assert!(matches!(
        waiting_receiver.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    cancel.store(true, Ordering::Release);
    let waiting_error = waiting_receiver
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap_err();
    waiting.join().unwrap();
    assert!(matches!(
        waiting_error,
        Error::Backpressure { ref code, .. } if code == "ENCRYPTED_CHECKPOINT_CANCELLED"
    ));
    assert_eq!(provider.generate_count(), generates_before);
    assert!(!target.join("recovery-encrypted").exists());

    provider.release_decrypt();
    let manifest = backup_worker.join().unwrap().unwrap();
    assert_eq!(manifest.commit_seq, 1);
    let verified =
        cognivium_backup_local::verify(&backup, &cognivium_backup_local::BackupLimits::default())
            .unwrap();
    assert!(verified.valid);
    assert_eq!(verified.commit_seq, 1);
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "backup-lock-suffix",
                input("checkpoint:backup-lock-suffix"),
            )
            .unwrap()
            .commit_seq,
        2
    );
    let checkpoint = database
        .checkpoint(
            EncryptedCheckpointOptions {
                mode: EncryptedCheckpointMode::Advance,
                deadline: Deadline::unbounded(),
            },
            &AtomicBool::new(false),
        )
        .unwrap();
    assert_eq!(
        checkpoint.disposition,
        EncryptedCheckpointDisposition::Advanced
    );
    assert_eq!(checkpoint.checkpoint_seq, Some(2));
}

#[test]
fn checkpoint_cancellation_after_publication_commits_anchor_and_skips_retirement() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    database
        .ingest(
            "tenant-checkpoint",
            "post-publication-cancel",
            input("checkpoint:post-publication-cancel"),
        )
        .unwrap();
    let cancel = AtomicBool::new(false);
    let result =
        execute_checkpoint_with_control_hook(&database, Deadline::unbounded(), &cancel, || {
            cancel.store(true, Ordering::Release)
        })
        .unwrap()
        .unwrap();
    assert_eq!(
        result.interruption,
        EncryptedCheckpointInterruption::Cancelled
    );
    assert!(result.wal_retirement.is_skipped_pending());
    assert!(result.pack_retirement.is_skipped_pending());
    assert!(
        database
            .runtime
            .encrypted_checkpoint_anchor_for_test()
            .unwrap()
            .0
            .is_some()
    );
    assert_eq!(database.commit_seq().unwrap(), 1);
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 1);
}

#[test]
#[cfg(all(unix, feature = "fault-injection"))]
#[ignore = "owned encrypted checkpoint child; explicit process matrix only"]
fn public_checkpoint_phase_d_process_child() {
    let Some(target) = std::env::var_os("COGNIVIUM_CHECKPOINT_PHASE_D_ROOT") else {
        return;
    };
    let target = PathBuf::from(target);
    assert!(target.is_absolute());
    let marker = PathBuf::from(std::env::var_os("COGNIVIUM_CHECKPOINT_PHASE_D_MARKER").unwrap());
    let boundary: usize = std::env::var("COGNIVIUM_CHECKPOINT_PHASE_D_BOUNDARY")
        .unwrap()
        .parse()
        .unwrap();
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let database = EncryptedDatabase::open(config, runtime).unwrap();
    match boundary {
        0 => {
            let _ = execute_checkpoint_with_phase_d_hooks(
                &database,
                || pause_phase_d_process(&marker),
                || {},
            );
        }
        1..=4 => {
            database
                .runtime
                .encrypted_checkpoint_fault_controller_for_test()
                .unwrap()
                .arm_pause(
                    PHASE_D_WAL_POINTS[boundary - 1],
                    1,
                    marker,
                    b"encrypted-checkpoint-wal-retirement".to_vec(),
                )
                .unwrap();
            let _ = database.checkpoint(
                EncryptedCheckpointOptions {
                    mode: EncryptedCheckpointMode::Advance,
                    deadline: Deadline::unbounded(),
                },
                &AtomicBool::new(false),
            );
        }
        5 => {
            let _ = execute_checkpoint_with_phase_d_hooks(
                &database,
                || {},
                || pause_phase_d_process(&marker),
            );
        }
        _ => panic!("unknown encrypted checkpoint Phase D boundary"),
    }
    panic!("encrypted checkpoint Phase D child did not pause");
}

#[test]
#[cfg(all(unix, feature = "fault-injection"))]
fn public_checkpoint_phase_d_term_kill_matrix_reopens_and_converges() {
    for boundary in 0..=5 {
        for mode in ["term", "kill"] {
            let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let target = parent.path().join("database");
            let config = DatabaseConfig::new(&target).with_encryption(
                DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
            );
            let runtime = DatabaseRuntime::default()
                .with_encryption_key_provider(Arc::new(Provider::default()))
                .unwrap();
            let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
            assert_eq!(
                database
                    .ingest(
                        "tenant-checkpoint",
                        "phase-d-process-base",
                        input("checkpoint:phase-d-process-base"),
                    )
                    .unwrap()
                    .commit_seq,
                1
            );
            drop(database);

            let target = target.canonicalize().unwrap();
            let marker = parent.path().join("phase-d-paused");
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    PHASE_D_PROCESS_CHILD,
                    "--exact",
                    "--ignored",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env("COGNIVIUM_CHECKPOINT_PHASE_D_ROOT", &target)
                .env(
                    "COGNIVIUM_CHECKPOINT_PHASE_D_BOUNDARY",
                    boundary.to_string(),
                )
                .env("COGNIVIUM_CHECKPOINT_PHASE_D_MARKER", &marker)
                .stdout(Stdio::null())
                .stderr(Stdio::inherit());
            let mut child = ChildGuard(command.spawn().unwrap());
            wait_for_pause_marker(&mut child, &marker).unwrap();
            let status = signal_and_wait(
                &mut child,
                if mode == "term" {
                    ChildSignal::Terminate
                } else {
                    ChildSignal::Kill
                },
            )
            .unwrap();
            assert_eq!(
                status.signal(),
                Some(if mode == "term" { 15 } else { 9 }),
                "boundary={boundary} mode={mode}"
            );

            let reopened = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
            assert_eq!(reopened.commit_seq().unwrap(), 1);
            let (anchor, epoch) = reopened
                .runtime
                .encrypted_checkpoint_anchor_for_test()
                .unwrap();
            assert_eq!(anchor.map(|anchor| anchor.commit_seq), Some(1));
            assert!(epoch.is_some_and(|epoch| epoch > 0));
            assert_eq!(encrypted_pack_files(&target).len(), 1);
            assert!(
                fs::read_dir(target.join("recovery-encrypted"))
                    .unwrap()
                    .all(|entry| !entry
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .starts_with(".PACK-"))
            );
            assert_eq!(
                reopened
                    .ingest(
                        "tenant-checkpoint",
                        "phase-d-process-suffix",
                        input("checkpoint:phase-d-process-suffix"),
                    )
                    .unwrap()
                    .commit_seq,
                2
            );
            let converged = reopened
                .checkpoint(
                    EncryptedCheckpointOptions {
                        mode: EncryptedCheckpointMode::Advance,
                        deadline: Deadline::unbounded(),
                    },
                    &AtomicBool::new(false),
                )
                .unwrap();
            assert_eq!(converged.checkpoint_seq, Some(2));
            assert_eq!(encrypted_pack_files(&target).len(), 1);
            println!("ENCRYPTED_CHECKPOINT_PHASE_D boundary={boundary} mode={mode} head=2");
        }
    }
}

#[test]
#[cfg(all(unix, feature = "fault-injection"))]
#[ignore = "owned encrypted RecoveryPack reclaim child; explicit process matrix only"]
fn public_checkpoint_pack_reclaim_process_child() {
    let Some(target) = std::env::var_os("COGNIVIUM_CHECKPOINT_PACK_RECLAIM_ROOT") else {
        return;
    };
    let target = PathBuf::from(target);
    assert!(target.is_absolute());
    let point = PACK_RECLAIM_POINTS[std::env::var("COGNIVIUM_CHECKPOINT_PACK_RECLAIM_POINT")
        .unwrap()
        .parse::<usize>()
        .unwrap()];
    let marker =
        PathBuf::from(std::env::var_os("COGNIVIUM_CHECKPOINT_PACK_RECLAIM_MARKER").unwrap());
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let database = EncryptedDatabase::open(config, runtime).unwrap();
    database
        .resources
        .recovery_pack_reclaim_faults
        .arm_pause(
            point,
            1,
            marker,
            b"encrypted-checkpoint-pack-reclaim".to_vec(),
        )
        .unwrap();
    let _ = database.checkpoint(
        EncryptedCheckpointOptions {
            mode: EncryptedCheckpointMode::Advance,
            deadline: Deadline::unbounded(),
        },
        &AtomicBool::new(false),
    );
    panic!("encrypted RecoveryPack reclaim child did not pause");
}

#[test]
#[cfg(all(unix, feature = "fault-injection"))]
fn public_checkpoint_pack_reclaim_term_kill_matrix_reopens_and_converges() {
    for (point_index, point) in PACK_RECLAIM_POINTS.iter().enumerate() {
        for mode in ["term", "kill"] {
            let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let target = parent.path().join("database");
            let config = DatabaseConfig::new(&target).with_encryption(
                DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
            );
            let runtime = DatabaseRuntime::default()
                .with_encryption_key_provider(Arc::new(Provider::default()))
                .unwrap();
            let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
            assert_eq!(
                database
                    .ingest(
                        "tenant-checkpoint",
                        "pack-reclaim-base",
                        input("checkpoint:pack-reclaim-base"),
                    )
                    .unwrap()
                    .commit_seq,
                1
            );
            let base = database
                .checkpoint(
                    EncryptedCheckpointOptions {
                        mode: EncryptedCheckpointMode::Advance,
                        deadline: Deadline::unbounded(),
                    },
                    &AtomicBool::new(false),
                )
                .unwrap();
            assert_eq!(base.checkpoint_seq, Some(1));
            assert_eq!(encrypted_pack_files(&target).len(), 1);
            assert_eq!(
                database
                    .ingest(
                        "tenant-checkpoint",
                        "pack-reclaim-pending",
                        input("checkpoint:pack-reclaim-pending"),
                    )
                    .unwrap()
                    .commit_seq,
                2
            );
            drop(database);

            let target = target.canonicalize().unwrap();
            let marker = parent.path().join("pack-reclaim-paused");
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    PACK_RECLAIM_PROCESS_CHILD,
                    "--exact",
                    "--ignored",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env("COGNIVIUM_CHECKPOINT_PACK_RECLAIM_ROOT", &target)
                .env(
                    "COGNIVIUM_CHECKPOINT_PACK_RECLAIM_POINT",
                    point_index.to_string(),
                )
                .env("COGNIVIUM_CHECKPOINT_PACK_RECLAIM_MARKER", &marker)
                .stdout(Stdio::null())
                .stderr(Stdio::inherit());
            let mut child = ChildGuard(command.spawn().unwrap());
            wait_for_pause_marker(&mut child, &marker).unwrap();
            let status = signal_and_wait(
                &mut child,
                if mode == "term" {
                    ChildSignal::Terminate
                } else {
                    ChildSignal::Kill
                },
            )
            .unwrap();
            assert_eq!(
                status.signal(),
                Some(if mode == "term" { 15 } else { 9 }),
                "point={point:?} mode={mode}"
            );

            let reopened = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
            assert_eq!(reopened.commit_seq().unwrap(), 2);
            let (anchor, epoch) = reopened
                .runtime
                .encrypted_checkpoint_anchor_for_test()
                .unwrap();
            assert_eq!(anchor.map(|anchor| anchor.commit_seq), Some(2));
            assert!(epoch.is_some_and(|epoch| epoch > 0));
            assert_eq!(encrypted_pack_files(&target).len(), 1);
            assert!(
                fs::read_dir(target.join("recovery-encrypted"))
                    .unwrap()
                    .all(|entry| !entry
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .starts_with(".PACK-"))
            );
            assert_eq!(
                reopened
                    .ingest(
                        "tenant-checkpoint",
                        "pack-reclaim-suffix",
                        input("checkpoint:pack-reclaim-suffix"),
                    )
                    .unwrap()
                    .commit_seq,
                3
            );
            let converged = reopened
                .checkpoint(
                    EncryptedCheckpointOptions {
                        mode: EncryptedCheckpointMode::Advance,
                        deadline: Deadline::unbounded(),
                    },
                    &AtomicBool::new(false),
                )
                .unwrap();
            assert_eq!(converged.checkpoint_seq, Some(3));
            assert_eq!(encrypted_pack_files(&target).len(), 1);
            println!("ENCRYPTED_CHECKPOINT_PACK_RECLAIM point={point:?} mode={mode} head=3");
        }
    }
}

#[test]
fn production_owner_executes_phase_b_without_blocking_commits() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = Arc::new(EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap());

    let generates_before_empty = provider.generate_count();
    assert!(
        database
            .checkpoint_internal(cognivium_wal::EncryptedWalRetentionPlanMode::Advance)
            .unwrap()
            .is_none()
    );
    assert_eq!(provider.generate_count(), generates_before_empty);
    assert!(!target.join("recovery-encrypted").exists());
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "checkpoint-production-base",
                input("checkpoint:production-base"),
            )
            .unwrap()
            .commit_seq,
        1
    );

    provider.arm_recovery_pack_generate();
    let checkpoint_database = database.clone();
    let checkpoint = thread::spawn(move || {
        checkpoint_database
            .checkpoint_internal(cognivium_wal::EncryptedWalRetentionPlanMode::Advance)
    });
    provider.wait_until_entered();
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "checkpoint-production-suffix",
                input("checkpoint:production-suffix"),
            )
            .unwrap()
            .commit_seq,
        2
    );
    // The public maintenance facade intentionally returns `None` without
    // entering the runtime when both optional maintenance features are
    // disabled. Exercise the shared runtime lease directly here.
    let busy = match database.runtime.run_background_maintenance() {
        Err(error) => error,
        Ok(_) => panic!("checkpoint must hold the shared maintenance lease"),
    };
    assert!(matches!(
        busy,
        Error::Backpressure { ref code, .. } if code == "ENCRYPTED_MAINTENANCE_BUSY"
    ));
    provider.release();
    let result = checkpoint.join().unwrap().unwrap().unwrap();
    assert_eq!(result.head, 1);
    assert_eq!(
        result.mode,
        cognivium_wal::EncryptedWalRetentionPlanMode::Advance
    );
    assert!(result.retention_epoch > 0);
    assert!(result.candidate_physical_bytes > 0);
    assert!(result.wal_retirement.is_complete());
    assert!(result.wal_retirement.deleted_files > 0);
    assert!(result.pack_retirement.is_complete());
    assert_eq!(encrypted_pack_files(&target).len(), 1);
    assert_eq!(database.commit_seq().unwrap(), 2);

    let second = database
        .checkpoint_internal(cognivium_wal::EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    assert_eq!(second.head, 2);
    assert!(second.wal_retirement.is_complete());
    assert!(second.wal_retirement.deleted_files > 0);
    assert!(second.pack_retirement.is_complete());
    assert_eq!(second.pack_retirement.deleted_files, 1);
    assert_eq!(encrypted_pack_files(&target).len(), 1);

    let metrics = database.metrics().unwrap();
    assert_eq!(metrics.recovery_pack_envelope_memory.used, 0);
    assert_eq!(
        metrics.recovery_pack_envelope_memory.limit,
        cognivium_recovery_pack_local::ENCRYPTED_PACK_CHECKPOINT_ENVELOPE_MEMORY_HARD_BYTES
    );
    assert!(metrics.recovery_pack_capacity.namespace_admissions > 0);
    assert!(metrics.recovery_pack_capacity.growth_admissions > 0);
    assert!(metrics.recovery_pack_namespace.inventory_scan_passes > 0);
    assert!(metrics.recovery_pack_namespace.verified_opens > 0);
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 2);
}

#[test]
fn checkpoint_rejects_cross_database_resources_before_kms_or_namespace_work() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let first_target = parent.path().join("first");
    let second_target = parent.path().join("second");
    let first_config = DatabaseConfig::new(&first_target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let second_config = DatabaseConfig::new(&second_target)
        .with_encryption(DatabaseEncryptionConfig::new([103; 16], [104; 16], KEY_ID).unwrap());
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let first = EncryptedDatabase::open(first_config, runtime.clone()).unwrap();
    let second = EncryptedDatabase::open(second_config, runtime).unwrap();
    assert_eq!(
        first
            .ingest(
                "tenant-checkpoint",
                "checkpoint-resource-binding",
                input("checkpoint:resource-binding"),
            )
            .unwrap()
            .commit_seq,
        1
    );

    let generates_before = provider.generate_count();
    let error = match execute_checkpoint_with_resources(
        &first,
        &second,
        &second.resources.recovery_pack_envelope_memory,
    ) {
        Err(error) => error,
        Ok(_) => panic!("cross-database checkpoint resources must be rejected"),
    };
    assert!(matches!(
        error,
        Error::InvalidInput(ref message)
            if message == "encrypted checkpoint execution resources differ from live owner"
    ));
    assert_eq!(provider.generate_count(), generates_before);
    assert!(!first_target.join("recovery-encrypted").exists());
    assert!(!second_target.join("recovery-encrypted").exists());
    assert_eq!(first.commit_seq().unwrap(), 1);
}

#[test]
fn checkpoints_keep_database_directories_and_counters_isolated() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let first_target = parent.path().join("first");
    let second_target = parent.path().join("second");
    let first_config = DatabaseConfig::new(&first_target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let second_config = DatabaseConfig::new(&second_target)
        .with_encryption(DatabaseEncryptionConfig::new([103; 16], [104; 16], KEY_ID).unwrap());
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let first = EncryptedDatabase::open(first_config, runtime.clone()).unwrap();
    let second = EncryptedDatabase::open(second_config, runtime).unwrap();
    for (database, idempotency) in [(&first, "isolated-first"), (&second, "isolated-second")] {
        assert_eq!(
            database
                .ingest(
                    "tenant-checkpoint",
                    idempotency,
                    input(&format!("checkpoint:{idempotency}")),
                )
                .unwrap()
                .commit_seq,
            1
        );
    }
    let second_before = second.metrics().unwrap();

    let first_checkpoint = first
        .checkpoint_internal(cognivium_wal::EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    assert!(first_checkpoint.wal_retirement.is_complete());
    assert!(first_checkpoint.pack_retirement.is_complete());
    assert_eq!(encrypted_pack_files(&first_target).len(), 1);
    assert!(!second_target.join("recovery-encrypted").exists());
    let second_after_first = second.metrics().unwrap();
    assert_eq!(
        second_after_first.recovery_pack_capacity,
        second_before.recovery_pack_capacity
    );
    assert_eq!(
        second_after_first.recovery_pack_namespace,
        second_before.recovery_pack_namespace
    );

    let second_checkpoint = second
        .checkpoint_internal(cognivium_wal::EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    assert!(second_checkpoint.wal_retirement.is_complete());
    assert!(second_checkpoint.pack_retirement.is_complete());
    assert_eq!(encrypted_pack_files(&second_target).len(), 1);
    assert_eq!(encrypted_pack_files(&first_target).len(), 1);
    assert!(
        second
            .metrics()
            .unwrap()
            .recovery_pack_namespace
            .inventory_scan_passes
            > second_before.recovery_pack_namespace.inventory_scan_passes
    );
}

#[test]
fn checkpoint_memory_backpressure_preserves_anchor_and_allows_retry() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "checkpoint-memory-pressure",
                input("checkpoint:memory-pressure"),
            )
            .unwrap()
            .commit_seq,
        1
    );
    let anchor_before = database
        .runtime
        .encrypted_checkpoint_anchor_for_test()
        .unwrap();
    let constrained_memory = cognivium_common::SharedMemoryBudget::new(1);

    let error = match execute_checkpoint_with_resources(&database, &database, &constrained_memory) {
        Err(error) => error,
        Ok(_) => panic!("undersized envelope memory must reject the checkpoint"),
    };
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "RECOVERY_PACK_ENCRYPTION_RETRY"
    ));
    assert_eq!(constrained_memory.usage().used, 0);
    assert_eq!(
        database
            .runtime
            .encrypted_checkpoint_anchor_for_test()
            .unwrap(),
        anchor_before
    );
    assert_eq!(database.commit_seq().unwrap(), 1);

    let checkpoint = database
        .checkpoint_internal(cognivium_wal::EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint.head, 1);
    assert!(
        database
            .runtime
            .encrypted_checkpoint_anchor_for_test()
            .unwrap()
            .0
            .is_some()
    );
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 1);
}

#[test]
fn checkpoint_refresh_retires_predecessor_pack_and_reopens() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "refresh-base",
                input("checkpoint:refresh-base"),
            )
            .unwrap()
            .commit_seq,
        1
    );
    let first = database
        .checkpoint_internal(cognivium_wal::EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    assert!(first.wal_retirement.is_complete());
    assert!(first.pack_retirement.is_complete());
    let refreshed = database
        .checkpoint_internal(cognivium_wal::EncryptedWalRetentionPlanMode::Refresh)
        .unwrap()
        .unwrap();
    assert_eq!(refreshed.head, 1);
    assert_eq!(
        refreshed.mode,
        cognivium_wal::EncryptedWalRetentionPlanMode::Refresh
    );
    assert!(refreshed.wal_retirement.is_complete());
    assert!(refreshed.pack_retirement.is_complete());
    assert_eq!(refreshed.pack_retirement.deleted_files, 1);
    assert_eq!(encrypted_pack_files(&target).len(), 1);
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "refresh-after",
                input("checkpoint:refresh-after"),
            )
            .unwrap()
            .commit_seq,
        2
    );
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 2);
    assert_eq!(encrypted_pack_files(&target).len(), 1);
}

#[cfg(feature = "fault-injection")]
#[test]
fn checkpoint_wal_retirement_failure_skips_pack_without_rolling_back_anchor() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "retirement-fault-base",
                input("checkpoint:retirement-fault-base"),
            )
            .unwrap()
            .commit_seq,
        1
    );
    let first = database
        .checkpoint_internal(cognivium_wal::EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    assert!(first.wal_retirement.is_complete());
    assert!(first.pack_retirement.is_complete());
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "retirement-fault-second",
                input("checkpoint:retirement-fault-second"),
            )
            .unwrap()
            .commit_seq,
        2
    );
    database
        .runtime
        .encrypted_checkpoint_fault_controller_for_test()
        .unwrap()
        .arm(
            cognivium_wal::FaultPoint::V4ReclaimBeforeDelete,
            1,
            cognivium_wal::FaultAction::Error,
        )
        .unwrap();

    let second = database
        .checkpoint_internal(cognivium_wal::EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    assert_eq!(second.head, 2);
    assert!(second.wal_retirement.is_operator_required());
    assert!(second.pack_retirement.is_skipped_pending());
    assert_eq!(encrypted_pack_files(&target).len(), 2);
    assert_eq!(
        database
            .runtime
            .encrypted_checkpoint_anchor_for_test()
            .unwrap()
            .0
            .unwrap()
            .commit_seq,
        2
    );
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "retirement-fault-after",
                input("checkpoint:retirement-fault-after"),
            )
            .unwrap()
            .commit_seq,
        3
    );
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 3);
    assert_eq!(encrypted_pack_files(&target).len(), 1);
}

#[cfg(feature = "fault-injection")]
#[test]
fn checkpoint_retries_wal_directory_sync_debt_before_pack_cleanup() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "retirement-sync-base",
                input("checkpoint:retirement-sync-base"),
            )
            .unwrap()
            .commit_seq,
        1
    );
    let faults = database
        .runtime
        .encrypted_checkpoint_fault_controller_for_test()
        .unwrap();
    faults
        .arm(
            cognivium_wal::FaultPoint::V4ExactReclaimBeforeDirectorySync,
            1,
            cognivium_wal::FaultAction::Error,
        )
        .unwrap();

    let checkpoint = database
        .checkpoint_internal(cognivium_wal::EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    assert!(faults.was_triggered());
    assert!(checkpoint.wal_retirement.is_complete());
    assert!(checkpoint.wal_retirement.deleted_files > 0);
    assert!(!checkpoint.wal_retirement.directory_sync_pending);
    assert!(checkpoint.pack_retirement.is_complete());
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "retirement-sync-after",
                input("checkpoint:retirement-sync-after"),
            )
            .unwrap()
            .commit_seq,
        2
    );
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 2);
}

#[test]
fn checkpoint_pack_unknown_member_is_zero_delete_operator_debt() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "pack-unknown-base",
                input("checkpoint:pack-unknown-base"),
            )
            .unwrap()
            .commit_seq,
        1
    );
    database
        .checkpoint_internal(cognivium_wal::EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "pack-unknown-second",
                input("checkpoint:pack-unknown-second"),
            )
            .unwrap()
            .commit_seq,
        2
    );
    let unknown = target.join("recovery-encrypted/unexpected.member");
    let hook_unknown = unknown.clone();
    let second = execute_checkpoint_with_retirement_hook(&database, move || {
        fs::write(hook_unknown, b"preserve").unwrap();
    })
    .unwrap()
    .unwrap();

    assert!(second.wal_retirement.is_complete());
    assert!(second.pack_retirement.is_operator_required());
    assert_eq!(second.pack_retirement.deleted_files, 0);
    assert_eq!(encrypted_pack_files(&target).len(), 2);
    assert_eq!(fs::read(&unknown).unwrap(), b"preserve");
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "pack-unknown-after",
                input("checkpoint:pack-unknown-after"),
            )
            .unwrap()
            .commit_seq,
        3
    );
    fs::remove_file(unknown).unwrap();
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 3);
    assert_eq!(encrypted_pack_files(&target).len(), 1);
}

#[test]
fn checkpoint_active_pack_tamper_is_zero_delete_operator_debt() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let database = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "pack-tamper-base",
                input("checkpoint:pack-tamper-base"),
            )
            .unwrap()
            .commit_seq,
        1
    );
    database
        .checkpoint_internal(cognivium_wal::EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "pack-tamper-second",
                input("checkpoint:pack-tamper-second"),
            )
            .unwrap()
            .commit_seq,
        2
    );
    let hook_target = target.clone();
    let second = execute_checkpoint_with_retirement_hook(&database, move || {
        let active = encrypted_pack_files(&hook_target).pop().unwrap();
        fs::write(active, b"tampered active ciphertext").unwrap();
    })
    .unwrap()
    .unwrap();

    assert!(second.wal_retirement.is_complete());
    assert!(second.pack_retirement.is_operator_required());
    assert_eq!(second.pack_retirement.deleted_files, 0);
    assert_eq!(encrypted_pack_files(&target).len(), 2);
    assert_eq!(
        database
            .ingest(
                "tenant-checkpoint",
                "pack-tamper-after",
                input("checkpoint:pack-tamper-after"),
            )
            .unwrap()
            .commit_seq,
        3
    );
}
