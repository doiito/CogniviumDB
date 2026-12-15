use crate::engine::test_tempdir as tempfile;
use std::{
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError,
};
use cognivium_wal::EncryptedWalRetentionPlanMode;
use zeroize::Zeroizing;

use super::*;
use crate::model::ObservationInput;

#[cfg(unix)]
#[path = "history_checkpoint/owned_source.rs"]
mod owned_source;

#[test]
fn phase_a_final_parent_decrypts_release_transaction_mutex_and_fence_stale_publication() {
    for offset in 1..=4 {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let config = DatabaseConfig::new(directory.path());
        let provider = Arc::new(BlockingProvider::default());
        let runtime = Arc::new(open_runtime(&config, provider.clone()));
        runtime
            .ingest(
                "tenant-checkpoint",
                "final-auth-first",
                input("final-auth:first"),
            )
            .unwrap();
        provider.arm_final_parent_decrypt(offset);
        let checkpoint_runtime = runtime.clone();
        let checkpoint = thread::spawn(move || {
            checkpoint_runtime
                .capture_encrypted_checkpoint_phase_a(EncryptedWalRetentionPlanMode::Advance)
        });
        provider.wait_until_entered();
        let (sender, receiver) = mpsc::channel();
        let writer_runtime = runtime.clone();
        let writer = thread::spawn(move || {
            sender
                .send(writer_runtime.ingest(
                    "tenant-checkpoint",
                    "final-auth-concurrent",
                    input("final-auth:concurrent"),
                ))
                .unwrap();
        });
        let committed = match receiver.recv_timeout(Duration::from_secs(5)) {
            Ok(result) => result.unwrap(),
            Err(error) => {
                provider.release();
                let _ = checkpoint.join();
                let _ = writer.join();
                panic!("final parent decrypt {offset} held transaction mutex: {error}");
            }
        };
        assert_eq!(committed.commit_seq, 2);
        provider.release();
        writer.join().unwrap();
        let error = match checkpoint.join().unwrap() {
            Err(error) => error,
            Ok(_) => panic!("final parent decrypt {offset} allowed stale publication"),
        };
        assert!(
            matches!(error, Error::Backpressure { ref code, .. } if code == "ENCRYPTED_WAL_FREEZE_STALE")
        );
        assert_eq!(runtime.heads().unwrap(), (2, 2, 2));
        let phase = runtime
            .capture_encrypted_checkpoint_phase_a(EncryptedWalRetentionPlanMode::Advance)
            .unwrap()
            .unwrap();
        assert_eq!(phase.head(), 2);
    }
}

#[derive(Default)]
struct BlockingProvider {
    inner: FakeProvider,
    pause: Mutex<PauseState>,
    changed: Condvar,
    remaining_wal_failures: AtomicUsize,
    decrypts: AtomicUsize,
    pause_decrypt_at: AtomicUsize,
}

#[derive(Default)]
struct PauseState {
    armed: bool,
    entered: bool,
    released: bool,
}

impl BlockingProvider {
    fn arm_final_parent_decrypt(&self, offset: usize) {
        let mut state = self.pause.lock().unwrap();
        assert!(!state.armed && !state.entered);
        state.released = false;
        self.pause_decrypt_at.store(
            self.decrypts.load(Ordering::SeqCst) + 2 + offset,
            Ordering::SeqCst,
        );
    }
    fn arm_next_wal_generate(&self) {
        let mut state = self.pause.lock().unwrap();
        assert!(!state.armed && !state.entered);
        state.armed = true;
        state.released = false;
    }

    fn wait_until_entered(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut state = self.pause.lock().unwrap();
        while !state.entered {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "KMS generate pause was not reached");
            let (next, timeout) = self.changed.wait_timeout(state, remaining).unwrap();
            state = next;
            assert!(
                state.entered || !timeout.timed_out(),
                "KMS generate pause timed out"
            );
        }
    }

    fn release(&self) {
        let mut state = self.pause.lock().unwrap();
        assert!(state.entered);
        state.released = true;
        self.changed.notify_all();
    }

    fn generate_count(&self) -> usize {
        self.inner.generates.load(Ordering::SeqCst)
    }

    fn fail_next_wal_generates(&self, count: usize) {
        assert!(count != 0);
        self.remaining_wal_failures
            .compare_exchange(0, count, Ordering::SeqCst, Ordering::SeqCst)
            .expect("WAL generation failures already armed");
    }

    fn remaining_wal_failures(&self) -> usize {
        self.remaining_wal_failures.load(Ordering::SeqCst)
    }
}

impl KeyProvider for BlockingProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if context[64] == ObjectKind::Wal as u8 {
            let mut state = self.pause.lock().unwrap();
            if state.armed {
                state.armed = false;
                state.entered = true;
                self.changed.notify_all();
                while !state.released {
                    state = self.changed.wait(state).unwrap();
                }
                state.entered = false;
                state.released = false;
            }
            if self
                .remaining_wal_failures
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok()
            {
                return Err(KeyProviderError::Unavailable);
            }
        }
        self.inner.generate_data_key(expected_key_id, context)
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        let ordinal = self.decrypts.fetch_add(1, Ordering::SeqCst) + 1;
        if self.pause_decrypt_at.load(Ordering::SeqCst) == ordinal {
            let mut state = self.pause.lock().unwrap();
            state.entered = true;
            self.changed.notify_all();
            while !state.released {
                state = self.changed.wait(state).unwrap();
            }
            state.entered = false;
            state.released = false;
        }
        self.inner
            .decrypt_data_key(expected_key_id, wrapped_key, context)
    }
}

fn open_runtime(
    config: &DatabaseConfig,
    provider: Arc<BlockingProvider>,
) -> EncryptedDatabaseRuntime {
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let replayed = EncryptedBootstrap::open_replayed_for_runtime(
        config,
        resources(governor(), provider, DATABASE_ID),
        replay_resources(config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let index_memory = IndexMemoryRuntime::isolated(64 * 1024 * 1024);
    let metadata_memory = SharedMemoryBudget::new(64 * 1024);
    let paged_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let paged_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            SharedMemoryBudget::new(16 * 1024 * 1024),
        )
        .unwrap()
}

fn input(subject: &str) -> ObservationInput {
    let mut input = crate::engine::tests::input();
    input.subject = subject.into();
    input
}

pub(super) fn prove_phase_candidate(
    phase: &crate::engine::recovery_pack::encrypted_anchor::checkpoint::EncryptedCheckpointPhaseA,
    database_dir: &std::path::Path,
    config: &DatabaseConfig,
    provider: &dyn KeyProvider,
    governor: &DeviceIoGovernor,
) -> crate::engine::recovery_pack::encrypted_anchor::checkpoint::VerifiedEncryptedCheckpointCandidate
{
    let codecs = PageCodecRuntime::isolated_with_builtins();
    let pack_memory = SharedMemoryBudget::new(2 * 1024 * 1024);
    let allowed = [KEY_ID];
    let read = EncryptedPackReadContext {
        provider,
        expected: EncryptedPackReadExpectation {
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            generation: phase.history().retention_epoch(),
            allowed_key_ids: &allowed,
        },
        memory: &pack_memory,
    };
    let candidate =
        crate::engine::recovery_pack::encrypted_anchor::checkpoint::publish_verified_candidate(
            phase.history(),
            database_dir,
            &config.recovery.pack,
            RecoveryPackResources::new(governor, IoContext::commit_recovery(), &codecs),
            RecoveryPackResources::new(governor, IoContext::maintenance(), &codecs),
            read,
            EncryptedPackWriteContext {
                provider,
                active_key_id: KEY_ID,
                database_id: DATABASE_ID,
                security_domain: SECURITY_DOMAIN,
                generation: phase.history().retention_epoch(),
                memory: &pack_memory,
            },
        )
        .unwrap();
    let proof_limit = RecoveryProofMemory::required_limit(&config.recovery).unwrap();
    let proof_memory =
        RecoveryProofMemory::from_budget(SharedMemoryBudget::new(proof_limit), &config.recovery)
            .unwrap();
    crate::engine::recovery_pack::encrypted_anchor::checkpoint::prove_candidate(
        phase.history(),
        candidate,
        database_dir,
        phase.storage(),
        crate::engine::recovery_pack::encrypted_anchor::checkpoint::EncryptedCheckpointProofResources {
            recovery: &config.recovery,
            page_codecs: codecs.clone(),
            proof_memory,
            pack: RecoveryPackResources::new(
                governor,
                IoContext::commit_recovery(),
                &codecs,
            ),
            read,
        },
    )
    .unwrap()
}

#[test]
fn phase_a_prepares_keys_without_transaction_lock_and_retries_stale_parent() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(BlockingProvider::default());
    let runtime = Arc::new(open_runtime(&config, provider.clone()));

    let empty_generates = provider.generate_count();
    assert!(
        runtime
            .capture_encrypted_checkpoint_phase_a(EncryptedWalRetentionPlanMode::Advance)
            .unwrap()
            .is_none()
    );
    assert_eq!(provider.generate_count(), empty_generates);
    assert_eq!(
        runtime
            .ingest("tenant-checkpoint", "phase-a-first", input("phase-a:first"))
            .unwrap()
            .commit_seq,
        1
    );

    provider.arm_next_wal_generate();
    let checkpoint_runtime = runtime.clone();
    let checkpoint = thread::spawn(move || {
        checkpoint_runtime
            .capture_encrypted_checkpoint_phase_a(EncryptedWalRetentionPlanMode::Advance)
    });
    provider.wait_until_entered();

    let (commit_tx, commit_rx) = mpsc::channel();
    let commit_runtime = runtime.clone();
    let commit = thread::spawn(move || {
        let result = commit_runtime.ingest(
            "tenant-checkpoint",
            "phase-a-during-kms",
            input("phase-a:during-kms"),
        );
        commit_tx.send(result).unwrap();
    });
    let committed = match commit_rx.recv_timeout(Duration::from_secs(5)) {
        Ok(result) => result.unwrap(),
        Err(error) => {
            provider.release();
            let _ = checkpoint.join();
            let _ = commit.join();
            panic!("foreground commit was blocked by KMS preparation: {error}");
        }
    };
    assert_eq!(committed.commit_seq, 2);
    provider.release();
    commit.join().unwrap();

    let stale = match checkpoint.join().unwrap() {
        Err(error) => error,
        Ok(_) => panic!("drifted prepared freeze unexpectedly succeeded"),
    };
    assert!(matches!(
        stale,
        Error::Backpressure { ref code, .. } if code == "ENCRYPTED_WAL_FREEZE_STALE"
    ));
    assert_eq!(runtime.heads().unwrap(), (2, 2, 2));

    let phase = runtime
        .capture_encrypted_checkpoint_phase_a(EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    assert_eq!(phase.head(), 2);
    assert_eq!(phase.mode(), EncryptedWalRetentionPlanMode::Advance);
    let frozen_generates = provider.generate_count();
    assert_eq!(frozen_generates, empty_generates + 8);
    let replacement = runtime
        .capture_encrypted_checkpoint_phase_a(EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    assert_eq!(replacement.head(), 2);
    assert_eq!(provider.generate_count(), frozen_generates);
    drop((phase, replacement));

    assert_eq!(
        runtime
            .ingest("tenant-checkpoint", "phase-a-after", input("phase-a:after"))
            .unwrap()
            .commit_seq,
        3
    );
    assert_eq!(runtime.heads().unwrap(), (3, 3, 3));
}

#[test]
fn phase_a_plan_and_storage_snapshot_share_the_transaction_guard() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(BlockingProvider::default());
    let runtime = Arc::new(open_runtime(&config, provider));
    assert_eq!(
        runtime
            .ingest("tenant-checkpoint", "phase-a-base", input("phase-a:base"))
            .unwrap()
            .commit_seq,
        1
    );

    let (plan_tx, plan_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let checkpoint_runtime = runtime.clone();
    let checkpoint = thread::spawn(move || {
        checkpoint_runtime.capture_encrypted_checkpoint_phase_a_with_hook(
            EncryptedWalRetentionPlanMode::Advance,
            || {
                plan_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            },
        )
    });
    plan_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("Phase A did not reach the plan/snapshot boundary");

    let (commit_tx, commit_rx) = mpsc::channel();
    let commit_runtime = runtime.clone();
    let commit = thread::spawn(move || {
        let result = commit_runtime.ingest(
            "tenant-checkpoint",
            "phase-a-after-plan",
            input("phase-a:after-plan"),
        );
        commit_tx.send(result).unwrap();
    });
    let premature = commit_rx.recv_timeout(Duration::from_millis(200));
    release_tx.send(()).unwrap();

    let phase = checkpoint.join().unwrap().unwrap().unwrap();
    assert!(
        premature.is_err(),
        "commit crossed the Phase A transaction guard"
    );
    assert_eq!(phase.head(), 1);
    assert_eq!(phase.history().head(), 1);
    let committed = commit_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("foreground commit did not resume after Phase A")
        .unwrap();
    assert_eq!(committed.commit_seq, 2);
    commit.join().unwrap();
    assert_eq!(runtime.heads().unwrap(), (2, 2, 2));
    let _pinned = phase.storage();
}

#[test]
fn phase_c_reuses_proof_after_parent_drift_and_preserves_suffix() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(BlockingProvider::default());
    let runtime = Arc::new(open_runtime(&config, provider.clone()));
    assert_eq!(
        runtime
            .ingest("tenant-checkpoint", "phase-c-base", input("phase-c:base"))
            .unwrap()
            .commit_seq,
        1
    );
    let phase = runtime
        .capture_encrypted_checkpoint_phase_a(EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    let retention_epoch = phase.history().retention_epoch();
    let pack_governor = governor();
    let candidate = prove_phase_candidate(
        &phase,
        directory.path(),
        &config,
        provider.as_ref(),
        &pack_governor,
    );
    let generates_before = provider.generate_count();

    provider.arm_next_wal_generate();
    let checkpoint_runtime = runtime.clone();
    let checkpoint = thread::spawn(move || {
        checkpoint_runtime.publish_verified_encrypted_checkpoint(phase, candidate)
    });
    provider.wait_until_entered();
    let committed = runtime
        .ingest(
            "tenant-checkpoint",
            "phase-c-suffix",
            input("phase-c:suffix"),
        )
        .unwrap();
    assert_eq!(committed.commit_seq, 2);
    provider.release();
    checkpoint.join().unwrap().unwrap();

    assert_eq!(provider.generate_count(), generates_before + 8);
    let (anchor, epoch) = runtime.encrypted_checkpoint_anchor_for_test().unwrap();
    let anchor = anchor.unwrap();
    assert_eq!(anchor.commit_seq, 1);
    assert_eq!(anchor.last_commit_seq, 1);
    assert_eq!(anchor.record_count, 1);
    assert_eq!(epoch, Some(retention_epoch));
    assert_eq!(runtime.heads().unwrap(), (2, 2, 2));
    assert_eq!(
        runtime
            .ingest("tenant-checkpoint", "phase-c-after", input("phase-c:after"),)
            .unwrap()
            .commit_seq,
        3
    );
    drop(runtime);

    let reopened = open_runtime(&config, provider);
    assert_eq!(reopened.heads().unwrap(), (3, 3, 3));
}

#[test]
fn phase_c_retry_budget_handles_transient_and_bounds_persistent_kms_failure() {
    for failures in [1_usize, 3] {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let config = DatabaseConfig::new(directory.path());
        let provider = Arc::new(BlockingProvider::default());
        let runtime = open_runtime(&config, provider.clone());
        assert_eq!(
            runtime
                .ingest(
                    "tenant-checkpoint",
                    "phase-c-kms-base",
                    input("phase-c:kms-base"),
                )
                .unwrap()
                .commit_seq,
            1
        );
        let phase = runtime
            .capture_encrypted_checkpoint_phase_a(EncryptedWalRetentionPlanMode::Advance)
            .unwrap()
            .unwrap();
        let pack_governor = governor();
        let candidate = prove_phase_candidate(
            &phase,
            directory.path(),
            &config,
            provider.as_ref(),
            &pack_governor,
        );
        let generates_before = provider.generate_count();
        provider.fail_next_wal_generates(failures);
        let result = runtime.publish_verified_encrypted_checkpoint(phase, candidate);
        assert_eq!(provider.remaining_wal_failures(), 0);

        if failures == 1 {
            result.unwrap();
            assert_eq!(provider.generate_count(), generates_before + 4);
            assert!(
                runtime
                    .encrypted_checkpoint_anchor_for_test()
                    .unwrap()
                    .0
                    .is_some()
            );
        } else {
            let error = result.unwrap_err();
            assert!(matches!(
                error,
                Error::Backpressure { ref code, .. } if code == "KEY_PROVIDER_UNAVAILABLE"
            ));
            assert_eq!(provider.generate_count(), generates_before);
            assert!(
                runtime
                    .encrypted_checkpoint_anchor_for_test()
                    .unwrap()
                    .0
                    .is_none()
            );
            assert_eq!(runtime.heads().unwrap(), (1, 1, 1));
        }
    }
}

#[test]
fn phase_c_rejects_cross_owner_plan_before_publication_kms() {
    let first_directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let second_directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let first_config = DatabaseConfig::new(first_directory.path());
    let second_config = DatabaseConfig::new(second_directory.path());
    let provider = Arc::new(BlockingProvider::default());
    let first = open_runtime(&first_config, provider.clone());
    let second = open_runtime(&second_config, provider.clone());
    for (runtime, idempotency) in [(&first, "phase-c-owner-a"), (&second, "phase-c-owner-b")] {
        assert_eq!(
            runtime
                .ingest("tenant-checkpoint", idempotency, input(idempotency))
                .unwrap()
                .commit_seq,
            1
        );
    }
    let phase = first
        .capture_encrypted_checkpoint_phase_a(EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    let pack_governor = governor();
    let candidate = prove_phase_candidate(
        &phase,
        first_directory.path(),
        &first_config,
        provider.as_ref(),
        &pack_governor,
    );
    let generates_before = provider.generate_count();
    let error = second
        .publish_verified_encrypted_checkpoint(phase, candidate)
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "ENCRYPTION_RETENTION_PLAN_STALE"
    ));
    assert_eq!(provider.generate_count(), generates_before);
    assert!(
        second
            .encrypted_checkpoint_anchor_for_test()
            .unwrap()
            .0
            .is_none()
    );
    assert_eq!(second.heads().unwrap(), (1, 1, 1));
}

#[cfg(feature = "fault-injection")]
#[test]
fn phase_c_physical_failure_fences_engine_coordinator() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(BlockingProvider::default());
    let runtime = open_runtime(&config, provider.clone());
    assert_eq!(
        runtime
            .ingest(
                "tenant-checkpoint",
                "phase-c-fault-base",
                input("phase-c:fault-base"),
            )
            .unwrap()
            .commit_seq,
        1
    );
    let phase = runtime
        .capture_encrypted_checkpoint_phase_a(EncryptedWalRetentionPlanMode::Advance)
        .unwrap()
        .unwrap();
    let pack_governor = governor();
    let candidate = prove_phase_candidate(
        &phase,
        directory.path(),
        &config,
        provider.as_ref(),
        &pack_governor,
    );
    runtime
        .encrypted_checkpoint_fault_controller_for_test()
        .unwrap()
        .arm(
            cognivium_wal::FaultPoint::V4SegmentFileSynced,
            1,
            cognivium_wal::FaultAction::Error,
        )
        .unwrap();
    let error = runtime
        .publish_verified_encrypted_checkpoint(phase, candidate)
        .unwrap_err();
    assert!(matches!(error, Error::Corruption { .. }));
    assert!(matches!(
        runtime.ingest(
            "tenant-checkpoint",
            "phase-c-after-fault",
            input("phase-c:after-fault"),
        ),
        Err(Error::RecoveryRequired { .. })
    ));
    assert_eq!(runtime.heads().unwrap(), (1, 1, 1));
}
