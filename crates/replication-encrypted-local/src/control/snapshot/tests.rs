use super::*;
use crate::control::tests::{KEY_ID, Provider, open_store, seed};
use cognivium_common::{Digest, SharedMemoryBudget};
use std::{
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    time::Duration,
};

fn with_control(run: impl FnOnce(&EncryptedSourceControl, &SharedMemoryBudget)) {
    let root = tempfile::tempdir().unwrap();
    let result = catch_unwind(AssertUnwindSafe(|| {
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let store = open_store(root.path(), Arc::new(Provider::default()), memory.clone());
        let control = EncryptedSourceControl::initialize(
            store,
            vec![KEY_ID.into()],
            Digest::blake3(b"snapshot-registry"),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        run(&control, &memory);
        drop(control);
        assert_eq!(memory.usage().used, 0);
    }));
    if let Err(panic) = result {
        eprintln!("FAILED_CONTROL_SNAPSHOT_ROOT={}", root.keep().display());
        resume_unwind(panic);
    }
}

#[test]
fn poisoned_snapshot_registry_fails_capture_verify_and_retirement_closed() {
    with_control(|control, memory| {
        let baseline = memory.usage().used;
        let snapshot = control
            .capture_control_snapshot(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let owner = control.runtime.clone();
        assert!(
            std::thread::spawn(move || {
                let _guard = owner.leases.lock().unwrap();
                panic!("controlled registry poison");
            })
            .join()
            .is_err()
        );
        assert_eq!(
            control
                .capture_control_snapshot(Deadline::after(Duration::from_secs(30)))
                .unwrap_err()
                .code,
            "REPLICATION_ENCRYPTED_LOCK"
        );
        assert_eq!(
            control.key_dependency_capture().unwrap_err().code,
            "REPLICATION_ENCRYPTED_LOCK"
        );
        assert_constructors_fenced(control, "REPLICATION_ENCRYPTED_LOCK");
        assert_eq!(
            control
                .capture_catalog_snapshot(
                    crate::EncryptedSourceBackupMode::RetainedInventory,
                    Deadline::after(Duration::from_secs(30))
                )
                .unwrap_err()
                .code,
            "REPLICATION_ENCRYPTED_LOCK"
        );
        assert_eq!(
            control
                .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
                .unwrap_err()
                .code,
            "REPLICATION_ENCRYPTED_LOCK"
        );
        assert_eq!(
            snapshot
                .verify_with_resources(
                    &control.storage.store.governor,
                    memory,
                    Deadline::after(Duration::from_secs(30))
                )
                .unwrap_err()
                .code,
            "REPLICATION_ENCRYPTED_LOCK"
        );
        drop(snapshot);
        assert_eq!(memory.usage().used, baseline);
    });
}

#[test]
fn snapshot_epoch_overflow_fences_retirement_and_refunds_pending_admission() {
    with_control(|control, memory| {
        let baseline = memory.usage().used;
        control.runtime.leases.lock().unwrap().epoch = u64::MAX;
        assert_eq!(
            control
                .capture_control_snapshot(Deadline::after(Duration::from_secs(30)))
                .unwrap_err()
                .code,
            "REPLICATION_SOURCE_SNAPSHOT_UNTRUSTED"
        );
        assert_eq!(
            control.key_dependency_capture().unwrap_err().code,
            "REPLICATION_SOURCE_SNAPSHOT_UNTRUSTED"
        );
        assert_constructors_fenced(control, "REPLICATION_SOURCE_SNAPSHOT_UNTRUSTED");
        assert_eq!(
            control
                .capture_catalog_snapshot(
                    crate::EncryptedSourceBackupMode::TailOnly,
                    Deadline::after(Duration::from_secs(30))
                )
                .unwrap_err()
                .code,
            "REPLICATION_SOURCE_SNAPSHOT_UNTRUSTED"
        );
        assert_eq!(
            control
                .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
                .unwrap_err()
                .code,
            "REPLICATION_SOURCE_SNAPSHOT_UNTRUSTED"
        );
        assert_eq!(memory.usage().used, baseline);
    });
}

fn assert_constructors_fenced(control: &EncryptedSourceControl, code: &str) {
    assert_eq!(
        EncryptedSourceControl::open(
            control.storage.store.clone(),
            control.storage.allowed_key_ids.clone(),
            control.storage.hook_trust_snapshot_digest.clone(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap_err()
        .code,
        code
    );
    assert_eq!(
        EncryptedSourceControl::initialize(
            control.storage.store.clone(),
            control.storage.allowed_key_ids.clone(),
            control.storage.hook_trust_snapshot_digest.clone(),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap_err()
        .code,
        code
    );
}

#[test]
fn snapshot_wire_only_budget_cannot_pay_for_owned_model_materialization() {
    with_control(|control, parent| {
        let snapshot = control
            .capture_control_snapshot(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let state = control.state().unwrap();
        // This pays exactly for the established fixed-object reader's complete
        // plaintext/frame/header envelope, excluding a second owned model and
        // its canonical validation workspace. It must not buy model decoding.
        let wire_bytes = usize::try_from(
            state
                .0
                .source
                .binding
                .physical_bytes
                .min(control.storage.store.config.max_control_bytes),
        )
        .unwrap()
            + cognivium_envelope_crypto::MAX_FRAME_PLAINTEXT_BYTES
            + cognivium_envelope_crypto::SEALED_FRAME_OVERHEAD_BYTES
            + 2 * cognivium_envelope_crypto::MAX_HEADER_BYTES
            + 4096;
        drop(state);
        let wire_only = parent.child(wire_bytes);
        let before = parent.usage().used;
        let result = snapshot.verify_with_resources(
            &control.storage.store.governor,
            &wire_only,
            Deadline::after(Duration::from_secs(30)),
        );
        assert_eq!(wire_only.usage().used, 0);
        assert_eq!(parent.usage().used, before);
        assert_eq!(
            result.unwrap_err().code,
            "MEMORY_BUDGET_EXCEEDED",
            "owned model/canonical materialization needs its own prepaid scratch admission"
        );
    });
}
