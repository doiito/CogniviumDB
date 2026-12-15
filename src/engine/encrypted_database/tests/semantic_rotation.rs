//! Real private Context producer across the existing WAL provider boundary.
use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, SECURITY_DOMAIN};
use super::rotation_test_support::{Call, RotationProvider};
use super::*;
use crate::engine::test_tempdir as tempfile;
use std::{sync::mpsc, time::Duration};

#[path = "semantic_rotation/cases.rs"]
pub(super) mod cases;
#[path = "semantic_rotation/http.rs"]
mod http;
#[path = "semantic_rotation/matrix.rs"]
mod matrix;
#[cfg(feature = "fault-injection")]
#[path = "semantic_rotation/physical_wal.rs"]
mod physical_wal;
#[path = "semantic_rotation/retained_context.rs"]
mod retained_context;

fn config(path: &Path) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.wal.segment_bytes = 1024;
    config
}

struct Fixture {
    db: Arc<EncryptedDatabase>,
    provider: Arc<RotationProvider>,
    _root: RetainedRoot,
}

struct RetainedRoot(Option<tempfile::TempDir>);

impl RetainedRoot {
    fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}

impl Drop for RetainedRoot {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(root) = self.0.take()
        {
            eprintln!(
                "retained_semantic_rotation_failure_root={}",
                root.keep().display()
            );
        }
    }
}

fn fixture() -> Fixture {
    let root = RetainedRoot(Some(tempfile::tempdir().unwrap()));
    let provider = Arc::new(RotationProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let db = Arc::new(EncryptedDatabase::open(config(root.path()), runtime).unwrap());
    let seed = rotation_seed();
    assert_eq!(
        db.ingest("tenant-seed", "seed", seed).unwrap().commit_seq,
        1
    );
    Fixture {
        db,
        provider,
        _root: root,
    }
}

fn rotation_seed() -> crate::model::ObservationInput {
    let mut seed = crate::engine::tests::input();
    seed.text = "semantic rotation seed ".repeat(128);
    seed
}

fn context() -> ContextRegistrationRequest {
    ContextRegistrationRequest {
        context_id: "urn:cognivium:rotation-context".into(),
        document: serde_json::json!({"@context": {"name": "urn:name"}}),
        actor: "rotation-schema-admin".into(),
        deadline_ms: 5_000,
    }
}

fn assert_head(db: &EncryptedDatabase, expected: u64) {
    let metrics = db.metrics().unwrap();
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (expected, expected, expected)
    );
    assert!(metrics.ready);
    assert!(!metrics.storage.prepared_write_pending);
    assert_eq!(metrics.transaction_memory.used, 0);
}

#[test]
fn semantic_context_rotation_every_provider_phase_releases_engine_and_storage_and_rejects_old_plan()
{
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
        for offset in offsets {
            let f = fixture();
            f.provider.arm(call, offset);
            let writing = f.db.clone();
            let first = std::thread::spawn(move || {
                writing
                    .runtime
                    .register_context("tenant-a", "paused-context", &context())
            });
            if !f.provider.wait() {
                f.provider.release();
                panic!(
                    "Context pause not reached ({call:?}/{offset}): {:?}",
                    first.join()
                );
            }
            let (sender, receiver) = mpsc::channel();
            let independent = f.db.clone();
            let writer = std::thread::spawn(move || {
                let pending = independent
                    .metrics()
                    .map(|m| m.storage.prepared_write_pending);
                let committed = independent.ingest(
                    "tenant-independent",
                    "advance",
                    crate::engine::tests::input(),
                );
                let _ = sender.send((pending, committed));
            });
            let concurrent = receiver.recv_timeout(Duration::from_secs(5));
            f.provider.release();
            let independent_done = writer.join();
            let original_done = first.join();
            independent_done.unwrap();
            let original = original_done.unwrap();
            let (pending, committed) = concurrent
                .expect("Context provider phase retained transaction or Storage admission");
            assert!(!pending.unwrap(), "call={call:?} offset={offset}");
            assert_eq!(committed.unwrap().commit_seq, 2);
            assert!(
                matches!(original, Err(Error::Backpressure { .. })),
                "call={call:?} offset={offset}: {original:?}"
            );
            assert_head(&f.db, 2);
        }
    }
}
