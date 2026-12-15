//! Real public business writes across the original WAL provider boundary.
use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, SECURITY_DOMAIN};
use super::rotation_test_support::{Call, RetainedFailureRoot, RotationProvider};
use super::*;
use crate::engine::test_native_wait::sampler::Sampler;
use crate::engine::test_tempdir as tempfile;
use std::{
    sync::mpsc,
    time::{Duration, Instant},
};

#[path = "business_rotation/boundaries.rs"]
mod boundaries;
#[path = "business_rotation/cases.rs"]
pub(super) mod cases;
#[path = "business_rotation/deadline_diagnostics.rs"]
mod deadline_diagnostics;
#[path = "business_rotation/failure_recovery.rs"]
mod failure_recovery;
#[path = "business_rotation/matrix.rs"]
mod matrix;
#[cfg(feature = "fault-injection")]
#[path = "business_rotation/physical_wal.rs"]
mod physical_wal;
#[path = "business_rotation/pressure.rs"]
mod pressure;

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
    _root: RetainedFailureRoot,
}

fn fixture() -> Fixture {
    let root = RetainedFailureRoot::new(tempfile::tempdir().unwrap());
    let provider = Arc::new(RotationProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let db = Arc::new(EncryptedDatabase::open(config(root.path()), runtime).unwrap());
    let mut seed = crate::engine::tests::input();
    seed.text = "business rotation seed ".repeat(128);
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

pub(super) fn memory() -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some("rotation-memory".into()),
        kind: MemoryKind::Episodic,
        agent_id: "rotation-agent".into(),
        content: serde_json::json!({"fact": "original business plan"}),
        text: "original business plan".into(),
        source_digest: Some("sha256:rotation-memory".into()),
        provenance_ids: Vec::new(),
        event_time: None,
        expires_at: None,
        expected_version: None,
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
fn business_memory_rotation_every_provider_phase_releases_engine_and_storage_and_rejects_old_plan()
{
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
        for offset in offsets {
            let f = fixture();
            f.provider.arm(call, offset);
            let writing = f.db.clone();
            let first = std::thread::spawn(move || {
                writing.upsert_memory("tenant-a", "paused-memory", &memory())
            });
            if !f.provider.wait() {
                f.provider.release();
                panic!(
                    "Memory pause not reached ({call:?}/{offset}): {:?}",
                    first.join()
                );
            }
            let (sender, receiver) = mpsc::channel();
            let independent = f.db.clone();
            let independent_started = Instant::now();
            let writer = std::thread::spawn(move || {
                let scheduled_micros = independent_started.elapsed().as_micros();
                let native = Sampler::start(
                    std::env::var_os("COGNIVIUM_NATIVE_WAIT_DIAGNOSTIC")
                        .is_some_and(|value| value == "1"),
                    "business-memory-independent",
                    "business-memory-native",
                );
                let metrics_started = Instant::now();
                let pending = independent
                    .metrics()
                    .map(|m| m.storage.prepared_write_pending);
                let metrics_millis = metrics_started.elapsed().as_millis();
                let ingest_started = Instant::now();
                let committed = independent.ingest(
                    "tenant-independent",
                    "advance",
                    crate::engine::tests::input(),
                );
                let ingest_micros = ingest_started.elapsed().as_micros();
                let _ = sender.send((
                    pending,
                    committed,
                    metrics_millis,
                    ingest_micros,
                    scheduled_micros,
                ));
                native.map(Sampler::finish)
            });
            let wait_started = Instant::now();
            let concurrent = receiver.recv_timeout(Duration::from_secs(5));
            let wait_micros = wait_started.elapsed().as_micros();
            f.provider.release();
            let independent_done = writer.join();
            let original_done = first.join();
            let native = independent_done.unwrap();
            let original = original_done.unwrap();
            let late = receiver.try_recv();
            eprintln!(
                "business-memory-provider call={call:?} offset={offset} wait_us={wait_micros} early={concurrent:?} late={late:?} original={original:?} native={native:?}"
            );
            let (pending, committed, _, _, _) = concurrent
                .expect("Memory provider phase retained transaction or Storage admission");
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
