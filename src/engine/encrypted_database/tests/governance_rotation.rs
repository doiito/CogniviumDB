//! Actual Claim governance producer across the existing WAL provider boundary.
use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, SECURITY_DOMAIN};
use super::rotation_test_support::{Call, RotationProvider};
use super::*;
use crate::engine::test_tempdir as tempfile;
use std::{sync::mpsc, time::Duration};

#[path = "governance_rotation/boundaries.rs"]
mod boundaries;
#[path = "governance_rotation/cases.rs"]
pub(super) mod cases;
#[path = "governance_rotation/failure_recovery.rs"]
mod failure_recovery;
#[path = "governance_rotation/matrix.rs"]
mod matrix;
#[cfg(feature = "fault-injection")]
#[path = "governance_rotation/physical_wal.rs"]
mod physical_wal;
#[path = "governance_rotation/producer_boundaries.rs"]
mod producer_boundaries;

fn config(path: &Path) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.wal.segment_bytes = 1024;
    config.observation_quarantine.review_ttl = Some(Duration::from_secs(1));
    config.observation_quarantine.rejected_ttl = Some(Duration::from_secs(1));
    config
}

struct Fixture {
    db: Arc<EncryptedDatabase>,
    provider: Arc<RotationProvider>,
    claim_id: String,
    _root: tempfile::TempDir,
}

fn fixture() -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let provider = Arc::new(RotationProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let db = Arc::new(EncryptedDatabase::open(config(root.path()), runtime).unwrap());
    let mut seed = crate::engine::tests::input();
    seed.text = "governance rotation seed ".repeat(128);
    let created = db.ingest("tenant-a", "seed", seed).unwrap();
    assert_eq!(created.commit_seq, 1);
    let claim_id = created.claim_ids[0].clone();
    Fixture {
        db,
        provider,
        claim_id,
        _root: root,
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
fn governance_claim_rotation_every_provider_phase_releases_engine_and_storage_and_rejects_old_plan()
{
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
        for offset in offsets {
            let f = fixture();
            f.provider.arm(call, offset);
            let writing = f.db.clone();
            let claim_id = f.claim_id.clone();
            let first = std::thread::spawn(move || {
                writing.transition_claim(
                    "tenant-a",
                    &claim_id,
                    "paused-claim",
                    &ClaimTransitionRequest {
                        expected_system_from: 1,
                        new_status: ClaimStatus::Contested,
                        superseded_by: None,
                        actor: "governance-admin".into(),
                        reason: "original governed transition".into(),
                    },
                )
            });
            if !f.provider.wait() {
                f.provider.release();
                panic!(
                    "Claim pause not reached ({call:?}/{offset}): {:?}",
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
            let (pending, committed) =
                concurrent.expect("Claim provider phase retained transaction or Storage admission");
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
