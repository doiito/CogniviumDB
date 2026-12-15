use std::time::Duration;

use super::*;
use crate::delta::RetentionDeltaMutation;
use crate::format::{ClaimValue, RetentionRecord};

#[path = "publication_tests.rs"]
mod publication;

fn input() -> RetentionDeltaBatch {
    RetentionDeltaBatch {
        expected_previous: CommitSeq(0),
        commit_seq: CommitSeq(1),
        mutations: vec![RetentionDeltaMutation::Put(RetentionRecord::Claim {
            key: RetentionKey::Claim {
                tenant: "tenant".into(),
                evidence_id: "e".into(),
                claim_id: "c".into(),
            },
            value: ClaimValue {
                claim_system_from: 1,
                eligible_for_expiry: true,
            },
        })],
    }
}

fn store(memory: &SharedMemoryBudget) -> RetentionDeltaStore {
    RetentionDeltaStore::new(
        CommitSeq(0),
        RetentionDeltaConfig {
            maximum_entries: 4,
            maximum_batch_mutations: 2,
            maximum_overlay_bytes: 1024 * 1024,
        },
        memory,
    )
    .unwrap()
}

fn prepared(
    input: &RetentionDeltaBatch,
    memory: &SharedMemoryBudget,
) -> PreparedRetentionDeltaBatch {
    PreparedRetentionDeltaBatch::prepare(input, 4, memory, Deadline::unbounded()).unwrap()
}

#[test]
fn mutable_target_rejects_foreign_budget_expired_deadline_and_busy_lock() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let foreign = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    let baseline = memory.usage().used;
    let lineage = store.lineage().unwrap();
    let old = store.snapshot().unwrap();
    assert_eq!(
        store
            .apply_prepared(prepared(&input(), &foreign), Deadline::unbounded())
            .unwrap_err()
            .code,
        "PAGED_RETENTION_DELTA_CONTRACT"
    );
    assert_eq!(foreign.usage().used, 0);
    assert_eq!(
        store
            .apply_prepared(prepared(&input(), &memory), Deadline::after(Duration::ZERO))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    let held = store.publication.state.read().unwrap();
    assert_eq!(
        store
            .apply_prepared(
                prepared(&input(), &memory),
                Deadline::after(Duration::from_secs(5))
            )
            .unwrap_err()
            .code,
        "RETENTION_DELTA_BUSY"
    );
    drop(held);
    assert_eq!(store.lineage().unwrap(), lineage);
    assert!(old.is_empty());
    assert_eq!(memory.usage().used, baseline);
    store
        .apply_prepared(prepared(&input(), &memory), Deadline::unbounded())
        .unwrap();
    assert_eq!(old.watermark(), CommitSeq(0));
    assert!(old.is_empty());
    assert_eq!(store.watermark(), CommitSeq(1));
}

#[test]
fn mutable_target_fails_closed_on_poison_and_releases_preparation() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    let baseline = memory.usage().used;
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _held = store.publication.state.write().unwrap();
            panic!("test poison");
        }))
        .is_err()
    );
    assert_eq!(
        store
            .apply_prepared(prepared(&input(), &memory), Deadline::unbounded())
            .unwrap_err()
            .code,
        "LOCK_POISONED"
    );
    assert_eq!(store.watermark(), CommitSeq(0));
    assert_eq!(memory.usage().used, baseline);
}

#[test]
fn delta_boundary_finite_lock_admission_is_retryable_not_corruption() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    let baseline = memory.usage().used;
    let _held = store.publication.state.read().unwrap();
    let error = store
        .apply_prepared(
            prepared(&input(), &memory),
            Deadline::after(Duration::from_secs(5)),
        )
        .unwrap_err();
    assert_eq!(error.code, "RETENTION_DELTA_BUSY");
    assert!(error.retryable);
    assert_eq!(memory.usage().used, baseline);
}

#[test]
fn one_preparation_is_reused_for_lineage_and_apply_with_exact_parent_charge() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    let batch = prepared(&input(), &memory);
    let preparation = memory.usage().used;
    let expected = store
        .lineage()
        .unwrap()
        .advance(&batch, Deadline::unbounded())
        .unwrap();
    assert_eq!(memory.usage().used, preparation);
    store.apply_prepared(batch, Deadline::unbounded()).unwrap();
    assert_eq!(store.lineage().unwrap(), expected);
    assert_eq!(memory.usage().used, store.memory_usage().used);
    let snapshot = store.snapshot().unwrap();
    drop(store);
    assert!(memory.usage().used > 0);
    drop(snapshot);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn entry_limit_after_a_shadow_insert_keeps_published_root_lineage_and_charge() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = RetentionDeltaStore::new(
        CommitSeq(0),
        RetentionDeltaConfig {
            maximum_entries: 2,
            maximum_batch_mutations: 2,
            maximum_overlay_bytes: 1024 * 1024,
        },
        &memory,
    )
    .unwrap();
    store.apply(&input()).unwrap();
    let old = store.snapshot().unwrap();
    let lineage = store.lineage().unwrap();
    let used = memory.usage().used;
    let mutations = ["a", "b"]
        .map(|id| {
            RetentionDeltaMutation::Put(RetentionRecord::Claim {
                key: RetentionKey::Claim {
                    tenant: "tenant".into(),
                    evidence_id: "e".into(),
                    claim_id: id.into(),
                },
                value: ClaimValue {
                    claim_system_from: 2,
                    eligible_for_expiry: true,
                },
            })
        })
        .to_vec();
    let batch = RetentionDeltaBatch {
        expected_previous: CommitSeq(1),
        commit_seq: CommitSeq(2),
        mutations,
    };
    assert_eq!(
        store.apply(&batch).unwrap_err().code,
        "RETENTION_DELTA_LIMIT"
    );
    assert_eq!(store.lineage().unwrap(), lineage);
    assert_eq!(store.watermark(), CommitSeq(1));
    assert_eq!(store.snapshot().unwrap().len(), 1);
    assert_eq!(old.len(), 1);
    assert_eq!(memory.usage().used, used);
}

#[test]
fn unbounded_committed_apply_waits_for_a_reader_instead_of_failing_busy() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    let held = store.publication.state.read().unwrap();
    let outcome = std::thread::scope(|scope| {
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let store_ref = &store;
        scope.spawn(move || {
            ready_tx.send(()).unwrap();
            result_tx.send(store_ref.apply(&input())).unwrap();
        });
        ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let early = result_rx.recv_timeout(Duration::from_millis(100));
        // Always release before assertions/join, including the failing old path.
        drop(held);
        match early {
            Ok(result) => result,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                result_rx.recv_timeout(Duration::from_secs(5)).unwrap()
            }
            Err(error) => panic!("writer disconnected: {error}"),
        }
    });
    assert_eq!(outcome.unwrap(), CommitSeq(1));
    assert_eq!(store.watermark(), CommitSeq(1));
}
