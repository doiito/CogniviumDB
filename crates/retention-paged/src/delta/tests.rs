use std::collections::BTreeMap;
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};
use cognivium_types::CommitSeq;

use super::*;
use crate::format::{
    ChunkValue, ClaimValue, EvidenceValue, RetentionKey, RetentionRecord, RetentionTable,
    ScheduleValue,
};
use crate::query::RetentionRange;

fn config(bytes: usize) -> RetentionDeltaConfig {
    RetentionDeltaConfig {
        maximum_entries: 64,
        maximum_batch_mutations: 16,
        maximum_overlay_bytes: bytes,
    }
}

fn budget(candidates: usize) -> ResourceBudget {
    ResourceBudget::new(
        candidates,
        1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    )
}

fn schedule(id: &str, seq: u64) -> RetentionRecord {
    RetentionRecord::Schedule {
        key: RetentionKey::Schedule {
            tenant: "tenant".into(),
            retention_until: 1_000 + i64::try_from(seq).unwrap(),
            artifact_id: id.into(),
        },
        value: ScheduleValue {
            artifact_version: seq,
            artifact_system_from: seq,
            retention_class: "standard".into(),
            legal_hold: false,
        },
    }
}

fn all_tables(seq: u64) -> Vec<RetentionDeltaMutation> {
    vec![
        RetentionDeltaMutation::Put(schedule("artifact", seq)),
        RetentionDeltaMutation::Put(RetentionRecord::Chunk {
            key: RetentionKey::Chunk {
                tenant: "tenant".into(),
                artifact_id: "artifact".into(),
                chunk_id: "chunk".into(),
            },
            value: ChunkValue {
                chunk_version: 1,
                chunk_system_from: seq,
            },
        }),
        RetentionDeltaMutation::Put(RetentionRecord::Evidence {
            key: RetentionKey::Evidence {
                tenant: "tenant".into(),
                artifact_id: "artifact".into(),
                evidence_id: "evidence".into(),
            },
            value: EvidenceValue {
                artifact_version: 1,
                artifact_system_from: seq,
                evidence_system_from: seq,
            },
        }),
        RetentionDeltaMutation::Put(RetentionRecord::Claim {
            key: RetentionKey::Claim {
                tenant: "tenant".into(),
                evidence_id: "evidence".into(),
                claim_id: "claim".into(),
            },
            value: ClaimValue {
                claim_system_from: seq,
                eligible_for_expiry: true,
            },
        }),
    ]
}

#[test]
fn continuous_batches_publish_one_immutable_four_table_snapshot() {
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = RetentionDeltaStore::new(CommitSeq(0), config(8 * 1024 * 1024), &parent).unwrap();
    assert_eq!(
        store
            .apply(&RetentionDeltaBatch {
                expected_previous: CommitSeq(0),
                commit_seq: CommitSeq(1),
                mutations: all_tables(1),
            })
            .unwrap(),
        CommitSeq(1)
    );
    let first = store.snapshot().unwrap();
    assert_eq!(first.watermark(), CommitSeq(1));
    assert_eq!(first.len(), 4);

    store
        .apply(&RetentionDeltaBatch::empty(CommitSeq(1), CommitSeq(2)))
        .unwrap();
    assert_eq!(store.snapshot().unwrap().watermark(), CommitSeq(2));
    assert_eq!(first.watermark(), CommitSeq(1));
    assert_eq!(first.len(), 4);
    store.verify(&mut budget(4)).unwrap();

    for table in [
        RetentionTable::Schedule,
        RetentionTable::Chunk,
        RetentionTable::Evidence,
        RetentionTable::Claim,
    ] {
        let entries = first.range(&RetentionRange::all(table)).collect::<Vec<_>>();
        assert_eq!(entries.len(), 1);
        assert!(entries[0].record().is_some());
    }
}

#[test]
fn lineage_is_canonical_order_independent_and_commits_empty_batches() {
    let parent = SharedMemoryBudget::new(32 * 1024 * 1024);
    let left = RetentionDeltaStore::new(CommitSeq(9), config(8 * 1024 * 1024), &parent).unwrap();
    let right = RetentionDeltaStore::new(CommitSeq(9), config(8 * 1024 * 1024), &parent).unwrap();
    let mut forward = all_tables(10);
    let mut reverse = forward.clone();
    reverse.reverse();
    left.apply(&RetentionDeltaBatch {
        expected_previous: CommitSeq(9),
        commit_seq: CommitSeq(10),
        mutations: forward.clone(),
    })
    .unwrap();
    right
        .apply(&RetentionDeltaBatch {
            expected_previous: CommitSeq(9),
            commit_seq: CommitSeq(10),
            mutations: reverse,
        })
        .unwrap();
    assert_eq!(left.lineage().unwrap(), right.lineage().unwrap());
    let before_empty = left.lineage().unwrap();
    left.apply(&RetentionDeltaBatch::empty(CommitSeq(10), CommitSeq(11)))
        .unwrap();
    assert_ne!(left.lineage().unwrap(), before_empty);
    assert_eq!(left.lineage().unwrap().watermark(), CommitSeq(11));

    forward[0] = RetentionDeltaMutation::Put(schedule("different", 10));
    let changed = advance(
        RetentionDeltaLineage::initial(CommitSeq(9)),
        &RetentionDeltaBatch {
            expected_previous: CommitSeq(9),
            commit_seq: CommitSeq(10),
            mutations: forward,
        },
    );
    assert_ne!(changed, right.lineage().unwrap());
}

#[test]
fn lineage_fixed_vectors_cover_four_tables_mixed_empty_and_sequence_edge() {
    let initial = RetentionDeltaLineage::initial(CommitSeq(9));
    let four = advance(
        initial,
        &RetentionDeltaBatch {
            expected_previous: CommitSeq(9),
            commit_seq: CommitSeq(10),
            mutations: all_tables(10),
        },
    );
    let mixed = advance(
        four,
        &RetentionDeltaBatch {
            expected_previous: CommitSeq(10),
            commit_seq: CommitSeq(11),
            mutations: vec![
                RetentionDeltaMutation::Delete(schedule("artifact", 10).key().clone()),
                RetentionDeltaMutation::Put(schedule("新\0artifact", 11)),
            ],
        },
    );
    let empty = advance(
        mixed,
        &RetentionDeltaBatch::empty(CommitSeq(11), CommitSeq(12)),
    );
    let edge = advance(
        RetentionDeltaLineage::initial(CommitSeq(u64::MAX - 1)),
        &RetentionDeltaBatch::empty(CommitSeq(u64::MAX - 1), CommitSeq(u64::MAX)),
    );
    let expected = [
        "eda8022b421c822efd437a27a98e40bd5ae8653cea0b56813521e43243353652",
        "91c64fb7c9a00e4bf8b6497b7b5458d5d06cd3c4b74571d887b5bb66c9ad201d",
        "99aa595c3e2c21636bfecb749c7088bb5a613fda93b645273545eb963cf02a68",
        "8f322b0f2f53b2fa8a59c9c63c8d88a2fee3a8b07800a48363e7b5be31c9789b",
        "bebd502c42ae3b8da385d70498368baad3bf0c3d284892b18a92bbeec42824d7",
    ];
    for (value, digest) in [initial, four, mixed, empty, edge]
        .into_iter()
        .zip(expected)
    {
        assert_eq!(value.digest().value, digest);
    }
}

#[test]
fn gaps_duplicates_future_versions_and_bad_tables_leave_root_unchanged() {
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = RetentionDeltaStore::new(CommitSeq(7), config(8 * 1024 * 1024), &parent).unwrap();
    let before = store.memory_usage().used;
    for invalid in [
        RetentionDeltaBatch::empty(CommitSeq(7), CommitSeq(9)),
        RetentionDeltaBatch::empty(CommitSeq(6), CommitSeq(8)),
        RetentionDeltaBatch {
            expected_previous: CommitSeq(7),
            commit_seq: CommitSeq(8),
            mutations: vec![
                RetentionDeltaMutation::Put(schedule("same", 8)),
                RetentionDeltaMutation::Put(schedule("same", 8)),
            ],
        },
        RetentionDeltaBatch {
            expected_previous: CommitSeq(7),
            commit_seq: CommitSeq(8),
            mutations: vec![RetentionDeltaMutation::Put(schedule("future", 9))],
        },
        RetentionDeltaBatch {
            expected_previous: CommitSeq(7),
            commit_seq: CommitSeq(8),
            mutations: vec![RetentionDeltaMutation::Put(RetentionRecord::Schedule {
                key: RetentionKey::Chunk {
                    tenant: "tenant".into(),
                    artifact_id: "artifact".into(),
                    chunk_id: "chunk".into(),
                },
                value: ScheduleValue {
                    artifact_version: 1,
                    artifact_system_from: 8,
                    retention_class: "standard".into(),
                    legal_hold: false,
                },
            })],
        },
    ] {
        assert!(store.apply(&invalid).is_err());
        let snapshot = store.snapshot().unwrap();
        assert_eq!(snapshot.watermark(), CommitSeq(7));
        assert!(snapshot.is_empty());
        assert_eq!(store.memory_usage().used, before);
    }
}

#[test]
fn multi_table_memory_failure_rolls_back_every_shadow_root() {
    let measuring_parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let measuring =
        RetentionDeltaStore::new(CommitSeq(0), config(8 * 1024 * 1024), &measuring_parent).unwrap();
    measuring
        .apply(&RetentionDeltaBatch {
            expected_previous: CommitSeq(0),
            commit_seq: CommitSeq(1),
            mutations: vec![RetentionDeltaMutation::Put(schedule("one", 1))],
        })
        .unwrap();
    let one_entry_bytes = measuring.memory_usage().used;
    assert!(one_entry_bytes > 0);
    drop(measuring);
    assert_eq!(measuring_parent.usage().used, 0);

    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = RetentionDeltaStore::new(CommitSeq(0), config(one_entry_bytes), &parent).unwrap();
    let baseline = parent.usage().used;
    let error = store
        .apply(&RetentionDeltaBatch {
            expected_previous: CommitSeq(0),
            commit_seq: CommitSeq(1),
            mutations: vec![
                RetentionDeltaMutation::Put(schedule("one", 1)),
                RetentionDeltaMutation::Put(RetentionRecord::Chunk {
                    key: RetentionKey::Chunk {
                        tenant: "tenant".into(),
                        artifact_id: "artifact".into(),
                        chunk_id: "chunk".into(),
                    },
                    value: ChunkValue {
                        chunk_version: 1,
                        chunk_system_from: 1,
                    },
                }),
            ],
        })
        .unwrap_err();
    assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
    assert_eq!(store.snapshot().unwrap().watermark(), CommitSeq(0));
    assert!(store.snapshot().unwrap().is_empty());
    assert_eq!(store.memory_usage().used, baseline);
    assert_eq!(parent.usage().used, baseline);
}

#[test]
fn old_snapshot_pins_only_its_shared_nodes_until_last_owner_drops() {
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = RetentionDeltaStore::new(CommitSeq(0), config(8 * 1024 * 1024), &parent).unwrap();
    store
        .apply(&RetentionDeltaBatch {
            expected_previous: CommitSeq(0),
            commit_seq: CommitSeq(1),
            mutations: vec![RetentionDeltaMutation::Put(schedule("artifact", 1))],
        })
        .unwrap();
    let old = store.snapshot().unwrap();
    let before_replace = store.memory_usage().used;
    store
        .apply(&RetentionDeltaBatch {
            expected_previous: CommitSeq(1),
            commit_seq: CommitSeq(2),
            mutations: vec![RetentionDeltaMutation::Put(schedule("artifact", 2))],
        })
        .unwrap();
    let pinned = store.memory_usage().used;
    assert!(pinned > before_replace);
    assert_eq!(old.watermark(), CommitSeq(1));
    assert!(matches!(
        old.range(&RetentionRange::all(RetentionTable::Schedule))
            .next()
            .unwrap()
            .record(),
        Some(RetentionRecord::Schedule { value, .. }) if value.artifact_version == 1
    ));
    drop(old);
    assert!(store.memory_usage().used < pinned);
    drop(store);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn range_cursor_starts_at_lower_bound_and_preserves_tombstones() {
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = RetentionDeltaStore::new(CommitSeq(0), config(8 * 1024 * 1024), &parent).unwrap();
    let deleted = RetentionKey::Schedule {
        tenant: "tenant".into(),
        retention_until: 1_002,
        artifact_id: "b".into(),
    };
    store
        .apply(&RetentionDeltaBatch {
            expected_previous: CommitSeq(0),
            commit_seq: CommitSeq(1),
            mutations: vec![
                RetentionDeltaMutation::Put(schedule("a", 1)),
                RetentionDeltaMutation::Delete(deleted.clone()),
                RetentionDeltaMutation::Put(RetentionRecord::Schedule {
                    key: RetentionKey::Schedule {
                        tenant: "tenant".into(),
                        retention_until: 1_003,
                        artifact_id: "c".into(),
                    },
                    value: ScheduleValue {
                        artifact_version: 1,
                        artifact_system_from: 1,
                        retention_class: "standard".into(),
                        legal_hold: false,
                    },
                }),
            ],
        })
        .unwrap();
    let snapshot = store.snapshot().unwrap();
    let range = RetentionRange::closed(
        &deleted,
        &RetentionKey::Schedule {
            tenant: "tenant".into(),
            retention_until: 1_003,
            artifact_id: "c".into(),
        },
    )
    .unwrap();
    let entries = snapshot.range(&range).collect::<Vec<_>>();
    assert_eq!(entries.len(), 2);
    assert!(entries[0].record().is_none());
    assert!(entries[1].record().is_some());
    assert!(entries[0].encoded_key() < entries[1].encoded_key());
}

#[test]
fn batch_entry_and_verification_budgets_are_hard_limits() {
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let constrained = RetentionDeltaConfig {
        maximum_entries: 1,
        maximum_batch_mutations: 1,
        maximum_overlay_bytes: 8 * 1024 * 1024,
    };
    let store = RetentionDeltaStore::new(CommitSeq(0), constrained, &parent).unwrap();
    let too_many = RetentionDeltaBatch {
        expected_previous: CommitSeq(0),
        commit_seq: CommitSeq(1),
        mutations: vec![
            RetentionDeltaMutation::Put(schedule("a", 1)),
            RetentionDeltaMutation::Put(schedule("b", 1)),
        ],
    };
    assert_eq!(
        store.apply(&too_many).unwrap_err().code,
        "RETENTION_DELTA_LIMIT"
    );
    store
        .apply(&RetentionDeltaBatch {
            expected_previous: CommitSeq(0),
            commit_seq: CommitSeq(1),
            mutations: vec![RetentionDeltaMutation::Put(schedule("a", 1))],
        })
        .unwrap();
    assert_eq!(
        store
            .apply(&RetentionDeltaBatch {
                expected_previous: CommitSeq(1),
                commit_seq: CommitSeq(2),
                mutations: vec![RetentionDeltaMutation::Put(schedule("b", 2))],
            })
            .unwrap_err()
            .code,
        "RETENTION_DELTA_LIMIT"
    );
    assert!(store.verify(&mut budget(0)).is_err());
    assert_eq!(store.snapshot().unwrap().watermark(), CommitSeq(1));
}

#[test]
fn aggregate_parent_scratch_is_admitted_before_apply_or_verify_work() {
    let limits = config(8 * 1024 * 1024);
    let apply_bytes = limits.apply_scratch_bytes(1).unwrap();
    let short_parent = SharedMemoryBudget::new(apply_bytes - 1);
    let store = RetentionDeltaStore::new(CommitSeq(0), limits, &short_parent).unwrap();
    let baseline = short_parent.usage().used;
    assert_eq!(
        store
            .apply(&RetentionDeltaBatch {
                expected_previous: CommitSeq(0),
                commit_seq: CommitSeq(1),
                mutations: vec![RetentionDeltaMutation::Put(schedule("a", 1))],
            })
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert!(store.snapshot().unwrap().is_empty());
    assert_eq!(short_parent.usage().used, baseline);

    let verify_bytes = limits.verify_scratch_bytes().unwrap();
    let verify_parent = SharedMemoryBudget::new(verify_bytes - 1);
    let verify_store = RetentionDeltaStore::new(CommitSeq(0), limits, &verify_parent).unwrap();
    let baseline = verify_parent.usage().used;
    assert_eq!(
        verify_store.verify(&mut budget(1)).unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(verify_parent.usage().used, baseline);
}

#[test]
fn randomized_replacements_and_tombstones_match_ordered_oracle_and_old_snapshots() {
    let parent = SharedMemoryBudget::new(64 * 1024 * 1024);
    let limits = RetentionDeltaConfig {
        maximum_entries: 64,
        maximum_batch_mutations: 4,
        maximum_overlay_bytes: 48 * 1024 * 1024,
    };
    let store = RetentionDeltaStore::new(CommitSeq(0), limits, &parent).unwrap();
    let mut oracle = BTreeMap::<Vec<u8>, Option<RetentionRecord>>::new();
    let mut retained = Vec::new();
    let mut random = 71_u64;
    for seq in 1..=400_u64 {
        random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
        let id = format!("artifact-{:02}", (random >> 32) % 41);
        let key = RetentionKey::Schedule {
            tenant: "tenant".into(),
            retention_until: 2_000,
            artifact_id: id,
        };
        let mutation = if random.is_multiple_of(3) {
            oracle.insert(key.encode().unwrap(), None);
            RetentionDeltaMutation::Delete(key)
        } else {
            let record = RetentionRecord::Schedule {
                key,
                value: ScheduleValue {
                    artifact_version: seq,
                    artifact_system_from: seq,
                    retention_class: "standard".into(),
                    legal_hold: random & 1 == 0,
                },
            };
            oracle.insert(record.encode_key().unwrap(), Some(record.clone()));
            RetentionDeltaMutation::Put(record)
        };
        store
            .apply(&RetentionDeltaBatch {
                expected_previous: CommitSeq(seq - 1),
                commit_seq: CommitSeq(seq),
                mutations: vec![mutation],
            })
            .unwrap();
        if seq % 53 == 0 {
            retained.push((store.snapshot().unwrap(), oracle.clone()));
        }
    }

    let compare = |snapshot: &RetentionDeltaSnapshot,
                   expected: &BTreeMap<Vec<u8>, Option<RetentionRecord>>| {
        assert_eq!(
            snapshot
                .range(&RetentionRange::all(RetentionTable::Schedule))
                .map(|entry| (entry.encoded_key().to_vec(), entry.record().cloned()))
                .collect::<Vec<_>>(),
            expected
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<Vec<_>>()
        );
    };
    compare(&store.snapshot().unwrap(), &oracle);
    for (snapshot, expected) in &retained {
        compare(snapshot, expected);
    }
    drop(retained);
    store.verify(&mut budget(64)).unwrap();
}

#[test]
fn arithmetic_extremes_and_exhausted_sequence_fail_closed() {
    assert!(
        RetentionDeltaConfig {
            maximum_entries: usize::MAX,
            maximum_batch_mutations: usize::MAX,
            maximum_overlay_bytes: usize::MAX,
        }
        .validate()
        .is_err()
    );
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let store = RetentionDeltaStore::new(CommitSeq(u64::MAX), config(512 * 1024), &parent).unwrap();
    assert_eq!(
        store
            .apply(&RetentionDeltaBatch::empty(
                CommitSeq(u64::MAX),
                CommitSeq(u64::MAX),
            ))
            .unwrap_err()
            .code,
        "RETENTION_DELTA_SEQUENCE"
    );
    assert_eq!(store.snapshot().unwrap().watermark(), CommitSeq(u64::MAX));
}

fn prepared(
    batch: &RetentionDeltaBatch,
) -> cognivium_retention_api::delta::PreparedRetentionDeltaBatch {
    cognivium_retention_api::delta::PreparedRetentionDeltaBatch::prepare(
        batch,
        16,
        &SharedMemoryBudget::new(16 * 1024 * 1024),
        Deadline::unbounded(),
    )
    .unwrap()
}

fn advance(lineage: RetentionDeltaLineage, batch: &RetentionDeltaBatch) -> RetentionDeltaLineage {
    lineage
        .advance(&prepared(batch), Deadline::unbounded())
        .unwrap()
}
