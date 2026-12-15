use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, Retained, SharedMemoryBudget};

use super::*;
use crate::{ChunkValue, ClaimValue, EvidenceValue, RetentionTable, ScheduleValue};

fn mutation(id: &str, seq: u64) -> RetentionDeltaMutation {
    RetentionDeltaMutation::Put(RetentionRecord::Claim {
        key: RetentionKey::Claim {
            tenant: "private-tenant".into(),
            evidence_id: "private-evidence".into(),
            claim_id: id.into(),
        },
        value: ClaimValue {
            claim_system_from: seq,
            eligible_for_expiry: true,
        },
    })
}

fn batch(mutations: Vec<RetentionDeltaMutation>) -> RetentionDeltaBatch {
    RetentionDeltaBatch {
        expected_previous: CommitSeq(0),
        commit_seq: CommitSeq(1),
        mutations,
    }
}

fn four_tables() -> Vec<RetentionDeltaMutation> {
    vec![
        mutation("a", 1),
        RetentionDeltaMutation::Put(RetentionRecord::Schedule {
            key: RetentionKey::Schedule {
                tenant: "t".into(),
                retention_until: 123,
                artifact_id: "a".into(),
            },
            value: ScheduleValue {
                artifact_version: 1,
                artifact_system_from: 1,
                retention_class: "standard".into(),
                legal_hold: false,
            },
        }),
        RetentionDeltaMutation::Put(RetentionRecord::Chunk {
            key: RetentionKey::Chunk {
                tenant: "t".into(),
                artifact_id: "a".into(),
                chunk_id: "c".into(),
            },
            value: ChunkValue {
                chunk_version: 1,
                chunk_system_from: 1,
            },
        }),
        RetentionDeltaMutation::Put(RetentionRecord::Evidence {
            key: RetentionKey::Evidence {
                tenant: "t".into(),
                artifact_id: "a".into(),
                evidence_id: "e".into(),
            },
            value: EvidenceValue {
                artifact_version: 1,
                artifact_system_from: 1,
                evidence_system_from: 1,
            },
        }),
    ]
}

type Oracle = BTreeMap<(RetentionTable, Vec<u8>), Option<RetentionRecord>>;

fn update_oracle(oracle: &mut Oracle, input: &RetentionDeltaBatch) {
    for mutation in &input.mutations {
        let (key, value) = match mutation {
            RetentionDeltaMutation::Put(record) => (record.key(), Some(record.clone())),
            RetentionDeltaMutation::Delete(key) => (key, None),
        };
        oracle.insert((key.table(), key.encode().unwrap()), value);
    }
}

fn compare_array(snapshot: &ArraySnapshot, oracle: &Oracle) {
    assert_eq!(snapshot.entries.len(), oracle.len());
    for (actual, ((table, key), record)) in snapshot.entries.iter().zip(oracle) {
        assert_eq!((actual.0, &actual.1, &actual.2), (*table, key, record));
    }
}

fn prepare(
    batch: &RetentionDeltaBatch,
    memory: &SharedMemoryBudget,
) -> PreparedRetentionDeltaBatch {
    PreparedRetentionDeltaBatch::prepare(batch, 16, memory, Deadline::unbounded()).unwrap()
}

#[test]
fn preparation_owns_charge_until_drop_and_does_not_leak_debug_payload() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let prepared = prepare(&batch(vec![mutation("secret-id", 1)]), &memory);
    assert_eq!(
        memory.usage().used,
        retention_delta_preparation_bytes(1).unwrap()
    );
    assert!(prepared.shares_parent_memory(&memory));
    assert!(!prepared.shares_parent_memory(&memory.child(4 * 1024 * 1024)));
    let debug = format!("{prepared:?} {:?}", prepared.mutations());
    for private in ["private-tenant", "private-evidence", "secret-id"] {
        assert!(!debug.contains(private));
    }
    drop(prepared);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn consuming_visitor_retains_charge_and_releases_on_early_error() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let input = batch(vec![mutation("b", 1), mutation("a", 1)]);
    let expected = retention_delta_preparation_bytes(2).unwrap();
    let mut calls = 0;
    let failure = prepare(&input, &memory)
        .visit_owned(|_, _, _, _| {
            calls += 1;
            assert_eq!(memory.usage().used, expected);
            Err(StableError::new("TEST_STOP", "stop"))
        })
        .unwrap_err();
    assert_eq!(failure.code, "TEST_STOP");
    assert_eq!(calls, 1);
    assert_eq!(memory.usage().used, 0);
    prepare(&input, &memory)
        .visit_owned(|_, _, _, _| {
            assert_eq!(memory.usage().used, expected);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn preparation_rejects_budget_count_overflow_deadline_and_sequence_before_work() {
    let input = batch(vec![mutation("a", 1)]);
    let memory = SharedMemoryBudget::new(retention_delta_preparation_bytes(1).unwrap() - 1);
    assert!(
        PreparedRetentionDeltaBatch::prepare(&input, 1, &memory, Deadline::unbounded()).is_err()
    );
    assert_eq!(memory.usage().used, 0);
    assert!(retention_delta_preparation_bytes(usize::MAX).is_err());
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    assert_eq!(
        PreparedRetentionDeltaBatch::prepare(&input, 0, &memory, Deadline::unbounded())
            .unwrap_err()
            .code,
        "RETENTION_DELTA_LIMIT"
    );
    assert_eq!(
        PreparedRetentionDeltaBatch::prepare(&input, 1, &memory, Deadline::after(Duration::ZERO))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    for input in [
        RetentionDeltaBatch::empty(CommitSeq(0), CommitSeq(2)),
        RetentionDeltaBatch::empty(CommitSeq(u64::MAX), CommitSeq(0)),
    ] {
        assert_eq!(
            PreparedRetentionDeltaBatch::prepare(&input, 1, &memory, Deadline::unbounded())
                .unwrap_err()
                .code,
            "RETENTION_DELTA_SEQUENCE"
        );
    }
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn duplicate_put_delete_and_future_versions_release_preparation() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let put = mutation("same", 1);
    let RetentionDeltaMutation::Put(record) = &put else {
        unreachable!()
    };
    let delete = RetentionDeltaMutation::Delete(record.key().clone());
    for mutations in [
        vec![put.clone(), put.clone()],
        vec![put, delete],
        vec![mutation("future", 2)],
    ] {
        let error = PreparedRetentionDeltaBatch::prepare(
            &batch(mutations),
            4,
            &memory,
            Deadline::unbounded(),
        )
        .unwrap_err();
        assert_eq!(error.code, "PAGED_RETENTION_DELTA_CONTRACT");
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn delta_boundary_retained_heap_charges_the_encoded_key_allocation() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let input = batch(vec![mutation("a", 1)]);
    let prepared = prepare(&input, &memory);
    let item = &prepared.mutations()[0];
    let Some(RetentionRecord::Claim {
        key:
            RetentionKey::Claim {
                tenant,
                evidence_id,
                claim_id,
            },
        ..
    }) = item.record()
    else {
        panic!("expected claim");
    };
    let minimum = item.encoded_key().len()
        + tenant.capacity()
        + evidence_id.capacity()
        + claim_id.capacity()
        + 4 * (4 * std::mem::size_of::<usize>());
    assert!(
        item.retained_heap_bytes() >= minimum,
        "put retained heap {} is below {minimum}",
        item.retained_heap_bytes()
    );
    let delete = batch(vec![RetentionDeltaMutation::Delete(
        item.record().unwrap().key().clone(),
    )]);
    let prepared_delete = prepare(&delete, &memory);
    let item = &prepared_delete.mutations()[0];
    assert!(
        item.retained_heap_bytes() >= item.encoded_key().len() + 4 * std::mem::size_of::<usize>()
    );
}

#[test]
fn canonical_order_empty_commit_and_lineage_deadlines() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let mut input = batch(vec![
        mutation("z", 1),
        mutation("a", 1),
        mutation("中文\0", 1),
    ]);
    let first = prepare(&input, &memory);
    input.mutations.reverse();
    let second = prepare(&input, &memory);
    let initial = RetentionDeltaLineage::initial(CommitSeq(0));
    let forward = initial.advance(&first, Deadline::unbounded()).unwrap();
    assert_eq!(
        forward,
        initial.advance(&second, Deadline::unbounded()).unwrap()
    );
    assert_eq!(
        initial
            .advance(&first, Deadline::after(Duration::ZERO))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(
        forward
            .advance(&second, Deadline::unbounded())
            .unwrap_err()
            .code,
        "RETENTION_DELTA_SEQUENCE"
    );
    drop((first, second));
    let empty = prepare(
        &RetentionDeltaBatch::empty(CommitSeq(1), CommitSeq(2)),
        &memory,
    );
    assert!(empty.is_empty());
    assert_eq!(memory.usage().used, 0);
    assert_ne!(
        forward.advance(&empty, Deadline::unbounded()).unwrap(),
        forward
    );
}

type Entry = (RetentionTable, Vec<u8>, Option<RetentionRecord>);
type ChargedEntries = Retained<Vec<Arc<Retained<Entry>>>>;

#[derive(Debug, Clone)]
struct ArraySnapshot {
    lineage: RetentionDeltaLineage,
    entries: Arc<ChargedEntries>,
}

/// Independent test algorithm: sorted array, no page/tree/AVL dependency.
#[derive(Debug)]
struct ArrayTarget {
    parent: SharedMemoryBudget,
    retained: SharedMemoryBudget,
    state: Mutex<ArraySnapshot>,
}

impl ArrayTarget {
    fn new(parent: &SharedMemoryBudget) -> Self {
        let retained = parent.child(1024 * 1024);
        let entries = Arc::new(Retained::new(&retained, 0, Vec::new).unwrap());
        Self {
            parent: parent.clone(),
            retained,
            state: Mutex::new(ArraySnapshot {
                lineage: RetentionDeltaLineage::initial(CommitSeq(0)),
                entries,
            }),
        }
    }
}

impl RetentionDeltaTarget for ArrayTarget {
    fn base_seq(&self) -> CommitSeq {
        CommitSeq(0)
    }
    fn watermark(&self) -> CommitSeq {
        self.state.lock().unwrap().lineage.watermark()
    }
    fn lineage(&self) -> Result<RetentionDeltaLineage> {
        Ok(self.state.lock().unwrap().lineage)
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.parent.shares_account(memory)
    }
    fn maximum_batch_mutations(&self) -> usize {
        16
    }
    fn apply_prepared(
        &self,
        batch: PreparedRetentionDeltaBatch,
        deadline: Deadline,
    ) -> Result<CommitSeq> {
        if !batch.shares_parent_memory(&self.parent) {
            return Err(contract("foreign parent"));
        }
        if batch.len() > self.maximum_batch_mutations() {
            return Err(limit("too many mutations"));
        }
        let mut state = self.state.lock().unwrap();
        let lineage = state.lineage.advance(&batch, deadline)?;
        let capacity = state.entries.len().checked_add(batch.len()).unwrap();
        // Both the pointer array and individual entries are charged before allocation.
        let array_charge = self
            .retained
            .reserve(capacity * std::mem::size_of::<Arc<Retained<Entry>>>())?;
        let mut entries = Vec::with_capacity(capacity);
        entries.extend(state.entries.iter().cloned());
        batch.visit_owned(|table, key, record, heap| {
            deadline.check()?;
            let position =
                entries.binary_search_by(|entry| (entry.0, &entry.1).cmp(&(table, &key)));
            let entry = Arc::new(Retained::new(&self.retained, heap, || {
                (table, key, record)
            })?);
            match position {
                Ok(i) => entries[i] = entry,
                Err(i) => entries.insert(i, entry),
            }
            Ok(())
        })?;
        // Acquire retained ownership before releasing transient array charge.
        let entries = Arc::new(Retained::new(
            &self.retained,
            capacity * std::mem::size_of::<Arc<Retained<Entry>>>(),
            || entries,
        )?);
        drop(array_charge);
        deadline.check()?;
        *state = ArraySnapshot { lineage, entries };
        Ok(lineage.watermark())
    }
    fn verify_delta(&self, budget: &mut ResourceBudget) -> Result<()> {
        let state = self.state.lock().unwrap();
        for entry in state.entries.iter() {
            budget.consume_candidates(1)?;
            if let Some(record) = &entry.2 {
                validate_record(record, state.lineage.watermark())?;
            }
        }
        Ok(())
    }
}

#[test]
fn unsupported_pre_durable_target_refuses_without_applying_or_retaining_batch() {
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let target = ArrayTarget::new(&memory);
    let baseline = memory.usage().used;
    let dynamic: &dyn RetentionDeltaTarget = &target;
    assert_eq!(
        dynamic
            .prepare_publication(
                prepare(&batch(four_tables()), &memory),
                Deadline::unbounded()
            )
            .unwrap_err()
            .code,
        "RETENTION_DELTA_PREPARE_UNSUPPORTED"
    );
    assert_eq!(dynamic.watermark(), CommitSeq(0));
    assert_eq!(memory.usage().used, baseline);
}

#[test]
fn object_safe_spi_runs_independent_array_with_snapshot_ownership() {
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let target = ArrayTarget::new(&memory);
    let dynamic: &dyn RetentionDeltaTarget = &target;
    let first = batch(four_tables());
    let mut oracle = Oracle::new();
    update_oracle(&mut oracle, &first);
    dynamic
        .apply_prepared(prepare(&first, &memory), Deadline::unbounded())
        .unwrap();
    let old = target.state.lock().unwrap().clone();
    let old_oracle = oracle.clone();
    let mut expected = dynamic.lineage().unwrap();
    for seq in 2..=100 {
        let input = RetentionDeltaBatch {
            expected_previous: CommitSeq(seq - 1),
            commit_seq: CommitSeq(seq),
            mutations: if seq % 3 == 0 {
                vec![]
            } else {
                let entry = mutation(if seq % 2 == 0 { "a" } else { "b" }, seq);
                if seq % 5 == 0 {
                    let RetentionDeltaMutation::Put(record) = entry else {
                        unreachable!()
                    };
                    vec![RetentionDeltaMutation::Delete(record.key().clone())]
                } else {
                    vec![entry]
                }
            },
        };
        let prepared = prepare(&input, &memory);
        expected = expected.advance(&prepared, Deadline::unbounded()).unwrap();
        assert_eq!(
            dynamic
                .apply_prepared(prepared, Deadline::unbounded())
                .unwrap(),
            CommitSeq(seq)
        );
        assert_eq!(dynamic.lineage().unwrap(), expected);
        update_oracle(&mut oracle, &input);
        compare_array(&target.state.lock().unwrap(), &oracle);
        dynamic
            .verify_delta(&mut ResourceBudget::new(8, 0, Deadline::unbounded()))
            .unwrap();
    }
    assert_eq!(old.lineage.watermark(), CommitSeq(1));
    compare_array(&old, &old_oracle);
    drop(target);
    assert!(memory.usage().used > 0);
    drop(old);
    assert_eq!(memory.usage().used, 0);
}
