use super::*;
use crate::{DeltaLimits, DeltaMemTable};
use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_storage_columnar::{
    ByteSource, ColumnCodecRegistry, ColumnarLimits, ExpectedSegmentIntegrity, PhysicalRow,
    RowGroupCachePool, RowOperation,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
mod budgets;
mod failures;

fn id(index: usize) -> ResourceId {
    ResourceId::parse(format!("range-{index:04}")).unwrap()
}
fn row(index: usize, seq: u64, operation: RowOperation) -> PhysicalRow {
    PhysicalRow {
        resource_id: id(index),
        commit_seq: CommitSeq(seq),
        type_url: format!("test.{}", seq % 3),
        schema_version: 1,
        operation,
        payload: if operation == RowOperation::Put {
            vec![seq as u8; 1024]
        } else {
            Vec::new()
        },
    }
}
fn limits() -> ColumnarLimits {
    ColumnarLimits {
        row_group_rows: 2,
        max_cached_row_group_bytes: 1,
        ..Default::default()
    }
}
fn table(rows: &[PhysicalRow]) -> DeltaMemTable {
    let mut table = DeltaMemTable::new(DeltaLimits {
        columnar: limits(),
        ..Default::default()
    })
    .unwrap();
    table.apply(rows).unwrap();
    table
}
#[derive(Debug)]
struct Source {
    bytes: Vec<u8>,
    calls: AtomicUsize,
    fail: AtomicBool,
    panic: AtomicBool,
}
impl ByteSource for Source {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }
    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        self.calls.fetch_add(1, AtomicOrdering::Relaxed);
        assert!(
            !self.panic.load(AtomicOrdering::Relaxed),
            "controlled range source panic"
        );
        if self.fail.load(AtomicOrdering::Relaxed) {
            return Err(std::io::Error::other("controlled range source error"));
        }
        let start = usize::try_from(offset).map_err(std::io::Error::other)?;
        let end = start
            .checked_add(buffer.len())
            .ok_or_else(|| std::io::Error::other("range overflow"))?;
        buffer.copy_from_slice(
            self.bytes
                .get(start..end)
                .ok_or_else(|| std::io::Error::other("range absent"))?,
        );
        Ok(())
    }
}
fn reader(rows: Vec<PhysicalRow>) -> (SegmentReader, Arc<Source>) {
    let count = rows.len();
    let (bytes, _) = SegmentReader::build(rows, limits()).unwrap();
    let expected = ExpectedSegmentIntegrity {
        digest: Digest::blake3(&bytes),
        crc32: cognivium_common::checksum::hash(&bytes),
        row_count: count,
    };
    let length = bytes.len();
    let source = Arc::new(Source {
        bytes,
        calls: AtomicUsize::new(0),
        fail: AtomicBool::new(false),
        panic: AtomicBool::new(false),
    });
    let reader = SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
        source.clone(),
        0..length as u64,
        limits(),
        RowGroupCachePool::from_limits(&limits()).unwrap(),
        Arc::new(ColumnCodecRegistry::with_builtins()),
        expected,
    )
    .unwrap();
    (reader, source)
}
fn account_bytes() -> usize {
    let memory = SharedMemoryBudget::new(4096);
    let _work =
        SharedResourceBudget::new(ResourceBudget::new(1, 1, Deadline::unbounded()), &memory)
            .unwrap();
    memory.usage().used
}
fn accounts(extra: usize, units: usize, io: u64) -> (SharedMemoryBudget, SharedResourceBudget) {
    let memory = SharedMemoryBudget::new(account_bytes() + extra);
    let work = SharedResourceBudget::new(
        ResourceBudget::new(units, io, Deadline::unbounded()),
        &memory,
    )
    .unwrap();
    (memory, work)
}
fn options<'a>(
    lower: &'a ResourceId,
    upper: &'a ResourceId,
    work: &SharedResourceBudget,
    memory: &SharedMemoryBudget,
) -> GovernedRangeMergeOptions<'a> {
    GovernedRangeMergeOptions {
        lower,
        upper,
        after: None,
        snapshot: CommitSeq(100),
        work: work.clone(),
        memory: memory.clone(),
        observer: None,
    }
}

#[test]
fn mixed_sources_match_independent_mvcc_oracle_for_bounds_snapshots_and_after() {
    let mut sources = [Vec::new(), Vec::new(), Vec::new()];
    let mut all = Vec::new();
    for key in 0..12 {
        for seq in 1..=9 {
            if (key as u64 + seq).is_multiple_of(4) {
                continue;
            }
            let operation = if (key as u64 * 3 + seq).is_multiple_of(5) {
                RowOperation::Delete
            } else {
                RowOperation::Put
            };
            let row = row(key, seq, operation);
            sources[seq as usize % 3].push(row.clone());
            all.push(row);
        }
    }
    let (base, _) = reader(sources[0].clone());
    let (run, _) = reader(sources[1].clone());
    let delta = table(&sources[2]).snapshot();
    let lower = id(2);
    let upper = id(10);
    for snapshot in [0, 1, 3, 6, 9] {
        for after in [None, Some(id(2)), Some(id(5)), Some(id(9))] {
            let (memory, work) = accounts(8 * 1024 * 1024, 10_000, 1_000_000);
            let mut requested = options(&lower, &upper, &work, &memory);
            requested.snapshot = CommitSeq(snapshot);
            requested.after = after.as_ref();
            let mut cursor =
                GovernedRangeMergeCursor::new(&[&base, &run], &delta, requested).unwrap();
            let mut expected = BTreeMap::<ResourceId, PhysicalRow>::new();
            for row in &all {
                if row.resource_id < lower
                    || row.resource_id >= upper
                    || after.as_ref().is_some_and(|id| row.resource_id <= *id)
                    || row.commit_seq.0 > snapshot
                {
                    continue;
                }
                let slot = expected
                    .entry(row.resource_id.clone())
                    .or_insert_with(|| row.clone());
                if slot.commit_seq < row.commit_seq {
                    *slot = row.clone();
                }
            }
            let expected: Vec<_> = expected
                .into_values()
                .filter(|row| row.operation == RowOperation::Put)
                .collect();
            let mut actual = Vec::new();
            let mut steps = 0;
            while let Some(step) = cursor.next_id().unwrap() {
                steps += 1;
                if let Some(winner) = step.winner() {
                    actual.push((*winner.materialize().unwrap()).clone());
                }
            }
            assert_eq!(actual, expected, "snapshot={snapshot}, after={after:?}");
            assert_eq!(
                steps,
                10 - after
                    .as_ref()
                    .map_or(2, |id| id.as_str()[6..].parse::<usize>().unwrap())
            );
            assert_eq!(memory.usage().used, account_bytes());
        }
    }
}

#[test]
fn deleted_future_and_exclusive_ids_each_produce_empty_progress_without_payload() {
    let (base, _) = reader(
        (0..8)
            .map(|i| {
                row(
                    i,
                    if i.is_multiple_of(2) { 1 } else { 200 },
                    RowOperation::Put,
                )
            })
            .collect(),
    );
    let delta = table(
        &(0..8usize)
            .filter(|i| i.is_multiple_of(2))
            .map(|i| row(i, 2, RowOperation::Delete))
            .collect::<Vec<_>>(),
    )
    .snapshot();
    let (memory, work) = accounts(1024 * 1024, 100, 0);
    let (lower, upper) = (id(0), id(8));
    let operation = LazyReadOperationObserver::new();
    let mut requested = options(&lower, &upper, &work, &memory);
    requested.after = Some(&lower);
    requested.observer = Some(operation.clone());
    let mut cursor = GovernedRangeMergeCursor::new(&[&base], &delta, requested).unwrap();
    for _ in 0..8 {
        assert!(cursor.next_id().unwrap().unwrap().winner().is_none());
    }
    assert!(cursor.next_id().unwrap().is_none());
    assert_eq!(operation.receipt().lazy.payload_materializations, 0);
    assert_eq!(operation.receipt().lazy.payload_read_bytes, 0);
    assert_eq!(work.snapshot().unwrap().remaining_io_bytes, 0);
    assert_eq!(memory.usage().used, account_bytes());
}

#[test]
fn small_steps_never_reseek_or_decode_groups_twice_and_eof_is_free() {
    let (reader, _) = reader((0..20).map(|i| row(i, 1, RowOperation::Put)).collect());
    let (memory, work) = accounts(1024 * 1024, 23, 0);
    let (lower, upper) = (id(0), id(20));
    let operation = LazyReadOperationObserver::new();
    let mut requested = options(&lower, &upper, &work, &memory);
    requested.observer = Some(operation.clone());
    let mut cursor =
        GovernedRangeMergeCursor::new(&[&reader], &DeltaSnapshot::default(), requested).unwrap();
    for index in 0..20 {
        let step = cursor.next_id().unwrap().unwrap();
        assert_eq!(step.winner().unwrap().resource_id(), &id(index));
        assert_eq!(step.winner().unwrap().commit_seq(), CommitSeq(1));
    }
    for _ in 0..3 {
        assert!(cursor.next_id().unwrap().is_none());
    }
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 0);
    assert_eq!(operation.receipt().lazy.metadata_read_calls, 10);
    assert_eq!(operation.receipt().lazy.payload_read_bytes, 0);
    assert_eq!(memory.usage().used, account_bytes());
}

#[test]
fn delta_snapshot_survives_normal_writes_and_removal_without_header_copies() {
    let mut table = table(&[row(0, 1, RowOperation::Put), row(1, 1, RowOperation::Put)]);
    let old = table.snapshot();
    let (memory, work) = accounts(1024 * 1024, 100, 4096);
    let (lower, upper) = (id(0), id(3));
    let mut cursor =
        GovernedRangeMergeCursor::new(&[], &old, options(&lower, &upper, &work, &memory)).unwrap();
    drop(old);
    table
        .apply(&[
            row(0, 2, RowOperation::Delete),
            row(2, 2, RowOperation::Put),
        ])
        .unwrap();
    table.remove_through(CommitSeq(2)).unwrap();
    assert!(table.is_empty());
    assert!(table.retained_usage().used > 0);
    let step = cursor.next_id().unwrap().unwrap();
    let kept = step.winner().unwrap().materialize().unwrap();
    assert_eq!(*kept, row(0, 1, RowOperation::Put));
    assert_eq!(
        *cursor
            .next_id()
            .unwrap()
            .unwrap()
            .winner()
            .unwrap()
            .materialize()
            .unwrap(),
        row(1, 1, RowOperation::Put)
    );
    assert!(cursor.next_id().unwrap().is_none());
    drop(step);
    drop(cursor);
    assert_eq!(table.retained_usage().used, 0);
    drop(work);
    assert!(memory.usage().used > 0);
    drop(kept);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn disjoint_sources_are_pruned_with_enumeration_charge_and_zero_group_reads() {
    let (before, _) = reader(vec![row(0, 1, RowOperation::Put)]);
    let (after, _) = reader(vec![row(9, 1, RowOperation::Put)]);
    let delta = table(&[row(10, 1, RowOperation::Put)]).snapshot();
    let (memory, work) = accounts(1024 * 1024, 3, 0);
    let (lower, upper) = (id(2), id(5));
    let operation = LazyReadOperationObserver::new();
    let mut requested = options(&lower, &upper, &work, &memory);
    requested.observer = Some(operation.clone());
    let mut cursor = GovernedRangeMergeCursor::new(&[&before, &after], &delta, requested).unwrap();
    assert!(cursor.next_id().unwrap().is_none());
    assert_eq!(operation.receipt().lazy.metadata_read_calls, 0);
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 0);
    assert_eq!(memory.usage().used, account_bytes());
}
