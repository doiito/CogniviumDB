use std::collections::BTreeMap;
use std::io::{Error, ErrorKind};
use std::ops::Range;
use std::sync::{Arc, Mutex};

use cognivium_storage_columnar::{
    ByteSource, ColumnarLimits, PayloadCompression, RowGroupCachePool, RowOperation,
};

use super::*;
use crate::{DeltaLimits, DeltaMemTable};

fn row(id: &str, seq: u64, operation: RowOperation) -> PhysicalRow {
    PhysicalRow {
        resource_id: ResourceId::parse(id).unwrap(),
        commit_seq: CommitSeq(seq),
        type_url: format!("point.type.{}", seq % 3),
        schema_version: 1,
        operation,
        payload: if operation == RowOperation::Put {
            vec![seq as u8; 4_097]
        } else {
            Vec::new()
        },
    }
}

fn limits(compression: PayloadCompression) -> ColumnarLimits {
    ColumnarLimits {
        row_group_rows: 2,
        payload_page_bytes: 512,
        max_read_extent_bytes: 2_048,
        payload_compression: compression,
        max_cached_row_group_bytes: 1,
        ..Default::default()
    }
}

fn build(rows: Vec<PhysicalRow>, compression: PayloadCompression) -> SegmentReader {
    SegmentReader::build(rows, limits(compression)).unwrap().1
}

#[test]
fn point_materializes_only_the_final_visible_file_version() {
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        let first = build(
            (1..=5)
                .map(|seq| row("a", seq, RowOperation::Put))
                .collect(),
            compression,
        );
        let second = build(vec![row("a", 6, RowOperation::Put)], compression);
        let future = build(vec![row("a", 9, RowOperation::Put)], compression);
        let absent = build(vec![row("z", 1, RowOperation::Put)], compression);
        let readers = [&first, &future, &second, &absent];
        let delta = DeltaSnapshot::default();
        let id = ResourceId::parse("a").unwrap();
        assert_eq!(
            visible_row_readers(&readers, &delta, &id, CommitSeq(7)).unwrap(),
            Some(row("a", 6, RowOperation::Put))
        );
        assert_eq!(first.lazy_usage().metadata_read_calls, 1);
        assert_eq!(first.lazy_usage().payload_read_bytes, 0);
        assert_eq!(first.lazy_usage().payload_materializations, 0);
        assert_eq!(second.lazy_usage().payload_materializations, 1);
        assert_eq!(second.lazy_usage().payload_materialized_bytes, 4_097);
        assert_eq!(future.lazy_usage(), Default::default());
        assert_eq!(absent.lazy_usage(), Default::default());
        assert_eq!(first.cache_usage().unwrap().insertions, 0);

        assert_eq!(
            visible_row_readers(&readers, &delta, &id, CommitSeq(4)).unwrap(),
            Some(row("a", 4, RowOperation::Put))
        );
        assert_eq!(first.lazy_usage().payload_materializations, 1);
        assert_eq!(second.lazy_usage().payload_materializations, 1);
    }
}

#[test]
fn tombstone_and_memtable_winners_never_read_file_payload() {
    let first = build(
        vec![row("a", 1, RowOperation::Put)],
        PayloadCompression::Raw,
    );
    let deleted = build(
        vec![row("a", 2, RowOperation::Delete)],
        PayloadCompression::Raw,
    );
    let readers = [&first, &deleted];
    let id = ResourceId::parse("a").unwrap();
    assert_eq!(
        visible_row_readers(&readers, &DeltaSnapshot::default(), &id, CommitSeq(2)).unwrap(),
        Some(row("a", 2, RowOperation::Delete))
    );
    let mut table = DeltaMemTable::new(DeltaLimits::default()).unwrap();
    table.apply(&[row("a", 3, RowOperation::Put)]).unwrap();
    assert_eq!(
        visible_row_readers(&readers, &table.snapshot(), &id, CommitSeq(3)).unwrap(),
        Some(row("a", 3, RowOperation::Put))
    );
    table.apply(&[row("a", 4, RowOperation::Delete)]).unwrap();
    assert_eq!(
        visible_row_readers(&readers, &table.snapshot(), &id, CommitSeq(4)).unwrap(),
        Some(row("a", 4, RowOperation::Delete))
    );
    for reader in readers {
        assert_eq!(reader.lazy_usage().payload_read_bytes, 0);
        assert_eq!(reader.lazy_usage().payload_read_extents, 0);
    }
}

#[test]
fn duplicate_candidates_fail_even_when_a_newer_source_hides_both() {
    let older = build(
        vec![row("a", 1, RowOperation::Put)],
        PayloadCompression::Raw,
    );
    let newer = build(
        vec![row("a", 2, RowOperation::Put)],
        PayloadCompression::Raw,
    );
    let duplicate = build(
        vec![row("a", 1, RowOperation::Delete)],
        PayloadCompression::Raw,
    );
    let id = ResourceId::parse("a").unwrap();
    for readers in [
        [&older, &newer, &duplicate],
        [&newer, &older, &duplicate],
        [&duplicate, &older, &newer],
    ] {
        assert_eq!(
            visible_row_readers(&readers, &DeltaSnapshot::default(), &id, CommitSeq(2))
                .unwrap_err()
                .code,
            "DELTA_MERGE_CORRUPT"
        );
    }
    let mut table = DeltaMemTable::new(DeltaLimits::default()).unwrap();
    table.apply(&[row("a", 1, RowOperation::Put)]).unwrap();
    assert_eq!(
        visible_row_readers(&[&older, &newer], &table.snapshot(), &id, CommitSeq(2))
            .unwrap_err()
            .code,
        "DELTA_MERGE_CORRUPT"
    );
    assert_eq!(older.lazy_usage().payload_materializations, 0);
    assert_eq!(newer.lazy_usage().payload_materializations, 0);
}

#[test]
fn complete_cache_path_retains_hot_reads_and_checks_shadowed_duplicates() {
    let readers = [1, 3, 2].map(|seq| {
        SegmentReader::build(
            vec![row("a", seq, RowOperation::Put)],
            ColumnarLimits::default(),
        )
        .unwrap()
        .1
    });
    let references = readers.iter().collect::<Vec<_>>();
    let id = ResourceId::parse("a").unwrap();
    let delta = DeltaSnapshot::default();
    for _ in 0..2 {
        assert_eq!(
            visible_row_readers(&references, &delta, &id, CommitSeq(3)).unwrap(),
            Some(row("a", 3, RowOperation::Put))
        );
    }
    assert!(
        readers
            .iter()
            .all(|reader| reader.cache_usage().unwrap().hits > 0)
    );
    assert!(
        readers
            .iter()
            .all(|reader| reader.lazy_usage() == Default::default())
    );
    let duplicate = [&readers[0], &readers[1], &readers[0]];
    assert_eq!(
        visible_row_readers(&duplicate, &delta, &id, CommitSeq(3))
            .unwrap_err()
            .code,
        "DELTA_MERGE_CORRUPT"
    );
}

fn version_readers(cached: bool, count: u64) -> Vec<SegmentReader> {
    (1..=count)
        .map(|seq| {
            let item = row("a", seq, RowOperation::Put);
            if cached {
                SegmentReader::build(vec![item], ColumnarLimits::default())
                    .unwrap()
                    .1
            } else {
                build(vec![item], PayloadCompression::Raw)
            }
        })
        .collect()
}

#[test]
fn small_point_merges_check_every_source_before_returning_memory() {
    let mut table = DeltaMemTable::new(DeltaLimits::default()).unwrap();
    let winner = row("a", 4, RowOperation::Delete);
    table.apply(std::slice::from_ref(&winner)).unwrap();
    let delta = table.snapshot();
    let id = ResourceId::parse("a").unwrap();
    for cached in [false, true] {
        let readers = version_readers(cached, 3);
        assert!(
            readers
                .iter()
                .all(|r| r.point_working_set_fits_cache() == cached)
        );
        let refs = readers.iter().collect::<Vec<_>>();
        for count in 1..=3 {
            for _ in 0..32 {
                let found = visible_row_readers(&refs[..count], &delta, &id, CommitSeq(4)).unwrap();
                assert_eq!(found.as_ref(), Some(&winner));
            }
        }
        for r in &readers {
            assert_eq!(r.lazy_usage().payload_materializations, 0);
            if cached {
                assert!(r.cache_usage().unwrap().hits >= 31);
            } else {
                assert_eq!(r.lazy_usage().payload_read_extents, 0);
            }
        }
    }
}

#[test]
fn duplicates_across_the_small_merge_boundary_include_all_older_commits() {
    let id = ResourceId::parse("a").unwrap();
    for cached in [false, true] {
        let readers = version_readers(cached, 16);
        let refs = readers.iter().collect::<Vec<_>>();
        for count in [3, 4, 5, 16] {
            let snapshot = CommitSeq(count as u64);
            let empty = DeltaSnapshot::default();
            let valid = &refs[..count];
            assert_eq!(
                visible_row_readers(valid, &empty, &id, snapshot).unwrap(),
                Some(row("a", snapshot.0, RowOperation::Put))
            );
            for index in [0, count - 2, count - 1] {
                let mut repeated = valid.to_vec();
                repeated.push(valid[index]);
                assert_eq!(
                    visible_row_readers(&repeated, &empty, &id, snapshot)
                        .unwrap_err()
                        .code,
                    "DELTA_MERGE_CORRUPT"
                );
                let mut table = DeltaMemTable::new(DeltaLimits::default()).unwrap();
                table
                    .apply(&[row("a", index as u64 + 1, RowOperation::Delete)])
                    .unwrap();
                assert_eq!(
                    visible_row_readers(valid, &table.snapshot(), &id, snapshot)
                        .unwrap_err()
                        .code,
                    "DELTA_MERGE_CORRUPT"
                );
            }
        }
    }
}

#[test]
fn randomized_histories_match_an_independent_oracle_at_every_snapshot() {
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        let mut seed = 0x43c0_9e18_519b_f207u64;
        let mut sources = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
        let mut oracle = BTreeMap::new();
        let mut table = DeltaMemTable::new(DeltaLimits::default()).unwrap();
        for seq in 1..=72 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let id = format!("id-{}", seed % 7);
            let operation = if seed.is_multiple_of(5) {
                RowOperation::Delete
            } else {
                RowOperation::Put
            };
            let mut value = row(&id, seq, operation);
            if operation == RowOperation::Put {
                value
                    .payload
                    .resize(129 + (seed % 1000) as usize, seq as u8);
            }
            oracle.insert((value.resource_id.clone(), value.commit_seq), value.clone());
            if seed % 5 == 1 {
                table.apply(&[value]).unwrap();
            } else {
                sources[(seed % 4) as usize].push(value);
            }
        }
        let built = sources.map(|rows| build(rows, compression));
        let delta = table.snapshot();
        for seq in 0..=73 {
            let mut readers = built.iter().collect::<Vec<_>>();
            readers.rotate_left((seq % 4) as usize);
            for index in 0..=7 {
                let id = ResourceId::parse(format!("id-{index}")).unwrap();
                let expected = oracle
                    .range((id.clone(), CommitSeq(0))..=(id.clone(), CommitSeq(seq)))
                    .next_back()
                    .map(|(_, value)| value.clone());
                assert_eq!(
                    visible_row_readers(&readers, &delta, &id, CommitSeq(seq)).unwrap(),
                    expected,
                    "snapshot={seq} id={index} compression={compression:?}"
                );
            }
        }
    }
}

#[derive(Debug)]
struct FaultSource {
    bytes: Mutex<Vec<u8>>,
    reads: Mutex<Vec<Range<usize>>>,
    fail: Mutex<Option<Range<usize>>>,
}

impl ByteSource for FaultSource {
    fn len(&self) -> u64 {
        self.bytes.lock().unwrap().len() as u64
    }

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        let start = usize::try_from(offset).unwrap();
        let range = start..start.checked_add(buffer.len()).unwrap();
        self.reads.lock().unwrap().push(range.clone());
        if self
            .fail
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|fail| range.start < fail.end && fail.start < range.end)
        {
            return Err(Error::new(
                ErrorKind::UnexpectedEof,
                "injected point short read",
            ));
        }
        buffer.copy_from_slice(&self.bytes.lock().unwrap()[range]);
        Ok(())
    }
}

fn fault_reader(seq: u64) -> (Arc<FaultSource>, SegmentReader, Range<usize>, Range<usize>) {
    let config = limits(PayloadCompression::AdaptiveZstdLevel1);
    let (bytes, _) =
        SegmentReader::build(vec![row("a", seq, RowOperation::Put)], config.clone()).unwrap();
    let source = Arc::new(FaultSource {
        bytes: Mutex::new(bytes),
        reads: Mutex::new(Vec::new()),
        fail: Mutex::new(None),
    });
    let reader = SegmentReader::open_source_region_with_cache(
        source.clone(),
        0..source.len(),
        config.clone(),
        RowGroupCachePool::from_limits(&config).unwrap(),
    )
    .unwrap();
    source.reads.lock().unwrap().clear();
    let lazy = reader
        .visible_lazy(&ResourceId::parse("a").unwrap(), CommitSeq(seq))
        .unwrap()
        .unwrap();
    assert_eq!(source.reads.lock().unwrap().len(), 1);
    let metadata = source.reads.lock().unwrap()[0].clone();
    lazy.materialize().unwrap();
    let payload = source.reads.lock().unwrap()[1].clone();
    source.reads.lock().unwrap().clear();
    (source, reader, metadata, payload)
}

#[test]
fn covered_payload_is_not_read_but_deep_verify_still_detects_corruption() {
    let (source, old, _, payload) = fault_reader(1);
    source.bytes.lock().unwrap()[payload.start] ^= 0x40;
    *source.fail.lock().unwrap() = Some(payload.clone());
    let new = build(
        vec![row("a", 2, RowOperation::Put)],
        PayloadCompression::Raw,
    );
    assert_eq!(
        visible_row_readers(
            &[&old, &new],
            &DeltaSnapshot::default(),
            &ResourceId::parse("a").unwrap(),
            CommitSeq(2)
        )
        .unwrap(),
        Some(row("a", 2, RowOperation::Put))
    );
    assert!(
        source
            .reads
            .lock()
            .unwrap()
            .iter()
            .all(|read| read.end <= payload.start || read.start >= payload.end)
    );
    *source.fail.lock().unwrap() = None;
    assert_eq!(old.verify().unwrap_err().code, "COLUMNAR_CORRUPT");
}

#[test]
fn metadata_and_winner_payload_faults_never_fall_back_to_an_old_version() {
    let id = ResourceId::parse("a").unwrap();
    for metadata_fault in [false, true] {
        for short_read in [false, true] {
            let old = build(
                vec![row("a", 1, RowOperation::Put)],
                PayloadCompression::Raw,
            );
            let (source, new, metadata, payload) = fault_reader(2);
            let range = if metadata_fault { metadata } else { payload };
            if short_read {
                *source.fail.lock().unwrap() = Some(range);
            } else {
                source.bytes.lock().unwrap()[range.start] ^= 0x20;
            }
            let error =
                visible_row_readers(&[&old, &new], &DeltaSnapshot::default(), &id, CommitSeq(2))
                    .unwrap_err();
            assert_eq!(error.code, "COLUMNAR_CORRUPT");
            assert_eq!(old.lazy_usage().payload_materializations, 0);
        }
    }
}
