use super::*;
use crate::{ColumnarLimits, RowOperation};

fn row(key: usize, seq: u64) -> PhysicalRow {
    PhysicalRow {
        resource_id: ResourceId::parse(format!("{key:04}-资源")).unwrap(),
        commit_seq: CommitSeq(seq),
        type_url: format!("batch-{}", key % 3),
        schema_version: (key % 5) as u32 + 1,
        operation: RowOperation::Put,
        payload: (key as u64).to_le_bytes().to_vec(),
    }
}

fn uncached(rows: Vec<PhysicalRow>) -> SegmentReader {
    let limits = ColumnarLimits {
        max_cached_row_group_bytes: 1,
        row_group_rows: 2048,
        ..Default::default()
    };
    let (_, reader) = SegmentReader::build(rows, limits).unwrap();
    assert!(!reader.point_working_set_fits_cache());
    reader
}

fn query(
    reader: &SegmentReader,
    ids: &[&ResourceId],
    snapshot: u64,
    groups: u64,
) -> Vec<Option<PhysicalRow>> {
    let op = LazyReadOperationObserver::new();
    let batch = reader
        .visible_lazy_batch_observed(ids, CommitSeq(snapshot), None, op.clone())
        .unwrap();
    let receipt = op.receipt();
    assert_eq!(receipt.lazy.point_batch_calls, 1);
    assert_eq!(receipt.lazy.point_batch_ids, ids.len() as u64);
    assert_eq!(receipt.lazy.point_batch_groups, groups);
    assert_eq!(receipt.lazy.metadata_read_calls, groups);
    assert_eq!(receipt.lazy.payload_read_pages, 0);
    assert_eq!(receipt.source.resident_calls, groups);
    assert_eq!(
        receipt.source.resident_bytes,
        receipt.lazy.metadata_read_bytes
    );
    assert_eq!(receipt.source.source_calls, 0);
    let result = LazyPhysicalRow::materialize_optional_batch(batch, usize::MAX, None).unwrap();
    let completed = op.receipt();
    eprintln!("BATCH_READS {snapshot} {completed:?}");
    assert_eq!(result.len(), ids.len());
    result
}

#[test]
fn uncached_batch_sparse_history_keeps_positions_and_read_counts() {
    let mut rows = vec![row(0, 5), row(2048, 1), row(2048, 3), row(4095, 1)];
    rows[2].operation = RowOperation::Delete;
    rows[2].payload.clear();
    let reader = uncached(rows.clone());
    let ids: Vec<_> = (0..4096).map(|i| row(i, 1).resource_id).collect();
    let refs: Vec<_> = ids.iter().collect();
    for seq in [2, 3, 5] {
        let actual = query(&reader, &refs, seq, 1);
        for (id, value) in ids.iter().zip(actual) {
            let expected = rows
                .iter()
                .rfind(|r| &r.resource_id == id && r.commit_seq.0 <= seq);
            assert_eq!(value.as_ref(), expected);
        }
    }
    let before = reader.lazy_usage();
    let missing = query(&reader, &refs[1..2048], 5, 1);
    assert!(missing.iter().all(Option::is_none));
    assert_eq!(
        before.payload_read_pages,
        reader.lazy_usage().payload_read_pages
    );
}

#[test]
fn uncached_dense_batch_spans_two_groups() {
    let rows: Vec<_> = (0..4096).map(|i| row(i, 1)).collect();
    let reader = uncached(rows.clone());
    let ids: Vec<_> = rows.iter().map(|r| &r.resource_id).collect();
    let actual = query(&reader, &ids, 1, 2);
    for (value, expected) in actual.into_iter().zip(rows) {
        assert_eq!(value, Some(expected));
    }
}

#[test]
fn empty_selection_still_checks_late_corruption_in_every_metadata_column() {
    let rows = [row(0, 1), row(3, 7), row(3, 9)];
    let columns = crate::codec::encode_authority_columns(&rows).unwrap();
    let limits = ColumnarLimits::default();
    let gap = row(2, 1).resource_id;
    for candidates in [vec![(4, &gap)], vec![(4, &rows[0].resource_id)]] {
        let decode = |cols: &[Vec<u8>; 9]| {
            decode_authority_visible_headers_batch(
                std::array::from_fn(|i| cols[i].as_slice()),
                cols[8].len(),
                rows.len(),
                &limits,
                &candidates,
                CommitSeq(8),
            )
        };
        let valid = decode(&columns).unwrap();
        if candidates[0].1 == &gap {
            assert!(valid.is_empty());
        } else {
            assert_eq!(valid.len(), 1);
            assert_eq!(valid[0].output_index, 4);
            assert_eq!(valid[0].header.resource_id, rows[0].resource_id);
        }
        for col in 0..8 {
            let mut broken = columns.clone();
            broken[col].push(0);
            assert_eq!(
                decode(&broken).unwrap_err().code,
                "COLUMNAR_CORRUPT",
                "column {col}"
            );
        }
        let mut invalid_delta = columns.clone();
        *invalid_delta[4].last_mut().unwrap() = 0;
        assert_eq!(decode(&invalid_delta).unwrap_err().code, "COLUMNAR_CORRUPT");
    }
}

#[test]
fn request_limit_and_strict_order_precede_dictionary_parsing() {
    let a = row(1, 1).resource_id;
    let b = row(2, 1).resource_id;
    let invalid = [&[][..]; 8];
    for candidates in [[(0, &b), (1, &a)], [(2, &a), (5, &a)]] {
        for limit in [1, 2] {
            let limits = ColumnarLimits {
                max_lazy_materializations_per_batch: limit,
                ..Default::default()
            };
            let err = decode_authority_visible_headers_batch(
                invalid,
                0,
                2,
                &limits,
                &candidates,
                CommitSeq(1),
            )
            .unwrap_err();
            if limit == 1 {
                assert_eq!(err.code, "COLUMNAR_LIMIT");
            } else {
                assert_eq!(err.code, "COLUMNAR_CORRUPT");
                assert!(err.message.contains("not strictly ordered"));
            }
        }
    }
}

#[test]
fn sparse_headers_match_reverse_scan_with_nonconsecutive_output_slots() {
    let mut rows = vec![
        row(0, 8),
        row(2, 1),
        row(2, 3),
        row(2, 6),
        row(4, 1),
        row(6, 9),
    ];
    rows[2].operation = RowOperation::Delete;
    rows[2].payload.clear();
    let columns = crate::codec::encode_authority_columns(&rows).unwrap();
    let ids: Vec<_> = (0..8).map(|i| row(i, 1).resource_id).collect();
    for mask in 0..256 {
        let candidates: Vec<_> = ids
            .iter()
            .enumerate()
            .filter(|(i, _)| mask & (1 << i) != 0)
            .map(|(i, id)| (3 * i + 1, id))
            .collect();
        for seq in [0, 1, 2, 3, 5, 6, 8, 9, u64::MAX] {
            let selected = decode_authority_visible_headers_batch(
                std::array::from_fn(|i| columns[i].as_slice()),
                columns[8].len(),
                rows.len(),
                &ColumnarLimits::default(),
                &candidates,
                CommitSeq(seq),
            )
            .unwrap();
            let mut actual = selected.into_iter();
            for &(index, id) in &candidates {
                if let Some(expected) = rows
                    .iter()
                    .rfind(|r| &r.resource_id == id && r.commit_seq.0 <= seq)
                {
                    let hit = actual.next().unwrap();
                    assert_eq!(hit.output_index, index);
                    assert_eq!(hit.header.resource_id, *id);
                    assert_eq!(hit.header.commit_seq, expected.commit_seq);
                    assert_eq!(hit.header.operation, expected.operation);
                    assert_eq!(hit.header.type_url, expected.type_url);
                    assert_eq!(hit.header.schema_version, expected.schema_version);
                    assert_eq!(columns[8][hit.payload_range], expected.payload);
                }
            }
            assert!(actual.next().is_none());
        }
    }
}
