#![forbid(unsafe_code)]

mod codec;
mod dictionary;
mod model;
mod reader;

pub use model::{ColumnarLimits, PhysicalRow, RowOperation};
pub use reader::{SegmentCursor, SegmentReader};

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use cognivium_types::{CommitSeq, ResourceId};

    use super::*;

    fn row(id: &str, seq: u64, type_url: &str, operation: RowOperation) -> PhysicalRow {
        PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(seq),
            type_url: type_url.into(),
            schema_version: if seq % 3 == 0 { 2 } else { 1 },
            operation,
            payload: if operation == RowOperation::Put {
                format!("{id}:{seq}").into_bytes()
            } else {
                Vec::new()
            },
        }
    }

    fn limits() -> ColumnarLimits {
        ColumnarLimits {
            row_group_rows: 3,
            max_rows: 1_000,
            max_row_groups: 1_000,
            max_resource_id_bytes: 100,
            max_type_url_bytes: 100,
            max_payload_bytes: 1_000,
            max_total_payload_bytes: 100_000,
            max_segment_bytes: 1_000_000,
        }
    }

    #[test]
    fn deterministic_multi_group_round_trip_and_visibility() {
        let rows = vec![
            row("b", 5, "type.b", RowOperation::Put),
            row("a", 3, "type.a", RowOperation::Delete),
            row("c", 6, "type.a", RowOperation::Put),
            row("a", 1, "type.a", RowOperation::Put),
            row("b", 2, "type.a", RowOperation::Put),
            row("a", 2, "type.a", RowOperation::Put),
        ];
        let (bytes, reader) = SegmentReader::build(rows.clone(), limits()).unwrap();
        let (reordered, reopened) =
            SegmentReader::build(rows.into_iter().rev().collect(), limits()).unwrap();
        assert_eq!(bytes, reordered);
        assert_eq!(reader.row_count(), 6);
        assert_eq!(reader.min_commit(), CommitSeq(1));
        assert_eq!(reader.max_commit(), CommitSeq(6));
        assert_eq!(reader.all_rows().unwrap(), reopened.all_rows().unwrap());
        assert_eq!(
            reader
                .visible(&ResourceId::parse("a").unwrap(), CommitSeq(2))
                .unwrap()
                .unwrap()
                .payload,
            b"a:2"
        );
        assert_eq!(
            reader
                .visible(&ResourceId::parse("a").unwrap(), CommitSeq(3))
                .unwrap()
                .unwrap()
                .operation,
            RowOperation::Delete
        );
        assert_eq!(
            reader
                .visible_puts_of_type("type.a", CommitSeq(6))
                .unwrap()
                .into_iter()
                .map(|value| value.resource_id.as_str().to_owned())
                .collect::<Vec<_>>(),
            vec!["c"]
        );
        reader.verify().unwrap();
    }

    #[test]
    fn empty_segment_is_canonical_and_invalid_rows_fail_before_output() {
        let (first, reader) = SegmentReader::build(Vec::new(), limits()).unwrap();
        let (second, _) = SegmentReader::build(Vec::new(), limits()).unwrap();
        assert_eq!(first, second);
        assert_eq!(reader.row_count(), 0);
        assert!(reader.all_rows().unwrap().is_empty());

        let mut invalid = row("a", 1, "type", RowOperation::Delete);
        invalid.payload = vec![1];
        assert_eq!(
            SegmentReader::build(vec![invalid], limits())
                .unwrap_err()
                .code,
            "INVALID_COLUMNAR_ROW"
        );
        assert_eq!(
            SegmentReader::build(
                vec![
                    row("a", 1, "type", RowOperation::Put),
                    row("a", 1, "type", RowOperation::Put),
                ],
                limits(),
            )
            .unwrap_err()
            .code,
            "COLUMNAR_CORRUPT"
        );
    }

    #[test]
    fn sorted_builder_and_cursor_preserve_order_and_reject_unsorted_input() {
        let rows = vec![
            row("a", 1, "type", RowOperation::Put),
            row("a", 2, "type", RowOperation::Put),
            row("b", 3, "type", RowOperation::Put),
            row("c", 4, "type", RowOperation::Delete),
        ];
        let (bytes, reader) = SegmentReader::build_sorted(rows.clone(), limits()).unwrap();
        assert_eq!(
            bytes,
            SegmentReader::build(rows.clone(), limits()).unwrap().0
        );
        let mut cursor = reader.cursor();
        let mut streamed = Vec::new();
        while let Some(row) = cursor.next_row().unwrap() {
            streamed.push(row);
        }
        assert_eq!(streamed, rows);

        assert_eq!(
            SegmentReader::build_sorted(
                vec![
                    row("b", 1, "type", RowOperation::Put),
                    row("a", 2, "type", RowOperation::Put),
                ],
                limits(),
            )
            .unwrap_err()
            .code,
            "COLUMNAR_CORRUPT"
        );
    }

    #[test]
    fn corruption_truncation_features_and_limits_fail_closed() {
        let (bytes, _) = SegmentReader::build(
            vec![
                row("a", 1, "type", RowOperation::Put),
                row("b", 2, "type", RowOperation::Put),
            ],
            limits(),
        )
        .unwrap();
        for length in [0, 63, bytes.len() - 1] {
            assert!(SegmentReader::open(bytes[..length].to_vec(), limits()).is_err());
        }
        for offset in [0, 56, 64, bytes.len() - 60, bytes.len() - 1] {
            let mut corrupt = bytes.clone();
            corrupt[offset] ^= 0x40;
            assert!(SegmentReader::open(corrupt, limits()).is_err());
        }
        let mut feature = bytes.clone();
        feature[12] = 1;
        let crc = crc32fast::hash(&feature[..56]);
        feature[56..60].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            SegmentReader::open(feature, limits()).unwrap_err().code,
            "INCOMPATIBLE_FORMAT"
        );
        let mut narrow = limits();
        narrow.max_rows = 1;
        assert_eq!(
            SegmentReader::open(bytes, narrow).unwrap_err().code,
            "COLUMNAR_LIMIT"
        );
    }

    #[test]
    fn randomized_snapshots_match_ordered_oracle() {
        let mut seed = 0x4d59_5df4_d0f3_3173u64;
        let mut rows = Vec::new();
        let mut oracle = BTreeMap::<String, Vec<PhysicalRow>>::new();
        for seq in 1..=300u64 {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let id = format!("resource-{:02}", seed % 31);
            let operation = if seed % 7 == 0 {
                RowOperation::Delete
            } else {
                RowOperation::Put
            };
            let value = row(
                &id,
                seq,
                if seed & 1 == 0 { "even" } else { "odd" },
                operation,
            );
            oracle.entry(id).or_default().push(value.clone());
            rows.push(value);
        }
        let (_, reader) = SegmentReader::build(rows, limits()).unwrap();
        for snapshot in [0, 1, 17, 149, 300] {
            let expected = oracle
                .values()
                .filter_map(|versions| {
                    versions
                        .iter()
                        .rev()
                        .find(|row| row.commit_seq <= CommitSeq(snapshot))
                        .cloned()
                })
                .collect::<Vec<_>>();
            assert_eq!(reader.visible_rows(CommitSeq(snapshot)).unwrap(), expected);
        }
    }
}
