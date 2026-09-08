#![forbid(unsafe_code)]

mod memtable;
mod merge;

pub use memtable::{DeltaLimits, DeltaMemTable, DeltaSnapshot};
pub use merge::{visible_puts_of_type, visible_row, visible_rows};

#[cfg(test)]
mod tests {
    use cognivium_storage_columnar::{ColumnarLimits, PhysicalRow, RowOperation, SegmentReader};
    use cognivium_types::{CommitSeq, ResourceId};

    use super::*;

    fn row(id: &str, seq: u64, operation: RowOperation) -> PhysicalRow {
        PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(seq),
            type_url: "test".into(),
            schema_version: 1,
            operation,
            payload: if operation == RowOperation::Put {
                format!("{id}-{seq}").into_bytes()
            } else {
                Vec::new()
            },
        }
    }

    fn limits(max_rows: usize) -> DeltaLimits {
        DeltaLimits {
            max_rows,
            max_bytes: 10_000,
            columnar: ColumnarLimits {
                row_group_rows: 2,
                max_rows: 100,
                max_row_groups: 100,
                max_resource_id_bytes: 100,
                max_type_url_bytes: 100,
                max_payload_bytes: 1_000,
                max_total_payload_bytes: 10_000,
                max_segment_bytes: 100_000,
            },
        }
    }

    #[test]
    fn batch_admission_is_atomic_and_removal_preserves_accounting() {
        let mut table = DeltaMemTable::new(limits(2)).unwrap();
        table.apply(&[row("a", 1, RowOperation::Put)]).unwrap();
        let before = table.snapshot();
        assert_eq!(
            table
                .apply(&[
                    row("b", 2, RowOperation::Put),
                    row("c", 2, RowOperation::Put),
                ])
                .unwrap_err()
                .code,
            "STORAGE_BACKPRESSURE"
        );
        assert_eq!(table.snapshot().all_rows(), before.all_rows());
        assert_eq!(table.snapshot().logical_bytes(), before.logical_bytes());
        assert_eq!(
            table
                .apply(&[row("a", 1, RowOperation::Put)])
                .unwrap_err()
                .code,
            "DUPLICATE_DELTA_KEY"
        );
        table.apply(&[row("b", 2, RowOperation::Put)]).unwrap();
        assert_eq!(table.remove_through(CommitSeq(1)).unwrap(), 1);
        assert_eq!(table.len(), 1);
        assert!(table.logical_bytes() > 0);
    }

    #[test]
    fn base_delta_merge_matches_mvcc_update_delete_and_type_oracle() {
        let columnar = limits(10).columnar;
        let (_, base) = SegmentReader::build(
            vec![
                row("a", 1, RowOperation::Put),
                row("b", 2, RowOperation::Put),
            ],
            columnar,
        )
        .unwrap();
        let mut table = DeltaMemTable::new(limits(10)).unwrap();
        table
            .apply(&[
                row("a", 3, RowOperation::Delete),
                row("c", 4, RowOperation::Put),
            ])
            .unwrap();
        let snapshot = table.snapshot();
        assert_eq!(
            visible_row(
                Some(&base),
                &snapshot,
                &ResourceId::parse("a").unwrap(),
                CommitSeq(2),
            )
            .unwrap()
            .unwrap()
            .payload,
            b"a-1"
        );
        assert_eq!(
            visible_puts_of_type(Some(&base), &snapshot, "test", CommitSeq(4))
                .unwrap()
                .into_iter()
                .map(|row| row.resource_id.as_str().to_owned())
                .collect::<Vec<_>>(),
            vec!["b", "c"]
        );
    }
}
