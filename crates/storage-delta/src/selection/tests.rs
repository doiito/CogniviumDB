use super::*;
use crate::{ImmutableRun, PhysicalMergeCursor};
use cognivium_common::{StableError, range_watermark::KeyRange};
use cognivium_storage_columnar::{
    ColumnarLimits, PayloadCompression, PointFilterPolicy, RowOperation,
};
use cognivium_types::{CommitSeq, ResourceId};

#[derive(Debug)]
struct Selected {
    range: KeyRange<ResourceId>,
    target: CommitSeq,
    complement: bool,
}
impl RowSelection for Selected {
    fn includes(&self, row: &RowHeader) -> Result<bool> {
        Ok(
            (self.range.contains(&row.resource_id) && row.commit_seq <= self.target)
                != self.complement,
        )
    }
}

#[derive(Debug)]
struct Failure;
impl RowSelection for Failure {
    fn includes(&self, _: &RowHeader) -> Result<bool> {
        Err(StableError::new("TEST_SELECTION_FAILURE", "test"))
    }
}

fn rows() -> Vec<PhysicalRow> {
    ["a", "b", "c"]
        .into_iter()
        .flat_map(|id| {
            (1..=4).map(move |seq| PhysicalRow {
                resource_id: ResourceId::parse(id).unwrap(),
                commit_seq: CommitSeq(seq),
                type_url: format!("type-{seq}"),
                schema_version: seq as u32,
                operation: if seq == 2 {
                    RowOperation::Delete
                } else {
                    RowOperation::Put
                },
                payload: if seq == 2 {
                    Vec::new()
                } else {
                    vec![seq as u8; 4096]
                },
            })
        })
        .collect()
}

fn collect(mut cursor: PhysicalMergeCursor) -> Result<Vec<PhysicalRow>> {
    let mut output = Vec::new();
    while let Some(row) = cursor.next_row()? {
        output.push(row);
    }
    Ok(output)
}

#[test]
fn complementary_header_selections_preserve_all_history_without_duplicates() {
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        for filter in [PointFilterPolicy::Off, PointFilterPolicy::blocked_bloom12()] {
            let expected = rows();
            let limits = ColumnarLimits {
                row_group_rows: 4,
                max_cached_row_group_bytes: 1,
                payload_compression: compression,
                point_filter: filter,
                ..Default::default()
            };
            let run = ImmutableRun::build(expected.clone(), CommitSeq(1), CommitSeq(4), 0, limits)
                .unwrap()
                .1;
            let select = |complement| -> Arc<dyn RowSelection> {
                Arc::new(Selected {
                    range: KeyRange::new(
                        Some(ResourceId::parse("b").unwrap()),
                        Some(ResourceId::parse("c").unwrap()),
                    )
                    .unwrap(),
                    target: CommitSeq(2),
                    complement,
                })
            };
            let chosen = PhysicalInput::selected(run.reader(), select(false));
            let residual = PhysicalInput::selected(run.reader(), select(true));
            let moved =
                collect(PhysicalMergeCursor::with_inputs(std::slice::from_ref(&chosen)).unwrap())
                    .unwrap();
            assert_eq!(
                moved,
                expected
                    .iter()
                    .filter(|row| row.resource_id.as_str() == "b" && row.commit_seq.0 <= 2)
                    .cloned()
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                collect(PhysicalMergeCursor::with_inputs(&[chosen.clone(), residual]).unwrap())
                    .unwrap(),
                expected
            );
            assert!(
                collect(PhysicalMergeCursor::with_inputs(&[chosen.clone(), chosen]).unwrap())
                    .is_err()
            );
            assert_eq!(
                collect(
                    PhysicalMergeCursor::with_inputs(&[PhysicalInput::all(run.reader())]).unwrap()
                )
                .unwrap(),
                expected
            );
        }
    }
}

#[test]
fn excluded_payloads_and_selection_errors_never_materialize() {
    let run = ImmutableRun::build(
        rows(),
        CommitSeq(1),
        CommitSeq(4),
        0,
        ColumnarLimits {
            max_cached_row_group_bytes: 1,
            ..Default::default()
        },
    )
    .unwrap()
    .1;
    let before = run.reader().lazy_usage();
    let none = Arc::new(Selected {
        range: KeyRange::all(),
        target: CommitSeq(0),
        complement: false,
    });
    assert!(
        collect(
            PhysicalMergeCursor::with_inputs(&[PhysicalInput::selected(run.reader(), none)])
                .unwrap()
        )
        .unwrap()
        .is_empty()
    );
    let after = run.reader().lazy_usage();
    assert!(after.metadata_read_calls > before.metadata_read_calls);
    assert_eq!(after.payload_read_bytes, before.payload_read_bytes);
    assert_eq!(
        after.payload_materializations,
        before.payload_materializations
    );
    assert_eq!(
        PhysicalMergeCursor::with_inputs(&[PhysicalInput::selected(
            run.reader(),
            Arc::new(Failure)
        )])
        .unwrap_err()
        .code,
        "TEST_SELECTION_FAILURE"
    );
    assert_eq!(
        run.reader().lazy_usage().payload_read_bytes,
        before.payload_read_bytes
    );
}
