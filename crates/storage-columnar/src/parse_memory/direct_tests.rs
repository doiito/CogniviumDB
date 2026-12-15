use super::*;
use cognivium_common::SharedMemoryBudget;
use cognivium_types::ResourceId;

use crate::directory_owner::GroupDirectory;
use crate::model::GroupStorage;

pub(super) fn rows(ids: &[String], mixed: bool, deleted: bool) -> Vec<PhysicalRow> {
    ids.iter()
        .enumerate()
        .map(|(index, id)| PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(index as u64 + 7),
            type_url: if mixed && index > 0 {
                "type.b"
            } else {
                "type.a"
            }
            .into(),
            schema_version: index as u32 + 1,
            operation: if deleted && index + 1 == ids.len() {
                RowOperation::Delete
            } else {
                RowOperation::Put
            },
            payload: Vec::new(),
        })
        .collect()
}

pub(super) fn fields(
    rows: &[PhysicalRow],
    first_row: usize,
    homogeneous_put_type: Option<Box<str>>,
    source_schema_summary: SourceSchemaSummary,
) -> GroupMetadata<()> {
    GroupMetadata {
        offset: first_row,
        length: 1,
        first_row,
        row_count: rows.len(),
        decoded_estimated_bytes: crate::codec::decoded_rows_estimate(rows).unwrap(),
        governed_header_memory: None,
        min_commit: rows.first().unwrap().commit_seq,
        max_commit: rows.last().unwrap().commit_seq,
        fences: (),
        unique_resource_ids: rows
            .windows(2)
            .all(|p| p[0].resource_id != p[1].resource_id),
        homogeneous_put_type,
        source_schema_summary,
        storage: GroupStorage::V2,
    }
}

pub(super) fn build(
    groups: &[Vec<PhysicalRow>],
    direct: bool,
) -> (GroupDirectory, SharedMemoryBudget, ReadMemoryPool) {
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let pool = ReadMemoryPool::new(&parent);
    let mut builder = GroupDirectoryBuilder::new(groups.len(), Some(&pool)).unwrap();
    let mut first_row = 0;
    for group in groups {
        MetadataPlan::with_rows(group, |plan| {
            if direct {
                let parts =
                    ParseAdmission::source(&pool, &mut builder).materialize_metadata(plan, None)?;
                let parsed =
                    parts.into_metadata(|hint, schema| fields(group, first_row, hint, schema));
                assert_eq!(
                    matches!(parsed, ParsedGroupMetadata::Single(_)),
                    groups.len() == 1
                );
                builder.push_parsed(parsed)?;
            } else {
                ParseAdmission::source(&pool, &mut builder).metadata(plan, None)?;
                let parts = plan.materialize()?;
                let base = fields(
                    group,
                    first_row,
                    parts.homogeneous_put_type,
                    parts.source_schema_summary,
                );
                builder.push(base.with_fences(crate::model::OwnedFenceStrings {
                    min_id: parts.min_id,
                    max_id: parts.max_id,
                }))?;
            }
            Ok(())
        })
        .unwrap();
        first_row += group.len();
    }
    (builder.finish().unwrap().freeze().unwrap(), parent, pool)
}

#[test]
fn single_source_matches_raw_metadata_and_final_charge_for_unicode_mvcc_and_delete() {
    let long = "界".repeat(1364) + "abcd";
    let suffix = "界".repeat(1365);
    for ids in [
        vec!["same".to_owned(), "same".to_owned()],
        vec!["a".to_owned(), "z".to_owned()],
        vec![long.clone(), long],
        vec![format!("a{suffix}"), format!("z{suffix}")],
    ] {
        for mixed in [false, true] {
            for deleted in [false, true] {
                let source = rows(&ids, mixed, deleted);
                let (old, old_parent, _old_pool) = build(std::slice::from_ref(&source), false);
                let (new, parent, _pool) = build(std::slice::from_ref(&source), true);
                drop(source);
                assert_eq!(&*old, &*new);
                assert_eq!(new[0].min_id().contiguous_str(), Some(ids[0].as_str()));
                assert_eq!(new[0].max_id().contiguous_str(), Some(ids[1].as_str()));
                assert_eq!(parent.usage().used, old_parent.usage().used);
                assert!(parent.usage().peak <= old_parent.usage().peak);
                drop((old, new));
                assert_eq!(parent.usage().used, 0);
                assert_eq!(old_parent.usage().used, 0);
            }
        }
    }
}

#[test]
fn combined_admission_one_byte_short_refuses_then_retries_without_spending_credit() {
    let source = rows(&["界".repeat(1364) + "abcd"], false, false);
    let (calibrated, calibration, _pool) = build(std::slice::from_ref(&source), true);
    let required = calibration.usage().peak;
    let retained = calibration.usage().used;
    drop(calibrated);
    assert_eq!(calibration.usage().used, 0);

    let parent = SharedMemoryBudget::new(required);
    let pool = ReadMemoryPool::new(&parent);
    let mut builder = GroupDirectoryBuilder::new(1, Some(&pool)).unwrap();
    let competing = parent.reserve(1).unwrap();
    let before = parent.usage().used;
    let parts = MetadataPlan::with_rows(&source, |plan| {
        let error = ParseAdmission::source(&pool, &mut builder)
            .materialize_metadata(plan, None)
            .err()
            .expect("one byte must reject before copying");
        assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
        assert!(error.retryable);
        assert_eq!(pool.usage().directory_rejections, 1);
        assert_eq!(parent.usage().used, before);
        drop(competing);
        ParseAdmission::source(&pool, &mut builder).materialize_metadata(plan, None)
    })
    .unwrap();
    assert_eq!(parent.usage().peak, required);
    builder
        .push_parsed(parts.into_metadata(|hint, schema| fields(&source, 0, hint, schema)))
        .unwrap();
    let directory = builder.finish().unwrap().freeze().unwrap();
    assert_eq!(parent.usage().used, retained);
    drop(directory);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn unpublished_parts_and_publication_unwind_release_before_the_builder_charge() {
    let source = rows(&["a".to_owned(), "z".to_owned()], true, false);
    for unwind in [false, true] {
        let parent = SharedMemoryBudget::new(64 * 1024);
        let pool = ReadMemoryPool::new(&parent);
        let mut builder = GroupDirectoryBuilder::new(1, Some(&pool)).unwrap();
        let parts = MetadataPlan::with_rows(&source, |plan| {
            ParseAdmission::source(&pool, &mut builder).materialize_metadata(plan, None)
        })
        .unwrap();
        let before = parent.usage().used;
        if unwind {
            assert!(
                std::panic::catch_unwind(|| {
                    parts.into_metadata(|_, _| panic!("cancel metadata publication"))
                })
                .is_err()
            );
        } else {
            drop(parts);
        }
        assert!(parent.usage().used < before);
        assert!(parent.usage().used > 0);
        drop(builder);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn direct_key_outlives_the_pool_and_directory_with_the_original_exact_charge() {
    let source = rows(&["a界".to_owned(), "z界".to_owned()], true, true);
    let (old, old_parent, old_pool) = build(std::slice::from_ref(&source), false);
    let old_key = old[0].fences.clone();
    drop((old, old_pool));
    let escaped_charge = old_parent.usage().used;
    assert!(escaped_charge > 0);
    drop(old_key);
    assert_eq!(old_parent.usage().used, 0);

    let (directory, parent, pool) = build(std::slice::from_ref(&source), true);
    let key = directory[0].fences.clone();
    drop(source);
    drop(pool);
    drop(directory);
    assert_eq!(key.max().contiguous_str(), Some("z界"));
    assert_eq!(parent.usage().used, escaped_charge);
    drop(key);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn multi_group_adaptation_preserves_raw_packing_at_block_boundaries() {
    for count in [4, 128, 129] {
        let groups = (0..count)
            .map(|index| rows(&[format!("long/common/prefix/{index:04}")], false, false))
            .collect::<Vec<_>>();
        let (old, old_parent, _old_pool) = build(&groups, false);
        let (new, parent, _pool) = build(&groups, true);
        assert_eq!(&*old, &*new);
        assert_eq!(parent.usage().used, old_parent.usage().used);
        assert_eq!(parent.usage().peak, old_parent.usage().peak);
        drop((old, new));
        assert_eq!(parent.usage().used, 0);
        assert_eq!(old_parent.usage().used, 0);
    }
}

#[test]
fn ready_metadata_is_rejected_by_non_single_or_already_filled_builders() {
    let source = rows(&["owned".to_owned()], false, false);
    let (directory, parent, _pool) = build(std::slice::from_ref(&source), true);
    for count in [0, 2] {
        let mut other = GroupDirectoryBuilder::new(count, None).unwrap();
        assert_eq!(
            other
                .push_parsed(ParsedGroupMetadata::Single(directory[0].clone()))
                .unwrap_err()
                .code,
            "COLUMNAR_LIMIT"
        );
    }
    let mut one = GroupDirectoryBuilder::new(1, None).unwrap();
    one.push_parsed(ParsedGroupMetadata::Single(directory[0].clone()))
        .unwrap();
    assert!(
        one.push_parsed(ParsedGroupMetadata::Single(directory[0].clone()))
            .is_err()
    );
    drop((one, directory));
    assert_eq!(parent.usage().used, 0);
}
