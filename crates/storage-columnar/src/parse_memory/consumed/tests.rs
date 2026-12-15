use super::*;
use crate::directory_owner::GroupDirectory;
use crate::fence_directory::GroupDirectoryBuilder;
use crate::parse_memory::ParsedGroupMetadata;
use crate::parse_memory::direct_tests::{build, fields, rows};
use crate::read_memory::ReadMemoryPool;
use cognivium_common::SharedMemoryBudget;
use cognivium_types::ResourceId;

fn consume(
    groups: &[Vec<crate::PhysicalRow>],
    spare: bool,
) -> (GroupDirectory, SharedMemoryBudget, ReadMemoryPool) {
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let pool = ReadMemoryPool::new(&parent);
    let mut builder = GroupDirectoryBuilder::new(groups.len(), Some(&pool)).unwrap();
    let mut first_row = 0;
    for group in groups {
        let mut headers: Vec<_> = group.iter().map(RowHeader::from).collect();
        if spare {
            for header in &mut headers {
                let mut id = String::with_capacity(8192);
                id.push_str(header.resource_id.as_str());
                header.resource_id = ResourceId::parse(id).unwrap();
                let mut hint = String::with_capacity(8192);
                hint.push_str(&header.type_url);
                header.type_url = hint;
            }
        }
        let min_pointer = headers[0].resource_id.as_str().as_ptr();
        let max_pointer = headers.last().unwrap().resource_id.as_str().as_ptr();
        let hint_pointer = headers[0].type_url.as_ptr();
        let parts = ParseAdmission::source(&pool, &mut builder)
            .consume_header_metadata(headers, None)
            .unwrap();
        let metadata = parts.into_metadata(|hint, schema| fields(group, first_row, hint, schema));
        match &metadata {
            ParsedGroupMetadata::Owned(g) => {
                assert_eq!(g.min_id.capacity(), g.min_id.len());
                assert_eq!(g.min_id.as_ptr() == min_pointer, !spare);
                if let Some(max) = &g.max_id {
                    assert!(group.len() > 1);
                    assert_eq!(max.capacity(), max.len());
                    assert_eq!(max.as_ptr() == max_pointer, !spare);
                } else {
                    assert_eq!(group.len(), 1);
                    assert_eq!(g.max_id().as_ptr(), g.min_id.as_ptr());
                }
                if let Some(hint) = &g.fields.homogeneous_put_type {
                    assert_eq!(hint.as_ptr() == hint_pointer, !spare);
                    assert_eq!(hint.as_ref(), group[0].type_url);
                }
            }
            ParsedGroupMetadata::Raw(g) => {
                assert_eq!(g.fences.min_id.capacity(), g.fences.min_id.len());
                assert_eq!(g.fences.max_id.capacity(), g.fences.max_id.len());
                assert_eq!(g.fences.min_id.as_ptr() == min_pointer, !spare);
                if group.len() > 1 {
                    assert_eq!(g.fences.max_id.as_ptr() == max_pointer, !spare);
                }
                if let Some(hint) = &g.homogeneous_put_type {
                    assert_eq!(hint.as_ptr() == hint_pointer, !spare);
                    assert_eq!(hint.as_ref(), group[0].type_url);
                }
            }
            ParsedGroupMetadata::Pending(_) => panic!("direct header consumption must be complete"),
            ParsedGroupMetadata::Single(g) => {
                if group.first().unwrap().resource_id == group.last().unwrap().resource_id {
                    assert_eq!(
                        g.min_id().contiguous_str().unwrap().as_ptr() == min_pointer,
                        !spare
                    );
                }
                if let Some(hint) = &g.homogeneous_put_type {
                    assert_eq!(hint.as_ptr() == hint_pointer, !spare);
                    assert_eq!(hint.as_ref(), group[0].type_url);
                }
            }
        }
        builder.push_parsed(metadata).unwrap();
        first_row += group.len();
    }
    (builder.finish().unwrap().freeze().unwrap(), parent, pool)
}

#[test]
fn transferred_fields_match_borrowed_metadata_and_charge_at_group_boundaries() {
    let mut cases = Vec::new();
    for count in [1, 4, 128, 129] {
        cases.push(
            (0..count)
                .map(|i| rows(&[format!("{i:04}/界")], false, false))
                .collect(),
        );
    }
    let unicode = "界".repeat(1364) + "abcd";
    for ids in [
        vec![unicode.clone()],
        vec![unicode.clone(), unicode],
        vec!["a界".into(), "z界".into()],
    ] {
        for mixed in [false, true] {
            for deleted in [false, true] {
                cases.push(vec![rows(&ids, mixed, deleted)]);
            }
        }
    }
    for source in cases {
        let (old, old_parent, _old_pool) = build(&source, true);
        let (new, parent, _pool) = consume(&source, false);
        drop(source);
        assert_eq!(&*old, &*new);
        assert_eq!(parent.usage().used, old_parent.usage().used);
        assert_eq!(parent.usage().peak, old_parent.usage().peak);
        drop((old, new));
        assert_eq!(parent.usage().used, 0);
        assert_eq!(old_parent.usage().used, 0);
    }
}

#[test]
fn spare_capacity_uses_exact_fallback_and_preserves_original_fees() {
    for count in [1, 4] {
        let source: Vec<_> = (0..count)
            .map(|i| rows(&[format!("{i:04}/界")], false, false))
            .collect();
        let (old, old_parent, _old_pool) = build(&source, true);
        let (new, parent, _pool) = consume(&source, true);
        assert_eq!(&*old, &*new);
        assert_eq!(parent.usage().used, old_parent.usage().used);
        assert_eq!(parent.usage().peak, old_parent.usage().peak);
        drop((old, new));
        assert_eq!(parent.usage().used, 0);
        assert_eq!(old_parent.usage().used, 0);
    }
}

#[test]
fn failed_combined_admission_leaves_credit_available_for_exact_retry() {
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
    let error = ParseAdmission::source(&pool, &mut builder)
        .consume_header_metadata(source.iter().map(RowHeader::from).collect(), None)
        .err()
        .expect("one byte must reject before moving row allocations");
    assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
    assert!(error.retryable);
    assert_eq!(pool.usage().directory_rejections, 1);
    assert_eq!(parent.usage().used, before);
    drop(competing);
    let parts = ParseAdmission::source(&pool, &mut builder)
        .consume_header_metadata(source.iter().map(RowHeader::from).collect(), None)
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
fn cancellation_and_publication_unwind_release_transferred_owners() {
    let source = rows(&["a界".into(), "z界".into()], true, true);
    for unwind in [false, true] {
        let parent = SharedMemoryBudget::new(64 * 1024);
        let pool = ReadMemoryPool::new(&parent);
        let mut builder = GroupDirectoryBuilder::new(1, Some(&pool)).unwrap();
        let parts = ParseAdmission::source(&pool, &mut builder)
            .consume_header_metadata(source.iter().map(RowHeader::from).collect(), None)
            .unwrap();
        let held = parent.usage().used;
        if unwind {
            assert!(
                std::panic::catch_unwind(
                    || parts.into_metadata(|_, _| panic!("cancel publication"))
                )
                .is_err()
            );
        } else {
            drop(parts);
        }
        assert!(parent.usage().used < held);
        assert!(parent.usage().used > 0);
        drop(builder);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn transferred_key_outlives_headers_pool_and_directory_with_the_same_charge() {
    let source = rows(&["a界".into(), "z界".into()], false, false);
    let (old, old_parent, old_pool) = build(std::slice::from_ref(&source), true);
    let old_key = old[0].fences.clone();
    drop((old, old_pool));
    let old_charge = old_parent.usage().used;
    let (new, parent, pool) = consume(std::slice::from_ref(&source), false);
    let key = new[0].fences.clone();
    drop((source, new, pool));
    assert_eq!(key.max().contiguous_str(), Some("z界"));
    assert_eq!(parent.usage().used, old_charge);
    assert!(old_charge > 0);
    drop((key, old_key));
    assert_eq!(parent.usage().used, 0);
    assert_eq!(old_parent.usage().used, 0);
}
