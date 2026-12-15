use super::*;
use crate::fence_directory::GroupDirectoryBuilder;
use crate::model::{RowHeader, RowOperation};
use crate::parse_memory::direct_tests::{build, fields, rows};
use crate::parse_memory::{MetadataPlan, ParseAdmission, ParsedGroupMetadata};
use crate::read_memory::ReadMemoryPool;
use crate::source_schema_summary::SchemaPlan;
use cognivium_common::SharedMemoryBudget;

#[test]
fn single_row_plan_matches_original_general_plan_and_quotes_at_url_boundaries() {
    for type_url in [
        "".into(),
        "类型/甲".into(),
        "x".repeat(8192),
        "x".repeat(8193),
    ] {
        for version in [0, 1, u32::MAX] {
            for operation in [RowOperation::Put, RowOperation::Delete] {
                let mut values = rows(&["a界".into()], false, false);
                values[0].type_url = type_url.clone();
                values[0].schema_version = version;
                values[0].operation = operation;
                MetadataPlan::with_rows(&values, |fast| {
                    let mut schema = SchemaPlan::empty();
                    schema.populate(
                        values
                            .iter()
                            .map(|r| (r.type_url.as_str(), r.schema_version)),
                    );
                    let hint = (operation == RowOperation::Put).then_some(type_url.as_str());
                    schema.reuse_uniform_hint(hint);
                    let original = MetadataPlan {
                        min: values[0].resource_id.as_str(),
                        max: values[0].resource_id.as_str(),
                        hint,
                        schema,
                    };
                    for columns in [None, Some(0), Some(5)] {
                        assert_eq!(fast.heap_bytes(columns)?, original.heap_bytes(columns)?);
                    }
                    let a = fast.materialize()?;
                    let b = original.materialize()?;
                    assert_eq!(a.min_id, b.min_id);
                    assert_eq!(a.max_id, b.max_id);
                    assert_eq!(a.homogeneous_put_type, b.homogeneous_put_type);
                    assert_eq!(a.source_schema_summary, b.source_schema_summary);
                    Ok(())
                })
                .unwrap();
            }
        }
    }
}

#[test]
fn single_owned_bound_fits_original_slots_and_matches_raw_directory_and_last_pin() {
    assert_eq!(
        size_of::<OwnedGroupMetadata>(),
        size_of::<GroupMetadata<crate::model::OwnedFenceStrings>>()
    );
    assert_eq!(size_of::<OwnedGroupMetadata>(), 176);
    assert_eq!(size_of::<ParsedGroupMetadata>(), 184);
    for count in [4, 128, 129] {
        let source: Vec<_> = (0..count)
            .map(|i| {
                rows(
                    &[format!("tenant/{}/{i:04}", "界".repeat(30))],
                    false,
                    false,
                )
            })
            .collect();
        let (original, original_parent, original_pool) = build(&source, true);
        let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
        let pool = ReadMemoryPool::new(&parent);
        let mut builder = GroupDirectoryBuilder::new(count, Some(&pool)).unwrap();
        for (i, values) in source.iter().enumerate() {
            let headers: Vec<_> = values.iter().map(RowHeader::from).collect();
            let pointer = headers[0].resource_id.as_str().as_ptr();
            let parts = ParseAdmission::source(&pool, &mut builder)
                .consume_header_metadata(headers, None)
                .unwrap();
            let parsed = parts.into_metadata(|hint, schema| fields(values, i, hint, schema));
            let ParsedGroupMetadata::Owned(owned) = &parsed else {
                panic!("multi-group source must keep owned endpoints")
            };
            assert!(owned.max_id.is_none());
            assert_eq!(owned.min_id.as_ptr(), pointer);
            assert_eq!(owned.max_id().as_ptr(), pointer);
            assert_eq!(
                owned.raw_charge().unwrap(),
                2 * owned.min_id.capacity() + 4 * size_of::<usize>()
            );
            assert_eq!(parsed.min_id().unwrap(), parsed.max_id().unwrap());
            builder.push_parsed(parsed).unwrap();
        }
        let directory = builder.finish().unwrap().freeze().unwrap();
        assert_eq!(&*directory, &*original);
        assert_eq!(parent.usage().used, original_parent.usage().used);
        assert_eq!(parent.usage().peak, original_parent.usage().peak);
        let key = directory[count - 1].fences.clone();
        let old_key = original[count - 1].fences.clone();
        drop((directory, original, pool, original_pool));
        assert_eq!(parent.usage().used, original_parent.usage().used);
        assert!(parent.usage().used > 0);
        drop((key, old_key));
        assert_eq!(parent.usage().used, 0);
        assert_eq!(original_parent.usage().used, 0);
    }
}

#[test]
fn unbounded_header_fixture_keeps_two_raw_bounds_and_invalid_owned_publication_releases() {
    let values = rows(&["a界".into()], false, false);
    let raw = ParseAdmission::unbounded()
        .consume_header_metadata(values.iter().map(RowHeader::from).collect(), None)
        .unwrap()
        .into_metadata(|hint, schema| fields(&values, 0, hint, schema))
        .into_raw()
        .unwrap();
    assert_eq!(raw.fences.min_id, raw.fences.max_id);
    assert_ne!(raw.fences.min_id.as_ptr(), raw.fences.max_id.as_ptr());
    for expected in [1, 4] {
        let parent = SharedMemoryBudget::new(65536);
        let pool = ReadMemoryPool::new(&parent);
        let mut builder = GroupDirectoryBuilder::new(expected, Some(&pool)).unwrap();
        let parts = MetadataPlan::with_rows(&values, |plan| {
            ParseAdmission::source(&pool, &mut builder).metadata(plan, None)?;
            plan.materialize()
        })
        .unwrap();
        let mut owned = OwnedGroupMetadata {
            fields: fields(
                &values,
                0,
                parts.homogeneous_put_type,
                parts.source_schema_summary,
            ),
            min_id: parts.min_id,
            max_id: None,
        };
        if expected > 1 {
            owned.fields.row_count = 2;
        }
        assert_eq!(
            builder.push_owned(owned).unwrap_err().code,
            "COLUMNAR_LIMIT"
        );
        assert!(builder.finish().is_err());
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn owned_block_refusal_retries_without_losing_bounds_or_raw_refund() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let pool = ReadMemoryPool::new(&parent);
    let mut builder = GroupDirectoryBuilder::new(128, Some(&pool)).unwrap();
    for index in 0..128 {
        let values = rows(&[format!("resource/{index:04}")], false, false);
        let parsed = ParseAdmission::source(&pool, &mut builder)
            .consume_header_metadata(values.iter().map(RowHeader::from).collect(), None)
            .unwrap()
            .into_metadata(|hint, schema| fields(&values, index, hint, schema));
        if index < 127 {
            builder.push_parsed(parsed).unwrap();
        } else {
            let before = pool.usage();
            let competing = parent.reserve(parent.available_bytes()).unwrap();
            assert_eq!(
                builder.push_parsed(parsed).unwrap_err().code,
                "COLUMNAR_READ_MEMORY"
            );
            assert_eq!(pool.usage().directory.used, before.directory.used);
            assert_eq!(pool.usage().directory_rejections, 1);
            drop(competing);
        }
    }
    let directory = builder.finish().unwrap().freeze().unwrap();
    assert_eq!(directory.len(), 128);
    assert_eq!(
        directory[127].max_id().cmp_str("resource/0127"),
        std::cmp::Ordering::Equal
    );
    drop(directory);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn owned_publication_cancel_and_unwind_release_every_parent_owner() {
    for unwind in [false, true] {
        let parent = SharedMemoryBudget::new(65536);
        let pool = ReadMemoryPool::new(&parent);
        let mut builder = GroupDirectoryBuilder::new(4, Some(&pool)).unwrap();
        let values = rows(&["a界".into()], false, false);
        let parts = ParseAdmission::source(&pool, &mut builder)
            .consume_header_metadata(values.iter().map(RowHeader::from).collect(), None)
            .unwrap();
        if unwind {
            assert!(
                std::panic::catch_unwind(
                    || parts.into_metadata(|_, _| panic!("cancel owned metadata"))
                )
                .is_err()
            );
        } else {
            drop(parts);
        }
        assert!(builder.finish().is_err());
        assert_eq!(parent.usage().used, 0);
        assert_eq!(pool.usage().directory_scratch.used, 0);
    }
}
