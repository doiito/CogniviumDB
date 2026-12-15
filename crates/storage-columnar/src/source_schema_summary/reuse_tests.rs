use super::*;
use crate::model::{GroupMetadata, GroupStorage};
use crate::{ColumnarLimits, PhysicalRow, RowGroupCachePool, RowOperation, SegmentReader};
use cognivium_common::SharedMemoryBudget;
use cognivium_types::{CommitSeq, ResourceId};

fn group(hint: Option<Box<str>>, summary: SourceSchemaSummary) -> GroupMetadata<()> {
    GroupMetadata {
        offset: 0,
        length: 1,
        first_row: 0,
        row_count: 1,
        decoded_estimated_bytes: 1,
        governed_header_memory: None,
        min_commit: CommitSeq(1),
        max_commit: CommitSeq(1),
        fences: (),
        unique_resource_ids: true,
        homogeneous_put_type: hint,
        source_schema_summary: summary,
        storage: GroupStorage::V2,
    }
}

fn rows(types: &[(&str, u32, RowOperation)]) -> Vec<PhysicalRow> {
    types
        .iter()
        .enumerate()
        .map(|(index, (type_url, version, operation))| PhysicalRow {
            resource_id: ResourceId::parse(format!("key-{index:04}")).unwrap(),
            commit_seq: CommitSeq(index as u64 + 1),
            type_url: (*type_url).into(),
            schema_version: *version,
            operation: *operation,
            payload: if *operation == RowOperation::Put {
                vec![42; 8]
            } else {
                Vec::new()
            },
        })
        .collect()
}

#[test]
fn inline_uniform_matches_independent_ranges_and_keeps_original_layout() {
    assert_eq!(size_of::<SourceSchemaSummary>(), 3 * size_of::<usize>());
    assert_eq!(size_of::<GroupMetadata>(), 152);
    assert_eq!(size_of::<Option<Box<str>>>(), 2 * size_of::<usize>());
    for type_url in ["类型/甲", "类型/乙", "type.with.a.common.prefix/a"] {
        for versions in [[2, 7, 3], [0, u32::MAX, 1]] {
            let mut plan = SchemaPlan::empty();
            plan.populate(versions.into_iter().map(|v| (type_url, v)));
            let oracle = plan.materialize().unwrap();
            assert!(oracle.heap_capacity_bytes() > 0);
            plan.reuse_uniform_hint(Some(type_url));
            assert_eq!(plan.heap_bytes(), 0);
            assert_eq!(plan.allocations(), 0);
            let summary = plan.materialize().unwrap();
            assert!(matches!(summary, SourceSchemaSummary::HintRange { .. }));
            assert_eq!(summary.heap_capacity_bytes(), 0);
            assert_eq!(summary.retained_bytes(), size_of::<SourceSchemaSummary>());
            let mut metadata = group(Some(type_url.into()), summary);
            for query in [
                type_url,
                "类型/甲",
                "类型/乙",
                "type.with.a.common.prefix/b",
                "",
            ] {
                for (min, max) in [
                    (0, 0),
                    (1, 1),
                    (2, 2),
                    (3, 6),
                    (7, 7),
                    (8, 9),
                    (u32::MAX, u32::MAX),
                ] {
                    assert_eq!(
                        SourceSchemaSummary::group_definitely_excludes(&metadata, query, min, max),
                        oracle.definitely_excludes(query, min, max),
                        "{type_url:?}, {query:?}, {min}..={max}"
                    );
                }
            }
            // Missing owner text can never become a negative proof.
            metadata.homogeneous_put_type = None;
            for query in [type_url, "absent"] {
                assert!(!SourceSchemaSummary::group_definitely_excludes(
                    &metadata, query, 9, 9
                ));
            }
        }
    }
}

#[test]
fn binding_requires_full_type_equality_and_preserves_original_summary_caps() {
    for hint in [None, Some("类型/乙"), Some("类型/甲/extra")] {
        let mut plan = SchemaPlan::empty();
        plan.populate([("类型/甲", 1)].into_iter());
        let cost = (plan.heap_bytes(), plan.allocations());
        plan.reuse_uniform_hint(hint);
        assert_eq!((plan.heap_bytes(), plan.allocations()), cost);
        assert!(matches!(
            plan.materialize().unwrap(),
            SourceSchemaSummary::Ranges(_)
        ));
    }
    let mut mixed = SchemaPlan::empty();
    mixed.populate([("类型/甲", 1), ("类型/乙", 2)].into_iter());
    let cost = (mixed.heap_bytes(), mixed.allocations());
    mixed.reuse_uniform_hint(Some("类型/甲"));
    assert_eq!((mixed.heap_bytes(), mixed.allocations()), cost);
    assert!(matches!(
        mixed.materialize().unwrap(),
        SourceSchemaSummary::Ranges(_)
    ));
    for length in [
        MAX_SOURCE_SCHEMA_SUMMARY_URL_BYTES,
        MAX_SOURCE_SCHEMA_SUMMARY_URL_BYTES + 1,
    ] {
        let type_url = "x".repeat(length);
        let mut plan = SchemaPlan::empty();
        plan.populate([(type_url.as_str(), 1)].into_iter());
        plan.reuse_uniform_hint(Some(&type_url));
        let summary = plan.materialize().unwrap();
        assert_eq!(
            summary.is_available(),
            length == MAX_SOURCE_SCHEMA_SUMMARY_URL_BYTES
        );
        assert_eq!(summary.heap_capacity_bytes(), 0);
    }
    let mut finalized = SchemaPlan::empty();
    finalized.populate([("type.a", 1)].into_iter());
    finalized.reuse_uniform_hint(Some("type.a"));
    finalized.populate([("type.b", 2)].into_iter());
    assert!(matches!(
        finalized.materialize().unwrap(),
        SourceSchemaSummary::Unavailable
    ));
}

#[test]
fn metadata_quote_matches_uniform_delete_and_mixed_allocations_before_materializing() {
    use RowOperation::{Delete, Put};
    for entries in [
        vec![("类型/甲", 2, Put), ("类型/甲", 7, Put)],
        vec![("类型/甲", 2, Put), ("类型/甲", 7, Delete)],
        vec![("类型/甲", 2, Put), ("类型/乙", 7, Put)],
    ] {
        let values = rows(&entries);
        let hint = entries.iter().all(|r| r.0 == entries[0].0 && r.2 == Put);
        // Independent allocation oracle, including the original control overhead.
        let overhead = 2 * size_of::<usize>();
        let raw_fences = values[0].resource_id.as_str().len()
            + values[1].resource_id.as_str().len()
            + 2 * overhead;
        let distinct = if entries[0].0 == entries[1].0 { 1 } else { 2 };
        let schema_heap = distinct * size_of::<SourceSchemaRange>()
            + entries[0].0.len()
            + if distinct == 2 { entries[1].0.len() } else { 0 };
        let expected = raw_fences
            + if hint {
                entries[0].0.len() + overhead
            } else {
                schema_heap + (distinct + 1) * overhead
            };
        crate::parse_memory::MetadataPlan::with_rows(&values, |plan| {
            assert_eq!(plan.heap_bytes(None)?, expected);
            let parts = plan.materialize()?;
            assert_eq!(
                matches!(
                    parts.source_schema_summary,
                    SourceSchemaSummary::HintRange { .. }
                ),
                hint
            );
            assert_eq!(
                parts.homogeneous_put_type.as_deref(),
                hint.then_some(entries[0].0)
            );
            let metadata = group(parts.homogeneous_put_type, parts.source_schema_summary);
            let oracle = SourceSchemaSummary::from_rows(&values);
            for query in ["类型/甲", "类型/乙", "absent"] {
                for (min, max) in [(1, 1), (2, 2), (3, 6), (7, 7), (8, u32::MAX)] {
                    assert_eq!(
                        SourceSchemaSummary::group_definitely_excludes(&metadata, query, min, max),
                        oracle.definitely_excludes(query, min, max)
                    );
                }
            }
            Ok(())
        })
        .unwrap();
    }
}

#[test]
fn real_reader_binds_equal_length_unicode_hints_and_clone_keeps_parent_admission() {
    let values = rows(&[
        ("类型/甲", 2, RowOperation::Put),
        ("类型/甲", 7, RowOperation::Put),
        ("类型/乙", 3, RowOperation::Put),
        ("类型/乙", 8, RowOperation::Put),
    ]);
    let limits = ColumnarLimits {
        row_group_rows: 2,
        ..ColumnarLimits::default()
    };
    let bytes = SegmentReader::build_sorted(values.clone(), limits.clone())
        .unwrap()
        .0;
    let parent = SharedMemoryBudget::new(8 * 1024 * 1024);
    let cache = RowGroupCachePool::from_limits_with_memory(&limits, parent.clone()).unwrap();
    let reader = SegmentReader::open_with_cache(bytes, limits, cache.clone()).unwrap();
    assert_eq!(reader.groups.len(), 2);
    for (index, metadata) in reader.groups.iter().enumerate() {
        assert!(matches!(
            metadata.source_schema_summary,
            SourceSchemaSummary::HintRange { .. }
        ));
        let oracle = SourceSchemaSummary::from_rows(&values[2 * index..2 * index + 2]);
        for query in ["类型/甲", "类型/乙", "absent"] {
            for (min, max) in [(1, 1), (2, 2), (3, 7), (8, 8), (9, 9)] {
                assert_eq!(
                    SourceSchemaSummary::group_definitely_excludes(metadata, query, min, max),
                    oracle.definitely_excludes(query, min, max)
                );
            }
        }
    }
    let retained = parent.usage().used;
    assert!(retained > 0);
    let clone = reader.clone();
    drop((reader, cache));
    assert_eq!(parent.usage().used, retained);
    assert_eq!(
        clone.visible(&values[0].resource_id, CommitSeq(4)).unwrap(),
        Some(values[0].clone())
    );
    drop(clone);
    assert_eq!(parent.usage().used, 0);
}
