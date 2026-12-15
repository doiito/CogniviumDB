use super::*;
use crate::PayloadCodecUsage;
use crate::fence_directory::GroupDirectoryBuilder;
use crate::model::{ColumnarLimits, GroupMetadata, GroupStorage};
use crate::parse_memory::direct_tests::{build, rows};
use crate::read_memory::ReadMemoryPool;
use cognivium_common::SharedMemoryBudget;
use cognivium_types::ResourceId;
use std::sync::Arc;

fn fields(values: &[PhysicalRow]) -> GroupMetadataFields {
    GroupMetadataFields {
        offset: 0,
        length: 1,
        first_row: 0,
        row_count: values.len(),
        decoded_estimated_bytes: crate::codec::decoded_rows_estimate(values).unwrap(),
        governed_header_memory: None,
        min_commit: values.first().unwrap().commit_seq,
        max_commit: values.last().unwrap().commit_seq,
        unique_resource_ids: values
            .windows(2)
            .all(|w| w[0].resource_id != w[1].resource_id),
        storage: GroupStorage::V2,
    }
}

fn pending(
    values: Vec<PhysicalRow>,
    pool: &ReadMemoryPool,
    builder: &mut GroupDirectoryBuilder<'_>,
) -> ParsedBlock {
    let metadata = ParseAdmission::source(pool, builder)
        .metadata_from_rows(&values, None, || fields(&values))
        .unwrap();
    assert!(matches!(metadata, ParsedGroupMetadata::Pending(_)));
    ParsedBlock {
        metadata: Some(metadata),
        rows: values,
        payload_codec_usage: PayloadCodecUsage::default(),
        _scratch: None,
    }
}

#[test]
fn pending_state_fits_raw_metadata_and_preserves_rows_until_consumed() {
    assert!(
        size_of::<PendingGroupMetadata>()
            <= size_of::<GroupMetadata<crate::model::OwnedFenceStrings>>()
    );
    for count in [1, 4, 128, 129] {
        let source: Vec<_> = (0..count)
            .map(|i| rows(&[format!("{i:04}/界")], false, false))
            .collect();
        let (old, old_parent, _old_pool) = build(&source, true);
        let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
        let pool = ReadMemoryPool::new(&parent);
        let mut builder = GroupDirectoryBuilder::new(count, Some(&pool)).unwrap();
        let mut first_row = 0;
        for group in &source {
            let mut block = pending(group.clone(), &pool, &mut builder);
            assert_eq!(block.rows, *group);
            assert_eq!(block.metadata.as_ref().unwrap().row_count(), group.len());
            assert!(block.metadata.as_ref().unwrap().min_id().is_err());
            assert!(block.metadata.as_ref().unwrap().max_id().is_err());
            let id_pointer = block.rows[0].resource_id.as_str().as_ptr();
            let hint_pointer = block.rows[0].type_url.as_ptr();
            if let Some(ParsedGroupMetadata::Pending(p)) = &mut block.metadata {
                p.fields.first_row = first_row;
                p.fields.offset = first_row;
            }
            let metadata = block.take_source_metadata().unwrap();
            assert!(block.rows.is_empty() && block.metadata.is_none());
            match &metadata {
                ParsedGroupMetadata::Owned(g) => {
                    assert_eq!(g.min_id.as_ptr(), id_pointer);
                    assert!(g.max_id.is_none());
                    assert_eq!(g.max_id().as_ptr(), id_pointer);
                    assert_eq!(
                        g.fields.homogeneous_put_type.as_ref().unwrap().as_ptr(),
                        hint_pointer
                    );
                }
                ParsedGroupMetadata::Raw(g) => {
                    assert_eq!(g.fences.min_id.as_ptr(), id_pointer);
                    assert_eq!(
                        g.homogeneous_put_type.as_ref().unwrap().as_ptr(),
                        hint_pointer
                    );
                }
                ParsedGroupMetadata::Single(g) => {
                    assert_eq!(g.min_id().contiguous_str().unwrap().as_ptr(), id_pointer);
                    assert_eq!(
                        g.homogeneous_put_type.as_ref().unwrap().as_ptr(),
                        hint_pointer
                    );
                }
                ParsedGroupMetadata::Pending(_) => {
                    panic!("consumption must publish complete metadata")
                }
            }
            builder.push_parsed(metadata).unwrap();
            first_row += group.len();
        }
        let directory = builder.finish().unwrap().freeze().unwrap();
        assert_eq!(&*directory, &*old);
        assert_eq!(parent.usage().used, old_parent.usage().used);
        assert_eq!(parent.usage().peak, old_parent.usage().peak);
        drop((directory, old));
        assert_eq!(parent.usage().used, 0);
        assert_eq!(old_parent.usage().used, 0);
    }
}

#[test]
fn pending_rejects_direct_publication_and_cancellation_refunds_before_builder_exit() {
    for count in [1, 4] {
        for unwind in [false, true] {
            let parent = SharedMemoryBudget::new(64 * 1024);
            let pool = ReadMemoryPool::new(&parent);
            let mut builder = GroupDirectoryBuilder::new(count, Some(&pool)).unwrap();
            let mut block = pending(rows(&["界".into()], false, false), &pool, &mut builder);
            if unwind {
                assert!(
                    std::panic::catch_unwind(|| {
                        drop(block);
                        panic!("cancel source validation");
                    })
                    .is_err()
                );
            } else {
                let error = builder
                    .push_parsed(block.metadata.take().unwrap())
                    .unwrap_err();
                assert_eq!(error.code, "COLUMNAR_LIMIT");
                drop(block);
            }
            drop(builder);
            assert_eq!(parent.usage().used, 0);
        }
    }
}

#[test]
fn pending_detects_row_count_key_and_hint_changes_before_unquoted_materialization() {
    for count in [1, 4] {
        for changed in ["count", "id", "hint"] {
            let parent = SharedMemoryBudget::new(64 * 1024);
            let pool = ReadMemoryPool::new(&parent);
            let mut builder = GroupDirectoryBuilder::new(count, Some(&pool)).unwrap();
            let mut block = pending(rows(&["界".into()], false, false), &pool, &mut builder);
            match changed {
                "count" => block.rows.clear(),
                "id" => block.rows[0].resource_id = ResourceId::parse("界".repeat(1000)).unwrap(),
                "hint" => block.rows[0].type_url.push_str("changed"),
                _ => unreachable!(),
            }
            let error = block.take_source_metadata().unwrap_err();
            assert_eq!(error.code, "COLUMNAR_CORRUPT");
            drop((block, builder));
            assert_eq!(parent.usage().used, 0);
        }
    }
}

#[test]
fn v2_decoder_keeps_source_rows_pending_and_borrowed_query_rows_unchanged() {
    let values = rows(&["a界".into(), "z界".into()], true, true);
    let limits = ColumnarLimits::default();
    let bytes = crate::codec::encode_v2_fixture(values.clone(), &limits).unwrap();
    let directory = u64::from_le_bytes(bytes[48..56].try_into().unwrap()) as usize;
    let encoded = &bytes[64..directory];
    let parent = SharedMemoryBudget::new(256 * 1024);
    let pool = ReadMemoryPool::new(&parent);
    let mut builder = GroupDirectoryBuilder::new(1, Some(&pool)).unwrap();
    let mut source = crate::codec::decode_group(
        encoded,
        &limits,
        64,
        0,
        ParseAdmission::source(&pool, &mut builder),
    )
    .unwrap();
    assert_eq!(source.rows, values);
    assert!(matches!(
        source.metadata,
        Some(ParsedGroupMetadata::Pending(_))
    ));
    builder
        .push_parsed(source.take_source_metadata().unwrap())
        .unwrap();
    assert!(source.rows.is_empty());
    let directory = builder.finish().unwrap().freeze().unwrap();
    assert_eq!(directory[0].min_id().contiguous_str(), Some("a界"));
    assert_eq!(directory[0].max_id().contiguous_str(), Some("z界"));
    drop((source, directory));
    assert_eq!(parent.usage().used, 0);
    let query =
        crate::codec::decode_group(encoded, &limits, 64, 0, ParseAdmission::query(&pool)).unwrap();
    assert_eq!(query.rows, values);
    assert!(query.metadata.is_none());
    drop(query);
    let fixture =
        crate::codec::decode_group(encoded, &limits, 64, 0, ParseAdmission::unbounded()).unwrap();
    assert_eq!(fixture.rows, values);
    assert!(matches!(
        fixture.metadata,
        Some(ParsedGroupMetadata::Raw(_))
    ));
    drop(fixture);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn complete_v2_and_v3_source_validation_refunds_pending_metadata_on_directory_errors() {
    for v3 in [false, true] {
        for count in [1, 4, 128, 129] {
            let values: Vec<_> = (0..count)
                .flat_map(|i| rows(&[format!("{i:04}/界")], false, false))
                .collect();
            let limits = ColumnarLimits {
                row_group_rows: 1,
                ..ColumnarLimits::default()
            };
            let bytes = if v3 {
                crate::codec::encode(values.clone(), &limits)
            } else {
                crate::codec::encode_v2_fixture(values.clone(), &limits)
            }
            .unwrap();
            let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
            let pool = ReadMemoryPool::new(&parent);
            let codecs = crate::ColumnCodecRegistry::with_builtins();
            let read_limits = ColumnarLimits {
                row_group_rows: 2,
                ..limits.clone()
            };
            let parse = |data: Vec<u8>, pool: &ReadMemoryPool| {
                let length = data.len() as u64;
                let source = crate::MemoryByteSource::new(Arc::from(data));
                if v3 {
                    crate::format_v3::parse_source(&source, 0..length, &read_limits, &codecs, pool)
                } else {
                    crate::codec::parse_source(&source, 0..length, &read_limits, pool)
                }
            };
            let parsed = parse(bytes.clone(), &pool).unwrap();
            assert_eq!(parsed.row_count, values.len());
            assert_eq!(parsed.groups.len(), count);
            for (group, row) in parsed.groups.iter().zip(&values) {
                assert_eq!(
                    group.min_id().contiguous_str(),
                    Some(row.resource_id.as_str())
                );
                assert_eq!(
                    group.max_id().contiguous_str(),
                    Some(row.resource_id.as_str())
                );
                assert_eq!(group.homogeneous_put_type.as_deref(), Some("type.a"));
            }
            drop(parsed);
            assert_eq!(parent.usage().used, 0);
            let mut corrupt = bytes;
            let directory = u64::from_le_bytes(corrupt[48..56].try_into().unwrap()) as usize;
            // A valid block is decoded/prepaid before the source caller rejects
            // the directory row count. The final strong digest is checked later.
            corrupt[directory + 16 + 24..directory + 16 + 28].copy_from_slice(&2u32.to_le_bytes());
            let failed_parent = SharedMemoryBudget::new(16 * 1024 * 1024);
            let failed_pool = ReadMemoryPool::new(&failed_parent);
            let error =
                parse(corrupt, &failed_pool).expect_err("outer source validation must fail");
            assert_eq!(
                error.message,
                if v3 {
                    "row group does not match directory"
                } else {
                    "row group count does not match directory"
                }
            );
            assert!(failed_pool.usage().lazy_decode.peak > 0);
            assert_eq!(failed_parent.usage().used, 0);
            assert_eq!(failed_pool.usage().directory.used, 0);
            assert_eq!(failed_pool.usage().lazy_decode.used, 0);
            assert_eq!(failed_pool.usage().directory_pages.used, 0);
            assert_eq!(error.code, "COLUMNAR_CORRUPT");
            assert_eq!(parent.usage().used, 0);
            assert_eq!(pool.usage().directory.used, 0);
            assert_eq!(pool.usage().lazy_decode.used, 0);
            assert_eq!(pool.usage().directory_pages.used, 0);
        }
    }
}
