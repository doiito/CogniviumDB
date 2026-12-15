use super::*;
use crate::model::{GroupStorage, PhysicalRow, RowOperation};
use crate::source_schema_summary::SourceSchemaSummary;
use cognivium_types::CommitSeq;

fn group(min: &str, max: &str) -> GroupMetadata<crate::model::OwnedFenceStrings> {
    let (min_id, max_id) = (min.to_owned(), max.to_owned());
    GroupMetadata {
        offset: 0,
        length: 1,
        first_row: 0,
        row_count: 1,
        decoded_estimated_bytes: 1,
        governed_header_memory: None,
        min_commit: CommitSeq(1),
        max_commit: CommitSeq(1),
        fences: crate::model::OwnedFenceStrings { min_id, max_id },
        unique_resource_ids: true,
        homogeneous_put_type: None,
        source_schema_summary: SourceSchemaSummary::Unavailable,
        storage: GroupStorage::V2,
    }
}

fn build(keys: &[String]) -> crate::directory_owner::ParsedDirectory {
    let mut builder = GroupDirectoryBuilder::new(keys.len(), None).unwrap();
    for key in keys {
        builder.push(group(key, key)).unwrap();
    }
    builder.finish().unwrap()
}

#[test]
fn short_and_full_blocks_preserve_endpoint_text_and_last_owner() {
    for count in [2, 3, 4, 5, 128, 129, 130, 131, 132, 133] {
        for prefix in ["", "目标/中文共同前缀/地理信息/"] {
            let parent = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
            let pool = ReadMemoryPool::new(&parent);
            let mut builder = GroupDirectoryBuilder::new(count, Some(&pool)).unwrap();
            let mut keys = Vec::new();
            for i in 0..count {
                let min = format!("{prefix}{i:03}a");
                let max = if i % 2 == 0 {
                    min.clone()
                } else {
                    format!("{prefix}{i:03}b")
                };
                let mut entry = group(&min, &max);
                if min != max {
                    entry.row_count = 2;
                }
                builder.push(entry).unwrap();
                keys.push((min, max));
            }
            let directory = builder.finish().unwrap().freeze().unwrap();
            assert_eq!(directory.len(), count);
            for (entry, (min, max)) in directory.iter().zip(&keys) {
                assert_eq!(full(&entry.min_id()), *min);
                assert_eq!(full(&entry.max_id()), *max);
            }
            for block in directory.chunks(GROUPS_PER_BLOCK) {
                let owner = block[0].fences.block();
                assert_eq!(Arc::strong_count(owner), block.len());
                if prefix.is_empty() || block.len() == 1 {
                    assert_eq!(owner.prefix_len, 0);
                } else if block.len() >= 4 {
                    assert!(owner.prefix_len >= prefix.len());
                }
                assert!(block.iter().all(|g| Arc::ptr_eq(g.fences.block(), owner)));
                println!(
                    "packed count={count} prefix={} groups={} stored_prefix={} bytes={} paid={}",
                    prefix.len(),
                    block.len(),
                    owner.prefix_len,
                    owner.data.len(),
                    parent.usage().used,
                );
            }
            let last = directory[count - 1].fences.clone();
            let paid = last.block()._reservation.as_ref().unwrap().bytes();
            drop(directory);
            drop(pool);
            assert_eq!(parent.usage().used, paid);
            assert_eq!(full(&last.max()), keys[count - 1].1);
            drop(last);
            assert_eq!(parent.usage().used, 0);
        }
    }
}

#[test]
fn one_reference_per_group_matches_block_sharing_and_exact_last_owner_charge() {
    assert_eq!(size_of::<FenceBounds>(), 24);
    assert_eq!(size_of::<GroupMetadata>(), 152);
    assert_eq!(
        size_of::<GroupMetadata<crate::model::OwnedFenceStrings>>(),
        176
    );
    assert_eq!(size_of::<OwnedGroupMetadata>(), 176);
    assert_eq!(size_of::<crate::parse_memory::ParsedGroupMetadata>(), 184);
    for count in [1, 4, GROUPS_PER_BLOCK, GROUPS_PER_BLOCK + 1] {
        let parent = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
        let pool = ReadMemoryPool::new(&parent);
        let keys = (0..count)
            .map(|index| format!("共享/知识/{}/{index:04}", "前缀".repeat(16)))
            .collect::<Vec<_>>();
        let mut builder = GroupDirectoryBuilder::new(count, Some(&pool)).unwrap();
        for key in &keys {
            builder.push(group(key, key)).unwrap();
        }
        let directory = builder.finish().unwrap().freeze().unwrap();
        for (index, entry) in directory.iter().enumerate() {
            let block_start = index / GROUPS_PER_BLOCK * GROUPS_PER_BLOCK;
            let owners = (count - block_start).min(GROUPS_PER_BLOCK);
            assert_eq!(Arc::strong_count(entry.fences.block()), owners);
            assert!(std::ptr::eq(entry.min_id().block, entry.max_id().block));
            assert_eq!(entry.min_id().cmp_str(&keys[index]), Ordering::Equal);
            assert_eq!(entry.max_id().cmp_str(&keys[index]), Ordering::Equal);
        }
        let escaped = directory[count - 1].fences.clone();
        let charge = escaped.block()._reservation.as_ref().unwrap().bytes();
        drop(directory);
        drop(pool);
        assert_eq!(Arc::strong_count(escaped.block()), 1);
        assert_eq!(parent.usage().used, charge);
        assert_eq!(escaped.max().cmp_str(&keys[count - 1]), Ordering::Equal);
        drop(escaped);
        assert_eq!(parent.usage().used, 0);
    }
}

fn full(key: &FenceKey<'_>) -> String {
    let (a, b) = key.parts();
    String::from_utf8(a.iter().chain(b).copied().collect()).unwrap()
}

fn materialized_group(
    parts: crate::parse_memory::MetadataParts,
    rows: usize,
) -> GroupMetadata<crate::model::OwnedFenceStrings> {
    let mut entry = group("", "");
    entry.fences.min_id = parts.min_id;
    entry.fences.max_id = parts.max_id;
    entry.homogeneous_put_type = parts.homogeneous_put_type;
    entry.source_schema_summary = parts.source_schema_summary;
    entry.row_count = rows;
    entry.max_commit = CommitSeq(rows as u64);
    entry
}

#[test]
fn prepaid_metadata_can_materialize_with_no_free_parent_bytes_and_cancel_cleanly() {
    let root = cognivium_common::SharedMemoryBudget::new(64 * 1024);
    let pool = ReadMemoryPool::new(&root);
    let mut builder = GroupDirectoryBuilder::new(4, Some(&pool)).unwrap();
    let row = PhysicalRow {
        resource_id: cognivium_types::ResourceId::parse("credit/0000").unwrap(),
        commit_seq: CommitSeq(1),
        type_url: "credit.type".into(),
        schema_version: 1,
        operation: RowOperation::Put,
        payload: Vec::new(),
    };
    let before = pool.usage().directory.used;
    let held = root.reserve(root.available_bytes()).unwrap();
    let parts = crate::parse_memory::MetadataPlan::with_rows(&[row], |plan| {
        assert!(plan.heap_bytes(None)? <= crate::directory_owner::allocation_plan(4)?.1);
        crate::parse_memory::ParseAdmission::source(&pool, &mut builder).metadata(plan, None)?;
        assert_eq!(root.available_bytes(), 0);
        assert_eq!(pool.usage().directory.used, before);
        plan.materialize()
    })
    .unwrap();
    drop(held);
    builder.push(materialized_group(parts, 1)).unwrap();
    assert!(
        builder.finish().is_err(),
        "unfinished parse must cancel all owners"
    );
    assert_eq!(root.usage().used, 0);
}

#[test]
fn live_metadata_is_covered_without_exceeding_the_previous_stage_bound() {
    for count in [1, 4, GROUPS_PER_BLOCK, GROUPS_PER_BLOCK + 1] {
        for long in [false, true] {
            let root = cognivium_common::SharedMemoryBudget::new(8 * 1024 * 1024);
            let pool = ReadMemoryPool::new(&root);
            let mut builder = GroupDirectoryBuilder::new(count, Some(&pool)).unwrap();
            let (retained, previous_allowance) =
                crate::directory_owner::allocation_plan(count).unwrap();
            let (mut permanent, mut pending) = (0, 0);
            for index in 0..count {
                let id = if long {
                    format!("{}/{index:03}", "界".repeat(1364))
                } else {
                    format!("credit/{index:03}")
                };
                let rows = (0..if index % 3 == 0 { 2 } else { 1 })
                    .map(|version| PhysicalRow {
                        resource_id: cognivium_types::ResourceId::parse(id.clone()).unwrap(),
                        commit_seq: CommitSeq(version + 1),
                        type_url: format!("credit.type.{version}"),
                        schema_version: version as u32 + 1,
                        operation: RowOperation::Put,
                        payload: Vec::new(),
                    })
                    .collect::<Vec<_>>();
                let (parts, quote, raw) =
                    crate::parse_memory::MetadataPlan::with_rows(&rows, |plan| {
                        let (quote, raw) = (plan.heap_bytes(None)?, plan.raw_fence_bytes()?);
                        crate::parse_memory::ParseAdmission::source(&pool, &mut builder)
                            .metadata(plan, None)?;
                        Ok((plan.materialize()?, quote, raw))
                    })
                    .unwrap();
                permanent += quote - raw;
                pending += raw;
                let check = |builder: &GroupDirectoryBuilder<'_>, pending| {
                    let paid = builder.array_reservation.as_ref().unwrap().bytes();
                    let live = retained + permanent + pending;
                    assert!(paid >= live, "live metadata must remain prepaid");
                    assert!(
                        paid <= live + previous_allowance,
                        "old same-stage bound exceeded"
                    );
                };
                check(&builder, pending);
                builder.push(materialized_group(parts, rows.len())).unwrap();
                if builder.pending_len() == 0 {
                    pending = 0;
                }
                check(&builder, pending);
            }
            let directory = builder.finish().unwrap().freeze().unwrap();
            let key_owners = directory
                .iter()
                .flat_map(|entry| [entry.min_id(), entry.max_id()])
                .map(|key| {
                    (
                        key.storage_id(),
                        key.block._reservation.as_ref().unwrap().bytes(),
                    )
                })
                .collect::<std::collections::BTreeMap<_, _>>();
            assert_eq!(
                pool.usage().directory.used,
                retained + permanent + key_owners.values().sum::<usize>()
            );
            assert_eq!(directory.len(), count);
            drop(directory);
            assert_eq!(root.usage().used, 0);
        }
    }
}

#[test]
fn pooled_keys_preserve_unicode_prefix_order_and_full_endpoints() {
    let prefix = "prefix/知识/".to_owned() + &"x".repeat(128);
    let keys = (0..260)
        .map(|i| format!("{prefix}{}/{i:04}", if i < 130 { "é" } else { "ê" }))
        .collect::<Vec<_>>();
    let packed = build(&keys);
    assert_eq!(size_of::<FenceKey>(), 16);
    assert_eq!(
        packed.first().unwrap().min_id().contiguous_str(),
        Some(keys[0].as_str())
    );
    assert_eq!(
        packed.last().unwrap().max_id().contiguous_str(),
        Some(keys[259].as_str())
    );
    let probes = [
        "",
        prefix.as_str(),
        keys[0].as_str(),
        keys[127].as_str(),
        keys[259].as_str(),
        "最大键",
    ];
    for (i, g) in packed.iter().enumerate() {
        assert_eq!(full(&g.min_id()), keys[i]);
        assert_eq!(full(&g.max_id()), keys[i]);
        for target in probes {
            assert_eq!(g.min_id().cmp_str(target), keys[i].as_str().cmp(target));
        }
        for (j, other) in packed.iter().enumerate() {
            assert_eq!(g.min_id().cmp(&other.max_id()), keys[i].cmp(&keys[j]));
        }
    }
}

#[test]
fn prefix_stops_before_multibyte_character_and_maximum_keys_roundtrip() {
    let prefix = "x".repeat(128);
    let keys = vec![
        format!("{prefix}é/0"),
        format!("{prefix}é/1"),
        format!("{prefix}é/2"),
        format!("{prefix}ê/3"),
    ];
    let packed = build(&keys);
    assert_eq!(packed[0].min_id().block.prefix_len, 128);
    let max = "界".repeat(1364) + "abcd";
    assert_eq!(max.len(), 4096);
    let more = build(&[max.clone(), max.clone(), max.clone()]);
    assert_eq!(
        more[1].min_id().block.prefix_len,
        0,
        "repeated whole key is cheaper than prefix plus full endpoints"
    );
    assert_eq!(full(&more[1].min_id()), max);
    let a = FenceBounds::pair(&max, &max).unwrap();
    assert_eq!(a.min(), more[1].min_id());
}

#[test]
fn plain_short_high_entropy_and_duplicate_blocks_share_exact_storage() {
    for keys in [
        vec!["a".to_owned(), "m".to_owned(), "z".to_owned()],
        vec!["same".to_owned(); 260],
    ] {
        let packed = build(&keys);
        for (i, g) in packed.iter().enumerate() {
            assert_eq!(g.min_id().block.prefix_len, 0);
            assert_eq!(full(&g.min_id()), keys[i]);
            if i % GROUPS_PER_BLOCK != 0 {
                assert!(Arc::ptr_eq(packed[i - 1].fences.block(), g.fences.block()));
            }
        }
    }
}

#[test]
fn bounded_builder_counts_and_last_key_owner_are_preserved() {
    let mut builder = GroupDirectoryBuilder::new(1, None).unwrap();
    builder.push(group("a", "b")).unwrap();
    assert_eq!(
        builder.push(group("c", "d")).unwrap_err().code,
        "COLUMNAR_LIMIT"
    );
    let packed = builder.finish().unwrap();
    let weak = Arc::downgrade(packed[0].fences.block());
    let key = packed[0].fences.clone();
    drop(packed);
    assert!(weak.upgrade().is_some());
    assert_eq!(key.max().cmp_str("b"), Ordering::Equal);
    drop(key);
    assert!(weak.upgrade().is_none());
    assert_eq!(
        GroupDirectoryBuilder::new(1, None)
            .unwrap()
            .finish()
            .unwrap_err()
            .code,
        "COLUMNAR_CORRUPT"
    );
    assert!(GroupDirectoryBuilder::new(usize::MAX, None).is_err());
}

#[test]
fn admitted_directory_rejects_before_arrays_and_keeps_escaped_key_charge() {
    let root = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
    let parent = root.child(1024 * 1024);
    let pool = ReadMemoryPool::new(&parent);
    let (retained, transfer) = crate::directory_owner::allocation_plan(257).unwrap();
    let required = pool
        .directory_reservation_bytes(retained + transfer)
        .unwrap();
    assert_eq!(required - retained - transfer, 0);
    let competing = root.reserve(root.available_bytes() - required + 1).unwrap();
    let error = GroupDirectoryBuilder::new(257, Some(&pool)).unwrap_err();
    assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
    assert!(error.retryable);
    assert_eq!(pool.usage().directory.peak, 0);
    assert_eq!(pool.usage().directory_scratch.peak, 0);
    drop(competing);
    let mut builder = GroupDirectoryBuilder::new(257, Some(&pool)).unwrap();
    assert_eq!(
        builder.pending.as_ref().unwrap().capacity(),
        GROUPS_PER_BLOCK
    );
    assert_eq!(pool.usage().directory.used, required);
    assert_eq!(
        pool.usage().directory_scratch.used,
        GROUPS_PER_BLOCK * size_of::<GroupMetadata<crate::model::OwnedFenceStrings>>()
    );
    for n in 0..257 {
        builder
            .push(group(&format!("prefix/{n:04}"), &format!("prefix/{n:04}")))
            .unwrap();
    }
    let parsed = builder.finish().unwrap();
    assert_eq!(pool.usage().directory_scratch.used, 0);
    let address = parsed.as_ptr();
    let frozen = parsed.freeze().unwrap();
    assert_eq!(frozen.as_ptr(), address);
    let key = frozen[128].fences.clone();
    let expected_key_charge = key.block()._reservation.as_ref().unwrap().bytes();
    drop(frozen);
    assert_eq!(pool.usage().directory.used, expected_key_charge);
    assert_eq!(key.min().cmp_str("prefix/0128"), Ordering::Equal);
    drop(key);
    assert_eq!(root.usage().used, 0);
}

#[test]
fn directory_and_escaped_key_keep_their_charge_after_the_parse_pool_is_dropped() {
    for count in [1, GROUPS_PER_BLOCK + 1] {
        let root = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
        let parent = root.child(1024 * 1024);
        let expected = format!("共同前缀/tenant/知识/{:04}", count / 2);
        let (directory, key, retained) = {
            let pool = ReadMemoryPool::new(&parent);
            let mut builder = GroupDirectoryBuilder::new(count, Some(&pool)).unwrap();
            for index in 0..count {
                let value = format!("共同前缀/tenant/知识/{index:04}");
                builder.push(group(&value, &value)).unwrap();
            }
            let directory = builder.finish().unwrap().freeze().unwrap();
            let key = directory[count / 2].fences.clone();
            (directory, key, root.usage().used)
        };
        assert!(retained > 0);
        assert_eq!(root.usage().used, retained);
        assert_eq!(parent.usage().used, retained);
        assert_eq!(directory.len(), count);
        assert_eq!(full(&key.min()), expected);
        assert_eq!(key.min().cmp_str(&expected), Ordering::Equal);
        let key_charge = key.block()._reservation.as_ref().unwrap().bytes();
        drop(directory);
        assert_eq!(root.usage().used, key_charge);
        assert_eq!(parent.usage().used, key_charge);
        assert_eq!(full(&key.min()), expected);
        drop(key);
        assert_eq!(root.usage().used, 0);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn block_rejection_can_retry_without_losing_pending_values_or_admission() {
    let parent = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
    let pool = ReadMemoryPool::new(&parent);
    let mut builder = GroupDirectoryBuilder::new(128, Some(&pool)).unwrap();
    for _ in 0..127 {
        builder.push(group("same", "same")).unwrap();
    }
    let before = pool.usage();
    let competing = parent.reserve(parent.available_bytes()).unwrap();
    assert_eq!(
        builder.push(group("same", "same")).unwrap_err().code,
        "COLUMNAR_READ_MEMORY"
    );
    assert_eq!(pool.usage().directory.used, before.directory.used);
    assert_eq!(builder.pending_len(), 128);
    assert_eq!(pool.usage().directory_rejections, 1);
    drop(competing);
    let directory = builder.finish().unwrap().freeze().unwrap();
    assert_eq!(directory.len(), 128);
    assert_eq!(directory[127].max_id().cmp_str("same"), Ordering::Equal);
    drop(directory);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn pending_vector_exists_only_for_multi_group_directories_and_keeps_its_quote() {
    assert_eq!(
        size_of::<Option<Vec<OwnedGroupMetadata>>>(),
        size_of::<Vec<OwnedGroupMetadata>>()
    );
    for count in [0, 1, 4, 128, 129] {
        let parent = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
        let pool = ReadMemoryPool::new(&parent);
        let mut builder = GroupDirectoryBuilder::new(count, Some(&pool)).unwrap();
        assert_eq!(builder.pending.is_none(), count <= 1);
        assert_eq!(builder.pending_len(), 0);
        assert_eq!(
            pool.usage().directory_scratch.used,
            if count > 1 {
                count.min(GROUPS_PER_BLOCK) * size_of::<OwnedGroupMetadata>()
            } else {
                0
            }
        );
        if let Some(pending) = &builder.pending {
            assert_eq!(pending.capacity(), count.min(GROUPS_PER_BLOCK));
        }
        if count == 1 {
            builder.push(group("same", "same")).unwrap();
            let directory = builder.finish().unwrap().freeze().unwrap();
            assert_eq!(directory[0].max_id().cmp_str("same"), Ordering::Equal);
            drop(directory);
        } else if count == 0 {
            assert!(builder.finish().unwrap().freeze().unwrap().is_empty());
        } else {
            drop(builder);
        }
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn admitted_empty_single_spare_failure_and_cancel_release_all_arrays() {
    let parent = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
    let pool = ReadMemoryPool::new(&parent);
    let empty = GroupDirectoryBuilder::new(0, Some(&pool))
        .unwrap()
        .finish()
        .unwrap()
        .freeze()
        .unwrap();
    assert!(empty.is_empty());
    assert_eq!(pool.usage().directory.used, 0);
    assert_eq!(pool.usage().directory_scratch.used, 0);
    drop(empty);
    let mut builder = GroupDirectoryBuilder::new(1, Some(&pool)).unwrap();
    builder.push(group("a", "b")).unwrap();
    let mut parsed = builder.finish().unwrap();
    let before = pool.usage().directory.used;
    let held = parent.reserve(parent.available_bytes()).unwrap();
    assert!(parsed.reserve_for_test(256).is_err());
    assert_eq!(parsed.capacity(), 1);
    assert_eq!(pool.usage().directory.used, before);
    drop(held);
    parsed.reserve_for_test(256).unwrap();
    assert_eq!(parsed.capacity(), 257);
    let frozen = parsed.freeze().unwrap();
    assert_eq!(pool.usage().directory.used, before);
    drop(frozen);
    assert_eq!(parent.usage().used, 0);
    assert!(
        std::panic::catch_unwind(|| {
            let mut builder = GroupDirectoryBuilder::new(129, Some(&pool)).unwrap();
            builder.push(group("a", "b")).unwrap();
            panic!("cancel directory parse");
        })
        .is_err()
    );
    assert_eq!(parent.usage().used, 0);
}
