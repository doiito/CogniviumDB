use super::*;

#[test]
fn sparse_cold_reads_are_lazy_funded_and_scoped_to_the_selected_version() {
    let config = ColumnarLimits::default();
    let mut values = rows(512, 1024);
    values[1].resource_id = values[0].resource_id.clone();
    let (bytes, _) = SegmentReader::build_sorted(values.clone(), config.clone()).unwrap();
    let source = Arc::new(CountingSource::new(bytes.clone()));
    let cache = RowGroupCachePool::from_limits(&config).unwrap();
    let reader = open_deferred_with_cache(
        source.clone(),
        bytes.len(),
        config,
        expected(&bytes, 512),
        cache.clone(),
    )
    .unwrap();
    assert!(reader.point_working_set_fits_cache());
    let key = &values[0].resource_id;
    let read = |seq| {
        reader
            .visible_lazy_batch(&[key], CommitSeq(seq), None)
            .unwrap()
    };
    assert!(LazyPhysicalRow::materialize_optional_batch(read(1), 1, None).is_err());
    assert_eq!(reader.lazy_usage().payload_read_pages, 0);
    let first = read(1).pop().flatten().unwrap().materialize().unwrap();
    assert_eq!(first, values[0]);
    assert_eq!(reader.lazy_usage().payload_read_pages, 1);
    let mixed = reader
        .visible_lazy_batch(&[key, &values[511].resource_id], CommitSeq(512), None)
        .unwrap();
    let actual = LazyPhysicalRow::materialize_optional_batch(mixed, 4096, None).unwrap();
    assert_eq!(
        actual,
        vec![Some(values[1].clone()), Some(values[511].clone())]
    );
    assert_eq!(reader.lazy_usage().payload_read_pages, 3);
    let before = source.usage();
    for seq in [2, 1, 2] {
        assert_eq!(
            LazyPhysicalRow::materialize_optional_batch(read(seq), 4096, None).unwrap()[0].as_ref(),
            Some(&values[seq as usize - 1])
        );
    }
    assert_eq!(source.usage(), before);
    let usage = reader.cache_usage().unwrap();
    assert_eq!(usage.authority_metadata_entries, 1);
    assert_eq!(usage.resident_memory_used_bytes, usage.estimated_bytes);
    assert!(usage.estimated_bytes >= 16 * 1024 && usage.estimated_bytes < 128 * 1024);
    let held = read(1);
    drop(reader);
    assert_eq!(cache.usage().unwrap().resident_memory_used_bytes, 0);
    assert_eq!(held[0].as_ref().unwrap().materialize().unwrap(), first);
}

#[test]
fn density_mixed_groups_keep_dense_reads_and_propagate_sparse_corruption() {
    let config = ColumnarLimits {
        row_group_rows: 512,
        payload_compression: PayloadCompression::Raw,
        ..ColumnarLimits::default()
    };
    let values = rows(1024, 1024);
    let (bytes, original) = SegmentReader::build_sorted(values.clone(), config.clone()).unwrap();
    let GroupStorage::V3(layout) = &original.groups[1].storage else {
        panic!()
    };
    let bad = layout.payload_pages.last().unwrap().physical_range.start;
    let source = Arc::new(CountingSource::new(bytes.clone()));
    let reader = open_deferred(
        source.clone(),
        bytes.len(),
        config,
        expected(&bytes, values.len()),
    )
    .unwrap();
    // With 16 pages per group, five candidates choose full decode and four select pages.
    let selected = values[..5]
        .iter()
        .chain([&values[512], &values[640], &values[1022], &values[1023]])
        .collect::<Vec<_>>();
    let ids = selected
        .iter()
        .map(|row| &row.resource_id)
        .collect::<Vec<_>>();
    let read = || {
        let batch = reader.visible_lazy_batch(&ids, CommitSeq(1024), None)?;
        LazyPhysicalRow::materialize_optional_batch(batch, 65536, None)
    };
    source.flip(bad);
    for _ in 0..2 {
        assert_eq!(read().unwrap_err().code, "COLUMNAR_CORRUPT");
    }
    source.flip(bad);
    let actual = read().unwrap();
    for (value, expected) in actual.iter().zip(selected) {
        assert_eq!(value.as_ref(), Some(expected));
    }
    let usage = reader.cache_usage().unwrap();
    assert_eq!(usage.insertions, 1);
    assert_eq!(usage.authority_metadata_entries, 1);
}

#[test]
fn density_many_scattered_points_reuse_pages_across_readers() {
    let config = ColumnarLimits {
        row_group_rows: 512,
        payload_compression: PayloadCompression::Raw,
        ..ColumnarLimits::default()
    };
    let values = rows(4096, 1024);
    let (bytes, _) = SegmentReader::build_sorted(values.clone(), config.clone()).unwrap();
    let source = Arc::new(CountingSource::new(bytes.clone()));
    let cache = RowGroupCachePool::from_limits(&config).unwrap();
    let open = || {
        open_deferred_with_cache(
            source.clone(),
            bytes.len(),
            config.clone(),
            expected(&bytes, values.len()),
            cache.clone(),
        )
        .unwrap()
    };
    let reader = open();
    let second = open();
    assert!(reader.point_working_set_fits_cache());
    let ids = values
        .iter()
        .step_by(128)
        .map(|r| &r.resource_id)
        .collect::<Vec<_>>();
    let expected = values
        .iter()
        .step_by(128)
        .cloned()
        .map(Some)
        .collect::<Vec<_>>();
    let read = |r: &SegmentReader, limit| {
        let selected = r.visible_lazy_batch(&ids, CommitSeq(4096), None).unwrap();
        LazyPhysicalRow::materialize_optional_batch(selected, limit, None)
    };
    let before = source.usage();
    assert_eq!(read(&reader, 65536).unwrap(), expected);
    let after = source.usage();
    let bytes = after.read_bytes - before.read_bytes;
    eprintln!(
        "density cold bytes={bytes} calls={} pages={}",
        after.read_calls - before.read_calls,
        reader.lazy_usage().payload_read_pages
    );
    assert!(bytes < 2 * 1024 * 1024);
    assert_eq!(reader.lazy_usage().payload_read_pages, 32);
    assert_eq!(cache.usage().unwrap().authority_metadata_entries, 8);
    assert!(read(&second, 1).is_err());
    assert_eq!(read(&second, 65536).unwrap(), expected);
    assert_eq!(source.usage(), after);
    drop(reader);
    assert_eq!(read(&second, 65536).unwrap(), expected);
    assert_eq!(source.usage(), after);
    drop(second);
    assert_eq!(cache.usage().unwrap().resident_memory_used_bytes, 0);
}

#[test]
fn density_oversized_working_set_reuses_hot_payload_until_eviction() {
    let config = ColumnarLimits {
        row_group_rows: 512,
        max_cached_row_groups: 1,
        ..ColumnarLimits::default()
    };
    let values = rows(1024, 1024);
    let (bytes, _) = SegmentReader::build_sorted(values.clone(), config.clone()).unwrap();
    let source = Arc::new(CountingSource::new(bytes.clone()));
    let reader = open_deferred(
        source.clone(),
        bytes.len(),
        config,
        expected(&bytes, values.len()),
    )
    .unwrap();
    assert!(!reader.point_working_set_fits_cache());
    let read = |i: usize| {
        let batch = reader
            .visible_lazy_batch(&[&values[i].resource_id], CommitSeq(1024), None)
            .unwrap();
        assert_eq!(batch[0].as_ref().unwrap().materialize().unwrap(), values[i]);
    };
    read(0);
    let before = source.usage();
    read(0);
    assert_eq!(source.usage(), before);
    read(512);
    read(0);
    assert_eq!(reader.lazy_usage().payload_read_pages, 3);
    let usage = reader.cache_usage().unwrap();
    assert_eq!(usage.authority_metadata_entries, 1);
    assert_eq!(usage.insertions, 0);
    assert_eq!(usage.resident_memory_used_bytes, usage.estimated_bytes);
}

#[test]
fn sparse_bad_payload_is_never_published_and_dense_reads_still_verify() {
    let config = ColumnarLimits::default();
    let values = rows(512, 1024);
    let (bytes, layout_reader) =
        SegmentReader::build_sorted(values.clone(), config.clone()).unwrap();
    let GroupStorage::V3(layout) = &layout_reader.groups[0].storage else {
        panic!()
    };
    let offset = layout.payload_pages.last().unwrap().physical_range.start;
    let source = Arc::new(CountingSource::new(bytes.clone()));
    source.flip(offset);
    let reader = open_deferred(source.clone(), bytes.len(), config, expected(&bytes, 512)).unwrap();
    let key = &values[511].resource_id;
    let read = || {
        reader
            .visible_lazy_batch(&[key], CommitSeq(512), None)
            .unwrap()
            .pop()
            .flatten()
            .unwrap()
            .materialize()
    };
    for _ in 0..2 {
        assert_eq!(read().unwrap_err().code, "COLUMNAR_CORRUPT");
    }
    source.flip(offset);
    assert_eq!(read().unwrap(), values[511]);
    let ids = values[..32]
        .iter()
        .map(|row| &row.resource_id)
        .collect::<Vec<_>>();
    assert_eq!(
        reader
            .visible_lazy_batch(&ids, CommitSeq(512), None)
            .unwrap()
            .len(),
        32
    );
    assert_eq!(reader.cache_usage().unwrap().insertions, 1);
}

#[test]
fn sparse_scattered_misses_promote_the_group() {
    let values = rows(512, 1024);
    let (_, reader) =
        SegmentReader::build_sorted(values.clone(), ColumnarLimits::default()).unwrap();
    for value in values.iter().take(18) {
        let lazy = reader
            .visible_lazy_batch(&[&value.resource_id], CommitSeq(512), None)
            .unwrap();
        assert_eq!(lazy[0].as_ref().unwrap().materialize().unwrap(), *value);
    }
    assert_eq!(reader.cache_usage().unwrap().insertions, 1);
    assert_eq!(reader.lazy_usage().payload_read_pages, 17);
    assert_eq!(reader.cache_usage().unwrap().authority_metadata_entries, 0);
}
