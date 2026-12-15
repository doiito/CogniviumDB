use super::*;
use cognivium_common::SharedMemoryBudget;

#[test]
fn page_directory_charge_survives_reader_until_last_lazy_row() {
    for (deferred, minor) in [(false, 0), (false, 1), (true, 0), (true, 1)] {
        let limits = limits(PayloadCompression::Raw);
        let values = rows(1, 20 * 1024);
        let (bytes, _) = SegmentReader::build_sorted(values.clone(), limits.clone()).unwrap();
        let bytes = if minor == 0 {
            crate::format_v3::downgrade_to_minor0_fixture(bytes).unwrap()
        } else {
            bytes
        };
        let parent = SharedMemoryBudget::new(8 * 1024 * 1024);
        let cache = RowGroupCachePool::from_limits_with_memory(&limits, parent.clone()).unwrap();
        let source = Arc::new(CountingSource::new(bytes.clone()));
        let reader = if deferred {
            open_deferred_with_cache(
                source,
                bytes.len(),
                limits,
                expected(&bytes, 1),
                cache.clone(),
            )
        } else {
            SegmentReader::open_source_region_with_cache(
                source,
                0..bytes.len() as u64,
                limits,
                cache.clone(),
            )
        }
        .unwrap();
        let charged = cache.read_memory().usage().directory_pages.used;
        assert!(
            charged >= 5 * size_of::<crate::model::V3PayloadPage>(),
            "actual page directory must be charged before exposing reader: deferred={deferred}, charged={charged}"
        );
        let clone = reader.clone();
        assert_eq!(cache.read_memory().usage().directory_pages.used, charged);
        let lazy = reader
            .visible_lazy(&values[0].resource_id, CommitSeq(1))
            .unwrap()
            .unwrap();
        let lazy_clone = lazy.clone();
        drop(reader);
        drop(clone);
        assert_eq!(cache.read_memory().usage().directory_pages.used, charged);
        assert_eq!(lazy.materialize().unwrap(), values[0]);
        drop(lazy);
        assert_eq!(cache.read_memory().usage().directory_pages.used, charged);
        drop(lazy_clone);
        assert_eq!(cache.read_memory().usage().directory_pages.used, 0);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn page_directory_parent_rejection_releases_then_same_pool_retries() {
    let limits = limits(PayloadCompression::Raw);
    let (bytes, _) = SegmentReader::build_sorted(rows(1, 20 * 1024), limits.clone()).unwrap();
    let prefix = u32::from_le_bytes(bytes[124..128].try_into().unwrap()) as usize;
    let source_peak = prefix + 64 + 60 + 16 + 32;
    let (retained, staging) = crate::page_directory::allocation_plan(5).unwrap();
    let page_peak = retained + staging;
    let (array, transfer) = crate::directory_owner::allocation_plan(1).unwrap();
    let array_peak = array + transfer;
    let columns = u32::from_le_bytes(bytes[88..92].try_into().unwrap()) as usize;
    let columns_peak = 2 * columns * size_of::<crate::model::V3ColumnLocation>();
    let complete_peak = measured_deferred_peak(&bytes, &limits, 1);
    let parent = SharedMemoryBudget::new(complete_peak);
    let cache = RowGroupCachePool::from_limits_with_memory(&limits, parent.clone()).unwrap();
    let available_before_pages = source_peak + array_peak + columns_peak;
    assert!(complete_peak > available_before_pages + page_peak);
    let competing_bytes = complete_peak - available_before_pages;
    let competing = parent.reserve(competing_bytes).unwrap();
    let source = Arc::new(CountingSource::new(bytes.clone()));
    let error = open_deferred_with_cache(
        source.clone(),
        bytes.len(),
        limits.clone(),
        expected(&bytes, 1),
        cache.clone(),
    )
    .unwrap_err();
    assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
    assert!(error.retryable);
    let usage = cache.usage().unwrap();
    assert_eq!(usage.directory_page_memory_rejections, 1);
    assert_eq!(usage.directory_page_memory.used, 0);
    assert_eq!(usage.directory_page_memory.peak, 0);
    assert_eq!(usage.source_buffer_memory.used, 0);
    assert_eq!(parent.usage().used, competing_bytes);
    assert!(source.reads().contains(&(128, prefix - 64)));
    drop(competing);
    let reader = open_deferred_with_cache(
        source,
        bytes.len(),
        limits,
        expected(&bytes, 1),
        cache.clone(),
    )
    .unwrap();
    assert_eq!(cache.usage().unwrap().directory_page_memory.used, retained);
    assert!(parent.usage().peak <= parent.usage().limit);
    drop(reader);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn independently_opened_views_pay_separately_and_failed_footer_releases() {
    let limits = limits(PayloadCompression::Raw);
    let (bytes, _) = SegmentReader::build_sorted(rows(1, 20 * 1024), limits.clone()).unwrap();
    let parent = SharedMemoryBudget::new(8 * 1024 * 1024);
    let cache = RowGroupCachePool::from_limits_with_memory(&limits, parent.clone()).unwrap();
    let open = |source| {
        open_deferred_with_cache(
            source,
            bytes.len(),
            limits.clone(),
            expected(&bytes, 1),
            cache.clone(),
        )
    };
    let first = open(Arc::new(CountingSource::new(bytes.clone()))).unwrap();
    let charged = cache.usage().unwrap().directory_page_memory.used;
    let second = open(Arc::new(CountingSource::new(bytes.clone()))).unwrap();
    assert_eq!(
        cache.usage().unwrap().directory_page_memory.used,
        2 * charged
    );
    drop(first);
    assert_eq!(cache.usage().unwrap().directory_page_memory.used, charged);
    let GroupStorage::V3(layout) = &second.groups[0].storage else {
        unreachable!()
    };
    let mut broken = bytes.clone();
    let footer = second.groups[0].offset + second.groups[0].length - 56;
    broken[footer] ^= 1;
    let before = cache.usage().unwrap();
    assert_eq!(
        open(Arc::new(CountingSource::new(broken)))
            .unwrap_err()
            .code,
        "COLUMNAR_CORRUPT"
    );
    let after = cache.usage().unwrap();
    assert_eq!(
        after.directory_page_memory.used,
        before.directory_page_memory.used
    );
    assert_eq!(after.source_buffer_memory.used, 0);
    assert_eq!(layout.payload_pages.len(), 5);
    drop(second);
    assert_eq!(parent.usage().used, 0);
}
