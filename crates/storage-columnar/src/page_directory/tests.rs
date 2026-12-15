use super::*;
use cognivium_common::SharedMemoryBudget;

fn page() -> V3PayloadPage {
    V3PayloadPage {
        logical_range: 0..1,
        physical_range: 100..101,
        encoded_crc32: 1,
        decoded_crc32: 1,
        codec_id: 0,
        codec_version: 1,
    }
}

#[test]
fn parent_rejects_before_vector_allocation_then_retry_releases() {
    let count = 65_536;
    let (retained, staging) = allocation_plan(count).unwrap();
    // Flat reservation tokens reuse budget ancestry without a heap surcharge.
    let peak = retained + staging;
    let parent = SharedMemoryBudget::new(peak);
    let pool = ReadMemoryPool::new(&parent);
    let competing = parent.reserve(1).unwrap();
    let error = PageDirectoryBuilder::new(count, Some(&pool)).unwrap_err();
    assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
    assert!(error.retryable);
    assert_eq!(pool.usage().directory_pages.used, 0);
    assert_eq!(pool.usage().directory_pages.peak, 0);
    assert_eq!(pool.usage().directory_pages_rejections, 1);
    assert_eq!(parent.usage().used, 1);
    drop(competing);
    let builder = PageDirectoryBuilder::new(count, Some(&pool)).unwrap();
    assert_eq!(builder.entries.capacity(), count);
    assert_eq!(parent.usage().used, peak);
    drop(builder);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn freeze_trims_peak_clone_pins_and_last_owner_releases() {
    let (retained, staging) = allocation_plan(1).unwrap();
    let parent = SharedMemoryBudget::new(retained + staging);
    let pool = ReadMemoryPool::new(&parent);
    let mut builder = PageDirectoryBuilder::new(1, Some(&pool)).unwrap();
    let address = builder.entries.as_ptr();
    builder.push(page()).unwrap();
    assert_eq!(builder.push(page()).unwrap_err().code, "COLUMNAR_LIMIT");
    let pages = builder.finish().unwrap();
    assert_eq!(pages.entries.as_ptr(), address);
    assert_eq!(pages.len(), 1);
    assert_eq!(pool.usage().directory_pages.used, retained);
    let clone = Arc::clone(&pages);
    drop(pages);
    assert_eq!(pool.usage().directory_pages.used, retained);
    drop(clone);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn incomplete_unwind_empty_and_overflow_release_without_leak() {
    let parent = SharedMemoryBudget::new(4096);
    let pool = ReadMemoryPool::new(&parent);
    let incomplete = PageDirectoryBuilder::new(1, Some(&pool)).unwrap();
    assert_eq!(incomplete.finish().unwrap_err().code, "COLUMNAR_CORRUPT");
    assert_eq!(parent.usage().used, 0);
    assert!(
        std::panic::catch_unwind(|| {
            let _builder = PageDirectoryBuilder::new(1, Some(&pool)).unwrap();
            panic!("cancelled parser");
        })
        .is_err()
    );
    assert_eq!(parent.usage().used, 0);
    let empty = PageDirectoryBuilder::new(0, Some(&pool))
        .unwrap()
        .finish()
        .unwrap();
    assert!(empty.is_empty());
    assert_eq!(
        pool.usage().directory_pages.used,
        pool.directory_reservation_bytes(allocation_plan(0).unwrap().0)
            .unwrap()
    );
    drop(empty);
    assert_eq!(parent.usage().used, 0);
    let before = pool.usage();
    assert_eq!(
        PageDirectoryBuilder::new(usize::MAX, Some(&pool))
            .unwrap_err()
            .code,
        "COLUMNAR_LIMIT"
    );
    assert_eq!(pool.usage(), before);
}

#[test]
fn exact_boundaries_transfer_original_buffer_and_charge_until_last_owner() {
    for count in [0, 1, 2, 127, 128, 129, 65_536] {
        // Independent retained-cost oracle: same array and owner as before,
        // with no speculative second array at construction or transfer.
        let retained = count * size_of::<V3PayloadPage>()
            + size_of::<PageDirectory>()
            + 4 * size_of::<usize>();
        assert_eq!(allocation_plan(count).unwrap(), (retained, 0));
        let parent = SharedMemoryBudget::new(retained);
        let pool = ReadMemoryPool::new(&parent);
        let mut builder = PageDirectoryBuilder::new(count, Some(&pool)).unwrap();
        assert_eq!(builder.entries.capacity(), count);
        let address = builder.entries.as_ptr();
        for index in 0..count {
            let mut entry = page();
            entry.logical_range = index..index + 1;
            builder.push(entry).unwrap();
        }
        assert_eq!(parent.usage().used, retained);
        let pages = builder.finish().unwrap();
        assert_eq!(pages.entries.as_ptr(), address);
        assert_eq!(pages.len(), count);
        for (index, entry) in pages.iter().enumerate() {
            assert_eq!(entry.logical_range, index..index + 1);
            assert_eq!(entry.physical_range, 100..101);
        }
        assert_eq!(pool.usage().directory_pages.used, retained);
        assert_eq!(parent.usage().peak, retained);
        let clone = Arc::clone(&pages);
        drop(pool);
        drop(pages);
        assert_eq!(parent.usage().used, retained);
        drop(clone);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn unquoted_spare_capacity_is_rejected_before_boxing_and_releases_admission() {
    let (retained, _) = allocation_plan(1).unwrap();
    let parent = SharedMemoryBudget::new(retained);
    let pool = ReadMemoryPool::new(&parent);
    let mut builder = PageDirectoryBuilder::new(1, Some(&pool)).unwrap();
    builder.push(page()).unwrap();
    // Only this private negative fixture can break new/push's capacity invariant.
    // A spare buffer must never enter Vec -> Box's shrinking allocation path.
    builder.entries.try_reserve_exact(1).unwrap();
    assert!(builder.entries.capacity() > builder.expected);
    assert_eq!(builder.finish().unwrap_err().code, "COLUMNAR_CORRUPT");
    assert_eq!(pool.usage().directory_pages.used, 0);
    assert_eq!(parent.usage().used, 0);
}
