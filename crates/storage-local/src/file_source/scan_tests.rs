use super::*;
use cognivium_common::SharedMemoryBudget;
use cognivium_resource_governor::IoGovernorConfig;
use cognivium_storage_columnar::{
    ColumnarLimits, PhysicalRow, RowGroupCachePool, RowOperation, SegmentReader,
};
use cognivium_types::{CommitSeq, ResourceId};

fn values(groups: usize) -> Vec<PhysicalRow> {
    (0..groups)
        .map(|i| {
            let mut payload = vec![42; 16];
            payload[..8].copy_from_slice(&(i as u64).to_le_bytes());
            PhysicalRow {
                resource_id: ResourceId::parse(format!("key/{:08}", i * 2)).unwrap(),
                commit_seq: CommitSeq(i as u64 + 1),
                type_url: "type.combined".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload,
            }
        })
        .collect()
}

fn limits() -> ColumnarLimits {
    ColumnarLimits {
        row_group_rows: 1,
        max_cached_row_groups: 64,
        max_cached_row_group_bytes: 1024 * 1024,
        ..ColumnarLimits::default()
    }
}

fn totals(governor: &DeviceIoGovernor) -> (u64, u64) {
    let usage = governor.snapshot().unwrap();
    assert_eq!((usage.inflight_operations, usage.inflight_bytes), (0, 0));
    let mut total = (0, 0);
    for class in usage.classes.values() {
        assert_eq!(class.queued, 0);
        assert_eq!(class.failed_total, 0);
        assert_eq!(class.completed_total, class.admitted_total);
        assert_eq!(class.completed_bytes_total, class.admitted_bytes_total);
        total.0 += class.data_admitted_total;
        total.1 += class.completed_bytes_total;
    }
    total
}

fn verify_scan(
    bytes: &[u8],
    rows: &[PhysicalRow],
    request: u64,
    expected_calls: u64,
    expected_bytes: u64,
) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("region.segment");
    let prefix = [0xa5; 113];
    std::fs::write(&path, [prefix.as_slice(), bytes, &[0xff; 23]].concat()).unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig {
        max_request_bytes: request,
        ..Default::default()
    })
    .unwrap();
    let source = Arc::new(FileByteSource::open(&path, governor.clone()).unwrap());
    let parent = SharedMemoryBudget::new(1024 * 1024 * 1024);
    let pool = RowGroupCachePool::from_limits_with_memory(&limits(), parent.clone()).unwrap();
    let start = prefix.len() as u64;
    let reader = SegmentReader::open_source_region_with_cache(
        source.clone(),
        start..start + bytes.len() as u64,
        limits(),
        pool,
    )
    .unwrap();
    let before = source.usage();
    let previous = totals(&governor);
    let used = parent.usage().used;
    assert_eq!(reader.all_rows().unwrap(), rows);
    let after = source.usage();
    let current = totals(&governor);
    let calls = after.read_calls - before.read_calls;
    let backend = after.backend_calls - before.backend_calls;
    let transferred = after.read_bytes - before.read_bytes;
    assert_eq!((calls, transferred), (expected_calls, expected_bytes));
    assert_eq!(backend, calls);
    assert_eq!(after.read_errors, 0);
    assert_eq!(after.backend_short_progress, 0);
    assert_eq!(after.backend_interrupts, 0);
    assert_eq!(
        (current.0 - previous.0, current.1 - previous.1),
        (calls, transferred)
    );
    let usage = reader.cache_usage().unwrap();
    assert_eq!(usage.transient_loads, rows.len() as u64);
    assert_eq!(usage.source_buffer_memory.used, 0);
    assert_eq!(usage.transient_memory_used_bytes, 0);
    assert_eq!(parent.usage().used, used);
    println!(
        "FILE_SCAN groups={} limit={request} calls={calls} backend={backend} bytes={transferred} source_peak={} parent_peak={}",
        rows.len(),
        usage.source_buffer_memory.peak,
        parent.usage().peak
    );
    drop(reader);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn full_scan_obeys_device_bound_and_region() {
    let rows = values(128);
    let (bytes, _) = SegmentReader::build_sorted(rows.clone(), limits()).unwrap();
    for (request, calls) in [(1024, 128), (4096, 26), (1 << 20, 2)] {
        verify_scan(&bytes, &rows, request, calls, 93_057);
    }
}

#[test]
#[ignore = "requires pinned combined benchmark input files"]
fn immutable_v3_file_scan_receipts() {
    let root = std::path::PathBuf::from(std::env::var_os("COGNIVIUM_COMBINED_DATA").unwrap());
    for (groups, calls, total) in [(128, 2, 93_057), (8192, 92, 5_963_649)] {
        let path = root.join(format!("v3m1-k0-g{groups}.bin"));
        let bytes = std::fs::read(path).unwrap();
        verify_scan(&bytes, &values(groups), 1 << 20, calls, total);
    }
}

#[test]
fn scan_window_obeys_cumulative_operation_bytes_and_can_retry() {
    use cognivium_common::Deadline;
    use cognivium_resource_governor::DeviceIoOperationLimits;

    let rows = values(128);
    let (bytes, _) = SegmentReader::build_sorted(rows.clone(), limits()).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("budget.segment");
    std::fs::write(&path, &bytes).unwrap();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let source = Arc::new(FileByteSource::open(&path, governor.clone()).unwrap());
    let parent = SharedMemoryBudget::new(1024 * 1024 * 1024);
    let pool = RowGroupCachePool::from_limits_with_memory(&limits(), parent.clone()).unwrap();
    let reader = SegmentReader::open_source_region_with_cache(
        source.clone(),
        0..source.len(),
        limits(),
        pool,
    )
    .unwrap();
    let used = parent.usage().used;
    for maximum in [93_056, 93_057] {
        let operation = governor
            .observe_scoped_read_operation(
                &parent,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: maximum,
                    maximum_metadata_operations: 1,
                },
                Deadline::unbounded(),
            )
            .unwrap();
        let before = source.usage();
        let result = operation.run(|| reader.all_rows());
        let receipt = operation.seal().unwrap();
        let after = source.usage();
        let (calls, transferred) = if maximum == 93_056 {
            assert_eq!(result.unwrap_err().code, "IO_OPERATION_LIMIT");
            (1, 65_430)
        } else {
            assert_eq!(result.unwrap(), rows);
            (2, 93_057)
        };
        assert_eq!(receipt.admitted_data_bytes, transferred);
        assert_eq!(receipt.completed_read_bytes, transferred);
        assert_eq!(receipt.data_operations, calls);
        assert_eq!(after.backend_calls - before.backend_calls, calls);
        assert_eq!(after.read_bytes - before.read_bytes, transferred);
        drop(operation);
        assert_eq!(parent.usage().used, used);
    }
    drop(reader);
    assert_eq!(parent.usage().used, 0);
}
