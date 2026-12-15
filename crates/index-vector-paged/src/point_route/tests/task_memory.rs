use super::*;

#[test]
fn announced_batch_memory_covers_observed_long_key_frontier() {
    // The conservative build planner needs a reducing fanout within its
    // eight-level limit for all 4096 maximum-length keys.
    const MAXIMUM_NODE_BYTES: usize = 72 * 1024;
    let tenant = "t".repeat(4_096);
    let mut records = (0_u32..4_096)
        .map(|ordinal| {
            // Every ID has maximum legal length, with little common prefix
            // between neighbours. Hashes generate fixture text only; routing
            // and the asserted ownership both use the complete strings.
            let id = blake3::hash(&ordinal.to_le_bytes())
                .to_hex()
                .to_string()
                .repeat(64);
            assert_eq!(id.len(), 4_096);
            record(&tenant, &id, ordinal)
        })
        .collect::<Vec<_>>();
    records.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    let (bytes, summary) =
        build_point_route_file(records.iter().cloned(), MAXIMUM_NODE_BYTES, identity()).unwrap();
    assert!(summary.maximum_height >= 3);
    let metrics = PointRouteMetrics::default();
    let index = PointRouteIndex::open(
        Arc::new(TestSource::new(bytes)),
        MAXIMUM_NODE_BYTES,
        identity(),
        metrics.clone(),
    )
    .unwrap();
    let keys = records
        .iter()
        .step_by(8)
        .map(|record| record.key.clone())
        .collect::<Vec<_>>();
    let estimate = index.batch_memory(keys.len()).unwrap();
    let located = index
        .locate(&keys, &mut test_budget(keys.len(), u64::MAX))
        .unwrap();
    let expected = records
        .iter()
        .step_by(8)
        .map(|record| Some(record.locator))
        .collect::<Vec<_>>();
    assert_eq!(located, expected);

    // At a non-root frontier each task owns a first and last key. All four
    // identifier strings have length 4096 in this actual, successfully read
    // tree, so this excludes map/inline/scratch bytes and is a lower bound.
    let frontier = metrics.snapshot().maximum_level_tasks;
    assert!(frontier > 1);
    let identifier_bytes =
        records[0].key.tenant.allocation_bytes() + records[0].key.resource_id.allocation_bytes();
    let fence_heap_lower_bound = frontier * 2 * identifier_bytes as u64;
    println!(
        "height={} candidates={} frontier={} announced={} fence_heap_lower_bound={}",
        summary.maximum_height,
        keys.len(),
        frontier,
        estimate.peak_bytes,
        fence_heap_lower_bound
    );
    assert!(
        estimate.peak_bytes >= fence_heap_lower_bound,
        "Point Route admission omits live frontier key ownership"
    );
}
