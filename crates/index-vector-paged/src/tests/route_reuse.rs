use super::*;

#[test]
fn six_file_provider_charges_rejects_refunds_and_reopens_cold() {
    let provider = provider(32 * 1024 * 1024);
    provider
        .resources
        .partitioners
        .register(Arc::new(PortableCentroidPartitioner::new()))
        .unwrap();
    let config = partitioned_config(PagedVectorCompression::AdaptiveLz4Fast);
    let (normalized, digest) = normalized(&provider, &config);
    let descriptor = descriptor_with_minor(&provider, digest, 30, 3);
    let deltas = vec![
        upsert(1, "tenant-alpha", "a", vector_dim(1, 64)),
        upsert(2, "tenant-alpha", "b", vector_dim(2, 64)),
        upsert(3, "tenant-beta", "a", vector_dim(3, 64)),
    ];
    let snapshot = CommitSeq(3);
    let mut source = ExternalSource::new(deltas, snapshot);
    let runtime = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let watermark = IndexWatermark {
        base_seq: snapshot,
        delta_seq: snapshot,
        schema_generation: Generation(0),
        policy_generation: Generation(0),
    };
    let published = runtime
        .build_external_and_publish(
            &provider,
            descriptor.clone(),
            &normalized,
            &store,
            seed(&descriptor, watermark),
            &mut source,
        )
        .unwrap();
    assert_eq!(published.manifest.body.files.len(), 6);
    let artifact = store
        .open_range(
            &published.manifest.body.seed.key,
            &published.manifest.manifest_digest,
        )
        .unwrap();
    let route = &artifact.files[crate::partition_data::PARTITION_POINT_ROUTE_FILE_NAME].source;
    let quote = provider
        .open_range_memory(&descriptor, &normalized, &artifact)
        .unwrap();
    let original = runtime
        .open_range(&provider, descriptor.clone(), &normalized, artifact.clone())
        .unwrap();
    let original_bytes = original.resident_memory_bytes().unwrap();
    let query = rerank_query("tenant-alpha", vector_dim(1, 64), &["a", "b"], 2, snapshot);
    let expected = observed(&original.search(&query, &mut budget()).unwrap());
    assert_eq!(expected.len(), 2);
    drop(original);
    assert_eq!(runtime.snapshot().memory.used, 0);
    let provider = provider.with_point_route_reuse(PointRouteReuse::RootAndHot);
    let plan = provider
        .open_range_memory(&descriptor, &normalized, &artifact)
        .unwrap();
    let extra = plan.retained_bytes - quote.retained_bytes;
    assert!(extra >= 4 * config.partitioning.as_ref().unwrap().point_route_node_bytes as u64);
    let short = IndexMemoryRuntime::isolated(plan.peak_bytes as usize - 1);
    assert!(
        short
            .open_range(&provider, descriptor.clone(), &normalized, artifact.clone())
            .is_err()
    );
    assert_eq!(short.snapshot().memory.used, 0);
    assert_eq!(short.snapshot().rejections, 1);
    for _ in 0..2 {
        let index = runtime
            .open_range(&provider, descriptor.clone(), &normalized, artifact.clone())
            .unwrap();
        assert_eq!(
            index.resident_memory_bytes().unwrap(),
            original_bytes + extra
        );
        assert_eq!(
            runtime.snapshot().memory.used as u64,
            original_bytes + extra
        );
        let before = route.usage();
        assert_eq!(
            observed(&index.search(&query, &mut budget()).unwrap()),
            expected
        );
        let cold = route.usage();
        assert!(cold.read_calls > before.read_calls);
        assert_eq!(
            observed(&index.search(&query, &mut budget()).unwrap()),
            expected
        );
        assert_eq!(route.usage(), cold);
        drop(index);
        assert_eq!(runtime.snapshot().memory.used, 0);
    }
}
