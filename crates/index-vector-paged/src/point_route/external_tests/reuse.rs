use super::*;
use cognivium_index_api::{ArtifactKey, ArtifactManifestSeed, ArtifactRangeSnapshot};

const NODE_BYTES: usize = 16 * 1024;
const BATCHES: u64 = 8;

fn records() -> Vec<PointRouteRecord> {
    (0..5_000)
        .map(|i| {
            let tenant = if i < 2_500 { "a" } else { "b" };
            wire_record(tenant, &format!("resource-{:08}", i % 2_500), i)
        })
        .collect()
}

fn publish(
    root: &std::path::Path,
    records: &[PointRouteRecord],
    encrypted: bool,
) -> ArtifactRangeSnapshot {
    let producer = Box::new(PointRouteWorkspaceProducer {
        records: records.to_vec(),
        maximum_node_bytes: NODE_BYTES,
        identity: wire_identity(),
        plan: plan_point_route_build(
            PointRouteBuildShape::from_records(records).unwrap(),
            NODE_BYTES,
        )
        .unwrap(),
    });
    let key = ArtifactKey {
        index_id: IndexId::parse("point-route-repeated").unwrap(),
        generation: Generation(1),
    };
    let seed = ArtifactManifestSeed {
        format: FormatVersion { major: 1, minor: 3 },
        key: key.clone(),
        provider: ProviderId::parse("builtin.vector.point-route-test").unwrap(),
        descriptor_digest: Digest::blake3(b"point-route-descriptor"),
        config_digest: Digest::blake3(b"point-route-config"),
        watermark: IndexWatermark {
            base_seq: CommitSeq(5_000),
            delta_seq: CommitSeq(5_000),
            schema_generation: Generation(1),
            policy_generation: Generation(1),
        },
    };
    if encrypted {
        let store = crate::encrypted_test_support::store(root);
        let published = store.publish_workspace(seed, producer).unwrap();
        store
            .open_range(&key, published.publication.encrypted_manifest_digest())
            .unwrap()
    } else {
        let store = LocalArtifactStore::open(root).unwrap();
        let published = store.publish_workspace(seed, producer).unwrap();
        store
            .open_range(&key, &published.manifest.manifest_digest)
            .unwrap()
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Work {
    replayed: u64,
    replayed_bytes: u64,
    nodes: u64,
    roots: u64,
    bytes: u64,
    backend_calls: u64,
    backend_bytes: u64,
    charged: u64,
}

fn measure(
    index: &PointRouteIndex,
    metrics: &PointRouteMetrics,
    source: &dyn ArtifactByteSource,
    records: &[PointRouteRecord],
) -> Vec<Work> {
    let keys = [
        records[17].key.clone(),
        wire_record("a", "resource-02499999", 0).key,
        records[2_517].key.clone(),
        records[4_999].key.clone(),
    ];
    let expected = [
        Some(records[17].locator),
        None,
        Some(records[2_517].locator),
        Some(records[4_999].locator),
    ];
    let summary = index.summary();
    assert!(summary.maximum_height >= 2);
    (0..BATCHES)
        .map(|batch| {
            let before = metrics.snapshot();
            let io = source.usage();
            let mut budget = ResourceBudget::new(
                keys.len(),
                summary.file_bytes,
                Deadline::after(Duration::from_secs(10)),
            );
            assert_eq!(index.locate(&keys, &mut budget).unwrap(), expected);
            assert_eq!(budget.remaining_candidates(), 0);
            let after = metrics.snapshot();
            let end = source.usage();
            let work = Work {
                replayed: after.replayed_nodes - before.replayed_nodes,
                replayed_bytes: after.replayed_bytes - before.replayed_bytes,
                nodes: after.read_calls - before.read_calls,
                roots: after.root_read_calls - before.root_read_calls,
                bytes: after.read_bytes - before.read_bytes,
                backend_calls: end.backend_calls - io.backend_calls,
                backend_bytes: end.read_bytes - io.read_bytes,
                charged: summary.file_bytes - budget.remaining_io_bytes(),
            };
            assert_eq!(work.charged, work.bytes + work.replayed_bytes);
            assert_eq!(
                after.nodes_verified - before.nodes_verified,
                work.nodes + work.replayed
            );
            println!(
                "source={} batch={batch} height={} root_bytes={} {work:?}",
                source.backend_name(),
                summary.maximum_height,
                summary.root_bytes
            );
            work
        })
        .collect()
}

fn uncached(encrypted: bool) {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let records = records();
    let snapshot = publish(root.path(), &records, encrypted);
    let source = &snapshot.files["point-route.bin"].source;
    let metrics = PointRouteMetrics::default();
    let index = PointRouteIndex::open_self_describing(source.clone(), metrics.clone()).unwrap();
    let work = measure(&index, &metrics, source.as_ref(), &records);
    for row in &work {
        assert_eq!(row.roots, 1);
        assert!(row.nodes > 1 && row.backend_calls > 0);
        assert_eq!(row.bytes, row.charged);
        assert_eq!(row.bytes, work[0].bytes);
        assert_eq!(row.backend_bytes, work[0].backend_bytes);
    }
}

#[test]
fn repeated_route_uncached_local() {
    uncached(false);
}

#[test]
fn repeated_route_uncached_encrypted() {
    uncached(true);
}

fn compare(encrypted: bool) {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let records = records();
    let snapshot = publish(root.path(), &records, encrypted);
    let source = &snapshot.files["point-route.bin"].source;
    let mut first = None;
    for policy in [
        PointRouteReuse::Disabled,
        PointRouteReuse::Root,
        PointRouteReuse::RootAndHot,
    ] {
        let plan = ReusePlan::new(source.as_ref(), NODE_BYTES, policy);
        let metrics = PointRouteMetrics::default();
        let index = PointRouteIndex::open_self_describing(source.clone(), metrics.clone())
            .unwrap()
            .with_reuse(plan)
            .unwrap();
        println!("policy={policy:?} resident_bytes={}", plan.resident_bytes());
        let rows = measure(&index, &metrics, source.as_ref(), &records);
        assert_eq!(*first.get_or_insert(rows[0].charged), rows[0].charged);
        assert_eq!(rows[0].replayed, 0);
        assert_eq!(rows[0].nodes, 4);
        assert_eq!(rows[0].roots, 1);
        let hits = match policy {
            PointRouteReuse::Disabled => 0,
            PointRouteReuse::Root => 1,
            PointRouteReuse::RootAndHot => 4,
        };
        for row in &rows[1..] {
            assert_eq!(row.charged, rows[0].charged);
            assert_eq!(row.replayed, hits);
            assert_eq!(row.nodes + hits, 4);
            assert_eq!(row.roots, u64::from(hits == 0));
            if hits == 0 {
                assert_eq!(row, &rows[0]);
            } else {
                assert!(row.backend_bytes < rows[0].backend_bytes);
                assert!(row.backend_calls < rows[0].backend_calls);
                if hits == 4 {
                    assert_eq!((row.backend_bytes, row.backend_calls), (0, 0));
                } else {
                    assert_eq!(row.replayed_bytes, u64::from(index.summary().root_bytes));
                }
            }
        }
        let keys = [records[17].key.clone()];
        let mut denied = ResourceBudget::new(
            1,
            u64::from(index.summary().root_bytes) - 1,
            Deadline::unbounded(),
        );
        let before = metrics.snapshot();
        assert_eq!(
            index.locate(&keys, &mut denied).unwrap_err().code,
            "BUDGET_EXCEEDED"
        );
        let mut expired = ResourceBudget::new(1, u64::MAX, Deadline::after(Duration::ZERO));
        assert_eq!(
            index.locate(&keys, &mut expired).unwrap_err().code,
            "DEADLINE_EXCEEDED"
        );
        let after = metrics.snapshot();
        assert_eq!(
            (after.read_calls, after.replayed_nodes),
            (before.read_calls, before.replayed_nodes)
        );
        if hits == 4 {
            let before = source.usage();
            index
                .scrub_structural(
                    &mut scrub_budget(index.summary().file_bytes, records.len()),
                    |_, _| Ok(()),
                )
                .unwrap();
            assert!(source.usage().read_bytes > before.read_bytes);
            assert_eq!(metrics.snapshot().replayed_nodes, after.replayed_nodes);
            std::thread::scope(|scope| {
                for _ in 0..4 {
                    scope.spawn(|| {
                        for i in (0..records.len()).step_by(467) {
                            let record = &records[i];
                            let mut budget = scrub_budget(index.summary().file_bytes, 1);
                            assert_eq!(
                                index
                                    .locate(std::slice::from_ref(&record.key), &mut budget)
                                    .unwrap(),
                                [Some(record.locator)]
                            );
                        }
                    });
                }
            });
            assert_eq!(metrics.snapshot().root_read_calls, 1);
            assert!(metrics.snapshot().read_calls > after.read_calls);
        }
    }
}

#[test]
fn route_reuse_compares_local() {
    compare(false);
}

#[test]
fn route_reuse_compares_encrypted() {
    compare(true);
}
