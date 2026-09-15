use std::collections::BTreeMap;
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_graph_analytics_api::{
    AnalyticsResultRow, GraphAnalyticsQuery, GraphAnalyticsResponse,
};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactStore, DeltaOperation, FormatVersion, GraphEdgeDelta,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_types::{Generation, IndexId, ResourceId, TenantId};

use super::*;

fn config() -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "source_generation": 7,
        "valid_at": 5,
        "page_bytes": 16384,
        "codec": "lz4",
        "jobs": [
            {"algorithm":"page_rank","job_id":"pagerank","config":{"damping":0.85,"tolerance":1e-10,"max_iterations":256}},
            {"algorithm":"personalized_page_rank","job_id":"ppr-a","tenant":"tenant-a","config":{"damping":0.85,"tolerance":1e-10,"max_iterations":256},"seeds":[{"vertex":"a","weight":1.0}]},
            {"algorithm":"weakly_connected_components","job_id":"wcc"},
            {"algorithm":"louvain","job_id":"louvain","config":{"resolution":1.0,"tolerance":1e-10,"max_local_passes":64,"max_levels":32,"seed":17}},
            {"algorithm":"leiden","job_id":"leiden","config":{"resolution":1.0,"tolerance":1e-10,"max_local_passes":64,"max_levels":32,"seed":17}},
            {"algorithm":"centrality","job_id":"degree","kind":"total_degree","mode":"exact"},
            {"algorithm":"centrality","job_id":"closeness","kind":"harmonic_closeness","mode":"exact"},
            {"algorithm":"centrality","job_id":"betweenness","kind":"betweenness","mode":{"sampled":{"sample_count":2,"seed":99}}},
            {"algorithm":"similarity","job_id":"similarity","tenant":"tenant-a","metric":"jaccard","pairs":[{"left":"a","right":"c"}]}
        ]
    }))
    .unwrap()
}

fn provider() -> GraphAnalyticsIndexProvider {
    GraphAnalyticsIndexProvider::new(ProviderId::parse("builtin.graph.analytics").unwrap())
}

fn descriptor(provider: &GraphAnalyticsIndexProvider, config: &[u8]) -> IndexDescriptor {
    IndexDescriptor {
        id: IndexId::parse("claim-graph-analytics").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Node,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(2),
        config_digest: provider.validate(config).unwrap(),
    }
}

fn delta(seq: u64, tenant: &str, id: &str, source: &str, destination: &str) -> IndexDelta {
    IndexDelta {
        commit_seq: CommitSeq(seq),
        tenant: TenantId::parse(tenant).unwrap(),
        resource_id: ResourceId::parse(id).unwrap(),
        operation: DeltaOperation::Upsert,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: None,
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: Some(GraphEdgeDelta {
            source: ResourceId::parse(source).unwrap(),
            destination: Some(ResourceId::parse(destination).unwrap()),
            relationship_type: "related".into(),
            valid_from: 0,
            valid_to: None,
        }),
    }
}

fn fixture() -> Vec<IndexDelta> {
    vec![
        delta(11, "tenant-a", "a-b", "a", "b"),
        delta(11, "tenant-a", "b-c", "b", "c"),
        delta(11, "tenant-a", "c-a", "c", "a"),
        delta(11, "tenant-b", "x-y", "x", "y"),
        delta(11, "tenant-b", "y-z", "y", "z"),
        delta(11, "tenant-b", "z-x", "z", "x"),
    ]
}

fn query(index: &dyn MutableIndex, tenant: &str, job: &str) -> GraphAnalyticsResponse {
    index
        .graph_analytics(
            &GraphAnalyticsQuery {
                tenant: TenantId::parse(tenant).unwrap(),
                job_id: job.into(),
                offset: 0,
                limit: 100,
                expected_source_snapshot: Some(CommitSeq(11)),
            },
            &mut ResourceBudget::new(
                100,
                10 * 1024 * 1024,
                Deadline::after(Duration::from_secs(2)),
            ),
        )
        .unwrap()
}

fn build() -> (
    GraphAnalyticsIndexProvider,
    IndexDescriptor,
    Vec<u8>,
    IndexBuildOutput,
) {
    let provider = provider();
    let config = config();
    let descriptor = descriptor(&provider, &config);
    let mut builder = provider.create(descriptor.clone(), &config).unwrap();
    builder.ingest(&fixture()).unwrap();
    let output = builder.finish().unwrap();
    (provider, descriptor, config, output)
}

#[test]
fn every_required_algorithm_builds_with_tenant_isolation() {
    let (provider, descriptor, config, output) = build();
    let plan = provider
        .build_memory(&descriptor, &config, &fixture())
        .unwrap();
    assert!(output.index.resident_memory_bytes().unwrap() <= plan.retained_bytes);
    for job in [
        "pagerank",
        "ppr-a",
        "wcc",
        "louvain",
        "leiden",
        "degree",
        "closeness",
        "betweenness",
        "similarity",
    ] {
        let result = query(output.index.as_ref(), "tenant-a", job);
        assert!(!result.rows.is_empty(), "{job}");
        assert_eq!(result.metadata.source_generation, Generation(7));
        assert_eq!(result.metadata.source_snapshot, CommitSeq(11));
    }
    let a_scores = query(output.index.as_ref(), "tenant-a", "pagerank");
    let b_scores = query(output.index.as_ref(), "tenant-b", "pagerank");
    assert_eq!(a_scores.rows.len(), 3);
    assert_eq!(b_scores.rows.len(), 3);
    assert!(a_scores.rows.iter().all(|row| match row {
        AnalyticsResultRow::Score { vertex, .. } => matches!(vertex.as_str(), "a" | "b" | "c"),
        _ => false,
    }));
}

#[test]
fn artifact_publish_open_scrub_pagination_and_stale_are_fail_closed() {
    let (provider, descriptor, config, output) = build();
    let directory = tempfile::tempdir().unwrap();
    let store = LocalArtifactStore::open(directory.path()).unwrap();
    let key = ArtifactKey {
        index_id: descriptor.id.clone(),
        generation: descriptor.generation,
    };
    let watermark = output.index.watermark();
    let manifest = store
        .publish(
            ArtifactManifestSeed {
                format: descriptor.format,
                key: key.clone(),
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                config_digest: descriptor.config_digest.clone(),
                watermark,
            },
            output.artifact_files,
        )
        .unwrap();
    let snapshot = store.open(&key, &manifest.manifest_digest).unwrap();
    let reopened = provider.open(descriptor, &config, snapshot).unwrap();
    let first = reopened
        .graph_analytics(
            &GraphAnalyticsQuery {
                tenant: TenantId::parse("tenant-a").unwrap(),
                job_id: "pagerank".into(),
                offset: 0,
                limit: 2,
                expected_source_snapshot: Some(CommitSeq(11)),
            },
            &mut ResourceBudget::new(2, 10 * 1024 * 1024, Deadline::after(Duration::from_secs(2))),
        )
        .unwrap();
    assert_eq!(first.rows.len(), 2);
    assert_eq!(first.next_offset, Some(2));
    let scrub = reopened
        .scrub(&mut ResourceBudget::new(
            1,
            10 * 1024 * 1024,
            Deadline::after(Duration::from_secs(2)),
        ))
        .unwrap();
    assert_eq!(scrub.depth, IndexIntegrityDepth::FullArtifact);

    reopened
        .apply(&[delta(12, "tenant-a", "c-d", "c", "d")])
        .unwrap();
    assert_eq!(reopened.stale_since(), Some(CommitSeq(12)));
    let error = reopened
        .graph_analytics(
            &GraphAnalyticsQuery {
                tenant: TenantId::parse("tenant-a").unwrap(),
                job_id: "pagerank".into(),
                offset: 0,
                limit: 2,
                expected_source_snapshot: None,
            },
            &mut ResourceBudget::new(2, 1, Deadline::after(Duration::from_secs(2))),
        )
        .unwrap_err();
    assert_eq!(error.code, "GRAPH_ANALYTICS_STALE");
}

#[test]
fn config_and_query_limits_reject_before_work() {
    let provider = provider();
    assert!(provider.validate(br#"{"max_query_rows":0}"#).is_err());
    let (_, _, _, output) = build();
    let error = output
        .index
        .graph_analytics(
            &GraphAnalyticsQuery {
                tenant: TenantId::parse("tenant-a").unwrap(),
                job_id: "pagerank".into(),
                offset: 0,
                limit: 100_001,
                expected_source_snapshot: None,
            },
            &mut ResourceBudget::new(200_000, 0, Deadline::after(Duration::from_secs(1))),
        )
        .unwrap_err();
    assert_eq!(error.code, "INVALID_GRAPH_ANALYTICS_QUERY");

    let error = output
        .index
        .graph_analytics(
            &GraphAnalyticsQuery {
                tenant: TenantId::parse("tenant-a").unwrap(),
                job_id: "pagerank".into(),
                offset: 0,
                limit: 2,
                expected_source_snapshot: None,
            },
            &mut ResourceBudget::new(1, 0, Deadline::after(Duration::from_secs(1))),
        )
        .unwrap_err();
    assert_eq!(error.code, "BUDGET_EXCEEDED");
}

#[test]
fn hundred_thousand_short_ids_remain_inside_governed_open_contract() {
    const EDGES: usize = 100_000;
    let provider = provider();
    let config = serde_json::to_vec(&serde_json::json!({
        "source_generation": 1,
        "max_vertices": EDGES,
        "max_edges": EDGES,
        "max_result_rows": EDGES * 3,
        "max_build_millis": 86_400_000_u64,
        "codec": "raw",
        "jobs": [
            {"algorithm":"page_rank","job_id":"pagerank","config":{"damping":0.85,"tolerance":1e-8,"max_iterations":256}},
            {"algorithm":"weakly_connected_components","job_id":"wcc"},
            {"algorithm":"centrality","job_id":"degree","kind":"total_degree","mode":"exact"}
        ]
    }))
    .unwrap();
    let descriptor = descriptor(&provider, &config);
    let deltas = (0..EDGES)
        .map(|ordinal| {
            delta(
                ordinal as u64 + 1,
                "tenant-a",
                &format!("e-{ordinal:06}"),
                &format!("v-{ordinal:06}"),
                &format!("v-{:06}", (ordinal + 1) % EDGES),
            )
        })
        .collect::<Vec<_>>();
    let runtime = IndexMemoryRuntime::isolated(4 * 1024 * 1024 * 1024);
    let output = runtime
        .build(&provider, descriptor.clone(), &config, &deltas)
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let store = LocalArtifactStore::open(directory.path()).unwrap();
    let key = ArtifactKey {
        index_id: descriptor.id.clone(),
        generation: descriptor.generation,
    };
    let published = output
        .publish(
            &store,
            ArtifactManifestSeed {
                format: descriptor.format,
                key: key.clone(),
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                config_digest: descriptor.config_digest.clone(),
                watermark: cognivium_index_api::IndexWatermark {
                    base_seq: CommitSeq(EDGES as u64),
                    delta_seq: CommitSeq(EDGES as u64),
                    schema_generation: descriptor.generation,
                    policy_generation: descriptor.generation,
                },
            },
        )
        .unwrap();
    let snapshot = store
        .open(&key, &published.manifest.manifest_digest)
        .unwrap();
    let reopened = runtime
        .open(&provider, descriptor, &config, snapshot)
        .unwrap();
    assert_eq!(reopened.statistics().unwrap().entries, EDGES as u64);
}
