use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

fn sample(db: &Database) {
    for ordinal in 0..32 {
        let mut input = tests::input();
        input.subject = format!("node{ordinal}");
        input.object = TypedValue::Resource(format!("dest{ordinal}"));
        if ordinal == 0 {
            input.text = "rareseed".into();
        } else if ordinal == 1 {
            input.subject = "dest0".into();
        }
        db.ingest("tenant-a", &format!("source-{ordinal}"), input)
            .unwrap();
    }
}

fn observed(db: &Database, query: &RetrievalRequest) -> (usize, EvidenceBundle) {
    let count = Arc::new(AtomicUsize::new(usize::MAX));
    let observed = count.clone();
    let bundle = retrieval_authority::source_probe::with_observer(
        move |rows, _, _, _| observed.store(rows, Ordering::SeqCst),
        || db.retrieve("tenant-a", query),
    )
    .unwrap();
    (count.load(Ordering::SeqCst), bundle)
}

fn rare() -> RetrievalRequest {
    RetrievalRequest {
        query: "rareseed".into(),
        valid_time: Some(1),
        max_candidates: 4,
        ..request(None)
    }
}

#[test]
fn empty_complete_channels_skip_claims_but_partial_proof_scans() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    sample(&db);
    let mut request = RetrievalRequest {
        query: "absentneedle".into(),
        max_hops: 2,
        max_scan_work: 1,
        ..rare()
    };
    // The allocation observer intentionally ignores empty buffers. A
    // one-unit scan budget cannot hide a fallback across these 32 rows.
    let result = db.retrieve("tenant-a", &request).unwrap();
    assert!(result.facts.is_empty() && result.evidence.is_empty());
    drop(result);
    request.max_index_work = 1;
    assert!(db.retrieve("tenant-a", &request).is_err());
    request.max_scan_work = RetrievalRequest::default().max_scan_work;
    let (rows, result) = observed(&db, &request);
    assert_eq!(rows, 32);
    assert!(result.facts.is_empty() && result.evidence.is_empty());
    drop(result);
    request.max_index_work = RetrievalRequest::default().max_index_work;
    request.snapshot_seq = Some(25);
    let (rows, result) = observed(&db, &request);
    assert_eq!(rows, 25);
    drop(result);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn indexed_seed_and_graph_neighbor_read_only_distinct_visible_sources() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    sample(&db);
    let (rows, seed) = observed(&db, &rare());
    assert_eq!(seed.facts.len(), 1);
    assert_eq!(rows, 1);
    let (rows, graph) = observed(
        &db,
        &RetrievalRequest {
            max_hops: 1,
            ..rare()
        },
    );
    assert!(graph.facts.iter().any(|fact| fact.claim.subject == "dest0"));
    assert_eq!(rows, 2);
    let (rows, _) = observed(
        &db,
        &RetrievalRequest {
            snapshot_seq: Some(25),
            ..rare()
        },
    );
    assert_eq!(rows, 25);
}

#[test]
fn indexed_seed_and_evidence_share_work_and_refund_after_failure() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    sample(&db);
    let wal = claim_lifecycle_tests::wal_bytes(root.path());
    let mut query = RetrievalRequest {
        max_scan_work: 1,
        ..rare()
    };
    assert!(db.retrieve("tenant-a", &query).is_err());
    assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
    query.max_scan_work = 2;
    let result = db.retrieve("tenant-a", &query).unwrap();
    assert_eq!(result.facts.len(), 1);
    assert_eq!(result.evidence.len(), 1);
    drop(result);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
    assert_eq!(wal, claim_lifecycle_tests::wal_bytes(root.path()));
}

fn canonical(mut bundle: EvidenceBundle) -> serde_json::Value {
    bundle.trace.trace_id.clear();
    bundle.trace.elapsed_micros = 0;
    serde_json::to_value(bundle).unwrap()
}

#[test]
fn current_point_ranking_matches_the_scan_with_the_same_index_filters() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    sample(&db);
    for i in 0..10 {
        let mut doc = tests::input();
        doc.subject = format!("noise{i}");
        doc.object = TypedValue::Resource(format!("tail{i}"));
        doc.text = "needle".into();
        db.ingest("tenant-a", &format!("extra-{i}"), doc).unwrap();
    }
    let mut doc = tests::input();
    doc.subject = "needle".into();
    doc.object = TypedValue::Resource("inside".into());
    db.ingest("tenant-a", "subject", doc.clone()).unwrap();
    doc.subject = "fromoutside".into();
    doc.object = TypedValue::Resource("needle".into());
    db.ingest("tenant-a", "object", doc.clone()).unwrap();
    db.ingest("tenant-b", "other", doc.clone()).unwrap();
    doc.valid_from = 20;
    doc.subject = "future".into();
    db.ingest("tenant-a", "future", doc).unwrap();
    for query in [
        rare(),
        RetrievalRequest {
            max_hops: 1,
            ..rare()
        },
        RetrievalRequest {
            query: "needle".into(),
            ..rare()
        },
        RetrievalRequest {
            query: "needle".into(),
            query_vector: vec![1.0, 0.0],
            max_hops: 2,
            ..rare()
        },
    ] {
        let (rows, actual) = observed(&db, &query);
        assert!(rows <= 14, "loaded {rows} source rows");
        assert!(
            actual
                .facts
                .iter()
                .all(|row| row.claim.tenant_id == "tenant-a" && row.claim.valid_from <= 1)
        );
        if query.query == "needle" {
            assert_eq!(
                actual
                    .facts
                    .iter()
                    .filter(|row| row.channels.iter().any(|ch| ch == "entity_exact"))
                    .count(),
                2
            );
        }
        // Less than the optional exact-probe headroom, but enough for
        // the same indexed text, vector and graph channels.
        let (all, expected) = observed(
            &db,
            &RetrievalRequest {
                max_index_work: 256,
                ..query
            },
        );
        assert_eq!(all, 44);
        assert_eq!(canonical(actual), canonical(expected));
    }
    assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn oversized_entity_posting_falls_back_without_truncating_or_duplicating() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    for i in 0..18 {
        let mut row = tests::input();
        row.subject = format!("source{i}");
        row.object = TypedValue::Resource("shared".into());
        db.ingest("tenant-a", &format!("shared-{i}"), row).unwrap();
    }
    let query = RetrievalRequest {
        query: "shared".into(),
        ..rare()
    };
    let (rows, bundle) = observed(&db, &query);
    assert_eq!(rows, 18);
    assert_eq!(bundle.facts.len(), 4);
    assert!(
        bundle
            .facts
            .iter()
            .all(|fact| fact.channels.iter().any(|ch| ch == "entity_exact"))
    );
    let mut tight = query;
    tight.max_index_work = 1;
    let (rows, fallback) = observed(&db, &tight);
    assert_eq!(rows, 18);
    assert!(
        fallback
            .degradation
            .iter()
            .any(|reason| reason.contains("index fallback"))
    );
    assert_eq!(fallback.facts.len(), 4);
}
