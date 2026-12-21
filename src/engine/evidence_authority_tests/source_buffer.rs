use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn retrieval_keeps_only_the_required_decoder_workspace_under_pressure() {
    let root = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(root.path());
    config.resources.query_result_memory_hard_bytes = 4 << 20;
    let db = Database::open(config).unwrap();
    for row in 0..64 {
        let mut input = tests::input();
        input.subject = format!("entity:pressure:{row}");
        input.attributes.insert("price".into(), row.into());
        db.ingest("tenant-a", &format!("row-{row}"), input).unwrap();
    }
    for snapshot in [None, Some(48)] {
        let query = RetrievalRequest {
            query_vector: vec![1.0, 0.0],
            max_candidates: 5,
            max_evidence: 5,
            max_hops: 2,
            ..request(snapshot)
        };
        let result = db.retrieve("tenant-a", &query).unwrap();
        assert_eq!(result.snapshot_seq, snapshot.unwrap_or(64));
        assert_eq!(result.facts.len(), 5);
        assert_eq!(result.evidence.len(), 5);
        assert!(
            result
                .facts
                .iter()
                .all(|f| f.claim.system_from <= result.snapshot_seq)
        );
        let held = result._result_memory.as_ref().unwrap().bytes();
        assert_eq!(db.metrics().unwrap().query_result_memory.used, held);
        drop(result);
        assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
    }
    let mut row = db.test_knowledge_record(64).unwrap().claim.unwrap();
    let retained = crate::engine::query::evidence_memory::retained_claim_bytes;
    let before = retained(&row).unwrap();
    row.text.reserve(8192);
    row.embedding.reserve(1024);
    let mut array = Vec::with_capacity(512);
    array.push(serde_json::json!({"source": "有效"}));
    row.attributes.insert("array".into(), array.into());
    assert!(retained(&row).unwrap() > before + 8192 + 4096 + 512 * size_of::<serde_json::Value>());
}

#[test]
fn ordinary_zero_match_retrieval_keeps_its_source_vec_funded_until_release() {
    const ROWS: usize = 256;
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    for ordinal in 0..ROWS {
        let mut input = tests::input();
        input.subject = format!("entity:source:{ordinal}");
        db.ingest("tenant-a", &format!("source-{ordinal}"), input)
            .unwrap();
    }
    let head = db.state.read().unwrap().commit_seq;
    assert_eq!(head, ROWS as u64);
    let wal = claim_lifecycle_tests::wal_bytes(root.path());
    let observations = Arc::new(AtomicUsize::new(0));
    let observed = observations.clone();
    let result = retrieval_authority::source_probe::with_observer(move |rows, backing, selected, usage| {
        observed.fetch_add(1, Ordering::SeqCst);
        eprintln!("source_buffer_case head={head} source_rows={rows} backing_bytes={backing} selected={selected} query_used={} query_limit={}", usage.used, usage.limit);
        assert_eq!(rows, ROWS);
        assert_eq!(selected, 0);
        assert!(backing > 64 * 1024, "real source backing must exercise the release boundary");
        assert!(usage.used >= backing,
            "live Claim source backing is underfunded before iterator destruction: backing={backing}, used={}", usage.used);
    }, || db.retrieve("tenant-a", &RetrievalRequest {
        query: "absentneedle".into(), max_hops: 0, max_candidates: 1, max_index_work: 1,
        ..Default::default()
    })).unwrap();
    assert_eq!(observations.load(Ordering::SeqCst), 1);
    assert!(result.facts.is_empty() && result.evidence.is_empty());
    assert_eq!(db.state.read().unwrap().commit_seq, head);
    assert_eq!(claim_lifecycle_tests::wal_bytes(root.path()), wal);
    drop(result);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
}
