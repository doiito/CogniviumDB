use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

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
        query: "absentneedle".into(), max_hops: 0, max_candidates: 1,
        ..Default::default()
    })).unwrap();
    assert_eq!(observations.load(Ordering::SeqCst), 1);
    assert!(result.facts.is_empty() && result.evidence.is_empty());
    assert_eq!(db.state.read().unwrap().commit_seq, head);
    assert_eq!(claim_lifecycle_tests::wal_bytes(root.path()), wal);
    drop(result);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
}
