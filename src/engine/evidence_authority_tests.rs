//! Public ordinary retrieval must use durable rows, never transitional mirrors.
use super::*;
use crate::engine::test_tempdir as tempfile;

mod batch;
mod directory;
mod indexed;
mod query;
mod source_buffer;

fn request(snapshot: Option<u64>) -> RetrievalRequest {
    RetrievalRequest {
        query: "knowledge".into(),
        snapshot_seq: snapshot,
        max_hops: 0,
        max_candidates: 16,
        max_evidence: 8,
        ..Default::default()
    }
}

fn durable_fixture(db: &Database) -> (u64, String, Evidence) {
    let mut input = tests::input();
    input.evidence.artifact_uri = format!("urn:durable:{}", "文".repeat(256));
    input.evidence.locator = format!("page:1:{}", "位".repeat(256));
    let committed = db.ingest("tenant-a", "durable-source", input).unwrap();
    let record = db.test_knowledge_record(committed.commit_seq).unwrap();
    let claim = record.claim.unwrap();
    (committed.commit_seq, claim.id, record.evidence.unwrap())
}

fn assert_durable_bundle(
    db: &Database,
    root: &std::path::Path,
    snapshot: u64,
    claim_id: &str,
    evidence: &Evidence,
    case: &str,
) {
    let head = db.state.read().unwrap().commit_seq;
    let wal = claim_lifecycle_tests::wal_bytes(root);
    let actual = db.retrieve("tenant-a", &request(Some(snapshot))).unwrap();
    eprintln!(
        "ordinary_authority_case={case} snapshot={snapshot} head={head} facts={} evidence={} missing={}",
        actual.facts.len(),
        actual.evidence.len(),
        actual.missing_evidence.len()
    );
    assert_eq!(db.state.read().unwrap().commit_seq, head);
    assert_eq!(claim_lifecycle_tests::wal_bytes(root), wal);
    assert_eq!(actual.snapshot_seq, snapshot);
    assert_eq!(actual.facts.len(), 1, "{case}: durable Claim is required");
    assert_eq!(actual.facts[0].claim.id, claim_id);
    assert_eq!(
        actual.evidence.len(),
        1,
        "{case}: durable Evidence is required"
    );
    assert_eq!(actual.evidence[0].id, evidence.id);
    assert_eq!(
        actual.evidence[0].artifact_uri, evidence.artifact_uri,
        "{case}: Evidence payload must come from durable authority"
    );
    assert_eq!(actual.evidence[0].locator, evidence.locator);
    assert_eq!(actual.evidence[0].content_hash, evidence.content_hash);
    assert_eq!(actual.evidence[0].trust, evidence.trust);
    assert!(actual.missing_evidence.is_empty());
}

#[test]
fn ordinary_retrieval_resolves_evidence_without_state_payload_mirror() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let (seq, claim, evidence) = durable_fixture(&db);
    db.state.write().unwrap().knowledge.evidence.clear();
    assert_durable_bundle(&db, root.path(), seq, &claim, &evidence, "missing-evidence");
}

#[test]
fn ordinary_retrieval_rejects_poisoned_state_evidence_as_a_payload_source() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let (seq, claim, evidence) = durable_fixture(&db);
    {
        let mut state = db.state.write().unwrap();
        let mirror = state.knowledge.evidence.get_mut(&evidence.id).unwrap();
        mirror.trust = 0.01;
    }
    assert_durable_bundle(
        &db,
        root.path(),
        seq,
        &claim,
        &evidence,
        "poisoned-evidence",
    );
}

#[test]
fn ordinary_historical_retrieval_survives_reopen_and_missing_business_mirrors() {
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path());
    let db = Database::open(config.clone()).unwrap();
    let (seq, claim, evidence) = durable_fixture(&db);
    let mut later = tests::input();
    later.subject = "entity:later".into();
    db.ingest("tenant-a", "later-source", later).unwrap();
    drop(db);
    let db = Database::open(config).unwrap();
    {
        let mut state = db.state.write().unwrap();
        state.knowledge.claims.clear();
        state.knowledge.claim_versions.clear();
        state.knowledge.contradictions.clear();
        state.knowledge.contradiction_versions.clear();
        state.knowledge.evidence.clear();
    }
    assert_durable_bundle(
        &db,
        root.path(),
        seq,
        &claim,
        &evidence,
        "historical-mirrors",
    );
}

#[test]
fn ordinary_retrieval_releases_state_before_reads_and_keeps_captured_snapshot_during_write() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(root.path())).unwrap());
    let (seq, claim, evidence) = durable_fixture(&db);
    let writer = db.clone();
    let bundle = retrieval_authority::with_before_reads(
        move || {
            assert!(
                writer.state.try_write().is_ok(),
                "physical reads must release State"
            );
            let mut input = tests::input();
            input.subject = "entity:concurrent".into();
            writer
                .ingest("tenant-a", "concurrent-source", input)
                .unwrap();
        },
        || db.retrieve("tenant-a", &request(None)),
    )
    .unwrap();
    assert_eq!(db.state.read().unwrap().commit_seq, seq + 1);
    assert_eq!(bundle.snapshot_seq, seq);
    assert_eq!(bundle.facts.len(), 1);
    assert_eq!(bundle.facts[0].claim.id, claim);
    assert_eq!(bundle.evidence.len(), 1);
    assert_eq!(bundle.evidence[0].id, evidence.id);
}

#[test]
fn ordinary_retrieval_fences_policy_publication_after_snapshot_capture() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(root.path())).unwrap());
    durable_fixture(&db);
    let publisher = db.clone();
    let outcome = retrieval_authority::with_before_reads(
        move || {
            let scope = ObjectPolicyRequestScope {
                agent: None,
                purpose: None,
                workspace: None,
            };
            let principal =
                ObjectPolicyPrincipal::bootstrap("tenant-a", "admin-a", 7, [0x51; 32], scope)
                    .unwrap();
            let document = serde_json::json!({
                "format":"cognivium.object-policy.v1", "tenant":"tenant-a", "generation":1,
                "rules":[{"id":"manage", "effect":"allow", "actions":["security.policy.manage"],
                    "selector":{"subjects":["admin-a"], "kinds":["security_policy"]},
                    "fields":{"all":true, "names":[]}}]
            })
            .to_string();
            publisher
                .publish_object_policy(
                    &principal,
                    "concurrent-policy",
                    &ObjectPolicyPublishRequest {
                        document,
                        expected_generation: None,
                        deadline_ms: 30_000,
                    },
                )
                .unwrap();
        },
        || db.retrieve("tenant-a", &request(None)),
    );
    assert!(
        matches!(outcome, Err(Error::Forbidden)),
        "epoch-fence outcome: {outcome:?}"
    );
    assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn ordinary_retrieval_uses_original_query_pool_and_last_result_lease_releases_it() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    durable_fixture(&db);
    let before = db.metrics().unwrap().query_result_memory.used;
    let bundle = db.retrieve("tenant-a", &request(None)).unwrap();
    let held = db.metrics().unwrap().query_result_memory.used;
    let lease = bundle._result_memory.as_ref().unwrap().clone();
    assert!(held > before);
    assert_eq!(held - before, lease.bytes());
    drop(bundle);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, held);
    drop(lease);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, before);
    assert!(
        db.retrieve("tenant-b", &request(None))
            .unwrap()
            .facts
            .is_empty()
    );
}

#[test]
fn ordinary_retrieval_query_pool_rejection_keeps_wal_head_and_refunds() {
    let root = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(root.path());
    config.resources.query_result_memory_hard_bytes = 1;
    let db = Database::open(config).unwrap();
    durable_fixture(&db);
    let head = db.state.read().unwrap().commit_seq;
    let wal = claim_lifecycle_tests::wal_bytes(root.path());
    let outcome = db.retrieve("tenant-a", &request(None));
    assert!(
        matches!(outcome, Err(Error::Backpressure { ref code, .. }) if code=="RETRIEVAL_QUERY_MEMORY")
    );
    assert_eq!(db.state.read().unwrap().commit_seq, head);
    assert_eq!(claim_lifecycle_tests::wal_bytes(root.path()), wal);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
}
