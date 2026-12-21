//! Native BGE-M3 ingestion, three real providers, point authority and retention.
use cognivium_common::Deadline;
use cogniviumdb::model::{
    ClaimStatus, ClaimTransitionRequest, EvidenceInput, IndexActivationRequest, IndexBuildRequest,
    IndexReclaimRequest, ObservationBatchDisposition, ObservationBatchItem,
    ObservationBatchRequest, ObservationInput, TypedValue,
};
use cogniviumdb::{
    BGE_M3_ATTRIBUTE, BgeM3, BgeM3SparseRow, CandidateBudget, CandidateEligibility,
    CandidateFilterError, CandidateId, CandidateTenant, ClaimPointReadRequest, Database,
    DatabaseConfig, HybridChannel, HybridClaimQuery, HybridGenerations, HybridText,
    PrecomputedSparseConfig,
};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc, time::Duration};

#[path = "native_hybrid/pair.rs"]
mod pair;

fn model() -> BgeM3 {
    BgeM3::from_sha256(&"a".repeat(64), &"b".repeat(64), &"c".repeat(64), 8192).unwrap()
}
fn row(text: &str, term: i64, weight: f32) -> BgeM3SparseRow {
    model()
        .encode_row(
            text,
            &[0, term, 2],
            &[1; 3],
            &[0., weight, 0.],
            &mut CandidateBudget::new(3, 0, deadline()),
        )
        .unwrap()
}
fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(10))
}
#[test]
fn rejects_equal_length_chinese_source_swap_before_attachment() {
    let mut observation = input("claim", "合同撤销", vec![1., 2.]);
    let other = "合同生效";
    assert_eq!(observation.text.len(), other.len());
    let wrong = row(other, 42, 1.);
    assert!(observation.attach_bge_m3(&model(), &wrong).is_err());
    assert!(observation.attributes.is_empty());
    let right = row(&observation.text, 42, 1.);
    observation.attach_bge_m3(&model(), &right).unwrap();
    assert!(observation.attributes.contains_key(BGE_M3_ATTRIBUTE));
}

#[test]
fn imported_encoding_checks_original_utf8_before_writing_v1_bytes() {
    let encoder = model();
    let original = "案号Ａ１２３";
    let direct = row(original, 42, 1.);
    let imported = encoder
        .accept_precomputed(direct.as_embedding().clone(), *direct.source_blake3())
        .unwrap();
    for mismatch in ["案号ａ１２３", "案号Ａ１２４", "案号A123", ""] {
        let mut value = input("x", mismatch, vec![1., 2.]);
        value.attributes.insert("kind".into(), json!("case"));
        let before = value.attributes.clone();
        assert!(value.attach_bge_m3(&encoder, &imported).is_err());
        assert_eq!(value.attributes, before);
    }
    let mut value = input("x", original, vec![1., 2.]);
    let other = BgeM3::from_sha256(&"a".repeat(64), &"b".repeat(64), &"c".repeat(64), 32).unwrap();
    assert!(value.attach_bge_m3(&other, &imported).is_err());
    assert!(value.attributes.is_empty());
    value.attach_bge_m3(&encoder, &imported).unwrap();
    assert_eq!(value.attributes, doc("y", original, 1.).attributes);
    let expected = format!(
        "{}{}000000030000002a3f800000",
        encoder.identity().pipeline_digest.value,
        blake3::hash(original.as_bytes()).to_hex()
    );
    assert_eq!(value.attributes[BGE_M3_ATTRIBUTE], expected);
}

fn config(dir: &tempfile::TempDir, model: &BgeM3) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(dir.path());
    config.precomputed_sparse = Some(PrecomputedSparseConfig::bge_m3(model));
    config
}
fn input(key: &str, text: &str, vector: Vec<f32>) -> ObservationInput {
    ObservationInput {
        subject: format!("source-{key}"),
        predicate: "描述".into(),
        object: TypedValue::String(key.into()),
        valid_from: 0,
        valid_to: None,
        confidence: 1.,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("test://{key}"),
            content_hash: format!("content-{key}"),
            locator: "p1".into(),
            trust: 1.,
        },
        text: text.into(),
        embedding: vector,
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}
fn doc(key: &str, text: &str, weight: f32) -> ObservationInput {
    let mut value = input(key, text, vec![weight, 1.]);
    value
        .attach_bge_m3(&model(), &row(text, 42, weight))
        .unwrap();
    value
}
fn build(db: &Database, request: IndexBuildRequest, tag: &str, expected: Option<u64>) -> u64 {
    let name = &request.index_id;
    let generation = db
        .build_index_generation("system", &format!("build-{name}-{tag}"), &request)
        .unwrap()
        .version;
    db.activate_index_generation(
        "system",
        name,
        &format!("activate-{name}-{tag}"),
        &IndexActivationRequest {
            generation,
            expected_active_generation: expected,
        },
    )
    .unwrap();
    generation
}
fn publish(db: &Database, model: &BgeM3, dimension: usize) -> HybridGenerations {
    publish_with(model, dimension, |request| {
        build(db, request, "initial", None)
    })
}

fn publish_with(
    model: &BgeM3,
    dimension: usize,
    mut activate: impl FnMut(IndexBuildRequest) -> u64,
) -> HybridGenerations {
    HybridGenerations {
        fulltext: activate(IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25".into(),
            config: json!({}),
        }),
        vector: activate(IndexBuildRequest {
            index_id: "claim-vector".into(),
            provider: "builtin.ann".into(),
            config: json!({"dimension":dimension}),
        }),
        sparse: activate(
            PrecomputedSparseConfig::bge_m3(model)
                .build_request()
                .unwrap(),
        ),
    }
}
fn channel<T>(input: T) -> HybridChannel<T> {
    HybridChannel {
        input,
        limit: 5,
        weight: 1.,
    }
}
fn query() -> HybridClaimQuery {
    HybridClaimQuery {
        fulltext: Some(channel(HybridText::Chinese {
            text: "罚款".into(),
            aliases: vec![],
        })),
        vector: Some(channel(vec![1., 0.])),
        sparse: Some(channel(row("罚款", 42, 1.).into_embedding())),
        required_phrases: vec![],
        rank_constant: 60,
        limit: 5,
        snapshot_seq: None,
        valid_time: 1,
        max_index_work: 100_000,
        max_index_io_bytes: 64 * 1024 * 1024,
        deadline_ms: 1000,
    }
}
struct Only(String);
impl CandidateEligibility for Only {
    fn allows(
        &mut self,
        tenant: &CandidateTenant,
        id: &CandidateId,
        budget: &mut CandidateBudget,
    ) -> Result<bool, CandidateFilterError> {
        assert_eq!(tenant.as_str(), "tenant-a");
        budget.consume_candidates(1)?;
        budget.consume_io(17)?;
        Ok(id.as_str() == self.0)
    }
}

#[test]
fn three_providers_share_snapshot_budget_and_prefilter_before_top_one() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(config(&dir, &model())).unwrap());
    let first = db
        .ingest("tenant-a", "first", doc("a", "罚款500元", 1.))
        .unwrap();
    db.ingest("tenant-b", "private", doc("b", "罚款500元", 100.))
        .unwrap();
    db.ingest("tenant-a", "second", doc("c", "罚款5000元", 5.))
        .unwrap();
    let generations = publish(&db, &model(), 2);
    let lease = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    let mut q = query();
    let live = db.hybrid_claim_candidates("tenant-a", &q).unwrap();
    assert_eq!(live.snapshot_seq, lease.snapshot_seq());
    let metrics = db.metrics().unwrap().query_operations;
    assert_eq!(metrics.frozen_hybrid.started_total, 0);
    assert_eq!(metrics.hybrid.succeeded_total, 1);
    assert_eq!(metrics.hybrid.output_rows_total, live.fused.len() as u64);
    assert_eq!(
        metrics.hybrid.index_work_total,
        (q.max_index_work - live.remaining_index_work) as u64
    );
    assert_eq!(
        metrics.hybrid.index_io_bytes_total,
        q.max_index_io_bytes - live.remaining_index_io_bytes
    );
    assert_eq!(live.channels.len(), 3);
    assert!(
        live.channels
            .values()
            .all(|c| c.watermark == live.snapshot_seq && c.scores.len() == 2)
    );
    assert_eq!(live.fused.len(), 2);
    assert!(!live.authoritative_acl_checked);
    assert_eq!(
        live.fused[0].id.as_str(),
        live.channels["sparse"].scores[0].id.as_str()
    );
    let sum = live
        .channels
        .values()
        .map(|c| {
            1. / (61.
                + c.scores
                    .iter()
                    .position(|s| s.id == live.fused[0].id)
                    .unwrap() as f32)
        })
        .sum::<f32>();
    assert!((live.fused[0].score - sum).abs() < 1e-6);
    q.fulltext.as_mut().unwrap().limit = 1;
    q.vector.as_mut().unwrap().limit = 1;
    q.sparse.as_mut().unwrap().limit = 1;
    q.limit = 1;
    let id = &first.claim_ids[0];
    for page in [
        db.hybrid_claim_candidates_filtered("tenant-a", &q, &mut Only(id.clone()))
            .unwrap(),
        lease.search_filtered(&q, &mut Only(id.clone())).unwrap(),
    ] {
        assert!(
            page.channels
                .values()
                .all(|c| c.scores.len() == 1 && c.scores[0].id.as_str() == id)
        );
        assert!(page.remaining_index_io_bytes <= q.max_index_io_bytes - 3 * 17);
        assert_eq!(page.fused[0].id.as_str(), id);
    }
    q.required_phrases = vec!["罚款５００元".into()];
    let before = db.metrics().unwrap().query_operations.frozen_hybrid;
    let exact = lease.search(&q).unwrap();
    let after = db.metrics().unwrap().query_operations.frozen_hybrid;
    assert_eq!(after.succeeded_total, before.succeeded_total + 1);
    assert_eq!(
        after.output_rows_total - before.output_rows_total,
        exact.fused.len() as u64
    );
    assert_eq!(
        after.index_work_total - before.index_work_total,
        (q.max_index_work - exact.remaining_index_work) as u64
    );
    assert_eq!(
        after.index_io_bytes_total - before.index_io_bytes_total,
        q.max_index_io_bytes - exact.remaining_index_io_bytes
    );
    assert!(
        exact
            .channels
            .values()
            .all(|c| c.scores.len() == 1 && c.scores[0].id.as_str() == id)
    );
    q.required_phrases.clear();
    let measured = lease.search_filtered(&q, &mut Only(id.clone())).unwrap();
    let mut short = q.clone();
    short.max_index_work -= measured.remaining_index_work + 1;
    assert!(
        lease
            .search_filtered(&short, &mut Only(id.clone()))
            .is_err()
    );
    short = q.clone();
    short.max_index_io_bytes = 16;
    assert!(
        lease
            .search_filtered(&short, &mut Only(id.clone()))
            .is_err()
    );
    short = q.clone();
    short
        .sparse
        .as_mut()
        .unwrap()
        .input
        .identity
        .pipeline_digest
        .value = "a".repeat(64);
    assert!(lease.search(&short).is_err());
    q.snapshot_seq = Some(live.snapshot_seq + 1);
    assert!(lease.search(&q).is_err());
    assert!(db.hybrid_claim_candidates("tenant-a", &q).is_err());
    q.snapshot_seq = None;
    let foreign = db.frozen_hybrid_claims("tenant-b", generations).unwrap();
    assert_ne!(foreign.search(&q).unwrap().fused[0].id.as_str(), id);
    assert!(
        db.frozen_hybrid_claims(
            "tenant-a",
            HybridGenerations {
                sparse: generations.sparse + 1,
                ..generations
            }
        )
        .is_err()
    );
    let mut wire = serde_json::to_value(&q).unwrap();
    wire.as_object_mut().unwrap().remove("max_index_work");
    assert!(serde_json::from_value::<HybridClaimQuery>(wire).is_err());
}

#[test]
fn precomputed_replay_delta_transition_and_frozen_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(&dir, &model());
    let db = Arc::new(Database::open(cfg.clone()).unwrap());
    db.ingest(
        "tenant-a",
        "legacy",
        input("legacy", "罚款公告", vec![1., 0.]),
    )
    .unwrap();
    let first = db
        .ingest("tenant-a", "first", doc("a", "罚款500元", 1.))
        .unwrap();
    let generations = publish(&db, &model(), 2);
    let mut q = query();
    q.fulltext = None;
    q.vector = None;
    let later = db
        .ingest("tenant-a", "later", doc("c", "罚款5000元", 5.))
        .unwrap();
    let frozen = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    let rows = frozen.search(&q).unwrap();
    assert_eq!(rows.snapshot_seq, later.commit_seq);
    assert_eq!(rows.fused.len(), 2);
    assert_eq!(rows.fused[0].id.as_str(), later.claim_ids[0]);
    assert_eq!(
        db.hybrid_claim_candidates("tenant-a", &q).unwrap().fused[0]
            .id
            .as_str(),
        later.claim_ids[0]
    );
    db.transition_claim(
        "tenant-a",
        &later.claim_ids[0],
        "retire",
        &ClaimTransitionRequest {
            expected_system_from: later.commit_seq,
            new_status: ClaimStatus::Rejected,
            superseded_by: None,
            actor: "review".into(),
            reason: "withdraw".into(),
        },
    )
    .unwrap();
    let live = db.hybrid_claim_candidates("tenant-a", &q).unwrap();
    assert_eq!(live.fused.len(), 1);
    assert_eq!(live.fused[0].id.as_str(), first.claim_ids[0]);
    assert_eq!(frozen.search(&q).unwrap().fused.len(), 2);
    let points = frozen
        .claim_points(
            &ClaimPointReadRequest {
                ids: later.claim_ids.clone(),
                snapshot_seq: Some(rows.snapshot_seq),
                deadline_ms: 1000,
            },
            1024 * 1024,
        )
        .unwrap();
    assert_eq!(
        points.claims[0].as_ref().unwrap().status,
        ClaimStatus::Verified
    );
    assert!(db.metrics().unwrap().learned_sparse_inference.is_none());
    drop(points);
    drop(live);
    drop(rows);
    drop(frozen);
    drop(db);
    let db = Arc::new(Database::open(cfg).unwrap());
    let lease = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    let restored = db.hybrid_claim_candidates("tenant-a", &q).unwrap();
    assert_eq!(restored.fused.len(), 1);
    assert_eq!(restored.fused[0].id.as_str(), first.claim_ids[0]);
    build(
        &db,
        PrecomputedSparseConfig::bge_m3(&model())
            .build_request()
            .unwrap(),
        "switch",
        Some(generations.sparse),
    );
    let reclaim = IndexReclaimRequest {
        retain_retired_generations: 0,
        minimum_retired_commits: 0,
        max_reclaims: 256,
        quarantine_grace_seconds: 3600,
    };
    let during = db
        .reclaim_index_generations("system", "claim-sparse", "held", &reclaim)
        .unwrap();
    assert!(during.leased_generations.contains(&generations.sparse));
    assert_eq!(lease.search(&q).unwrap().fused.len(), 1);
    drop(lease);
    let after = db
        .reclaim_index_generations("system", "claim-sparse", "released", &reclaim)
        .unwrap();
    assert!(after.reclaimed_generations.contains(&generations.sparse));
}

#[test]
fn batch_binding_replay_and_malformed_attachment_fail_closed() {
    use cogniviumdb::model::{ObservationBatchResource, ResourcePayload, ResourceWriteRequest};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(config(&dir, &model())).unwrap();
    let mut bad = doc("x", "罚款500元", 2.);
    assert!(
        bad.attach_bge_m3(&model(), &row(&bad.text, 42, 2.))
            .is_err()
    );
    bad.text = "罚款600元".into();
    assert!(db.ingest("tenant-a", "bad", bad.clone()).is_err());
    let mut request = ObservationBatchRequest {
        binding: BTreeMap::from([("target".into(), json!("test"))]),
        actor: "agent".into(),
        reason: "publish".into(),
        disposition: ObservationBatchDisposition::Committed,
        items: vec![
            ObservationBatchItem {
                idempotency_key: "a".into(),
                input: doc("a", "罚款100元", 1.),
            },
            ObservationBatchItem {
                idempotency_key: "b".into(),
                input: bad,
            },
        ],
    };
    let submit = |req| {
        db.ingest_observations_batch("tenant-a", "batch", req, deadline(), |preview| {
            Ok(vec![ObservationBatchResource {
                idempotency_key: "projection".into(),
                request: ResourceWriteRequest {
                    id: Some("candidate".into()),
                    payload: ResourcePayload::Resource {
                        iri: "urn:candidate".into(),
                        types: vec!["urn:graph-candidate".into()],
                        scope: "project".into(),
                    },
                    attributes: BTreeMap::from([(
                        "claim".into(),
                        json!(preview.items[0].claim_ids[0]),
                    )]),
                    expected_version: None,
                },
            }])
        })
    };
    assert!(submit(request.clone()).is_err());
    let mut corrupted = doc("b", "罚款500元", 3.);
    let good = corrupted.clone();
    let data = corrupted.attributes[BGE_M3_ATTRIBUTE].as_str().unwrap();
    corrupted.attributes.insert(
        BGE_M3_ATTRIBUTE.into(),
        json!(format!("{}7fc00000", &data[..data.len() - 8])),
    );
    request.items[1].input = corrupted;
    assert!(submit(request.clone()).is_err());
    request.items[1].input = good;
    let batch = submit(request.clone()).unwrap();
    assert_eq!(batch.commit_seq, 1);
    assert_eq!(batch.resources.len(), 1);
    assert!(submit(request.clone()).unwrap().idempotent_replay);
    request.items[1].input = doc("b", "罚款500元", 2.);
    assert!(submit(request).is_err());
    publish(&db, &model(), 2);
    let page = db.hybrid_claim_candidates("tenant-a", &query()).unwrap();
    assert_eq!(
        page.channels["sparse"].scores[0].id.as_str(),
        batch.items[1].claim_ids[0]
    );
    drop(page);
    drop(db);
    let different =
        BgeM3::from_sha256(&"a".repeat(64), &"b".repeat(64), &"c".repeat(64), 256).unwrap();
    assert!(Database::open(config(&dir, &different)).is_err());
}

#[test]
fn configurable_weight_empty_channel_and_single_channel() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(config(&dir, &model())).unwrap();
    let mut a = doc("a", "罚款文书", 1.);
    a.embedding = vec![1., 0.];
    let mut b = doc("b", "罚款文书", 5.);
    b.embedding = vec![0., 1.];
    let first = db.ingest("tenant-a", "a", a).unwrap();
    let second = db.ingest("tenant-a", "b", b).unwrap();
    publish(&db, &model(), 2);
    let mut q = query();
    q.limit = 1;
    q.fulltext = Some(channel(HybridText::Terms(vec!["unknownterm".into()])));
    q.vector.as_mut().unwrap().weight = 3.;
    let dense = db.hybrid_claim_candidates("tenant-a", &q).unwrap();
    assert!(dense.channels["fulltext"].scores.is_empty());
    assert_eq!(dense.fused[0].id.as_str(), first.claim_ids[0]);
    q.sparse.as_mut().unwrap().weight = 5.;
    let sparse = db.hybrid_claim_candidates("tenant-a", &q).unwrap();
    assert_eq!(sparse.fused[0].id.as_str(), second.claim_ids[0]);
    q.vector = None;
    q.sparse = None;
    assert!(
        db.hybrid_claim_candidates("tenant-a", &q)
            .unwrap()
            .fused
            .is_empty()
    );
    q.fulltext.as_mut().unwrap().weight = f32::NAN;
    assert!(db.hybrid_claim_candidates("tenant-a", &q).is_err());
}

#[path = "native_hybrid/real.rs"]
mod real;

#[path = "native_hybrid/attributes.rs"]
mod attributes;
#[path = "native_hybrid/eligibility.rs"]
mod eligibility;
#[path = "native_hybrid/explain.rs"]
mod explain;
#[path = "native_hybrid/routing.rs"]
mod routing;

#[cfg(target_os = "linux")]
#[path = "native_hybrid/bench.rs"]
mod bench;
