use super::*;
use crate::BgeM3;

fn fixture() -> (tempfile::TempDir, Arc<Database>, BgeM3) {
    let model =
        BgeM3::from_sha256(&"a".repeat(64), &"b".repeat(64), &"c".repeat(64), 8192).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(dir.path());
    config.precomputed_sparse = Some(PrecomputedSparseConfig::bge_m3(&model));
    config.auto_promote_confidence = 0.;
    config.min_source_trust = 0.;
    (dir, Arc::new(Database::open(config).unwrap()), model)
}

#[test]
fn failed_open_refunds_bindings_and_shared_retry_skips_initialization() {
    let (_dir, db, model) = fixture();
    db.ingest("tenant-a", "initial", doc(&model, "initial"))
        .unwrap();
    let generations = publish(&db, &model);
    let baseline = db.metrics().unwrap().query_result_memory.used;
    let error = db.frozen_hybrid_with("tenant-a", generations, || {
        Err(Error::Conflict("expected".into()))
    });
    assert!(matches!(error, Err(Error::Conflict(_))));
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
    assert!(
        !db.frozen_hybrid_claims
            .lock()
            .unwrap()
            .pinned(TEXT, generations.fulltext)
    );
    let first = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    let second = db
        .frozen_hybrid_with("tenant-b", generations, || {
            panic!("unexpected repeated open")
        })
        .unwrap();
    assert!(Arc::ptr_eq(&first.runtime, &second.runtime));
    assert_ids(&second, &model, &[]);
    drop((first, second));
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
}

fn doc(model: &BgeM3, key: &str) -> ObservationInput {
    let mut input = ObservationInput {
        subject: format!("source-{key}"),
        predicate: "描述".into(),
        object: TypedValue::String(key.into()),
        valid_from: 0,
        valid_to: None,
        confidence: 1.,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("source://{key}"),
            content_hash: format!("hash-{key}"),
            locator: "p1".into(),
            trust: 1.,
        },
        text: format!("罚款 {key}"),
        embedding: vec![1., 1.],
        context_hash: None,
        attributes: BTreeMap::new(),
    };
    let sparse = model
        .encode_row(
            &input.text,
            &[0, 42, 2],
            &[1; 3],
            &[0., 1., 0.],
            &mut budget(),
        )
        .unwrap();
    input.attach_bge_m3(model, &sparse).unwrap();
    input
}

fn budget() -> ResourceBudget {
    ResourceBudget::new(3, 0, Deadline::after(Duration::from_secs(10)))
}

fn publish(db: &Database, model: &BgeM3) -> HybridGenerations {
    let activate = |request: IndexBuildRequest| {
        let name = &request.index_id;
        let generation = db
            .build_index_generation("system", &format!("build-{name}"), &request)
            .unwrap()
            .version;
        db.activate_index_generation(
            "system",
            name,
            &format!("activate-{name}"),
            &IndexActivationRequest {
                generation,
                expected_active_generation: None,
            },
        )
        .unwrap();
        generation
    };
    HybridGenerations {
        fulltext: activate(IndexBuildRequest {
            index_id: TEXT.into(),
            provider: "builtin.bm25".into(),
            config: serde_json::json!({}),
        }),
        vector: activate(IndexBuildRequest {
            index_id: VECTOR.into(),
            provider: "builtin.ann".into(),
            config: serde_json::json!({"dimension":2}),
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

fn assert_ids(lease: &FrozenHybridClaims, model: &BgeM3, expected: &[&str]) {
    let response = lease
        .search(&HybridClaimQuery {
            fulltext: Some(channel(HybridText::Chinese {
                text: "罚款".into(),
                aliases: vec![],
            })),
            vector: Some(channel(vec![1., 1.])),
            sparse: Some(channel(
                model
                    .encode_row("罚款", &[0, 42, 2], &[1; 3], &[0., 1., 0.], &mut budget())
                    .unwrap()
                    .into_embedding(),
            )),
            required_phrases: vec![],
            rank_constant: 60,
            limit: 5,
            snapshot_seq: Some(lease.snapshot_seq()),
            valid_time: 1,
            max_index_work: 100000,
            max_index_io_bytes: 64 * 1024 * 1024,
            deadline_ms: 1000,
        })
        .unwrap();
    assert_eq!(response.snapshot_seq, lease.snapshot_seq());
    assert_eq!(response.channels.len(), 3);
    for ch in response.channels.values() {
        let ids = ch
            .scores
            .iter()
            .map(|hit| hit.id.as_str())
            .collect::<BTreeSet<_>>();
        assert_eq!(ids, expected.iter().copied().collect());
    }
}

#[test]
fn frozen_open_replays_only_versions_at_its_pin_across_real_writes() {
    let (_dir, db, model) = fixture();
    let first = db
        .ingest("tenant-a", "first", doc(&model, "first"))
        .unwrap();
    let generations = publish(&db, &model);
    let later = db
        .ingest("tenant-a", "later", doc(&model, "later"))
        .unwrap();
    let mut newest = String::new();
    let pinned = db
        .frozen_hybrid_with("tenant-a", generations, || {
            assert!(
                db.commit_lock.try_lock().is_ok(),
                "hybrid open holds commit lock"
            );
            assert!(db.state.try_write().is_ok());
            let handles = db.frozen_hybrid_claims.try_lock().unwrap();
            for (name, generation) in [
                (TEXT, generations.fulltext),
                (VECTOR, generations.vector),
                (SPARSE, generations.sparse),
            ] {
                assert!(handles.pinned(name, generation));
            }
            drop(handles);
            db.transition_claim(
                "tenant-a",
                &later.claim_ids[0],
                "withdraw",
                &ClaimTransitionRequest {
                    expected_system_from: later.commit_seq,
                    new_status: ClaimStatus::Rejected,
                    superseded_by: None,
                    actor: "review".into(),
                    reason: "withdraw".into(),
                },
            )
            .unwrap();
            newest = db
                .ingest("tenant-a", "newest", doc(&model, "newest"))
                .unwrap()
                .claim_ids[0]
                .clone();
            Ok(())
        })
        .unwrap();
    assert_eq!(pinned.snapshot_seq(), later.commit_seq);
    let current = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    assert_eq!(current.snapshot_seq(), later.commit_seq + 2);
    assert_ids(&pinned, &model, &[&first.claim_ids[0], &later.claim_ids[0]]);
    assert_ids(&current, &model, &[&first.claim_ids[0], &newest]);
}
