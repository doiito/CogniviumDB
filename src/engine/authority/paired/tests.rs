use super::*;
use crate::BgeM3Row;
mod migration;

pub(super) fn model() -> BgeM3 {
    BgeM3::from_sha256(&"a".repeat(64), &"b".repeat(64), &"c".repeat(64), 8192).unwrap()
}

fn paired_input(model: &BgeM3) -> ObservationInput {
    let mut value = crate::engine::tests::input();
    value.embedding.clear();
    value.text = "罚款一百元，案号甲Ａ１２３".to_owned();
    let mut dense = (1..=BGE_M3_DIMENSIONS)
        .map(|i| i as f32 / 1201.)
        .collect::<Vec<_>>();
    dense[1] = -0.;
    let sparse = model
        .encode_row(
            &value.text,
            &[0, 33, 2511, 2],
            &[1; 4],
            &[0., 0.4, 0.3, 0.],
            &mut ResourceBudget::new(4, 0, Deadline::unbounded()),
        )
        .unwrap()
        .bind_dense(&dense)
        .unwrap();
    value
        .attach_bge_m3_pair(model, BgeM3Row { dense, sparse })
        .unwrap();
    value
}

pub(super) fn observation(model: &BgeM3) -> Observation {
    Observation {
        id: "id".into(),
        tenant_id: "tenant".into(),
        idempotency_key: "key".into(),
        status: ObservationStatus::Committed,
        input: paired_input(model),
        violations: Vec::new(),
        created_at: 1,
        commit_seq: 1,
        artifact_ref: None,
        quarantine: None,
    }
}

fn resign(mut data: Vec<u8>) -> Vec<u8> {
    let digest = blake3::hash(&data[..data.len() - TRAILER]);
    let end = data.len() - TRAILER;
    data[end..].copy_from_slice(digest.as_bytes());
    data
}

#[test]
fn explicit_pair_restores_canonical_bytes_and_rejects_damaged_frames() {
    let model = model();
    let mut value = observation(&model);
    let raw = object_mutation(&value).unwrap().payload;
    let encoded = encode::<Observation>(&raw, &model, Deadline::unbounded())
        .unwrap()
        .unwrap();
    assert_eq!(
        serialized(&decode::<Observation>(&encoded).unwrap()).unwrap(),
        raw
    );
    assert!(encoded.len() < raw.len());
    let parts = split(&encoded).unwrap();
    eprintln!(
        "OBSERVATION_BYTES v1={} stored={} identity={} metadata={} block={}",
        raw.len(),
        encoded.len(),
        parts.identity.len(),
        parts.metadata.len(),
        parts.vectors.len()
    );
    let metadata: StoredObject<Observation> = serde_json::from_slice(parts.metadata).unwrap();
    assert!(metadata.object.input.embedding.is_empty());
    assert!(
        !metadata
            .object
            .input
            .attributes
            .contains_key(BGE_M3_ATTRIBUTE)
    );
    assert!(
        metadata
            .object
            .input
            .attributes
            .contains_key(BGE_M3_PAIR_ATTRIBUTE)
    );
    assert!(decode::<Claim>(&encoded).is_err());
    assert!(decode::<Observation>(&[encoded.as_slice(), b" "].concat()).is_err());
    for end in [0, 7, 8, 24, 55, 56, encoded.len() / 2, encoded.len() - 1] {
        assert!(decode::<Observation>(&encoded[..end]).is_err());
    }
    for index in [
        0,
        7,
        8,
        12,
        16,
        20,
        24,
        HEADER,
        HEADER + parts.identity.len(),
        encoded.len() - TRAILER - 1,
    ] {
        let mut damaged = encoded.clone();
        damaged[index] ^= 1;
        assert!(decode::<Observation>(&damaged).is_err());
        assert!(decode::<Observation>(&resign(damaged)).is_err());
    }
    let mut other = value.clone();
    other.input.embedding[0] = -0.5;
    assert!(
        encode::<Observation>(
            &object_mutation(&other).unwrap().payload,
            &model,
            Deadline::unbounded()
        )
        .is_err()
    );
    value.input.attributes.remove(BGE_M3_PAIR_ATTRIBUTE);
    let old = object_mutation(&value).unwrap().payload;
    assert!(
        encode::<Observation>(&old, &model, Deadline::unbounded())
            .unwrap()
            .is_none()
    );
    assert_eq!(
        serialized(&decode::<Observation>(&old).unwrap()).unwrap(),
        old
    );
}

#[test]
fn failed_conversion_keeps_input_and_releases_memory() {
    let model = model();
    let mut cfg = DatabaseConfig::new("unused");
    cfg.precomputed_sparse = Some(PrecomputedSparseConfig::bge_m3(&model));
    let mutation = object_mutation(&observation(&model)).unwrap();
    let mut batch = MutationBatch {
        mutations: vec![mutation.clone()],
    };
    let needed = read::retrieval_decoder_bytes(mutation.payload.len()).unwrap();
    let short = SharedMemoryBudget::new(needed - 1);
    assert!(pack_batch(&mut batch, &cfg, &short, None).is_err());
    assert_eq!(short.usage().used, 0);
    assert_eq!(batch.mutations[0].payload, mutation.payload);
    let owner = SharedMemoryBudget::new(needed);
    assert!(
        pack_batch(
            &mut batch,
            &cfg,
            &owner,
            Some(Deadline::after(std::time::Duration::ZERO))
        )
        .is_err()
    );
    assert_eq!(owner.usage().used, 0);
    assert_eq!(batch.mutations[0].payload, mutation.payload);
    pack_batch(&mut batch, &cfg, &owner, None).unwrap();
    assert!(batch.mutations[0].payload.starts_with(MAGIC));
    assert_eq!(owner.usage().used, 0);

    let mut ordinary = observation(&model);
    ordinary.input.attributes.clear();
    let ordinary = object_mutation(&ordinary).unwrap();
    let mut batch = MutationBatch {
        mutations: vec![ordinary.clone()],
    };
    pack_batch(&mut batch, &cfg, &SharedMemoryBudget::new(1), None).unwrap();
    assert_eq!(batch.mutations[0].payload, ordinary.payload);
}

#[test]
fn mixed_versions_preserve_pins_closures_checkpoint_and_wal() {
    let dir = tempfile::tempdir().unwrap();
    let model = model();
    let config = || {
        let mut cfg = DatabaseConfig::new(dir.path());
        cfg.precomputed_sparse = Some(PrecomputedSparseConfig::bge_m3(&model));
        cfg
    };
    let runtime = || DatabaseRuntime::default().with_binary_bge_m3_projections();
    assert!(Database::open_with_runtime(DatabaseConfig::new(dir.path()), runtime()).is_err());
    let request = paired_input(&model);
    let initial = Database::open(config()).unwrap();
    let a = initial.ingest("tenant", "first", request.clone()).unwrap();
    let key = object_key::<Claim>("tenant", &a.claim_ids[0]);
    let old = initial
        .storage
        .snapshot(CommitSeq(1))
        .unwrap()
        .get_row(&key)
        .unwrap()
        .unwrap();
    assert!(!old.payload.starts_with(MAGIC));
    drop(initial);
    let db = Database::open_with_runtime(config(), runtime()).unwrap();
    let old_view = db.storage.snapshot(CommitSeq(1)).unwrap();
    db.transition_claim(
        "tenant",
        &a.claim_ids[0],
        "end",
        &ClaimTransitionRequest {
            expected_system_from: 1,
            new_status: ClaimStatus::Expired,
            superseded_by: None,
            actor: "writer".into(),
            reason: "history".into(),
        },
    )
    .unwrap();
    let b = db.ingest("tenant", "second", request.clone()).unwrap();
    assert_eq!(b.commit_seq, 3);
    let check = |db: &Database| {
        let view = db.storage.snapshot(CommitSeq(3)).unwrap();
        for resource in [
            &key,
            &object_key::<Claim>("tenant", &b.claim_ids[0]),
            &object_key::<Observation>("tenant", &b.external_observation_id),
        ] {
            let raw = view.get_row(resource).unwrap().unwrap();
            assert!(raw.payload.starts_with(MAGIC));
            let parts = split(&raw.payload).unwrap();
            eprintln!(
                "STORED {} v1={} encoded={}",
                raw.type_url,
                parts.logical_len,
                raw.payload.len()
            );
        }
        let visible = db.current_claims("tenant", 1, Some(1), 10).unwrap();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].system_to, Some(2));
        assert!(
            db.current_claims("tenant", 1, Some(2), 10)
                .unwrap()
                .is_empty()
        );
        let current = db.current_claims("tenant", 1, None, 10).unwrap();
        assert_eq!(current.len(), 1);
        assert_eq!(current[0].embedding, request.embedding);
        assert_eq!(current[0].attributes, request.attributes);
        assert!(db.current_claims("other", 1, None, 10).unwrap().is_empty());
        let obs = db
            .test_current_observation(&b.external_observation_id)
            .unwrap();
        assert_eq!(
            serialized(&obs.input).unwrap(),
            serialized(&request).unwrap()
        );
    };
    check(&db);
    db.checkpoint().unwrap();
    check(&db);
    assert_eq!(
        old_view.get_row(&key).unwrap().unwrap().payload,
        old.payload
    );
    drop(old_view);
    let output = tempfile::tempdir().unwrap();
    let mut backup = config();
    backup.data_dir = output.path().join("copy");
    db.backup(&backup.data_dir).unwrap();
    let restored = Database::open(backup).unwrap();
    assert_eq!(restored.verify().unwrap().commit_seq, 3);
    assert_eq!(
        restored.current_claims("tenant", 1, None, 10).unwrap()[0].embedding,
        request.embedding
    );
    assert_eq!(
        restored.current_claims("tenant", 1, Some(1), 10).unwrap()[0].system_to,
        Some(2)
    );
    assert_eq!(
        restored
            .test_current_observation(&b.external_observation_id)
            .unwrap()
            .input
            .attributes,
        request.attributes
    );
    drop(db);
    let reopened = Database::open(config()).unwrap();
    check(&reopened);
    let replay = reopened
        .ingest("tenant", "second", request.clone())
        .unwrap();
    assert_eq!(replay.commit_seq, b.commit_seq);
    assert!(replay.idempotent_replay);
}
