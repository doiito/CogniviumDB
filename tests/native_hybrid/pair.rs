use super::*;
use cogniviumdb::{BGE_M3_DIMENSIONS, BGE_M3_PAIR_ATTRIBUTE, BgeM3Row};

const TEXT: &str = "罚款一百元";
fn dense(first: f32) -> Vec<f32> {
    let mut values = vec![0.; BGE_M3_DIMENSIONS];
    values[0] = first;
    values
}
fn bound(text: &str, first: f32) -> BgeM3Row {
    let dense = dense(first);
    let sparse = row(text, 42, 1.).bind_dense(&dense).unwrap();
    BgeM3Row { dense, sparse }
}
fn attached() -> ObservationInput {
    let mut value = input("x", TEXT, vec![]);
    value.attach_bge_m3_pair(&model(), bound(TEXT, 1.)).unwrap();
    value
}

#[test]
fn legacy_single_head_cannot_prove_common_dense_origin() {
    let mut legacy = input("x", TEXT, dense(-1.));
    legacy.attach_bge_m3(&model(), &row(TEXT, 42, 1.)).unwrap();
    assert_eq!(legacy.embedding, dense(-1.));
    assert_eq!(legacy.attributes.len(), 1);
}

#[test]
fn paired_rejects_same_length_swap_before_mutating_input() {
    let a = bound(TEXT, 1.);
    let other = "罚款两百元";
    let b = bound(other, -1.);
    assert_eq!(TEXT.len(), other.len());
    assert!(a.sparse.clone().bind_dense(&b.dense).is_err());
    let mut value = input("x", TEXT, vec![]);
    value.attributes.insert("other".into(), json!(123));
    let original = value.attributes.clone();
    for bad in [
        BgeM3Row {
            dense: b.dense,
            sparse: a.sparse,
        },
        bound(other, -1.),
        BgeM3Row {
            dense: a.dense,
            sparse: row(TEXT, 42, 1.),
        },
    ] {
        assert!(value.attach_bge_m3_pair(&model(), bad).is_err());
        assert!(value.embedding.is_empty());
        assert_eq!(value.attributes, original);
    }
    for vector in [vec![1.], dense(0.), dense(f32::INFINITY), dense(f32::NAN)] {
        assert!(row(TEXT, 42, 1.).bind_dense(&vector).is_err());
    }
    value.embedding = dense(-1.);
    assert!(value.attach_bge_m3_pair(&model(), bound(TEXT, 1.)).is_err());
    assert_eq!(value.embedding, dense(-1.));
    value.embedding.clear();
    value.attach_bge_m3_pair(&model(), bound(TEXT, 1.)).unwrap();
    assert_eq!(value.embedding, dense(1.));
    assert_eq!(
        value.attributes[BGE_M3_ATTRIBUTE],
        doc("x", TEXT, 1.).attributes[BGE_M3_ATTRIBUTE]
    );
    assert!(
        value
            .attach_bge_m3_pair(&model(), bound(TEXT, -1.))
            .is_err()
    );
    assert_eq!(value.embedding, dense(1.));
    assert!(value.attach_bge_m3(&model(), &row(TEXT, 42, 2.)).is_err());
}

#[test]
fn submitted_pair_rechecks_both_heads_before_atomic_write_and_replay() {
    check_submission(false);
    check_submission(true);
}

fn check_submission(packed: bool) {
    let dir = tempfile::tempdir().unwrap();
    let runtime = cogniviumdb::DatabaseRuntime::default();
    let runtime = if packed {
        runtime.with_binary_bge_m3_projections()
    } else {
        runtime
    };
    let db = Arc::new(Database::open_with_runtime(config(&dir, &model()), runtime).unwrap());
    let good = if packed {
        let mut vector = vec![0.012345678; BGE_M3_DIMENSIONS];
        vector[0] = 1.;
        vector[7] = 0.;
        let sparse = row(TEXT, 42, 1.).bind_dense(&vector).unwrap();
        let mut value = input("x", TEXT, vec![]);
        value
            .attach_bge_m3_pair(
                &model(),
                BgeM3Row {
                    dense: vector,
                    sparse,
                },
            )
            .unwrap();
        value
    } else {
        attached()
    };
    let submit = |input| {
        db.ingest_observations_batch(
            "tenant-a",
            "pair",
            ObservationBatchRequest {
                binding: BTreeMap::from([("source".into(), json!("pair"))]),
                disposition: ObservationBatchDisposition::Committed,
                actor: "pair".into(),
                reason: "paired ingest".into(),
                items: vec![ObservationBatchItem {
                    idempotency_key: "x".into(),
                    input,
                }],
            },
            deadline(),
            |_| Ok(vec![]),
        )
    };
    for i in 0..6 {
        let mut bad = good.clone();
        match i {
            0 => bad.embedding[0] = -1.,
            1 => {
                bad.attributes.remove(BGE_M3_ATTRIBUTE);
            }
            2 => {
                bad.attributes
                    .insert(BGE_M3_PAIR_ATTRIBUTE.into(), json!(true));
            }
            3 => {
                bad.attributes.insert(
                    BGE_M3_ATTRIBUTE.into(),
                    doc("x", TEXT, 2.).attributes[BGE_M3_ATTRIBUTE].clone(),
                );
            }
            4 => bad.text = "罚款两百元".into(),
            _ => bad.embedding[7] = -0.,
        }
        assert!(db.ingest("tenant-a", "bad", bad.clone()).is_err());
        assert!(submit(bad).is_err());
    }
    let receipt = submit(good.clone()).unwrap();
    assert_eq!(receipt.commit_seq, 1);
    assert!(submit(good).unwrap().idempotent_replay);
    let expected = &receipt.items[0].claim_ids[0];
    let generations = publish(&db, &model(), BGE_M3_DIMENSIONS);
    let mut q = query();
    q.vector.as_mut().unwrap().input = dense(1.);
    let check = |db: &Arc<Database>| {
        let lease = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
        let page = lease.search(&q).unwrap();
        for key in ["vector", "sparse"] {
            assert_eq!(page.channels[key].scores[0].id.as_str(), expected);
        }
        assert_eq!(page.fused[0].id.as_str(), expected);
    };
    check(&db);
    if packed {
        db.checkpoint().unwrap();
        db.verify().unwrap();
        check(&db);
    }
    drop(db);
    let reopened = Arc::new(Database::open(config(&dir, &model())).unwrap());
    check(&reopened);
}
