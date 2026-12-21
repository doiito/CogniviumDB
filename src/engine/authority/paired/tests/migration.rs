use super::*;
use BgeM3ProjectionFormat::{BinaryF32, JsonV1};

fn work() -> ResourceBudget {
    ResourceBudget::new(100_000, 1 << 29, Deadline::unbounded())
}

fn all(job: &mut BgeM3ProjectionMigration<'_>) -> usize {
    let mut changed = 0;
    let mut budget = work();
    let mut bytes = [0usize; 4];
    let mut peak = 0;
    let mut segments = 0;
    while let Some(step) = job.next_segment(&mut budget).unwrap() {
        segments += 1;
        changed += step.changed_rows;
        bytes[0] += step.input_bytes;
        bytes[1] += step.original_payload_bytes;
        bytes[2] += step.replacement_payload_bytes;
        bytes[3] += step.output_bytes;
        peak = peak.max(step.maximum_buffered_bytes);
        if step.changed_rows == 0 {
            assert_eq!(step.output_bytes, 0);
        }
        if step.finished {
            assert!(job.next_segment(&mut budget).unwrap().is_none());
            break;
        }
    }
    eprintln!(
        "MIGRATION segments={segments} changed={changed} input={} source={} target={} written={} buffered={peak} charged_io={} work={}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        (1 << 29) - budget.remaining_io_bytes(),
        100_000 - budget.remaining_candidates()
    );
    changed
}

fn configured(dir: &tempfile::TempDir, model: &BgeM3) -> DatabaseConfig {
    let mut cfg = DatabaseConfig::new(dir.path());
    cfg.precomputed_sparse = Some(PrecomputedSparseConfig::bge_m3(model));
    cfg.storage.base_segment_target_rows = 2;
    cfg
}

fn binary() -> DatabaseRuntime {
    DatabaseRuntime::default().with_binary_bge_m3_projections()
}

#[test]
fn interrupt_resume_and_rollback_preserve_wal_keys_and_history() {
    let dir = tempfile::tempdir().unwrap();
    let model = model();
    let cfg = || configured(&dir, &model);
    let request = paired_input(&model);
    let initial = Database::open(cfg()).unwrap();
    let a = initial.ingest("tenant", "first", request.clone()).unwrap();
    let b = initial.ingest("tenant", "second", request.clone()).unwrap();
    let mut unpaired = request.clone();
    unpaired.attributes.remove(BGE_M3_PAIR_ATTRIBUTE);
    let c = initial.ingest("other", "third", unpaired.clone()).unwrap();
    let head = c.commit_seq;
    let keys = [
        object_key::<Claim>("tenant", &a.claim_ids[0]),
        object_key::<Observation>("tenant", &a.external_observation_id),
        object_key::<Claim>("tenant", &b.claim_ids[0]),
        object_key::<Observation>("tenant", &b.external_observation_id),
        object_key::<Claim>("other", &c.claim_ids[0]),
        object_key::<Observation>("other", &c.external_observation_id),
    ];
    let get = |db: &Database| {
        let pin = db.storage.snapshot(CommitSeq(head)).unwrap();
        keys.iter()
            .map(|key| pin.get(key).unwrap().unwrap())
            .collect::<Vec<_>>()
    };
    assert!(
        initial
            .begin_bge_m3_projection_migration(head, BinaryF32)
            .is_err()
    );
    initial.checkpoint().unwrap();
    let old = get(&initial);
    drop(initial);
    let check = |db: &Database| {
        assert_eq!(db.verify().unwrap().commit_seq, head);
        assert_eq!(
            db.current_claims("tenant", 1, Some(1), 10).unwrap().len(),
            1
        );
        assert_eq!(db.current_claims("tenant", 1, None, 10).unwrap().len(), 2);
        assert_eq!(
            db.test_current_observation(&a.external_observation_id)
                .unwrap()
                .input
                .embedding,
            request.embedding
        );
        assert_eq!(
            db.test_current_observation(&c.external_observation_id)
                .unwrap()
                .input
                .attributes,
            unpaired.attributes
        );
    };
    let db = Database::open_with_runtime(cfg(), binary()).unwrap();
    let pinned = db.storage.snapshot(CommitSeq(head)).unwrap();
    let mut job = db
        .begin_bge_m3_projection_migration(head, BinaryF32)
        .unwrap();
    let mut budget = work();
    let converted = loop {
        let step = job.next_segment(&mut budget).unwrap().unwrap();
        if step.changed_rows > 0 {
            eprintln!("PARTIAL {step:?}");
            break step.changed_rows;
        }
    };
    assert!((1..4).contains(&converted));
    assert_eq!(
        get(&db).iter().filter(|p| p.starts_with(MAGIC)).count(),
        converted
    );
    for (key, expected) in keys.iter().zip(&old) {
        assert_eq!(pinned.get(key).unwrap().unwrap(), *expected);
    }
    check(&db);
    drop(pinned);
    drop(db);
    let db = Database::open_with_runtime(cfg(), binary()).unwrap();
    let mut resume = db
        .begin_bge_m3_projection_migration(head, BinaryF32)
        .unwrap();
    assert_eq!(all(&mut resume), 4 - converted);
    let encoded = get(&db);
    assert!(encoded[..4].iter().all(|x| x.starts_with(MAGIC)));
    assert_eq!(encoded[4..], old[4..]);
    check(&db);
    let mut again = db
        .begin_bge_m3_projection_migration(head, BinaryF32)
        .unwrap();
    assert_eq!(all(&mut again), 0);
    drop(db);
    let db = Database::open(cfg()).unwrap();
    let pinned = db.storage.snapshot(CommitSeq(head)).unwrap();
    let mut rollback = db.begin_bge_m3_projection_migration(head, JsonV1).unwrap();
    assert_eq!(all(&mut rollback), 4);
    assert_eq!(get(&db), old);
    assert_eq!(pinned.get(&keys[0]).unwrap().unwrap(), encoded[0]);
    drop(pinned);
    check(&db);
    drop(db);
    let db = Database::open(cfg()).unwrap();
    check(&db);
    assert_eq!(get(&db), old);
    assert!(
        db.ingest("tenant", "first", request.clone())
            .unwrap()
            .idempotent_replay
    );
}

#[test]
fn rejects_stale_busy_underfunded_and_interleaved_writes() {
    let dir = tempfile::tempdir().unwrap();
    let m = model();
    let db = Database::open_with_runtime(configured(&dir, &m), binary()).unwrap();
    db.ingest("tenant", "a", paired_input(&m)).unwrap();
    assert!(db.begin_bge_m3_projection_migration(0, BinaryF32).is_err());
    let mut job = db.begin_bge_m3_projection_migration(1, BinaryF32).unwrap();
    assert!(matches!(
        job.next_segment(&mut work()),
        Err(Error::Conflict(_))
    ));
    db.checkpoint().unwrap();
    let mut expired = ResourceBudget::new(500, 1 << 26, Deadline::after(std::time::Duration::ZERO));
    assert!(matches!(
        job.next_segment(&mut expired),
        Err(Error::DeadlineExceeded)
    ));
    let held = db.lock_commit().unwrap();
    assert!(matches!(
        job.next_segment(&mut work()),
        Err(Error::Backpressure { .. })
    ));
    drop(held);
    for (n, io) in [(0, 1 << 24), (10000, 0)] {
        assert!(matches!(
            job.next_segment(&mut ResourceBudget::new(n, io, Deadline::unbounded())),
            Err(Error::InvalidInput(_))
        ));
    }
    assert!(!job.next_segment(&mut work()).unwrap().unwrap().finished);
    db.ingest("tenant", "b", paired_input(&m)).unwrap();
    assert!(matches!(
        job.next_segment(&mut work()),
        Err(Error::Conflict(_))
    ));
    assert_eq!(db.verify().unwrap().commit_seq, 2);
}
