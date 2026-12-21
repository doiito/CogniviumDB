//! Compare one pinned reader at rest and during committed writes. All input is
//! synthetic. Process I/O is reported per phase, never attributed to one thread.
use super::*;
use cogniviumdb::{HybridClaimResponse, ScoredId};
use serde_json::Value;
use std::sync::mpsc::sync_channel;

type Ranking = (Vec<ScoredId>, BTreeMap<String, Vec<ScoredId>>);

fn ranking(page: HybridClaimResponse, snapshot: u64) -> Ranking {
    assert_eq!(page.snapshot_seq, snapshot);
    assert_eq!(page.channels.len(), 3);
    (
        page.fused,
        page.channels
            .into_iter()
            .map(|(k, v)| (k, v.scores))
            .collect(),
    )
}

fn run_query(
    lease: &FrozenHybridClaims,
    q: &HybridClaimQuery,
    expected: &Ranking,
) -> (Instant, Instant) {
    let start = Instant::now();
    let page = lease.search(q).unwrap();
    let end = Instant::now();
    assert_eq!(&ranking(page, lease.snapshot_seq()), expected);
    (start, end)
}

fn distribution(raw: &[u64]) -> Value {
    let mut values = raw.to_vec();
    values.sort_unstable();
    let n = values.len();
    let at = |p: usize| values[(n * p).div_ceil(1000) - 1];
    json!({"n":n,"p50_ns":at(500),"p95_ns":at(950),
        "p99_ns":(n>=100).then(||at(990)),"p999_ns":(n>=1000).then(||at(999)),"max_ns":at(1000)})
}

fn nanos(start: Instant, end: Instant) -> u64 {
    u64::try_from(end.duration_since(start).as_nanos()).unwrap()
}

fn stage(db: &Database) -> Value {
    let storage = db.write_activity().unwrap();
    assert_eq!(storage.worker_errors, 0);
    json!({"storage":storage,"commit":db.commit_activity(),"peak_rss_kib":measure::peak_rss_kib()})
}

fn write_input(encoder: &mut Encoder, row: usize) -> ObservationBatchRequest {
    let text = corpus::document(row);
    let key = format!("write-{row}");
    let embedding = encoder.encode(&[&text]).pop().unwrap();
    let mut value = input(&key, &text, embedding.dense);
    value
        .attach_bge_m3(&encoder.model, &embedding.sparse)
        .unwrap();
    ObservationBatchRequest {
        binding: BTreeMap::from([("source".into(), json!("contention"))]),
        disposition: ObservationBatchDisposition::Committed,
        actor: "benchmark".into(),
        reason: "mixed load".into(),
        items: vec![ObservationBatchItem {
            idempotency_key: key,
            input: value,
        }],
    }
}

pub(super) fn run(rows: usize, n: usize, opens: usize) {
    assert!(opens > 0 && opens <= n);
    let dir = tempfile::tempdir().unwrap();
    let mut encoder = Encoder::new(false);
    let probes = corpus::probes(true);
    let db = Arc::new(Database::open(config(&dir, &encoder.model)).unwrap());
    load(&db, &mut encoder, rows, &probes, None);
    let generations = publish(&db, &encoder.model, encoder.dimensions());
    let encoded = encoder.encode(&probes.iter().map(|p| p.text).collect::<Vec<_>>());
    let queries = probes
        .iter()
        .zip(&encoded)
        .map(|(p, row)| request(p, row, "hybrid"))
        .collect::<Vec<_>>();
    let start = Instant::now();
    let lease = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    let initial_ns = nanos(start, Instant::now());
    let snapshot = lease.snapshot_seq();
    let expected = queries
        .iter()
        .map(|q| ranking(lease.search(q).unwrap(), snapshot))
        .collect::<Vec<_>>();
    let query_at = |i: usize| {
        let j = i % queries.len();
        run_query(&lease, &queries[j], &expected[j])
    };
    let before = stage(&db);
    let io = Io::now();
    let mut reused = Vec::with_capacity(n);
    let mut idle = Vec::with_capacity(n);
    for i in 0..n {
        let start = Instant::now();
        let next = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
        reused.push(nanos(start, Instant::now()));
        assert_eq!(next.snapshot_seq(), snapshot);
        drop(next);
        let (start, end) = query_at(i);
        idle.push(nanos(start, end));
    }
    let idle_io = Io::now().since(io);
    let middle = stage(&db);
    let io = Io::now();
    let origin = Instant::now();
    let mut mixed = Vec::with_capacity(n);
    let mut writes = Vec::with_capacity(n);
    let mut fresh = Vec::with_capacity(opens);
    let mut intervals = Vec::with_capacity(n);
    let mut overlap = 0;
    let mut open_overlap = 0;
    std::thread::scope(|scope| {
        // Both endpoints are dropped on error. A panic cannot strand a peer at
        // a barrier, and the next write is not scheduled until the reader is ready.
        let (ready, reading) = sync_channel(0);
        let (finished, committed) = sync_channel(0);
        let writer = &db;
        let worker = scope.spawn(move || {
            let mut encoder = Encoder::new(false);
            for i in 0..n {
                let req = write_input(&mut encoder, rows + i);
                ready.send(i).unwrap();
                let start = Instant::now();
                let receipt = writer
                    .ingest_observations_batch(
                        "tenant-a",
                        &format!("mix-{i}"),
                        req,
                        deadline(),
                        |_| Ok(vec![]),
                    )
                    .unwrap();
                let end = Instant::now();
                assert!(!receipt.idempotent_replay);
                assert_eq!(receipt.items.len(), 1);
                assert_eq!(receipt.commit_seq, snapshot + i as u64 + 1);
                finished.send((start, end)).unwrap();
            }
        });
        for i in 0..n {
            assert_eq!(reading.recv().unwrap(), i);
            let (rs, re) = query_at(i);
            let initialization = if (i + 1) * opens / n != i * opens / n {
                let start = Instant::now();
                let next = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
                let end = Instant::now();
                let previous = snapshot + i as u64;
                assert!(next.snapshot_seq() == previous || next.snapshot_seq() == previous + 1);
                fresh.push(nanos(start, end));
                Some((start, end, next.snapshot_seq()))
            } else {
                None
            };
            let (ws, we) = committed.recv().unwrap();
            overlap += usize::from(rs < we && ws < re);
            open_overlap +=
                usize::from(initialization.is_some_and(|(start, end, _)| start < we && ws < end));
            mixed.push(nanos(rs, re));
            writes.push(nanos(ws, we));
            intervals.push((
                nanos(origin, rs),
                nanos(origin, re),
                nanos(origin, ws),
                nanos(origin, we),
                initialization
                    .map(|(start, end, seq)| (nanos(origin, start), nanos(origin, end), seq)),
            ));
        }
        worker.join().unwrap();
    });
    let mixed_io = Io::now().since(io);
    let after = stage(&db);
    assert_eq!(fresh.len(), opens);
    if n >= 1000 {
        assert!(overlap > 0);
    }
    for i in 0..queries.len() {
        query_at(i);
    }
    drop(lease);
    let head = snapshot + n as u64;
    let current = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    assert_eq!(current.snapshot_seq(), head);
    let final_orders = queries
        .iter()
        .map(|q| ranking(current.search(q).unwrap(), head))
        .collect::<Vec<_>>();
    drop(current);
    drop(db);
    let start = Instant::now();
    let db = Arc::new(Database::open(config(&dir, &encoder.model)).unwrap());
    let reopened = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    let reopen_ns = nanos(start, Instant::now());
    assert_eq!(reopened.snapshot_seq(), head);
    for (q, expected) in queries.iter().zip(&final_orders) {
        run_query(&reopened, q, expected);
    }
    println!(
        "MIXED_TIMES {}",
        json!({"idle_ns":idle,"reuse_ns":reused,"intervals_ns":intervals})
    );
    println!(
        "MIXED_SUMMARY {}",
        json!({"initial_ns":initial_ns,"reopen_ns":reopen_ns,"snapshot":snapshot,"head":head,
        "idle":distribution(&idle),"mixed":distribution(&mixed),"writes":distribution(&writes),"reuse":distribution(&reused),
        "fresh":distribution(&fresh),"overlap":overlap,"open_overlap":open_overlap,
        "idle_io":idle_io,"mixed_io":mixed_io,"before":before,"middle":middle,"after":after})
    );
}

#[test]
fn contention_fixture_checks_pinned_scores_and_reopened_head() {
    run(64, 10, 2);
}
