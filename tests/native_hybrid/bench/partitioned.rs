//! Sequential independent databases. Only raw sparse scores admit this merge.
//! Report sums of shard costs separately from single-request latency.
use super::*;

#[derive(Default)]
struct Top(Vec<(String, f32)>);

impl Top {
    fn offer(&mut self, id: &str, score: f32) {
        assert!(score.is_finite() && score > 0.);
        let pos = self.0.partition_point(|(key, value)| {
            *value > score || (*value == score && key.as_str() < id)
        });
        if pos < K {
            self.0.insert(pos, (id.to_owned(), score));
            self.0.truncate(K);
        }
    }
}

fn exact(query: &BgeM3SparseRow, doc: &BgeM3SparseRow) -> f32 {
    let entries = &doc.as_embedding().entries;
    query
        .as_embedding()
        .entries
        .iter()
        .filter_map(|target| {
            let index = entries
                .binary_search_by_key(&target.term_id, |e| e.term_id)
                .ok()?;
            Some(f64::from(entries[index].weight) * f64::from(target.weight))
        })
        .sum::<f64>() as f32
}

#[derive(Default)]
struct Cost {
    us: u64,
    channel_us: u64,
    work: usize,
    bytes: u64,
    io: Io,
}

impl Cost {
    fn record(
        &mut self,
        db: &Database,
        q: &HybridClaimQuery,
        part: usize,
        generation: u64,
        snapshot: &mut Option<u64>,
    ) -> Top {
        let before = Io::now();
        let start = Instant::now();
        let page = db.hybrid_claim_candidates("tenant-a", q).unwrap();
        self.us += micros(start);
        self.io.add(Io::now().since(before));
        assert_eq!(
            *snapshot.get_or_insert(page.snapshot_seq),
            page.snapshot_seq
        );
        let channel = &page.channels["sparse"];
        assert!(!channel.approximate && channel.generation == generation);
        self.channel_us += channel.elapsed_micros;
        self.work += q.max_index_work - page.remaining_index_work;
        self.bytes += q.max_index_io_bytes - page.remaining_index_io_bytes;
        // Keep the provider's original order so the oracle catches misranking.
        Top(channel
            .scores
            .iter()
            .take(K)
            .map(|s| (name(part, s.id.as_str()), s.score))
            .collect())
    }
}

fn name(part: usize, id: &str) -> String {
    format!("{part:06}/{id}")
}

struct ProbeRun {
    expected: Top,
    actual: Top,
    labels: Vec<String>,
    times: Vec<Cost>,
    local: Top,
}

impl ProbeRun {
    fn sample(&self, probe: &corpus::Probe, round: usize) -> Sample {
        assert_eq!(self.expected.0, self.actual.0, "global {}", probe.category);
        assert_eq!(self.labels.len(), probe.relevant.len());
        let ids = self
            .actual
            .0
            .iter()
            .map(|(id, _)| id.as_str())
            .collect::<Vec<_>>();
        let cost = &self.times[round];
        Sample {
            category: probe.category,
            quality: measure::quality(&ids, &self.labels, K),
            ordered_ids: blake3::hash(&serde_json::to_vec(&ids).unwrap())
                .to_hex()
                .to_string(),
            us: cost.us,
            work: cost.work,
            logical_bytes: cost.bytes,
            io: cost.io,
            channel_us: BTreeMap::from([("sparse".into(), cost.channel_us)]),
        }
    }
}

pub(super) fn run(rows: usize, width: usize, real: bool, holdout: bool, repeats: usize) {
    assert!((1..=100).contains(&repeats) && (1..=10_000).contains(&width));
    let probes = corpus::probes(holdout);
    corpus::validate(&probes, rows);
    let start = Instant::now();
    let mut encoder = Encoder::new(real);
    let q = query();
    let parts = rows.div_ceil(width);
    println!(
        "ZH_PLAN {}",
        json!({"version":1,"layout":"sparse-partitions","rows":rows,
        "partition_rows":width,"partitions":parts,"real_bge_m3":real,"holdout":holdout,
        "repeats":repeats,"dimensions":encoder.dimensions(),"model_open_us":micros(start),
        "pipeline":encoder.model.identity().pipeline_digest.value,"k":K,"depth":DEPTH,
        "index_work":q.max_index_work,"index_io_bytes":q.max_index_io_bytes,"deadline_ms":q.deadline_ms,
        "labels":blake3::hash(&serde_json::to_vec(&probes).unwrap()).to_hex().as_str(),
        "measurement":"sum_of_independent_requests"})
    );
    let tick = Instant::now();
    let queries = encoder.encode(&probes.iter().map(|p| p.text).collect::<Vec<_>>());
    let query_encode_us = micros(tick);
    assert_eq!(queries.len(), probes.len());
    let requests = probes
        .iter()
        .zip(&queries)
        .map(|(p, r)| request(p, r, "sparse"))
        .collect::<Vec<_>>();
    let mut runs = probes
        .iter()
        .map(|_| ProbeRun {
            expected: Top::default(),
            actual: Top::default(),
            labels: vec![],
            times: (0..repeats + 2).map(|_| Cost::default()).collect(),
            local: Top::default(),
        })
        .collect::<Vec<_>>();
    let mut hash = blake3::Hasher::new();
    let mut snapshots = vec![];
    let mut generations = vec![];
    let (mut load_us, mut encode_us, mut ingest_us, mut build_us, mut reopen_us) = (0, 0, 0, 0, 0);
    let (mut index_bytes, mut database_bytes) = (0, 0);
    let (mut load_io, mut build_io, mut reopen_io) = (Io::default(), Io::default(), Io::default());
    for (part, offset) in (0..rows).step_by(width).enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Database::open(config(&dir, &encoder.model)).unwrap();
        let end = rows.min(offset + width);
        let before = Io::now();
        let tick = Instant::now();
        let (encode, ingest) =
            load_range(&db, &mut encoder, offset..end, &mut hash, |i, id, row| {
                let key = name(part, id);
                for ((p, query), state) in probes.iter().zip(&queries).zip(&mut runs) {
                    if p.relevant.contains(&i) {
                        state.labels.push(key.clone());
                    }
                    let score = exact(&query.sparse, row);
                    if score > 0. {
                        state.local.offer(&key, score);
                        state.expected.offer(&key, score);
                    }
                }
            });
        load_us += micros(tick);
        load_io.add(Io::now().since(before));
        encode_us += encode;
        ingest_us += ingest;
        let before = Io::now();
        let tick = Instant::now();
        let generation = build(
            &db,
            PrecomputedSparseConfig::bge_m3(&encoder.model)
                .build_request()
                .unwrap(),
            "initial",
            None,
        );
        build_us += micros(tick);
        build_io.add(Io::now().since(before));
        generations.push(generation);
        database_bytes += measure::directory_bytes(dir.path());
        index_bytes += measure::directory_bytes(&dir.path().join("index-artifacts"));
        let mut snapshot = None;
        let mut reopened = None;
        for round in 0..repeats + 2 {
            let last = round == repeats + 1;
            if last {
                drop(db);
                let before = Io::now();
                let tick = Instant::now();
                db = Database::open(config(&dir, &encoder.model)).unwrap();
                reopen_us += micros(tick);
                reopen_io.add(Io::now().since(before));
            }
            for j in 0..runs.len() {
                let i = (j + round) % runs.len();
                let state = &mut runs[i];
                let found = state.times[round].record(
                    &db,
                    &requests[i],
                    part,
                    generation,
                    if last { &mut reopened } else { &mut snapshot },
                );
                assert_eq!(
                    found.0, state.local.0,
                    "partition {part} {}",
                    probes[i].category
                );
                if round == 0 {
                    for (key, score) in found.0 {
                        state.actual.offer(&key, score);
                    }
                }
            }
        }
        assert_eq!(snapshot, reopened);
        snapshots.push(snapshot.unwrap());
        for state in &mut runs {
            state.local = Top::default();
        }
        drop(db);
        dir.close().unwrap();
        println!(
            "ZH_PARTITION {}",
            json!({"id":part,"start":offset,"end":end,"generation":generation,
            "snapshot":snapshot,"reopen":reopened,"calls":(repeats+2)*probes.len()})
        );
    }
    let peak = measure::peak_rss_kib();
    println!(
        "ZH_LOAD {}",
        json!({"rows":rows,"source":hash.finalize().to_hex().as_str(),
        "elapsed_us":load_us,"encode_us":encode_us,"ingest_us":ingest_us,"io":load_io,
        "peak_rss_kib":peak,"includes_reference_scoring":true})
    );
    println!(
        "ZH_INDEX {}",
        json!({"generations":generations,"snapshot":snapshots,
        "query_encode_us":query_encode_us,"build_activate_us":build_us,
        "rows_per_second":rows as f64*1e6/build_us.max(1) as f64,"build_io":build_io,
        "database_bytes":database_bytes,"index_bytes":index_bytes})
    );
    println!(
        "ZH_REOPEN {}",
        json!({"us":reopen_us,"io":reopen_io,"snapshot":snapshots})
    );
    for (phase, range) in [
        ("first", 0..1),
        ("repeat", 1..repeats + 1),
        ("reopen", repeats + 1..repeats + 2),
    ] {
        let mut samples = vec![];
        for round in range {
            samples.extend(probes.iter().zip(&runs).map(|(p, r)| r.sample(p, round)));
        }
        println!(
            "ZH_RESULT {}",
            json!({"mode":"sparse","phase":phase,"summary":measure::summarize(&samples),
            "peak_rss_kib":peak,"samples":samples})
        );
    }
}

#[test]
fn partition_order_breaks_score_ties_before_local_id() {
    let mut top = Top::default();
    for i in (0..21).rev() {
        top.offer(&name(i, "a"), 1.);
    }
    top.offer(&name(100, "b"), 2.);
    assert_eq!(top.0.len(), K);
    assert_eq!(top.0[0].0, name(100, "b"));
    assert_eq!(top.0[K - 1].0, name(8, "a"));
}

#[test]
fn sparse_partitions_match_exhaustive_before_and_after_reopen() {
    run(128, 64, false, false, 1);
}
