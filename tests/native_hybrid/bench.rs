//! Explicit Linux benchmark against the native database. All fixture state is
//! owned by a fresh TempDir. Keep per-query observations until after timing.
use super::*;
use cogniviumdb::{BgeM3Row, BgeM3Tokenizer, FrozenHybridClaims};
use measure::{Io, Sample};
use ort::session::Session;
use std::{env, time::Instant};

#[path = "bench/buffered.rs"]
mod buffered;
#[path = "bench/capacity.rs"]
mod capacity;
#[path = "bench/contention.rs"]
mod contention;
#[path = "bench/corpus.rs"]
mod corpus;
#[path = "bench/measure.rs"]
mod measure;
pub(super) use measure::directory_bytes;
#[path = "bench/partitioned.rs"]
mod partitioned;
#[path = "bench/study.rs"]
mod study;

const K: usize = 10;
const DEPTH: usize = 32;
const BATCH: usize = 64;
const MODES: [&str; 5] = ["bm25", "dense", "sparse", "bm25_dense", "hybrid"];
const SYNTHETIC_DIM: usize = 64;

struct Encoder {
    model: BgeM3,
    runtime: Option<(BgeM3Tokenizer, Session)>,
}

impl Encoder {
    fn new(with_model: bool) -> Self {
        if with_model {
            let (model, tokenizer, session) = real::load_encoder();
            Self {
                model,
                runtime: Some((tokenizer, session)),
            }
        } else {
            Self {
                model: model(),
                runtime: None,
            }
        }
    }

    fn dimensions(&self) -> usize {
        if self.runtime.is_some() {
            cogniviumdb::BGE_M3_DIMENSIONS
        } else {
            SYNTHETIC_DIM
        }
    }

    fn encode(&mut self, texts: &[&str]) -> Vec<BgeM3Row> {
        if let Some((tokenizer, session)) = &mut self.runtime {
            return real::encode(tokenizer, session, texts);
        }
        texts.iter().map(|text| self.synthetic(text)).collect()
    }

    // Fixed hashing exercises the same index and resource limits as precomputed
    // input. It makes no semantic claims and never consumes relevance labels.
    fn synthetic(&self, text: &str) -> BgeM3Row {
        let mut dense = vec![0f32; SYNTHETIC_DIM];
        let mut ids = vec![0];
        let mut weights = vec![0.];
        let mut prior = 0u32;
        for c in text.chars().take(8190) {
            let u = c.to_ascii_lowercase() as u32;
            let key = prior
                .wrapping_mul(65537)
                .wrapping_add(u)
                .wrapping_mul(0x9e3779b9);
            prior = u;
            let bin = (key >> 8) as usize % SYNTHETIC_DIM;
            dense[bin] += if key >> 31 == 0 { 1. } else { -1. };
            ids.push(4 + i64::from((key >> 3) % 65000));
            weights.push(1.);
        }
        ids.push(2);
        weights.push(0.);
        let norm = dense.iter().map(|v| v * v).sum::<f32>().sqrt();
        if norm > 0. {
            for v in &mut dense {
                *v /= norm;
            }
        } else {
            dense[0] = 1.;
        }
        let sparse = self
            .model
            .encode_row(
                text,
                &ids,
                &vec![1; ids.len()],
                &weights,
                &mut CandidateBudget::new(ids.len(), 0, deadline()),
            )
            .unwrap();
        BgeM3Row { dense, sparse }
    }
}

fn micros(start: Instant) -> u64 {
    start.elapsed().as_micros().try_into().unwrap()
}

fn load(
    db: &Database,
    encoder: &mut Encoder,
    rows: usize,
    probes: &[corpus::Probe],
    mut ids: Option<&mut BTreeMap<String, usize>>,
) -> Vec<Vec<String>> {
    let mut wanted = BTreeMap::new();
    for p in probes {
        for &id in &p.relevant {
            wanted.insert(id, None);
        }
    }
    let mut hash = blake3::Hasher::new();
    let initial = Io::now();
    let start = Instant::now();
    let (encoder_us, ingest_us) = load_range(db, encoder, 0..rows, &mut hash, |index, id, _| {
        if let Some(ids) = &mut ids {
            assert!(ids.insert(id.to_owned(), index).is_none());
        }
        if let Some(hit) = wanted.get_mut(&index) {
            *hit = Some(id.to_owned());
        }
    });
    println!(
        "ZH_LOAD {}",
        json!({"rows":rows,"source":hash.finalize().to_hex().as_str(),
        "elapsed_us":micros(start),"encode_us":encoder_us,"ingest_us":ingest_us,
        "io":Io::now().since(initial),"peak_rss_kib":measure::peak_rss_kib()})
    );
    probes
        .iter()
        .map(|p| {
            p.relevant
                .iter()
                .map(|id| wanted[id].clone().unwrap())
                .collect()
        })
        .collect()
}

fn load_range(
    db: &Database,
    encoder: &mut Encoder,
    range: std::ops::Range<usize>,
    hash: &mut blake3::Hasher,
    mut observe: impl FnMut(usize, &str, &BgeM3SparseRow),
) -> (u64, u64) {
    let mut encoder_us = 0;
    let mut ingest_us = 0;
    let mut writes = Vec::new();
    let start = Instant::now();
    let rows = range.end;
    for offset in range.step_by(BATCH) {
        let texts = (offset..rows.min(offset + BATCH))
            .map(corpus::document)
            .collect::<Vec<_>>();
        let refs = texts.iter().map(String::as_str).collect::<Vec<_>>();
        let tick = Instant::now();
        let mut encoded = encoder.encode(&refs);
        encoder_us += micros(tick);
        assert_eq!(texts.len(), encoded.len());
        let tick = Instant::now();
        let mut items = Vec::with_capacity(texts.len());
        for (i, (text, row)) in texts.iter().zip(&mut encoded).enumerate() {
            hash.update(&(text.len() as u64).to_le_bytes());
            hash.update(text.as_bytes());
            let key = format!("zh-{}", offset + i);
            let mut doc = input(&key, text, std::mem::take(&mut row.dense));
            doc.attach_bge_m3(&encoder.model, &row.sparse).unwrap();
            items.push(ObservationBatchItem {
                idempotency_key: key,
                input: doc,
            });
        }
        let request = ObservationBatchRequest {
            binding: BTreeMap::from([("source".to_string(), json!("zh-1067-v1"))]),
            disposition: ObservationBatchDisposition::Committed,
            actor: "benchmark".into(),
            reason: "chinese-retrieval".into(),
            items,
        };
        let before_write = Instant::now();
        let result = db.ingest_observations_batch(
            "tenant-a",
            &format!("batch-{offset}"),
            request,
            deadline(),
            |_| Ok(vec![]),
        );
        let elapsed = micros(before_write);
        ingest_us += micros(tick);
        writes.push(elapsed);
        if result.is_err() || elapsed >= 500_000 {
            study::write_diagnostics(db, offset, elapsed, result.is_err());
        }
        let receipt = result.unwrap();
        assert_eq!(texts.len(), receipt.items.len());
        for (i, item) in receipt.items.iter().enumerate() {
            assert_eq!(item.claim_ids.len(), 1);
            observe(offset + i, &item.claim_ids[0], &encoded[i].sparse);
        }
        let done = offset + texts.len();
        if rows >= 10_000 && (done.is_multiple_of(1024) || done == rows) {
            eprintln!(
                "ingested {done}/{rows} in {} ms",
                start.elapsed().as_millis()
            );
        }
    }
    let activity = db.write_activity().unwrap();
    if activity.worker_errors != 0 {
        eprintln!(
            "WORKER_DIAGNOSTIC {}",
            json!(db.last_merge_failure().unwrap())
        );
    }
    eprintln!(
        "ZH_WRITES {}",
        json!({"end":rows,"batch_us":writes,"activity":activity})
    );
    (encoder_us, ingest_us)
}

fn request(probe: &corpus::Probe, row: &BgeM3Row, mode: &str) -> HybridClaimQuery {
    let mut q = query();
    q.fulltext = matches!(mode, "bm25" | "bm25_dense" | "hybrid").then(|| HybridChannel {
        input: HybridText::Chinese {
            text: probe.text.to_owned(),
            aliases: vec![],
        },
        limit: DEPTH,
        weight: 1.,
    });
    q.vector = matches!(mode, "dense" | "bm25_dense" | "hybrid").then(|| HybridChannel {
        input: row.dense.clone(),
        limit: DEPTH,
        weight: 1.,
    });
    q.sparse = matches!(mode, "sparse" | "hybrid").then(|| HybridChannel {
        input: row.sparse.as_embedding().clone(),
        limit: DEPTH,
        weight: 1.,
    });
    q.limit = K;
    q
}

fn measure_one(
    lease: &FrozenHybridClaims,
    probe: &corpus::Probe,
    expected: &[String],
    q: &HybridClaimQuery,
) -> Sample {
    let before = Io::now();
    let start = Instant::now();
    let page = lease
        .search(q)
        .unwrap_or_else(|e| panic!("query {}: {e:?}", probe.category));
    let us = micros(start);
    let io = Io::now().since(before);
    sample(lease, probe, expected, q, page, us, io)
}

fn sample(
    lease: &FrozenHybridClaims,
    probe: &corpus::Probe,
    expected: &[String],
    q: &HybridClaimQuery,
    page: cogniviumdb::HybridClaimResponse,
    us: u64,
    io: Io,
) -> Sample {
    assert_eq!(page.snapshot_seq, lease.snapshot_seq());
    assert!(!page.authoritative_acl_checked);
    let ids = page.fused.iter().map(|s| s.id.as_str()).collect::<Vec<_>>();
    Sample {
        category: probe.category,
        ordered_ids: blake3::hash(&serde_json::to_vec(&ids).unwrap())
            .to_hex()
            .to_string(),
        quality: measure::quality(&ids, expected, K),
        us,
        work: q.max_index_work - page.remaining_index_work,
        logical_bytes: q.max_index_io_bytes - page.remaining_index_io_bytes,
        io,
        channel_us: page
            .channels
            .into_iter()
            .map(|(key, v)| (key, v.elapsed_micros))
            .collect(),
    }
}

fn evaluate(
    lease: &FrozenHybridClaims,
    probes: &[corpus::Probe],
    encoded: &[BgeM3Row],
    labels: &[Vec<String>],
    repeats: usize,
    phase: &str,
) {
    let requests = MODES.map(|mode| {
        probes
            .iter()
            .zip(encoded)
            .map(|(p, r)| request(p, r, mode))
            .collect::<Vec<_>>()
    });
    let mut samples = MODES.map(|_| Vec::with_capacity(probes.len() * repeats));
    for round in 0..repeats {
        for i in 0..probes.len() {
            let j = (i + round) % probes.len();
            for m in 0..MODES.len() {
                // Rotate across channels to avoid always warming the same path.
                let mode = (m + i + round) % MODES.len();
                samples[mode].push(measure_one(
                    lease,
                    &probes[j],
                    &labels[j],
                    &requests[mode][j],
                ));
            }
        }
    }
    for (mode, set) in MODES.iter().zip(&samples) {
        let summary = measure::summarize(set);
        println!(
            "ZH_RESULT {}",
            json!({"mode":mode,"phase":phase,"summary":summary,"peak_rss_kib":measure::peak_rss_kib(),"samples":set})
        );
    }
}

fn run(rows: usize, real_model: bool, holdout: bool, repeats: usize, study: bool) {
    run_single(
        rows,
        real_model,
        holdout,
        repeats,
        study,
        "builtin.bm25",
        false,
    );
}

fn run_single(
    rows: usize,
    real_model: bool,
    holdout: bool,
    repeats: usize,
    study: bool,
    fulltext: &str,
    compare_ann: bool,
) {
    assert!(!compare_ann || study);
    assert!(matches!(fulltext, "builtin.bm25" | "builtin.bm25.paged"));
    assert!((1..=100).contains(&repeats));
    let probes = corpus::probes(holdout);
    corpus::validate(&probes, rows);
    let prepare = Instant::now();
    let mut encoder = Encoder::new(real_model);
    let dimensions = encoder.dimensions();
    let pipeline = encoder.model.identity().pipeline_digest.value.clone();
    let q = query();
    println!(
        "ZH_PLAN {}",
        json!({"version":1,"layout":"single","rows":rows,"real_bge_m3":real_model,"fulltext":fulltext,
        "holdout":holdout,"repeats":repeats,"dimensions":dimensions,"pipeline":pipeline,
        "model_open_us":micros(prepare),"k":K,"depth":DEPTH,"rrf":q.rank_constant,
        "index_work":q.max_index_work,"index_io_bytes":q.max_index_io_bytes,"deadline_ms":q.deadline_ms,
        "study":study,"compare_ann":compare_ann,"labels":blake3::hash(&serde_json::to_vec(&probes).unwrap()).to_hex().as_str()})
    );
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(config(&dir, &encoder.model)).unwrap());
    let mut ids = study.then(BTreeMap::new);
    let labels = load(&db, &mut encoder, rows, &probes, ids.as_mut());
    let tick = Instant::now();
    let encoded = encoder.encode(&probes.iter().map(|p| p.text).collect::<Vec<_>>());
    let query_encode_us = micros(tick);
    assert_eq!(encoded.len(), probes.len());
    let calibration = if study && holdout {
        Some(
            encoder.encode(
                &corpus::probes(false)
                    .iter()
                    .map(|p| p.text)
                    .collect::<Vec<_>>(),
            ),
        )
    } else {
        None
    };
    let model = encoder.model.clone();
    drop(encoder);
    let before = Io::now();
    let start = Instant::now();
    let mut provider_us = BTreeMap::new();
    let generations = publish_with(&model, dimensions, |mut request| {
        if request.index_id == "claim-fulltext" {
            request.provider = fulltext.to_owned();
        }
        let name = request.provider.clone();
        eprintln!("building {name}");
        let tick = Instant::now();
        let generation = build(&db, request, "initial", None);
        provider_us.insert(name, micros(tick));
        generation
    });
    let build_us = micros(start);
    let build_io = Io::now().since(before);
    let open = Instant::now();
    let lease = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    let open_us = micros(open);
    println!(
        "ZH_INDEX {}",
        json!({"generations":generations,"snapshot":lease.snapshot_seq(),"provider_us":provider_us,
        "query_encode_us":query_encode_us,"build_activate_us":build_us,"lease_open_us":open_us,
        "rows_per_second":rows as f64*1e6/build_us.max(1) as f64,"build_io":build_io,
        "database_bytes":measure::directory_bytes(dir.path()),"index_bytes":measure::directory_bytes(&dir.path().join("index-artifacts"))})
    );
    evaluate(&lease, &probes, &encoded, &labels, 1, "first");
    evaluate(&lease, &probes, &encoded, &labels, repeats, "repeat");
    let snapshot = lease.snapshot_seq();
    drop(lease);
    drop(db);
    let before = Io::now();
    let start = Instant::now();
    let db = Arc::new(Database::open(config(&dir, &model)).unwrap());
    let lease = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    assert_eq!(lease.snapshot_seq(), snapshot);
    println!(
        "ZH_REOPEN {}",
        json!({"us":micros(start),"io":Io::now().since(before),"snapshot":lease.snapshot_seq()})
    );
    evaluate(&lease, &probes, &encoded, &labels, 1, "reopen");
    if let Some(ids) = ids {
        assert_eq!(ids.len(), rows);
        let original = study::Study {
            lease: &lease,
            ids: &ids,
            probes: &probes,
            rows: &encoded,
            labels: &labels,
        };
        let dev = calibration.as_deref().unwrap_or(&encoded);
        let result = original.run(dev, repeats);
        println!("ZH_STUDY {result}");
        if compare_ann {
            let algorithm = "builtin.vector.graph.stratified";
            let start = Instant::now();
            let vector = build(
                &db,
                IndexBuildRequest {
                    index_id: "claim-vector".into(),
                    provider: "builtin.ann".into(),
                    config: json!({"dimension":dimensions,"algorithm_id":algorithm}),
                },
                "stratified",
                Some(generations.vector),
            );
            let rebuild_us = micros(start);
            assert_ne!(vector, generations.vector);
            let migrated = HybridGenerations {
                vector,
                ..generations
            };
            let start = Instant::now();
            let next = db.frozen_hybrid_claims("tenant-a", migrated).unwrap();
            let lease_us = micros(start);
            // Building and activating the new generation each publish a catalog commit.
            let migrated_snapshot = next.snapshot_seq();
            assert_eq!(migrated_snapshot, snapshot + 2);
            let previous = original.replay();
            let first = study::Study {
                lease: &next,
                ..original
            }
            .replay();
            drop(next);
            drop(lease);
            drop(db);
            let start = Instant::now();
            let db = Arc::new(Database::open(config(&dir, &model)).unwrap());
            let reopened = db.frozen_hybrid_claims("tenant-a", migrated).unwrap();
            let reopen_us = micros(start);
            assert_eq!(reopened.snapshot_seq(), migrated_snapshot);
            let compared = study::Study {
                lease: &reopened,
                ids: &ids,
                probes: &probes,
                rows: &encoded,
                labels: &labels,
            }
            .run(dev, repeats);
            assert_eq!(
                result["oracle"]["input_digest"],
                compared["oracle"]["input_digest"]
            );
            for (a, b) in result["oracle"]["truth"]
                .as_array()
                .unwrap()
                .iter()
                .zip(compared["oracle"]["truth"].as_array().unwrap())
            {
                assert_eq!(a["exact"], b["exact"]);
            }
            println!(
                "ZH_ANN_PAIR {}",
                json!({"algorithm":algorithm,"generations":migrated,"rebuild_us":rebuild_us,
                "snapshot":migrated_snapshot,"reopened_snapshot":reopened.snapshot_seq(),
                "lease_us":lease_us,"reopen_us":reopen_us,"previous":previous,"first":first,"study":compared})
            );
        }
    }
}

#[test]
fn paged_rebuild_keeps_scores_across_old_lease_activation_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let mut encoder = Encoder::new(false);
    let probes = corpus::probes(false);
    let db = Arc::new(Database::open(config(&dir, &encoder.model)).unwrap());
    let _labels = load(&db, &mut encoder, 64, &probes, None);
    let generations = publish(&db, &encoder.model, encoder.dimensions());
    let old = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    let next = build(
        &db,
        IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25.paged".into(),
            config: json!({}),
        },
        "paged",
        Some(generations.fulltext),
    );
    let migrated = HybridGenerations {
        fulltext: next,
        ..generations
    };
    let current = db.frozen_hybrid_claims("tenant-a", migrated).unwrap();
    let rows = encoder.encode(&probes.iter().map(|p| p.text).collect::<Vec<_>>());
    let search = |lease: &FrozenHybridClaims, provider: &str| {
        probes
            .iter()
            .zip(&rows)
            .map(|(probe, row)| {
                let page = lease.search(&request(probe, row, "hybrid")).unwrap();
                let fulltext = &page.channels["fulltext"];
                assert_eq!(fulltext.provider_id, provider);
                assert_eq!(page.snapshot_seq, lease.snapshot_seq());
                (fulltext.scores.clone(), page.fused)
            })
            .collect::<Vec<_>>()
    };
    let expected = search(&old, "builtin.bm25");
    assert_eq!(search(&current, "builtin.bm25.paged"), expected);
    drop(current);
    drop(old);
    drop(db);
    let db = Arc::new(Database::open(config(&dir, &encoder.model)).unwrap());
    let reopened = db.frozen_hybrid_claims("tenant-a", migrated).unwrap();
    assert_eq!(search(&reopened, "builtin.bm25.paged"), expected);
}

#[test]
fn paged_index_runs_full_holdout_study() {
    run_single(64, false, true, 1, true, "builtin.bm25.paged", false);
}

#[test]
fn stratified_rebuild_replays_the_same_data_and_dense_oracle() {
    run_single(64, false, true, 1, true, "builtin.bm25", true);
}

#[test]
#[ignore = "explicit 1000 paired reads and writes on persistent Linux volume"]
fn chinese_retrieval_load_contention() {
    contention::run(4096, 1000, 30);
}

#[test]
fn small_index_exercises_every_mode_and_reopen() {
    run(64, false, false, 1, false);
}

#[test]
#[ignore = "run via scripts/bench-chinese-retrieval.py on an isolated Linux volume"]
fn chinese_retrieval_load() {
    let rows = env::var("COGNIVIUM_ZH_ROWS")
        .unwrap()
        .parse::<usize>()
        .unwrap();
    assert!(matches!(
        rows,
        corpus::MINI | 10_000 | 100_000 | 1_000_000 | 10_000_000
    ));
    let real = match env::var("COGNIVIUM_ZH_ENCODER").unwrap().as_str() {
        "bge-m3" => true,
        "synthetic" => false,
        _ => panic!("unknown encoder"),
    };
    let holdout = match env::var("COGNIVIUM_ZH_SPLIT").unwrap().as_str() {
        "holdout" => true,
        "dev" => false,
        _ => panic!("unknown split"),
    };
    let repeats = env::var("COGNIVIUM_ZH_REPEATS").unwrap().parse().unwrap();
    let study = env::var("COGNIVIUM_ZH_STUDY").as_deref() == Ok("1");
    let fulltext = match env::var("COGNIVIUM_ZH_FULLTEXT").as_deref() {
        Ok("memory") | Err(env::VarError::NotPresent) => "builtin.bm25",
        Ok("paged") => "builtin.bm25.paged",
        _ => panic!("unknown fulltext provider"),
    };
    let compare_ann = env::var("COGNIVIUM_ZH_COMPARE_ANN").as_deref() == Ok("1");
    match env::var("COGNIVIUM_ZH_LAYOUT").unwrap().as_str() {
        "single" if rows <= 100_000 => {
            run_single(rows, real, holdout, repeats, study, fulltext, compare_ann)
        }
        "sparse-partitions" if !study && fulltext == "builtin.bm25" && !compare_ann => {
            partitioned::run(rows, 10_000.min(rows / 2), real, holdout, repeats)
        }
        _ => panic!("unsupported layout or corpus size"),
    }
}
