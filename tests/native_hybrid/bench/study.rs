//! Independent post-reopen evaluation. The labels never enter the optimizer.
use super::*;
use cognivium_index_api::{VectorMetric, VectorMetricSpec, vector_score_with_spec};
use cogniviumdb::{HybridOptimizer, HybridPolicy, HybridRole::Optional};
use serde_json::Value;

type Directory = BTreeMap<String, usize>;
const EXTRA: [&str; 4] = ["hybrid16", "sparse_weight3", "lexical_sparse", "planned"];

pub(super) struct Study<'a> {
    pub lease: &'a FrozenHybridClaims,
    pub ids: &'a Directory,
    pub probes: &'a [corpus::Probe],
    pub rows: &'a [BgeM3Row],
    pub labels: &'a [Vec<String>],
}

fn exact_top(rows: &mut Vec<(String, f32)>) {
    rows.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    rows.truncate(DEPTH);
}

impl Study<'_> {
    fn exact(&self) -> Value {
        let start = Instant::now();
        let io = Io::now();
        let metric = VectorMetricSpec::new(VectorMetric::Cosine, 1.).unwrap();
        let mut ranked = vec![Vec::new(); self.probes.len()];
        let mut read = 0_usize;
        let mut payload = 0_usize;
        let mut digest = blake3::Hasher::new();
        let mut encoded = Vec::new();
        let keys = self.ids.keys().collect::<Vec<_>>();
        for batch in keys.chunks(32) {
            let rows = self
                .lease
                .claim_points(
                    &ClaimPointReadRequest {
                        ids: batch.iter().copied().cloned().collect(),
                        snapshot_seq: Some(self.lease.snapshot_seq()),
                        deadline_ms: 1000,
                    },
                    64 * 1024 * 1024,
                )
                .unwrap();
            assert_eq!(rows.resolved_claims, batch.len());
            assert!(rows.tenant_identity_checked);
            assert_eq!(rows.snapshot_seq, self.lease.snapshot_seq());
            payload += rows.authority_payload_bytes;
            for (slot, expected) in rows.claims.iter().zip(batch) {
                let claim = slot.as_ref().unwrap();
                assert_eq!(&claim.id, *expected);
                assert_eq!(claim.tenant_id, self.lease.tenant_id());
                digest.update(&(claim.id.len() as u64).to_le_bytes());
                digest.update(claim.id.as_bytes());
                digest.update(&(claim.embedding.len() as u64).to_le_bytes());
                encoded.clear();
                encoded.extend(claim.embedding.iter().flat_map(|value| value.to_le_bytes()));
                digest.update(&encoded);
                for (scores, q) in ranked.iter_mut().zip(self.rows) {
                    assert_eq!(q.dense.len(), claim.embedding.len());
                    let score = vector_score_with_spec(metric, &q.dense, &claim.embedding).unwrap();
                    assert!(score.is_finite());
                    scores.push((claim.id.clone(), score));
                }
                read += 1;
            }
            for scores in &mut ranked {
                exact_top(scores);
            }
        }
        assert_eq!(read, self.ids.len());
        let elapsed = micros(start);
        let physical = Io::now().since(io);
        let mut truth = Vec::new();
        for (i, p) in self.probes.iter().enumerate() {
            let q = request(p, &self.rows[i], "dense");
            let page = self.lease.search(&q).unwrap();
            let exact = ranked[i].iter().map(|x| x.0.as_str()).collect::<Vec<_>>();
            let approx = page.channels["vector"]
                .scores
                .iter()
                .map(|s| s.id.as_str())
                .collect::<Vec<_>>();
            assert_eq!(exact.len(), DEPTH);
            let overlap = |k: usize| {
                approx
                    .iter()
                    .take(k)
                    .filter(|id| exact[..k].contains(id))
                    .count()
            };
            truth.push(json!({"category":p.category,"relevant":p.relevant,
                "exact":exact.iter().map(|id|self.ids[*id]).collect::<Vec<_>>(),
                "ann":approx.iter().map(|id|self.ids[*id]).collect::<Vec<_>>(),
                "overlap10":overlap(K),"overlap32":overlap(DEPTH),
                "quality":measure::quality(&exact[..K],&self.labels[i],K)}));
        }
        json!({"rows":read,"payload":payload,"elapsed_us":elapsed,"io":physical,"truth":truth,
            "input_digest":digest.finalize().to_hex().as_str()})
    }

    fn calibration(&self, model_rows: &[BgeM3Row]) -> (HybridOptimizer<'_>, HybridPolicy, Value) {
        let mut opt = self.lease.optimizer();
        let dev = corpus::probes(false);
        assert_eq!(dev.len(), model_rows.len());
        let mut peak = [0; 3];
        let mut cost = 0u64;
        for (probe, row) in dev.iter().zip(model_rows) {
            let q = request(probe, row, "hybrid");
            let out = opt.observe(&q, Default::default()).unwrap();
            let e = out.explanation.unwrap();
            cost += e.total.elapsed_micros;
            for (i, name) in ["fulltext", "vector", "sparse"].iter().enumerate() {
                peak[i] = peak[i].max(e.channels[name].cost.elapsed_micros);
            }
        }
        let target = (peak.iter().sum::<u64>() * 3 / 4).max(peak[2]).max(1);
        let policy = HybridPolicy {
            fulltext: Optional(1),
            vector: Optional(1),
            target_micros: Some(target),
            ..Default::default()
        };
        (
            opt,
            policy,
            json!({"split":"dev","peak_us":peak,"elapsed_us":cost,"target_us":target,
            "labels":blake3::hash(&serde_json::to_vec(&dev).unwrap()).to_hex().as_str()}),
        )
    }

    pub fn replay(&self) -> Value {
        let replay = MODES.map(|mode| {
            let samples = self
                .probes
                .iter()
                .zip(self.rows)
                .zip(self.labels)
                .map(|((probe, row), expected)| {
                    let q = request(probe, row, mode);
                    measure_one(self.lease, probe, expected, &q)
                })
                .collect::<Vec<_>>();
            (mode, samples)
        });
        json!(BTreeMap::from(replay))
    }

    pub fn run(&self, dev: &[BgeM3Row], repeats: usize) -> Value {
        let (opt, policy, calibration) = self.calibration(dev);
        let modes = MODES.into_iter().chain(EXTRA).collect::<Vec<_>>();
        let queries = modes
            .iter()
            .map(|mode| {
                self.probes
                    .iter()
                    .zip(self.rows)
                    .map(|(probe, row)| {
                        let mut q = request(
                            probe,
                            row,
                            if EXTRA.contains(mode) { "hybrid" } else { mode },
                        );
                        match *mode {
                            "hybrid16" => {
                                q.fulltext.as_mut().unwrap().limit = 16;
                                q.vector.as_mut().unwrap().limit = 16;
                                q.sparse.as_mut().unwrap().limit = 16;
                            }
                            "sparse_weight3" => q.sparse.as_mut().unwrap().weight = 3.,
                            "lexical_sparse" => q.vector = None,
                            _ => {}
                        }
                        q
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let mut samples = modes.iter().map(|_| Vec::new()).collect::<Vec<_>>();
        let mut orders = BTreeMap::new();
        let mut strategy = None;
        for round in 0..repeats {
            for i in 0..self.probes.len() {
                let j = (i + round) % self.probes.len();
                let probe = &self.probes[j];
                for n in 0..modes.len() {
                    let m = (n + i + round) % modes.len();
                    let mode = modes[m];
                    let q = &queries[m][j];
                    let before = Io::now();
                    let start = Instant::now();
                    let out = if mode == "planned" {
                        opt.search(q, policy, Default::default())
                    } else {
                        self.lease.search(q)
                    }
                    .unwrap();
                    let us = micros(start);
                    let io = Io::now().since(before);
                    if mode == "planned" {
                        let route = out.explanation.as_ref().unwrap().route.unwrap();
                        assert_eq!(*strategy.get_or_insert(route), route);
                        if round == 0 {
                            let mut explicit = q.clone();
                            if route.fulltext.unwrap().depth == 0 {
                                explicit.fulltext = None;
                            }
                            if route.vector.unwrap().depth == 0 {
                                explicit.vector = None;
                            }
                            let fixed = self.lease.search(&explicit).unwrap();
                            assert_eq!(fixed.fused, out.fused);
                            for (key, ch) in &fixed.channels {
                                assert_eq!(out.channels[key].scores, ch.scores);
                            }
                        }
                    }
                    let stable = out
                        .fused
                        .iter()
                        .map(|x| self.ids[x.id.as_str()])
                        .collect::<Vec<_>>();
                    let saved = orders
                        .entry(mode)
                        .or_insert_with(BTreeMap::new)
                        .entry(probe.category)
                        .or_insert_with(|| stable.clone());
                    assert_eq!(saved, &stable);
                    samples[m].push(sample(self.lease, probe, &self.labels[j], q, out, us, io));
                }
            }
        }
        let r = strategy.unwrap();
        let channels = [r.fulltext, r.vector, r.sparse].map(|x| x.unwrap().depth);
        let variants = modes
            .iter()
            .zip(samples)
            .map(|(mode, rows)| {
                (
                    *mode,
                    json!({
                        "samples":rows,"orders":orders[mode],"summary":measure::summarize(&rows)
                    }),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let oracle = self.exact();
        json!({"calibration":calibration,"channels":channels,"oracle":oracle,"variants":variants,
            "peak_rss_kib":measure::peak_rss_kib(),"snapshot":self.lease.snapshot_seq()})
    }
}

#[test]
fn exact_top_orders_ties_and_keeps_late_candidates() {
    let mut rows = (0..64)
        .rev()
        .map(|i| (format!("id-{i:02}"), 1.))
        .collect::<Vec<_>>();
    exact_top(&mut rows);
    assert_eq!(rows.len(), DEPTH);
    assert_eq!(rows[0].0, "id-00");
    rows.push(("late".into(), 2.));
    exact_top(&mut rows);
    assert_eq!(rows[0].0, "late");
    assert_eq!(rows.last().unwrap().0, "id-30");
}

#[test]
fn small_holdout_uses_dev_calibration_and_exact_dense_oracle() {
    run(64, false, true, 1, true);
}

pub(super) fn write_diagnostics(db: &Database, offset: usize, elapsed: u64, failed: bool) {
    let maintenance = db.write_activity().ok();
    let receipt=failed.then(||db.observation_batch_receipt("tenant-a",&format!("batch-{offset}"),deadline())
        .ok().map(|r|json!({"snapshot":r.snapshot_seq,"receipt_items":r.receipt.map(|p|p.items.len())})));
    eprintln!(
        "ZH_BATCH {}",
        json!({"offset":offset,"elapsed_us":elapsed,"failed":failed,"maintenance":maintenance,"receipt":receipt})
    );
}
