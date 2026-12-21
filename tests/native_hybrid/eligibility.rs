use super::*;

fn setup() -> (
    tempfile::TempDir,
    Arc<Database>,
    cogniviumdb::FrozenHybridClaims,
    String,
) {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(config(&dir, &model())).unwrap());
    let first = db
        .ingest("tenant-a", "first", doc("public", "罚款500元", 1.))
        .unwrap();
    db.ingest("tenant-b", "other", doc("private", "罚款500元", 5.))
        .unwrap();
    let generations = publish(&db, &model(), 2);
    let lease = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    (dir, db, lease, first.claim_ids[0].clone())
}

#[test]
fn sparse_frozen_replay_reuses_verified_file_ranges_but_keeps_the_same_logical_charge() {
    let (_dir, db, lease, id) = setup();
    let mut q = query();
    q.fulltext = None;
    q.vector = None;
    let calls = || {
        db.metrics()
            .unwrap()
            .index_artifact_range_read
            .backend_calls
    };
    let before = calls();
    let reference = lease.search(&q).unwrap();
    let cold = calls();
    assert_eq!(reference.fused[0].id.as_str(), id);
    assert!(cold > before);
    for _ in 0..10 {
        let next = lease.search(&q).unwrap();
        assert_eq!(next.fused, reference.fused);
        assert_eq!(
            next.remaining_index_io_bytes,
            reference.remaining_index_io_bytes
        );
        assert_eq!(next.remaining_index_work, reference.remaining_index_work);
    }
    let hot = calls();
    eprintln!(
        "frozen sparse cold={} hot_total={} charge={}",
        cold - before,
        hot - cold,
        q.max_index_io_bytes - reference.remaining_index_io_bytes
    );
    assert_eq!(cold, hot);
    q.max_index_io_bytes -= reference.remaining_index_io_bytes + 1;
    assert!(lease.search(&q).is_err());
}

#[test]
fn same_snapshot_reuses_positive_and_negative_phrase_checks_only_within_one_request() {
    let (_dir, db, lease, id) = setup();
    let payload = db
        .claim_points_at(
            "tenant-a",
            &ClaimPointReadRequest {
                ids: vec![id.clone()],
                snapshot_seq: Some(lease.snapshot_seq()),
                deadline_ms: 1000,
            },
        )
        .unwrap()
        .authority_payload_bytes as u64;
    let mut q = query();
    let left = lease.search(&q).unwrap().remaining_index_io_bytes;
    let baseline = db.metrics().unwrap().query_result_memory.used;
    for (phrase, expected) in [
        ("罚款５００元", true),
        ("罚款5000元", false),
        ("罚款500元", true),
    ] {
        q.required_phrases = vec![phrase.into()];
        for frozen in [true, false] {
            let before = db.metrics().unwrap().storage_point_gets_total;
            let page = if frozen {
                lease.search(&q)
            } else {
                db.hybrid_claim_candidates("tenant-a", &q)
            }
            .unwrap();
            let reads = db.metrics().unwrap().storage_point_gets_total - before;
            assert_eq!(page.snapshot_seq, lease.snapshot_seq());
            assert_eq!(page.channels.len(), 3);
            assert!(!page.authoritative_acl_checked);
            assert!(
                page.channels
                    .values()
                    .all(|c| c.scores.len() == usize::from(expected))
            );
            assert_eq!(reads, 1, "same ID looked up again in a later channel");
            if expected {
                assert_eq!(page.fused[0].id.as_str(), id);
                assert_eq!(left - page.remaining_index_io_bytes, payload);
            }
            drop(page);
            assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
        }
    }
    let page = lease.search(&q).unwrap();
    let mut short = q.clone();
    short.max_index_work -= page.remaining_index_work + 1;
    assert!(lease.search(&short).is_err());
    short = q.clone();
    short.max_index_io_bytes -= page.remaining_index_io_bytes + 1;
    assert!(lease.search(&short).is_err());
    drop(page);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
    assert_eq!(lease.search(&q).unwrap().fused[0].id.as_str(), id);
}

struct Changing {
    calls: usize,
    fail: bool,
}
impl CandidateEligibility for Changing {
    fn allows(
        &mut self,
        tenant: &CandidateTenant,
        _: &CandidateId,
        budget: &mut CandidateBudget,
    ) -> Result<bool, CandidateFilterError> {
        assert_eq!(tenant.as_str(), "tenant-a");
        self.calls += 1;
        budget.consume_candidates(1)?;
        budget.consume_io(11)?;
        if self.calls == 3 && self.fail {
            return Err(CandidateFilterError::new(
                "CHECK_CHANGED",
                "last channel failed",
            ));
        }
        Ok(self.calls != 2)
    }
}

#[test]
fn repeated_authority_never_skips_business_rejection_or_late_failure() {
    let (_dir, db, lease, id) = setup();
    let mut q = query();
    q.required_phrases = vec!["罚款".into()];
    let mut changing = Changing {
        calls: 0,
        fail: false,
    };
    let page = lease.search_filtered(&q, &mut changing).unwrap();
    assert_eq!(changing.calls, 3);
    assert!(page.channels["vector"].scores.is_empty());
    for key in ["fulltext", "sparse"] {
        assert_eq!(page.channels[key].scores[0].id.as_str(), id);
    }
    drop(page);
    let before = db.metrics().unwrap().query_result_memory.used;
    let mut changing = Changing {
        calls: 0,
        fail: true,
    };
    let failure = lease.search_filtered(&q, &mut changing).unwrap_err();
    assert!(
        matches!(failure,cogniviumdb::Error::CodedConflict{ref code,..} if code=="CHECK_CHANGED"),
        "{failure:?}"
    );
    assert_eq!(changing.calls, 3);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, before);
    assert_eq!(lease.search(&q).unwrap().fused.len(), 1);
}

struct AllowAll;
impl CandidateEligibility for AllowAll {
    fn allows(
        &mut self,
        _: &CandidateTenant,
        _: &CandidateId,
        budget: &mut CandidateBudget,
    ) -> Result<bool, CandidateFilterError> {
        budget.check_deadline()?;
        Ok(true)
    }
}

#[test]
fn batched_phrases_match_scalar_before_top_k_across_channels_and_partial_batches() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(config(&dir, &model())).unwrap());
    for start in [0, 64] {
        let request = ObservationBatchRequest {
            binding: BTreeMap::from([("target".into(), json!("phrase-test"))]),
            disposition: ObservationBatchDisposition::Committed,
            actor: "test".into(),
            reason: "filter".into(),
            items: (start..67.min(start + 64))
                .map(|i| {
                    let key = format!("point-{i}");
                    let text = if i % 9 == 0 {
                        "罚款500元"
                    } else {
                        "罚款5000元"
                    };
                    ObservationBatchItem {
                        idempotency_key: key.clone(),
                        input: doc(&key, text, 1. + i as f32),
                    }
                })
                .collect(),
        };
        db.ingest_observations_batch(
            "tenant-a",
            &format!("group-{start}"),
            request,
            deadline(),
            |_| Ok(vec![]),
        )
        .unwrap();
    }
    let generations = publish(&db, &model(), 2);
    let lease = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    let baseline = db.metrics().unwrap().query_result_memory.used;
    for mode in ["fulltext", "sparse", "vector", "all"] {
        for phrase in ["罚款", "罚款５００元", "无关"] {
            let mut q = query();
            if mode != "all" {
                if mode != "fulltext" {
                    q.fulltext = None;
                }
                if mode != "sparse" {
                    q.sparse = None;
                }
                if mode != "vector" {
                    q.vector = None;
                }
            }
            q.required_phrases = vec![phrase.into()];
            let batched = lease.search(&q).unwrap();
            let scalar = lease.search_filtered(&q, &mut AllowAll).unwrap();
            assert_eq!(batched.fused, scalar.fused);
            for (name, channel) in &batched.channels {
                assert_eq!(channel.scores, scalar.channels[name].scores);
                assert_eq!(channel.scores.len(), if phrase == "无关" { 0 } else { 5 });
            }
            assert_eq!(batched.remaining_index_work, scalar.remaining_index_work);
            assert_eq!(
                batched.remaining_index_io_bytes,
                scalar.remaining_index_io_bytes
            );
            let (a, b) = (batched.authority_stats, scalar.authority_stats);
            eprintln!(
                "phrase mode={mode} phrase={phrase} batches={} scalar={} bytes={} hits={} batch_us={} scalar_us={}",
                a.point_batches,
                b.point_batches,
                a.payload_bytes,
                a.cache_hits,
                batched.elapsed_micros,
                scalar.elapsed_micros
            );
            assert_eq!(a.point_rows, b.point_rows);
            assert_eq!(a.payload_bytes, b.payload_bytes);
            assert_eq!(a.cache_hits, b.cache_hits);
            assert_eq!(b.point_rows, b.point_batches);
            assert_eq!(a.point_batches, a.point_rows.div_ceil(32));
            assert_eq!(a.batch_splits, 0);
            if mode == "all" {
                assert_eq!(a.point_rows, 67);
                assert!(a.cache_hits >= 67);
            }
            if mode == "vector" && phrase == "罚款" {
                assert_eq!(
                    a.point_rows, 40,
                    "must not prefetch beyond ANN candidate count"
                );
            }
            if mode == "fulltext" && phrase == "罚款" {
                let mut exact = q.clone();
                exact.max_index_io_bytes -= batched.remaining_index_io_bytes;
                let tight = lease.search(&exact).unwrap();
                assert_eq!(tight.remaining_index_io_bytes, 0);
                assert_eq!(tight.fused, batched.fused);
                assert!(tight.authority_stats.batch_splits > 0);
                exact.max_index_io_bytes -= 1;
                assert!(lease.search(&exact).is_err());
            }
        }
    }
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
}

#[test]
fn tight_query_pool_retains_scalar_eligibility_without_batch_scratch() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = config(&dir, &model());
    settings.resources.query_result_memory_hard_bytes = 512 * 1024;
    let db = Arc::new(Database::open(settings).unwrap());
    for key in ["one", "two"] {
        db.ingest("tenant-a", key, doc(key, "罚款500元", 1.))
            .unwrap();
    }
    let lease = db
        .frozen_hybrid_claims("tenant-a", publish(&db, &model(), 2))
        .unwrap();
    let base = db.metrics().unwrap().query_result_memory.used;
    let mut q = query();
    q.fulltext = None;
    q.sparse = None;
    q.required_phrases = vec!["罚款".into()];
    let page = lease.search(&q).unwrap();
    assert_eq!(page.fused.len(), 2);
    assert_eq!(page.authority_stats.point_batches, 2);
    drop(page);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, base);
}
