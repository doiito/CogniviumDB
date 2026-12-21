use super::*;
use cogniviumdb::{
    HybridAttributePredicate, HybridClaimFilter, HybridClaimResponse, HybridPredicateOperator as Op,
};
use std::collections::BTreeSet;

fn predicate(key: &str, operator: Op, value: serde_json::Value) -> HybridAttributePredicate {
    HybridAttributePredicate {
        key: key.into(),
        operator,
        value,
    }
}

#[test]
fn prepared_sparse_terms_are_scoped_to_frozen_generations_and_combine_with_filters() {
    use cogniviumdb::SparseRankMode::{BlockMaxWand, Exhaustive, MaxScore};
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(config(&dir, &model())).unwrap());
    let mut ids = Vec::new();
    for (name, weight) in [("low", 1.), ("middle", 5.), ("high", 50.)] {
        let mut value = doc(name, "罚款500元", weight);
        value.attributes.insert("tier".into(), json!(name));
        let item = db.ingest("tenant-a", name, value).unwrap();
        ids.push(CandidateId::parse(&item.claim_ids[0]).unwrap());
    }
    let generations = publish(&db, &model(), 2);
    let delta = db
        .ingest("tenant-a", "delta", doc("delta", "罚款5000元", 100.))
        .unwrap();
    ids.push(CandidateId::parse(&delta.claim_ids[0]).unwrap());
    let lease = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    let other = db.frozen_hybrid_claims("tenant-b", generations).unwrap();
    let mut q = query();
    let plan = lease.prepare_sparse(&q).unwrap();
    let stats = plan.preparation_stats();
    eprintln!("prepared native {stats:?}");
    assert!(stats.retained_bytes > 0 && stats.index_io_bytes > 0 && stats.index_work >= 4);
    let mut short = q.clone();
    short.max_index_io_bytes = stats.index_io_bytes - 1;
    assert!(lease.prepare_sparse(&short).is_err());
    short = q.clone();
    short.max_index_work = stats.index_work - 1;
    assert!(lease.prepare_sparse(&short).is_err());
    let low = ids[0].clone();
    ids.sort();
    let attr = filter("tier", Op::Equal, json!("low"));
    let bitmap = lease
        .prepare_filter(&ids, q.valid_time, &attr, &mut resources())
        .unwrap();
    let foreign = other
        .prepare_filter(&[], q.valid_time, &attr, &mut resources())
        .unwrap();
    assert!(
        plan.search_with_bitmap(&q, MaxScore, &foreign, None)
            .is_err()
    );
    q.limit = 1;
    q.sparse.as_mut().unwrap().limit = 1;
    q.sparse.as_mut().unwrap().input.entries[0].weight = 0.5;
    for mode in [
        Exhaustive,
        MaxScore,
        BlockMaxWand,
        cogniviumdb::SparseRankMode::Auto,
    ] {
        let original = lease.search(&q).unwrap();
        let fast = plan.search(&q, mode, None).unwrap();
        same(&original, &fast);
        assert_eq!(
            fast.channels["sparse"].scores[0].id.as_str(),
            delta.claim_ids[0]
        );
        assert_eq!(fast.sparse_rank_stats.unwrap().candidates, 4);
        assert_eq!(fast.remaining_index_work, original.remaining_index_work);
        assert_eq!(
            fast.remaining_index_io_bytes - original.remaining_index_io_bytes,
            stats.index_io_bytes
        );
        let filtered = lease.search_where(&q, &attr, None).unwrap();
        let masked = plan.search_with_bitmap(&q, mode, &bitmap, None).unwrap();
        same(&masked, &filtered);
        same(&masked, &plan.search_where(&q, mode, &attr, None).unwrap());
        assert_eq!(masked.fused[0].id, low);
        assert_eq!(masked.sparse_rank_stats.unwrap().accepted, 1);
        let mut only = Only(low.as_str().to_owned());
        let with_business = plan.search(&q, mode, Some(&mut only)).unwrap();
        same(&masked, &with_business);
        let mut short = q.clone();
        short.max_index_work -= fast.remaining_index_work + 1;
        assert!(plan.search(&short, mode, None).is_err());
    }
    let mut changed = q.clone();
    changed.sparse.as_mut().unwrap().input.entries[0].term_id = 43;
    assert!(plan.search(&changed, MaxScore, None).is_err());
    changed = q.clone();
    changed.sparse = None;
    assert!(plan.search(&changed, MaxScore, None).is_err());
    changed = q.clone();
    changed.snapshot_seq = Some(lease.snapshot_seq() + 1);
    assert!(plan.search(&changed, MaxScore, None).is_err());
    let old = lease.search(&q).unwrap();
    db.ingest("tenant-a", "after", doc("after", "罚款5000元", 130.))
        .unwrap();
    same(&old, &plan.search(&q, BlockMaxWand, None).unwrap());
}
fn filter(key: &str, operator: Op, value: serde_json::Value) -> HybridClaimFilter {
    HybridClaimFilter::new(&[predicate(key, operator, value)]).unwrap()
}
fn resources() -> CandidateBudget {
    CandidateBudget::new(100_000, 64 * 1024 * 1024, deadline())
}

struct Selected(BTreeSet<CandidateId>);
impl CandidateEligibility for Selected {
    fn allows(
        &mut self,
        tenant: &CandidateTenant,
        id: &CandidateId,
        budget: &mut CandidateBudget,
    ) -> Result<bool, CandidateFilterError> {
        assert_eq!(tenant.as_str(), "tenant-a");
        budget.consume_candidates(1)?;
        Ok(self.0.contains(id))
    }
}

fn same(a: &HybridClaimResponse, b: &HybridClaimResponse) {
    assert!(!a.authoritative_acl_checked && !b.authoritative_acl_checked);
    assert_eq!(a.snapshot_seq, b.snapshot_seq);
    assert_eq!(a.fused, b.fused);
    assert_eq!(a.channels.len(), 3);
    for (key, ch) in &a.channels {
        assert_eq!(ch.scores, b.channels[key].scores);
    }
}

#[test]
fn guarded_attributes_reject_invalid_or_unbounded_inputs_before_lookup() {
    for p in [
        predicate("", Op::Equal, json!(1)),
        predicate(BGE_M3_ATTRIBUTE, Op::Equal, json!("hidden")),
        predicate(&"a".repeat(257), Op::Equal, json!(1)),
        predicate("等级", Op::GreaterThan, json!(false)),
        predicate("等级", Op::StartsWith, json!(2)),
        predicate("等级", Op::Equal, json!({})),
        predicate("等级", Op::In, json!(1)),
        predicate("等级", Op::In, json!([["nested"]])),
        predicate("等级", Op::In, json!(vec![1; 257])),
        predicate("等级", Op::Equal, json!("a".repeat(65536))),
    ] {
        assert!(HybridClaimFilter::new(&[p]).is_err());
    }
    let p = predicate("等级", Op::In, json!(vec![2; 129]));
    assert!(HybridClaimFilter::new(&[p.clone(), p]).is_err());
    let p = predicate("分类", Op::Equal, json!("机密"));
    let debug = format!("{p:?}");
    assert!(!debug.contains("机密") && !debug.contains("分类"));
    assert!(HybridClaimFilter::new(&vec![p; 17]).is_err());
    assert!(!format!("{:?}", filter("分类", Op::Equal, json!("机密"))).contains("机密"));
}

#[test]
fn attributes_and_prepared_bitmap_match_business_oracle_before_every_top_k() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(config(&dir, &model())).unwrap());
    let mut by_rank = Vec::new();
    for start in [0, 64] {
        let request = ObservationBatchRequest {
            binding: BTreeMap::from([("target".into(), json!("filter"))]),
            disposition: ObservationBatchDisposition::Committed,
            actor: "test".into(),
            reason: "filter".into(),
            items: (start..67.min(start + 64))
                .map(|i| {
                    let key = format!("case-{i}");
                    let mut input = doc(
                        &key,
                        if i % 2 == 0 {
                            "罚款500元"
                        } else {
                            "罚款5000元"
                        },
                        1. + i as f32,
                    );
                    input.attributes.extend([
                        ("等级".into(), json!(i)),
                        (
                            "类别".into(),
                            json!(if i % 3 == 0 {
                                "上海合同"
                            } else {
                                "南京合同"
                            }),
                        ),
                        ("空".into(), json!(null)),
                    ]);
                    ObservationBatchItem {
                        idempotency_key: key,
                        input,
                    }
                })
                .collect(),
        };
        let receipt = db
            .ingest_observations_batch(
                "tenant-a",
                &format!("items-{start}"),
                request,
                deadline(),
                |_| Ok(vec![]),
            )
            .unwrap();
        by_rank.extend(
            receipt
                .items
                .into_iter()
                .map(|item| CandidateId::parse(item.claim_ids[0].clone()).unwrap()),
        );
    }
    let mut ids = by_rank.clone();
    ids.sort();
    let lease = db
        .frozen_hybrid_claims("tenant-a", publish(&db, &model(), 2))
        .unwrap();
    let mut q = query();
    let base = db.metrics().unwrap().query_result_memory.used;
    for count in [0, 1, 7, 34, 67] {
        let attrs = filter("等级", Op::LessThan, json!(count));
        let mut oracle = Selected(by_rank[..count].iter().cloned().collect());
        let expected = lease.search_filtered(&q, &mut oracle).unwrap();
        let tick = std::time::Instant::now();
        let prepared = lease
            .prepare_filter(&ids, q.valid_time, &attrs, &mut resources())
            .unwrap();
        let prepare_us = tick.elapsed().as_micros();
        assert_eq!(prepared.accepted_count(), count);
        assert_eq!(prepared.preparation_stats().point_batches, 3);
        let live = db
            .hybrid_claim_candidates_where("tenant-a", &q, &attrs, None)
            .unwrap();
        same(&live, &expected);
        let mut samples = [Vec::new(), Vec::new()];
        for i in 0..10 {
            let (direct, masked) = if i % 2 == 0 {
                (
                    lease.search_where(&q, &attrs, None).unwrap(),
                    prepared.search(&q, None).unwrap(),
                )
            } else {
                let masked = prepared.search(&q, None).unwrap();
                (lease.search_where(&q, &attrs, None).unwrap(), masked)
            };
            same(&direct, &expected);
            same(&masked, &expected);
            assert_eq!(direct.authority_stats.point_rows, 67);
            assert_eq!(masked.authority_stats.point_rows, 0);
            assert!(masked.authority_stats.bitmap_checks >= 134);
            assert_eq!(
                masked.remaining_index_io_bytes - direct.remaining_index_io_bytes,
                direct.authority_stats.payload_bytes
            );
            samples[0].push(direct.elapsed_micros);
            samples[1].push(masked.elapsed_micros);
        }
        for sample in &mut samples {
            sample.sort_unstable();
        }
        eprintln!(
            "filter n={count}/67 bytes={} prepare_us={prepare_us} direct_us={:?} masked_us={:?}",
            live.authority_stats.payload_bytes, samples[0], samples[1]
        );
    }
    assert_eq!(db.metrics().unwrap().query_result_memory.used, base);
    let attrs = HybridClaimFilter::new(&[
        predicate("等级", Op::GreaterThanOrEqual, json!(1)),
        predicate("等级", Op::LessThanOrEqual, json!(15)),
        predicate("等级", Op::In, json!([0, 3, 3, 6, 9, 12, 15, 18, null])),
        predicate("类别", Op::StartsWith, json!("上海")),
        predicate("空", Op::Equal, json!(null)),
    ])
    .unwrap();
    let prepared = lease
        .prepare_filter(&ids, q.valid_time, &attrs, &mut resources())
        .unwrap();
    assert_eq!(prepared.accepted_count(), 5);
    q.required_phrases = vec!["罚款500元".into()];
    let direct = lease.search_where(&q, &attrs, None).unwrap();
    let masked = prepared.search(&q, None).unwrap();
    same(&direct, &masked);
    let mut oracle = Selected(
        [6, 12]
            .into_iter()
            .map(|i: usize| by_rank[i].clone())
            .collect(),
    );
    same(&masked, &lease.search_filtered(&q, &mut oracle).unwrap());
    assert_eq!(masked.authority_stats.point_rows, 5);
    let mut only = Only(by_rank[6].as_str().to_owned());
    let a = prepared.search(&q, Some(&mut only)).unwrap();
    let b = lease.search_where(&q, &attrs, Some(&mut only)).unwrap();
    same(&a, &b);
    assert_eq!(a.fused.len(), 1);
    assert_eq!(a.fused[0].id, by_rank[6]);
    assert_eq!(a.authority_stats.point_rows, 1);
}

#[test]
fn bitmap_is_closed_budgeted_and_bound_to_the_original_lease_and_time() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(config(&dir, &model())).unwrap());
    let mut ids = Vec::new();
    for key in ["one", "two"] {
        let mut item = doc(key, "罚款500元", 1.);
        item.valid_from = 2;
        item.valid_to = Some(4);
        let r = db.ingest("tenant-a", key, item).unwrap();
        ids.push(CandidateId::parse(&r.claim_ids[0]).unwrap());
    }
    ids.sort();
    let r = db
        .ingest("tenant-b", "foreign", doc("foreign", "罚款500元", 1.))
        .unwrap();
    let foreign = CandidateId::parse(&r.claim_ids[0]).unwrap();
    let lease = db
        .frozen_hybrid_claims("tenant-a", publish(&db, &model(), 2))
        .unwrap();
    let mut q = query();
    let temporal = HybridClaimFilter::new(&[]).unwrap();
    assert_eq!(lease.search(&q).unwrap().fused.len(), 2);
    let base = db.metrics().unwrap().query_result_memory.used;
    for (time, expected) in [(1, 0), (2, 2), (3, 2), (4, 0)] {
        q.valid_time = time;
        let a = lease.search_where(&q, &temporal, None).unwrap();
        let b = lease
            .prepare_filter(&ids, time, &temporal, &mut resources())
            .unwrap();
        assert_eq!(b.accepted_count(), expected);
        assert_eq!(a.fused.len(), expected);
        same(&a, &b.search(&q, None).unwrap());
    }
    q.valid_time = 2;
    let missing = filter("missing", Op::Equal, json!(null));
    assert!(
        lease
            .search_where(&q, &missing, None)
            .unwrap()
            .fused
            .is_empty()
    );
    for invalid in [
        vec![ids[0].clone(); 2],
        vec![ids[1].clone(), ids[0].clone()],
        vec![foreign],
    ] {
        assert!(
            lease
                .prepare_filter(&invalid, 2, &temporal, &mut resources())
                .is_err()
        );
    }
    let mut budget = resources();
    let prepared = lease
        .prepare_filter(&ids, 2, &temporal, &mut budget)
        .unwrap();
    let bytes = prepared.preparation_stats().payload_bytes;
    assert_eq!(64 * 1024 * 1024 - budget.remaining_io_bytes(), bytes);
    let work = 100_000 - budget.remaining_candidates();
    drop(prepared);
    for mut short in [
        CandidateBudget::new(work - 1, bytes, deadline()),
        CandidateBudget::new(work, bytes - 1, deadline()),
        CandidateBudget::new(work, bytes, Deadline::after(Duration::ZERO)),
    ] {
        assert!(
            lease
                .prepare_filter(&ids, 2, &temporal, &mut short)
                .is_err()
        );
    }
    assert_eq!(db.metrics().unwrap().query_result_memory.used, base);
    let mut exact = CandidateBudget::new(work, bytes, deadline());
    let p = lease
        .prepare_filter(&ids, 2, &temporal, &mut exact)
        .unwrap();
    assert_eq!(exact.remaining_candidates(), 0);
    assert_eq!(exact.remaining_io_bytes(), 0);
    let page = p.search(&q, None).unwrap();
    q.max_index_work -= page.remaining_index_work + 1;
    assert!(p.search(&q, None).is_err());
    q.max_index_work = 100_000;
    let subset = lease
        .prepare_filter(&ids[..1], 2, &temporal, &mut resources())
        .unwrap();
    let empty = lease
        .prepare_filter(&[], 2, &temporal, &mut resources())
        .unwrap();
    assert!(empty.search(&q, None).unwrap().fused.is_empty());
    assert_eq!(subset.search(&q, None).unwrap().fused[0].id, ids[0]);
    assert_eq!(subset.search(&q, None).unwrap().fused.len(), 1);
    q.valid_time = 3;
    assert!(p.search(&q, None).is_err());
    q.valid_time = 2;
    db.ingest("tenant-a", "later", doc("later", "罚款500元", 3.))
        .unwrap();
    same(&page, &p.search(&q, None).unwrap());
    q.snapshot_seq = Some(lease.snapshot_seq() + 1);
    assert!(p.search(&q, None).is_err());
}
