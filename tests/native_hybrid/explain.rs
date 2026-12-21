use super::*;
use cogniviumdb::{
    FrozenHybridClaims, HybridClaimFilter, HybridClaimResponse, HybridCost, HybridRerank,
    HybridRerankBudget, HybridRerankContext, HybridReranker, HybridSearchOptions, ScoredId,
    SparseRankMode,
};

pub(super) fn fixture() -> (tempfile::TempDir, Arc<Database>, FrozenHybridClaims) {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(config(&dir, &model())).unwrap());
    for (name, weight) in [("first", 3.), ("second", 1.), ("last", 9.)] {
        db.ingest("tenant-a", name, doc(name, "罚款五百元", weight))
            .unwrap();
    }
    db.ingest("tenant-b", "other", doc("other", "罚款五百元", 100.))
        .unwrap();
    let lease = db
        .frozen_hybrid_claims("tenant-a", publish(&db, &model(), 2))
        .unwrap();
    (dir, db, lease)
}

pub(super) fn reconcile(query: &HybridClaimQuery, response: &HybridClaimResponse) {
    let e = response.explanation.as_ref().unwrap();
    assert!(!response.authoritative_acl_checked);
    let mut sum = HybridCost::default();
    for item in [e.admission, e.fusion, e.rerank]
        .into_iter()
        .chain(e.channels.values().map(|c| c.cost))
    {
        sum.index_work += item.index_work;
        sum.index_io_bytes += item.index_io_bytes;
        sum.elapsed_micros += item.elapsed_micros;
    }
    assert_eq!(sum, e.total);
    assert_eq!(sum.elapsed_micros, response.elapsed_micros);
    assert_eq!(
        sum.index_work + response.remaining_index_work,
        query.max_index_work
    );
    assert_eq!(
        sum.index_io_bytes + response.remaining_index_io_bytes,
        query.max_index_io_bytes
    );
    assert_eq!(
        e.fusion.index_work,
        response
            .channels
            .values()
            .map(|p| p.scores.len())
            .sum::<usize>()
    );
    assert_eq!(e.ranks.len(), response.fused.len());
    assert_eq!(e.channels.len(), response.channels.len());
    assert!(!format!("{e:?}").contains("罚款"));
    assert!(
        serde_json::to_value(response)
            .unwrap()
            .get("explanation")
            .is_none()
    );
    for (name, ch) in &response.channels {
        let ec = e.channels[name.as_str()];
        assert_eq!(ec.returned, ch.scores.len());
        assert_eq!(ec.at_candidate_limit, ch.at_candidate_limit);
        assert!(ec.limit >= ec.returned);
    }
    for (rank, item) in e.ranks.iter().zip(&response.fused) {
        assert_eq!(item.score, rank.rerank_score.unwrap_or(rank.fusion_score));
        let mut score = 0.0_f64;
        for part in &rank.contributions {
            let at = part.rank as usize - 1;
            assert_eq!(response.channels[&part.channel].scores[at].id, item.id);
            let share = f64::from(e.channels[part.channel.as_str()].weight)
                / f64::from(query.rank_constant + part.rank);
            assert_eq!(part.score, share as f32);
            score += share;
        }
        assert_eq!(score as f32, rank.fusion_score);
    }
}

#[test]
fn direct_and_prepared_explain_match_default_and_account_every_stage() {
    let (_dir, db, lease) = fixture();
    let baseline = db.metrics().unwrap().query_result_memory.used;
    {
        let mut q = query();
        q.required_phrases = vec!["罚款".into()];
        q.sparse.as_mut().unwrap().weight = 2.5;
        q.vector.as_mut().unwrap().limit = 2;
        let plain = lease.search(&q).unwrap();
        assert!(plain.explanation.is_none());
        assert_eq!(plain.fused.len(), 3);
        let out = lease
            .search_explained(&q, HybridSearchOptions::default())
            .unwrap();
        assert_eq!(out.fused, plain.fused);
        assert_eq!(plain.remaining_index_work, out.remaining_index_work);
        assert_eq!(plain.remaining_index_io_bytes, out.remaining_index_io_bytes);
        reconcile(&q, &out);
        let e = out.explanation.as_ref().unwrap();
        assert_eq!(e.rerank, HybridCost::default());
        assert_eq!(e.channels["vector"].limit, 2);
        assert_eq!(e.channels["sparse"].weight, 2.5);
        assert_eq!(
            e.ranks.iter().map(|r| r.contributions.len()).sum::<usize>(),
            8
        );
        let prepared = lease.prepare_sparse(&q).unwrap();
        let fast = prepared
            .search_explained(&q, SparseRankMode::BlockMaxWand, Default::default())
            .unwrap();
        reconcile(&q, &fast);
        assert_eq!(fast.fused, out.fused);
        assert_eq!(fast.explanation.as_ref().unwrap().ranks, e.ranks);
        assert_eq!(
            fast.explanation.as_ref().unwrap().channels["sparse"]
                .cost
                .index_io_bytes,
            0
        );
    }
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
}

#[derive(Default)]
struct Scorer {
    seen: Vec<ScoredId>,
    snapshot: u64,
    mode: &'static str,
}

impl HybridReranker for Scorer {
    fn score(
        &mut self,
        c: HybridRerankContext<'_>,
        candidates: &[ScoredId],
        scores: &mut [f32],
        mut budget: HybridRerankBudget<'_>,
    ) -> Result<(), CandidateFilterError> {
        assert_eq!(c.tenant_id, "tenant-a");
        assert_eq!(c.valid_time, 1);
        assert_eq!(c.snapshot_seq, self.snapshot);
        assert_eq!(candidates.len(), scores.len());
        assert!(!candidates.is_empty());
        self.seen = candidates.to_vec();
        let before = budget.remaining();
        budget.deadline().check()?;
        budget.charge(7, 29)?;
        assert_eq!(budget.remaining(), (before.0 - 7, before.1 - 29));
        for (i, score) in scores.iter_mut().enumerate() {
            *score = i as f32;
        }
        match self.mode {
            "invalid" => scores[0] = f32::INFINITY,
            "error" => {
                return Err(CandidateFilterError::new(
                    "MODEL_UNAVAILABLE",
                    "scorer offline",
                ));
            }
            "ties" => {
                scores.fill(0.);
                scores[0] = -0.;
            }
            _ => {}
        }
        Ok(())
    }
}

struct Incomplete;
impl HybridReranker for Incomplete {
    fn score(
        &mut self,
        _: HybridRerankContext<'_>,
        _: &[ScoredId],
        _: &mut [f32],
        _: HybridRerankBudget<'_>,
    ) -> Result<(), CandidateFilterError> {
        Ok(())
    }
}

fn rerank(scorer: &mut dyn HybridReranker, depth: usize) -> HybridSearchOptions<'_> {
    HybridSearchOptions {
        rerank: Some(HybridRerank { depth, scorer }),
        ..Default::default()
    }
}

#[test]
fn fixed_pool_rerank_obeys_filters_ties_and_remaining_budget() {
    let (_dir, db, lease) = fixture();
    let baseline = db.metrics().unwrap().query_result_memory.used;
    {
        let mut q = query();
        let original = lease.search(&q).unwrap();
        q.limit = 1;
        let mut scorer = Scorer {
            snapshot: lease.snapshot_seq(),
            ..Scorer::default()
        };
        let out = lease.search_explained(&q, rerank(&mut scorer, 3)).unwrap();
        reconcile(&q, &out);
        assert_eq!(scorer.seen, original.fused);
        let e = out.explanation.as_ref().unwrap();
        assert_eq!(
            (e.reranked, e.rerank.index_work, e.rerank.index_io_bytes),
            (3, 10, 29)
        );
        assert_eq!(out.fused.len(), 1);
        assert_eq!(out.fused[0].id, original.fused[2].id);
        assert_eq!(e.ranks[0].fusion_rank, 3);
        assert_eq!(e.ranks[0].fusion_score, original.fused[2].score);
        assert_eq!(e.ranks[0].rerank_score, Some(2.));
        scorer.mode = "ties";
        let tied = lease.search_explained(&q, rerank(&mut scorer, 2)).unwrap();
        assert_eq!(scorer.seen, original.fused[..2]);
        assert_eq!(tied.fused[0].id, original.fused[0].id);
        let mut only = Only(original.fused[1].id.as_str().to_owned());
        let visible = HybridClaimFilter::new(&[]).unwrap();
        let filtered = lease
            .search_explained(
                &q,
                HybridSearchOptions {
                    conditions: Some(&visible),
                    business: Some(&mut only),
                    ..rerank(&mut scorer, 3)
                },
            )
            .unwrap();
        reconcile(&q, &filtered);
        assert_eq!(scorer.seen.len(), 1);
        assert_eq!(scorer.seen[0].id, original.fused[1].id);
        only.0.clear();
        scorer.seen.clear();
        let empty = lease
            .search_explained(
                &q,
                HybridSearchOptions {
                    business: Some(&mut only),
                    ..rerank(&mut scorer, 3)
                },
            )
            .unwrap();
        assert!(empty.fused.is_empty() && scorer.seen.is_empty());
        reconcile(&q, &empty);
        assert_eq!(empty.explanation.unwrap().reranked, 0);
        for (work, io) in [
            (e.total.index_work - 1, q.max_index_io_bytes),
            (q.max_index_work, e.total.index_io_bytes - 1),
        ] {
            let mut short = q.clone();
            short.max_index_work = work;
            short.max_index_io_bytes = io;
            scorer.seen.clear();
            let err = lease
                .search_explained(&short, rerank(&mut scorer, 3))
                .unwrap_err();
            assert!(format!("{err:?}").contains("BUDGET_EXCEEDED"));
            assert_eq!(scorer.seen.len(), 3);
        }
    }
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
}

#[test]
fn invalid_depth_missing_scores_and_model_failures_do_not_return_partial_results() {
    let (_dir, db, lease) = fixture();
    let baseline = db.metrics().unwrap().query_result_memory.used;
    let mut q = query();
    q.limit = 2;
    let mut scorer = Scorer {
        snapshot: lease.snapshot_seq(),
        ..Default::default()
    };
    for depth in [0, 1, 1001, usize::MAX] {
        assert!(
            lease
                .search_explained(&q, rerank(&mut scorer, depth))
                .is_err()
        );
        assert!(scorer.seen.is_empty());
    }
    assert!(
        lease
            .search_explained(&q, rerank(&mut Incomplete, 3))
            .is_err()
    );
    for mode in ["invalid", "error"] {
        scorer.mode = mode;
        let err = lease
            .search_explained(&q, rerank(&mut scorer, 3))
            .unwrap_err();
        assert_eq!(
            format!("{err:?}").contains("MODEL_UNAVAILABLE"),
            mode == "error"
        );
        assert_eq!(scorer.seen.len(), 3);
    }
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
}
