use super::*;
use cogniviumdb::{
    HybridRerank, HybridRerankBudget, HybridRerankContext, HybridReranker, ScoredId,
};

#[derive(Default)]
struct Invert(usize);

impl HybridReranker for Invert {
    fn score(
        &mut self,
        _: HybridRerankContext<'_>,
        rows: &[ScoredId],
        scores: &mut [f32],
        _: HybridRerankBudget<'_>,
    ) -> Result<(), CandidateFilterError> {
        self.0 += 1;
        for (item, score) in rows.iter().zip(scores) {
            *score = -item.score;
        }
        Ok(())
    }
}

#[test]
fn fusion_and_rerank_work_reserved_even_when_depth_exceeds_emitted_rows() {
    let (_dir, _db, lease) = fixture();
    let mut opt = lease.optimizer();
    let mut q = query();
    q.limit = 1;
    let calibrated = opt.observe(&q, Default::default()).unwrap();
    let e = calibrated.explanation.as_ref().unwrap();
    let mandatory = e.admission.index_work
        + e.channels
            .values()
            .map(|c| c.cost.index_work)
            .sum::<usize>();
    let mut scorer = Invert::default();
    let policy = HybridPolicy {
        minimum_depth: 1,
        ..Default::default()
    };
    let execute = |q: &HybridClaimQuery, scorer: &mut Invert, depth| {
        opt.search(
            q,
            policy,
            HybridSearchOptions {
                rerank: Some(HybridRerank { depth, scorer }),
                ..Default::default()
            },
        )
    };
    for (depth, available, fusion, scoring) in
        [(7, 6, 3, 3), (3, 9, 6, 3), (2, 9, 7, 2), (5, 11, 6, 5)]
    {
        q.max_index_work = mandatory + available;
        let out = execute(&q, &mut scorer, depth).unwrap();
        reconcile(&q, &out);
        let route = plan(&out);
        assert_eq!((route.fusion_work, route.rerank_work), (fusion, scoring));
        assert_eq!(route.sparse.unwrap().reserved_work, fusion + scoring);
        assert_eq!(
            route.estimate.index_work + e.admission.index_work,
            q.max_index_work
        );
    }
    q.max_index_work = mandatory + 5;
    assert!(execute(&q, &mut scorer, 7).is_err());
    assert_eq!(scorer.0, 4);
}
