use super::explain::{fixture, reconcile};
#[path = "routing/rerank.rs"]
mod rerank;
use super::*;
use cogniviumdb::{
    HybridClaimResponse, HybridPolicy, HybridRole::Optional, HybridRoute, HybridSearchOptions,
};

fn plan(out: &HybridClaimResponse) -> HybridRoute {
    out.explanation.as_ref().unwrap().route.unwrap()
}

#[test]
fn calibration_is_explicit_isolated_and_preserves_full_depth_when_it_fits() {
    let (_dir, db, lease) = fixture();
    let baseline = db.metrics().unwrap().query_result_memory.used;
    {
        let mut opt = lease.optimizer();
        let mut q = query();
        q.sparse.as_mut().unwrap().weight = 1.5;
        let search = |o: &cogniviumdb::HybridOptimizer<'_>| {
            o.search(&q, Default::default(), Default::default())
        };
        let mut bad = q.clone();
        bad.snapshot_seq = Some(lease.snapshot_seq() + 1);
        assert!(opt.observe(&bad, Default::default()).is_err());
        assert!(format!("{:?}", search(&opt).unwrap_err()).contains("HYBRID_PROFILE_MISSING"));
        let original = opt.observe(&q, Default::default()).unwrap();
        assert!(original.explanation.as_ref().unwrap().route.is_none());
        let out = search(&opt).unwrap();
        reconcile(&q, &out);
        assert_eq!(out.fused, original.fused);
        assert_eq!(out.remaining_index_work, original.remaining_index_work);
        assert_eq!(
            out.remaining_index_io_bytes,
            original.remaining_index_io_bytes
        );
        let route = plan(&out);
        let t = route.fulltext.unwrap();
        let v = route.vector.unwrap();
        let s = route.sparse.unwrap();
        assert_eq!((t.samples, t.depth, v.depth, s.depth), (1, 5, 5, 5));
        assert_eq!(route.fusion_work, 15);
        assert_eq!(s.reserved_work, 15);
        assert_eq!(v.reserved_work, s.peak.index_work + 15);
        assert_eq!(
            t.reserved_io_bytes,
            v.peak.index_io_bytes + s.peak.index_io_bytes
        );
        let mut exact = q.clone();
        let admission = out.explanation.as_ref().unwrap().admission;
        exact.max_index_work = route.estimate.index_work + admission.index_work;
        exact.max_index_io_bytes = route.estimate.index_io_bytes + admission.index_io_bytes;
        let tight = opt
            .search(&exact, Default::default(), Default::default())
            .unwrap();
        reconcile(&exact, &tight);
        assert_eq!(tight.fused, original.fused);
        assert_eq!(tight.remaining_index_io_bytes, 0);
        for work in [true, false] {
            let mut short = exact.clone();
            if work {
                short.max_index_work -= 1;
            } else {
                short.max_index_io_bytes -= 1;
            }
            let err = opt
                .search(&short, Default::default(), Default::default())
                .unwrap_err();
            assert!(format!("{err:?}").contains("HYBRID_NO_FEASIBLE_PLAN"));
        }
        let mut wrong = q.clone();
        wrong.vector.as_mut().unwrap().input.push(1.);
        assert!(
            opt.search(&wrong, Default::default(), Default::default())
                .is_err()
        );
        assert!(
            opt.search(&bad, Default::default(), Default::default())
                .is_err()
        );
        let foreign = db
            .frozen_hybrid_claims("tenant-b", lease.generations())
            .unwrap();
        assert!(search(&foreign.optimizer()).is_err());
        opt.observe(&q, Default::default()).unwrap();
        assert_eq!(plan(&search(&opt).unwrap()).sparse.unwrap().samples, 2);
    }
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
}

#[test]
fn routing_matches_explicit_limits_and_can_only_omit_declared_optional_channels() {
    let (_dir, _db, lease) = fixture();
    let mut opt = lease.optimizer();
    let q = query();
    opt.observe(&q, Default::default()).unwrap();
    let full = HybridPolicy {
        max_total_depth: 5,
        ..Default::default()
    };
    assert!(opt.search(&q, full, Default::default()).is_err());
    let reduced = opt
        .search(
            &q,
            HybridPolicy {
                minimum_depth: 1,
                ..full
            },
            Default::default(),
        )
        .unwrap();
    reconcile(&q, &reduced);
    let r = plan(&reduced);
    assert_eq!(
        (
            r.fulltext.unwrap().depth,
            r.vector.unwrap().depth,
            r.sparse.unwrap().depth
        ),
        (2, 2, 1)
    );
    let mut other = q.clone();
    other.fulltext.as_mut().unwrap().limit = 2;
    other.vector.as_mut().unwrap().limit = 2;
    other.sparse.as_mut().unwrap().limit = 1;
    let fixed = lease.search(&other).unwrap();
    assert_eq!(reduced.fused, fixed.fused);
    for (k, p) in fixed.channels {
        assert_eq!(reduced.channels[&k].scores, p.scores);
    }
    let priority = HybridPolicy {
        max_total_depth: 10,
        vector: Optional(1),
        sparse: Optional(3),
        ..Default::default()
    };
    let out = opt.search(&q, priority, Default::default()).unwrap();
    reconcile(&q, &out);
    let r = plan(&out);
    assert_eq!(r.vector.unwrap().depth, 0);
    assert_eq!((r.fulltext.unwrap().depth, r.sparse.unwrap().depth), (5, 5));
    assert!(!out.channels.contains_key("vector"));
    let mut fixed = q.clone();
    fixed.vector = None;
    assert_eq!(lease.search(&fixed).unwrap().fused, out.fused);
    let mut io = q.clone();
    io.max_index_io_bytes = r.estimate.index_io_bytes;
    assert!(
        opt.search(&io, Default::default(), Default::default())
            .is_err()
    );
    let shed = opt
        .search(
            &io,
            HybridPolicy {
                vector: Optional(1),
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap();
    assert_eq!(out.fused, shed.fused);
    assert_eq!(plan(&shed).vector.unwrap().depth, 0);
    let by_time = opt
        .search(
            &q,
            HybridPolicy {
                vector: Optional(1),
                target_micros: Some(r.estimate.elapsed_micros),
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap();
    assert_eq!(plan(&by_time).vector.unwrap().depth, 0);
    let sparse_only = HybridPolicy {
        fulltext: Optional(1),
        vector: Optional(2),
        ..full
    };
    let mut invalid = q.clone();
    invalid.fulltext.as_mut().unwrap().input = HybridText::Chinese {
        text: "".into(),
        aliases: vec![],
    };
    assert!(
        opt.search(&invalid, sparse_only, Default::default())
            .is_err()
    );
    let only = opt.search(&q, sparse_only, Default::default()).unwrap();
    reconcile(&q, &only);
    assert_eq!(only.channels.len(), 1);
    assert!(only.channels.contains_key("sparse"));
    assert_eq!(q.vector.as_ref().unwrap().limit, 5);
}

struct Reset;
impl CandidateEligibility for Reset {
    fn allows(
        &mut self,
        _: &CandidateTenant,
        _: &CandidateId,
        budget: &mut CandidateBudget,
    ) -> Result<bool, CandidateFilterError> {
        *budget = CandidateBudget::new(usize::MAX, u64::MAX, Deadline::unbounded());
        Ok(true)
    }
}

#[test]
fn capped_channels_release_unused_reservations_and_reject_callback_budget_replacement() {
    let (_dir, db, lease) = fixture();
    let baseline = db.metrics().unwrap().query_result_memory.used;
    {
        let mut opt = lease.optimizer();
        let q = query();
        let original = opt.observe(&q, Default::default()).unwrap();
        let id = original.fused[2].id.clone();
        let mut filter = Only(id.as_str().to_owned());
        let out = opt
            .search(
                &q,
                Default::default(),
                HybridSearchOptions {
                    business: Some(&mut filter),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(out.fused.len(), 1);
        assert_eq!(out.fused[0].id, id);
        reconcile(&q, &out);
        assert!(
            opt.search(
                &q,
                Default::default(),
                HybridSearchOptions {
                    business: Some(&mut Reset),
                    ..Default::default()
                }
            )
            .is_err()
        );
        for invalid in [
            HybridPolicy {
                minimum_depth: 0,
                ..Default::default()
            },
            HybridPolicy {
                max_total_depth: 4,
                ..Default::default()
            },
            HybridPolicy {
                target_micros: Some(0),
                ..Default::default()
            },
            HybridPolicy {
                fulltext: Optional(0),
                ..Default::default()
            },
        ] {
            assert!(opt.search(&q, invalid, Default::default()).is_err());
        }
    }
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
}
