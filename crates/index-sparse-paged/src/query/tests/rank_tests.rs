use super::*;

type Scores = BTreeMap<ResourceId, (f64, CommitSeq)>;

fn select_hits(map: Scores, limit: usize) -> Result<Vec<SparseSearchHit>> {
    rank::select_hits(map, limit, &TenantId::parse("a")?, None, &mut budget(100))
}

#[test]
fn rejected_scores_are_not_ranked_and_late_filter_errors_take_precedence() {
    struct Filter {
        calls: usize,
        fail: bool,
    }
    impl cognivium_index_api::CandidateEligibility for Filter {
        fn allows(&mut self, _: &TenantId, _: &ResourceId, _: &mut ResourceBudget) -> Result<bool> {
            panic!("must use batch path")
        }
        fn supports_batch(&self) -> bool {
            true
        }
        fn allows_batch(
            &mut self,
            _: &TenantId,
            ids: &[&ResourceId],
            b: &mut ResourceBudget,
        ) -> Result<u32> {
            self.calls += 1;
            b.consume_candidates(ids.len())?;
            if self.fail && self.calls == 2 {
                return Err(cognivium_common::StableError::new(
                    "FILTER_FAILED",
                    "late error",
                ));
            }
            Ok(if self.calls == 1 && !self.fail {
                u32::MAX - 1
            } else if ids.len() == 32 {
                u32::MAX
            } else {
                1
            })
        }
    }
    let tenant = TenantId::parse("a").unwrap();
    let map = scores(33, |i| if i == 0 { f64::MAX } else { f64::from(i) });
    for fail in [true, false] {
        let mut f = Filter { calls: 0, fail };
        let mut work = budget(33);
        let result = rank::select_hits(map.clone(), 1, &tenant, Some(&mut f), &mut work);
        assert_eq!(f.calls, 2);
        assert_eq!(work.remaining_candidates(), 0);
        if fail {
            assert_eq!(result.unwrap_err().code, "FILTER_FAILED");
        } else {
            assert_eq!(result.unwrap()[0].resource_id.as_str(), "doc-00032");
        }
    }
}

fn scores(n: u32, weight: impl Fn(u32) -> f64) -> Scores {
    (0..n)
        .map(|i| {
            let id = ResourceId::parse(format!("doc-{i:05}")).unwrap();
            (id, (weight(i), CommitSeq(u64::from(i) + 1)))
        })
        .collect()
}

// Frozen pre-selection implementation, including validation and tie order.
fn full_sort(scores: Scores, limit: usize) -> Result<Vec<SparseSearchHit>> {
    let mut hits = scores
        .into_iter()
        .map(|(resource_id, (score, source_commit))| {
            let score = score as f32;
            if !score.is_finite() || score <= 0.0 {
                return Err(corrupt("paged sparse score is outside finite f32 range"));
            }
            Ok(SparseSearchHit {
                resource_id,
                score,
                source_commit,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    hits.sort_by(|left, right| {
        right
            .score
            .total_cmp(&left.score)
            .then_with(|| left.resource_id.cmp(&right.resource_id))
    });
    hits.truncate(limit);
    Ok(hits)
}

#[test]
fn batched_selection_matches_full_sort_across_batch_boundaries() {
    for count in 0..=65 {
        let map = scores(count, |i| f64::from(1 + (i * 37 + i * i) % 13));
        for limit in 1..=67 {
            let actual = select_hits(map.clone(), limit).unwrap();
            assert_eq!(actual, full_sort(map.clone(), limit).unwrap());
            assert!(actual.capacity() <= map.len().min(2 * limit));
        }
    }
    let map = scores(19, |i| f64::from(20 - i));
    assert_eq!(
        select_hits(map.clone(), usize::MAX),
        full_sort(map, usize::MAX)
    );
}

#[test]
fn rank_uses_rounded_score_before_id_and_preserves_late_winner() {
    let map = scores(41, |i| {
        if i == 40 {
            2.0
        } else {
            1.0 + f64::from(i) * 1e-9
        }
    });
    let actual = select_hits(map.clone(), 3).unwrap();
    assert_eq!(actual, full_sort(map, 3).unwrap());
    assert_eq!(actual[0].source_commit, CommitSeq(41));
    assert_eq!(actual[1].source_commit, CommitSeq(1));
    assert_eq!(actual[2].source_commit, CommitSeq(2));
    assert_eq!(actual[1].score.to_bits(), 1.0_f32.to_bits());
}

#[test]
fn invalid_last_candidate_still_fails_after_multiple_partitions() {
    for invalid in [
        0.0,
        -1.0,
        f64::NAN,
        f64::INFINITY,
        f64::MIN_POSITIVE,
        f64::MAX,
    ] {
        let map = scores(31, |i| if i == 30 { invalid } else { 1.0 });
        let error = select_hits(map.clone(), 2).unwrap_err();
        assert_eq!(error.code, "PAGED_SPARSE_CORRUPT");
        assert_eq!(error, full_sort(map, 2).unwrap_err());
    }
}

#[test]
fn small_limit_retains_only_the_selection_window() {
    let map = scores(65_536, |i| f64::from(1 + i * 8387 % 65537));
    let old = full_sort(map.clone(), 10).unwrap();
    let new = select_hits(map, 10).unwrap();
    assert_eq!(old, new);
    assert!(old.capacity() >= 65_536);
    assert_eq!(new.capacity(), 20);
    println!(
        "rank_n=65536 limit=10 old_capacity={} new_capacity={} hit_bytes={}",
        old.capacity(),
        new.capacity(),
        size_of::<SparseSearchHit>(),
    );
}

#[test]
fn real_search_charges_every_candidate_and_releases_on_late_underflow() {
    let memory = PagedSparseQueryMemory::isolated(4 * 1024 * 1024);
    let base = PagedSparseBase::open(
        fixture_sources(),
        &identity(),
        &Digest::blake3(b"config"),
        CommitSeq(10),
        query_limits(),
        memory.clone(),
        &mut budget(100),
    )
    .unwrap();
    let tenant = TenantId::parse("a").unwrap();
    let query = embedding(&[(1, f32::MIN_POSITIVE)]);
    let mut postings = (0..5)
        .map(|i| PagedWeightedPosting {
            resource_id: ResourceId::parse(format!("tail-{i}")).unwrap(),
            source_commit: CommitSeq(11),
            weight: 1.0,
        })
        .collect::<Vec<_>>();
    let changed = postings.iter().map(|p| p.resource_id.clone()).collect();
    let mut remaining_io = None;
    for (cap, last) in [(7, 4.0), (7, f32::MIN_POSITIVE), (6, 4.0), (7, 4.0)] {
        postings.last_mut().unwrap().weight = last;
        let overlay = BTreeMap::from([(1, postings.clone())]);
        let mut caller = budget(cap);
        let result = base.search_merged(
            &tenant,
            &query,
            1,
            CommitSeq(11),
            CommitSeq(11),
            &changed,
            &overlay,
            None,
            &mut caller,
        );
        assert_eq!(memory.snapshot().memory.used, 0);
        assert_eq!(
            *remaining_io.get_or_insert(caller.remaining_io_bytes()),
            caller.remaining_io_bytes()
        );
        if cap < 7 {
            assert_eq!(result.unwrap_err().code, "BUDGET_EXCEEDED");
            assert_eq!(caller.remaining_candidates(), cap);
            continue;
        }
        assert_eq!(caller.remaining_candidates(), 0);
        if last == f32::MIN_POSITIVE {
            assert_eq!(result.unwrap_err().code, "PAGED_SPARSE_CORRUPT");
        } else {
            let hits = result.unwrap();
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].resource_id.as_str(), "tail-4");
            assert_eq!(hits[0].source_commit, CommitSeq(11));
            assert_eq!(hits[0].score.to_bits(), (4.0 * f32::MIN_POSITIVE).to_bits());
        }
    }
}
