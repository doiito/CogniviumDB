use super::scrub_run::{fixture, total_exact};
use super::*;

fn vector(ids: impl IntoIterator<Item = u32>) -> SparseEmbedding {
    embedding(&ids.into_iter().map(|id| (id, 1.0)).collect::<Vec<_>>())
}

#[test]
fn grouped_query_matches_individual_extents_and_exact_score_bits() {
    let tenant = TenantId::parse("a").unwrap();
    let mut query = vector(0..32);
    for item in &mut query.entries[1..] {
        item.weight = f32::EPSILON * 0.5;
    }
    for (page, calls, charge) in [(256, 11, 9330), (4096, 1, 60480)] {
        let (base, source) = fixture(page, false, false);
        let mut caller = budget(100);
        let mut single = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
        let mut expected = 0.0_f64;
        for e in &query.entries {
            let key = TermKey {
                tenant: tenant.clone(),
                term_id: e.term_id,
            };
            let extent = base.terms.lookup(&key, &mut single).unwrap().unwrap();
            for posting in base.postings.read(&key, &extent, &mut single).unwrap() {
                expected += f64::from(posting.weight) * f64::from(e.weight);
            }
        }
        let point = source.take();
        assert_eq!(point.len(), 32);
        assert_eq!(total_exact(&point), 2624);
        assert_eq!(single.consumed_provider_io(), charge);
        let mut caller = budget(100);
        let before = caller.remaining_io_bytes();
        let hits = base
            .search(&tenant, &query, 10, CommitSeq(10), &mut caller)
            .unwrap();
        let grouped = source.take();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].score.to_bits(), (expected as f32).to_bits());
        assert_eq!(caller.remaining_candidates(), 99);
        assert_eq!(before - caller.remaining_io_bytes(), charge);
        assert_eq!(grouped.len(), calls);
        assert_eq!(total_exact(&grouped), total_exact(&point));
        assert_eq!(base.query_memory.snapshot().memory.used, 0);
        println!(
            "query_page={page} individual={} grouped={} posting_bytes={} charge={charge}",
            point.len(),
            grouped.len(),
            total_exact(&grouped)
        );
    }
}

#[test]
fn sparse_selection_does_not_touch_gaps_or_damaged_unrequested_tail() {
    let (base, source) = fixture(4096, true, false);
    let query = vector([0, 1, 3, 4, 7, 10, 11, 29, 30, 80]);
    let tenant = TenantId::parse("a").unwrap();
    for _ in 0..2 {
        let hits = base
            .search(&tenant, &query, 10, CommitSeq(10), &mut budget(100))
            .unwrap();
        assert_eq!(hits[0].score.to_bits(), 9.0_f32.to_bits());
        assert_eq!(
            source.take(),
            [(0, 164), (246, 164), (574, 82), (820, 164), (2378, 164)]
        );
    }
    assert!(
        base.search(
            &TenantId::parse("b").unwrap(),
            &query,
            10,
            CommitSeq(10),
            &mut budget(100)
        )
        .unwrap()
        .is_empty()
    );
    assert!(source.take().is_empty());
}

#[test]
fn future_leaf_charge_fits_both_io_budgets_before_fetch() {
    let (mut base, source) = fixture(4096, false, false);
    let tenant = TenantId::parse("a").unwrap();
    let query = vector(0..32);
    let total = 32 * (1808 + 82);
    for (local, global) in [(total - 1, total), (total, total - 1), (total, total)] {
        base.limits.maximum_query_io_bytes = local;
        let mut caller = ResourceBudget::new(100, global, Deadline::after(Duration::from_secs(2)));
        let result = base.search(&tenant, &query, 10, CommitSeq(10), &mut caller);
        if local.min(global) == total {
            assert_eq!(result.unwrap().len(), 1);
            assert_eq!(source.take(), [(0, 32 * 82)]);
            assert_eq!(caller.remaining_io_bytes(), 0);
        } else {
            assert_eq!(result.unwrap_err().code, "BUDGET_EXCEEDED");
            assert_eq!(source.take(), [(0, 31 * 82)]);
            assert_eq!(caller.remaining_io_bytes(), global - (total - 82));
            assert_eq!(caller.remaining_candidates(), 100);
        }
        assert_eq!(base.query_memory.snapshot().memory.used, 0);
    }
}

#[test]
fn candidate_headroom_includes_masked_records_and_overlay() {
    let (base, source) = fixture(4096, false, false);
    let tenant = TenantId::parse("a").unwrap();
    let query = vector([0, 1]);
    let changed = BTreeSet::from([
        ResourceId::parse("x").unwrap(),
        ResourceId::parse("y").unwrap(),
    ]);
    let overlay = BTreeMap::from([
        (
            0,
            vec![PagedWeightedPosting {
                resource_id: ResourceId::parse("y").unwrap(),
                source_commit: CommitSeq(11),
                weight: 2.0,
            }],
        ),
        (
            1,
            vec![PagedWeightedPosting {
                resource_id: ResourceId::parse("x").unwrap(),
                source_commit: CommitSeq(11),
                weight: 3.0,
            }],
        ),
    ]);
    for cap in [1, 2, 3, 4] {
        let mut caller = budget(cap);
        let result = base.search_merged(
            &tenant,
            &query,
            10,
            CommitSeq(11),
            CommitSeq(11),
            &changed,
            &overlay,
            None,
            &mut caller,
        );
        if cap == 4 {
            assert_eq!(source.take(), [(0, 164)]);
        } else {
            assert_eq!(source.take(), [(0, 82), (82, 82)]);
        }
        if cap == 1 {
            assert_eq!(result.unwrap_err().code, "BUDGET_EXCEEDED");
            assert_eq!(caller.remaining_candidates(), 1);
        } else {
            let hits = result.unwrap();
            assert_eq!(
                hits.iter()
                    .map(|h| (h.resource_id.as_str(), h.score.to_bits(), h.source_commit))
                    .collect::<Vec<_>>(),
                [
                    ("x", 3.0_f32.to_bits(), CommitSeq(11)),
                    ("y", 2.0_f32.to_bits(), CommitSeq(11))
                ]
            );
            assert_eq!(caller.remaining_candidates(), cap - 2);
        }
        assert_eq!(base.query_memory.snapshot().memory.used, 0);
    }
}

#[test]
fn missing_term_is_a_barrier_even_with_an_overlay_hit() {
    let base = PagedSparseBase::open(
        fixture_sources(),
        &identity(),
        &Digest::blake3(b"config"),
        CommitSeq(10),
        query_limits(),
        PagedSparseQueryMemory::isolated(2 * 1024 * 1024),
        &mut budget(100),
    )
    .unwrap();
    let source = &base.sources.postings.source;
    let tenant = TenantId::parse("a").unwrap();
    let before = source.usage().read_calls;
    let hits = base
        .search(
            &tenant,
            &vector([1, 7]),
            10,
            CommitSeq(10),
            &mut budget(100),
        )
        .unwrap();
    assert_eq!(source.usage().read_calls - before, 1);
    let overlay = BTreeMap::from([(
        2,
        vec![PagedWeightedPosting {
            resource_id: ResourceId::parse("new-doc").unwrap(),
            weight: 9.0,
            source_commit: CommitSeq(11),
        }],
    )]);
    let changed = BTreeSet::from([ResourceId::parse("new-doc").unwrap()]);
    let out = base
        .search_merged(
            &tenant,
            &vector([1, 2, 7]),
            10,
            CommitSeq(11),
            CommitSeq(11),
            &changed,
            &overlay,
            None,
            &mut budget(100),
        )
        .unwrap();
    assert_eq!(source.usage().read_calls - before, 3);
    assert_eq!(out[0].resource_id.as_str(), "new-doc");
    assert_eq!(&out[1..], hits.as_slice());
}

#[test]
fn failed_group_is_charged_once_and_never_retried() {
    let tenant = TenantId::parse("a").unwrap();
    for (damage, fail, code) in [
        (true, false, "PAGED_SPARSE_CORRUPT"),
        (false, true, "SCRUB_SOURCE"),
    ] {
        let (base, source) = fixture(4096, damage, fail);
        let mut caller = budget(100);
        let initial = caller.remaining_io_bytes();
        let err = base
            .search(&tenant, &vector(0..32), 10, CommitSeq(10), &mut caller)
            .unwrap_err();
        assert_eq!(err.code, code);
        assert_eq!(source.take(), [(0, 2624)]);
        assert_eq!(
            initial - caller.remaining_io_bytes(),
            2624 + if fail { 1808 } else { 32 * 1808 }
        );
        assert_eq!(caller.remaining_candidates(), 100);
        assert_eq!(base.query_memory.snapshot().memory.used, 0);
    }
}
